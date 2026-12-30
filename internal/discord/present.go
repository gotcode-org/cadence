// ======================================================================
//   MM'"""""`MM            dP   MM'""""'YMM                dP
//   M' .mmm. `M            88   M' .mmm. `M                88
//   M  MMMMMMMM .d8888b. d8888P M  MMMMMooM .d8888b. .d888b88 .d8888b.
//   M  MMM   `M 88'  `88   88   M  MMMMMMMM 88'  `88 88'  `88 88ooood8
//   M. `MMM' .M 88.  .88   88   M. `MMM' .M 88.  .88 88.  .88 88.  ...
//   MM.     .MM `88888P'   dP   MM.     .dM `88888P' `88888P8 `88888P'
//   MMMMMMMMMMM                 MMMMMMMMMMM
// ======================================================================
// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 Justin Ovens
// Copyright (C) 2026 The GotCode Collective
// Copyright (C) 2026 GOTUNIX Networks
//
// See the LICENSE file in the project root for the full license details
// ======================================================================

package discord

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/rest"
)

// ResponseTone classifies the semantic purpose of a command response.
type ResponseTone uint8

const (
	ToneInfo ResponseTone = iota
	ToneSuccess
	ToneWarning
	ToneError
)

// ResponseStyle controls whether a response prefers an embed or plain text.
type ResponseStyle uint8

const (
	StyleAuto ResponseStyle = iota
	StyleTextOnly
)

// PresentationField represents a labeled key/value entry in a response.
type PresentationField struct {
	Name   string
	Value  string
	Inline bool
}

// PresentationLink represents an optional clickable reference URL.
type PresentationLink struct {
	Label string
	URL   string
}

// ResponsePresentation is a transport-agnostic description of a bot response
// that can be rendered as either a Discord embed or a narrow-window plain-text block.
type ResponsePresentation struct {
	Tone        ResponseTone
	Style       ResponseStyle
	IdentityID  string
	Title       string
	TitleURL    string
	Description string
	Fields      []PresentationField
	Thumbnail   string
	Image       string
	Footer      string
	Links       []PresentationLink
	TextBlocks  []string
}

const (
	colorInfo    = 0x3B82F6
	colorSuccess = 0x22C55E
	colorWarning = 0xF59E0B
	colorError   = 0xEF4444

	maxMediaURLLen         = 2048
	embedMaxTitleLen       = 256
	embedMaxDescriptionLen = 4096
	embedMaxFields         = 25
	embedMaxFieldNameLen   = 256
	embedMaxFieldValueLen  = 1024
	embedMaxFooterLen      = 2048
	embedMaxAuthorLen      = 256
	embedMaxTotalLen       = 6000
)

func toneColor(t ResponseTone) int {
	switch t {
	case ToneSuccess:
		return colorSuccess
	case ToneWarning:
		return colorWarning
	case ToneError:
		return colorError
	case ToneInfo:
		fallthrough
	default:
		return colorInfo
	}
}

// ValidateMediaURL validates an external link or artwork URL, accepting only
// HTTP/HTTPS URLs with a non-empty host, no userinfo, no control/whitespace
// characters, and a bounded length.
func ValidateMediaURL(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxMediaURLLen {
		return "", false
	}
	for _, r := range trimmed {
		if r <= 0x20 || r == 0x7f {
			return "", false
		}
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	if parsed.User != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return "", false
	}
	parsed.Scheme = scheme
	return parsed.String(), true
}

func isDiscordMarkdownSpecial(r rune) bool {
	switch r {
	case '\\', '*', '_', '~', '`', '|', '>', '[', ']', '(', ')':
		return true
	default:
		return false
	}
}

// safeInlineLabel strips control characters (including CR/LF) and trims
// whitespace without Markdown escaping, for Discord embed slots that do not
// parse Markdown (Author.Name and Footer.Text).
func safeInlineLabel(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// escapeDiscordMarkdownInline strips control characters (including CR/LF) and
// escapes Discord Markdown metacharacters for single-line embed fields/titles.
func escapeDiscordMarkdownInline(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		if isDiscordMarkdownSpecial(r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// escapeDiscordMarkdownBlock preserves newlines while stripping other control
// characters and escaping Discord Markdown metacharacters for embed descriptions.
func escapeDiscordMarkdownBlock(s string) string {
	normalized := strings.ReplaceAll(s, "\r\n", "\n")
	var b strings.Builder
	b.Grow(len(normalized))
	for _, r := range normalized {
		if r == '\r' {
			b.WriteByte('\n')
			continue
		}
		if r != '\n' && (r < 0x20 || r == 0x7f) {
			b.WriteByte(' ')
			continue
		}
		if isDiscordMarkdownSpecial(r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// truncateRunes truncates s to at most maxRunes Unicode runes without splitting
// multi-byte UTF-8 sequences, appending "..." when space permits.
func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	const ellipsis = "..."
	limit := maxRunes
	addEllipsis := false
	if maxRunes > len(ellipsis) {
		limit = maxRunes - len(ellipsis)
		addEllipsis = true
	}
	var count int
	for i := range s {
		if count == limit {
			if addEllipsis {
				return s[:i] + ellipsis
			}
			return s[:i]
		}
		count++
	}
	return s
}

// presentUserError maps known internal/OS error classes to safe user-facing
// messages without exposing filesystem paths, tokens, or raw internal details.
func presentUserError(err error) string {
	if err == nil {
		return "unknown error"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "operation timed out"
	}
	if errors.Is(err, context.Canceled) {
		return "operation canceled"
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return "requested file could not be accessed"
	}
	return cleanUserError(err)
}

func disabledAllowedMentions() *disgodiscord.AllowedMentions {
	return &disgodiscord.AllowedMentions{
		Parse:       []disgodiscord.AllowedMentionType{},
		Roles:       nil,
		Users:       nil,
		RepliedUser: false,
	}
}

// isDefinitiveEmbedRejection returns true only when Discord explicitly rejects
// an embed payload due to embed validation (50035 on embeds) or embed
// permission denial (50013 referencing embed permissions). Generic 400/403,
// 5xx, timeouts, and ambiguous transport errors return false so callers never
// risk sending duplicate messages.
func isDefinitiveEmbedRejection(err error) bool {
	var restErr *rest.Error
	if !errors.As(err, &restErr) || restErr.Response == nil {
		return false
	}
	switch restErr.Response.StatusCode {
	case http.StatusBadRequest:
		if restErr.Code != rest.JSONErrorCodeInvalidFormBody {
			return false
		}
		return strings.Contains(strings.ToLower(string(restErr.Errors)), "\"embeds\"")
	case http.StatusForbidden:
		if restErr.Code != rest.JSONErrorCodeLackPermissionsToPerformAction {
			return false
		}
		msg := strings.ToLower(restErr.Message)
		errs := strings.ToLower(string(restErr.Errors))
		return strings.Contains(msg, "embed") || strings.Contains(errs, "embed")
	default:
		return false
	}
}

func embedRuneLen(e disgodiscord.Embed) int {
	total := utf8.RuneCountInString(e.Title) + utf8.RuneCountInString(e.Description)
	if e.Author != nil {
		total += utf8.RuneCountInString(e.Author.Name)
	}
	if e.Footer != nil {
		total += utf8.RuneCountInString(e.Footer.Text)
	}
	for _, f := range e.Fields {
		total += utf8.RuneCountInString(f.Name) + utf8.RuneCountInString(f.Value)
	}
	return total
}

func clampEmbed(e *disgodiscord.Embed) {
	if e == nil {
		return
	}
	if e.Author != nil {
		e.Author.Name = truncateRunes(e.Author.Name, embedMaxAuthorLen)
	}
	e.Title = truncateRunes(e.Title, embedMaxTitleLen)
	e.Description = truncateRunes(e.Description, embedMaxDescriptionLen)
	if e.Footer != nil {
		e.Footer.Text = truncateRunes(e.Footer.Text, embedMaxFooterLen)
	}
	if len(e.Fields) > embedMaxFields {
		e.Fields = e.Fields[:embedMaxFields]
	}
	for i := range e.Fields {
		e.Fields[i].Name = truncateRunes(e.Fields[i].Name, embedMaxFieldNameLen)
		e.Fields[i].Value = truncateRunes(e.Fields[i].Value, embedMaxFieldValueLen)
	}

	excess := embedRuneLen(*e) - embedMaxTotalLen
	if excess <= 0 {
		return
	}

	// Trim fields from the end first to preserve title/description.
	for len(e.Fields) > 0 && excess > 0 {
		last := e.Fields[len(e.Fields)-1]
		fieldLen := utf8.RuneCountInString(last.Name) + utf8.RuneCountInString(last.Value)
		if fieldLen <= excess {
			e.Fields = e.Fields[:len(e.Fields)-1]
			excess -= fieldLen
			continue
		}
		valLen := utf8.RuneCountInString(last.Value)
		if valLen > excess {
			e.Fields[len(e.Fields)-1].Value = truncateRunes(last.Value, valLen-excess)
			excess = 0
		} else {
			e.Fields = e.Fields[:len(e.Fields)-1]
			excess -= fieldLen
		}
	}
	if excess > 0 && e.Description != "" {
		descLen := utf8.RuneCountInString(e.Description)
		keep := max(0, descLen-excess)
		e.Description = truncateRunes(e.Description, keep)
		excess = embedRuneLen(*e) - embedMaxTotalLen
	}
	if excess > 0 && e.Footer != nil && e.Footer.Text != "" {
		fLen := utf8.RuneCountInString(e.Footer.Text)
		keep := max(0, fLen-excess)
		e.Footer.Text = truncateRunes(e.Footer.Text, keep)
		excess = embedRuneLen(*e) - embedMaxTotalLen
	}
	if excess > 0 && e.Title != "" {
		tLen := utf8.RuneCountInString(e.Title)
		keep := max(0, tLen-excess)
		e.Title = truncateRunes(e.Title, keep)
		excess = embedRuneLen(*e) - embedMaxTotalLen
	}
	if excess > 0 && e.Author != nil && e.Author.Name != "" {
		aLen := utf8.RuneCountInString(e.Author.Name)
		keep := max(0, aLen-excess)
		e.Author.Name = truncateRunes(e.Author.Name, keep)
	}
}

// RenderDiscordMessage renders p into a Discord MessageCreate payload, using an
// embed when Style permits and always disabling mention parsing.
func RenderDiscordMessage(p ResponsePresentation, ephemeral bool) disgodiscord.MessageCreate {
	var flags disgodiscord.MessageFlags
	if ephemeral {
		flags = disgodiscord.MessageFlagEphemeral
	}
	mentions := disabledAllowedMentions()

	if p.Style == StyleTextOnly {
		return disgodiscord.MessageCreate{
			Content:         RenderPlainText(p),
			AllowedMentions: mentions,
			Flags:           flags,
		}
	}

	embed := disgodiscord.NewEmbed().WithColor(toneColor(p.Tone))
	if id := safeInlineLabel(p.IdentityID); id != "" {
		embed = embed.WithAuthorName(fmt.Sprintf("[%s]", id))
	}
	if title := escapeDiscordMarkdownInline(p.Title); title != "" {
		embed = embed.WithTitle(title)
		if validURL, ok := ValidateMediaURL(p.TitleURL); ok {
			embed = embed.WithURL(validURL)
		}
	}

	desc := escapeDiscordMarkdownBlock(p.Description)
	if len(p.Links) > 0 {
		var linkParts []string
		for _, l := range p.Links {
			validURL, ok := ValidateMediaURL(l.URL)
			if !ok {
				continue
			}
			label := escapeDiscordMarkdownInline(l.Label)
			if label == "" {
				label = validURL
			}
			linkURL := strings.ReplaceAll(validURL, ")", "%29")
			linkParts = append(linkParts, fmt.Sprintf("[%s](%s)", label, linkURL))
		}
		if len(linkParts) > 0 {
			joined := strings.Join(linkParts, " • ")
			if desc != "" {
				desc += "\n\n" + joined
			} else {
				desc = joined
			}
		}
	}
	if desc != "" {
		embed = embed.WithDescription(desc)
	}

	for _, f := range p.Fields {
		name := escapeDiscordMarkdownInline(f.Name)
		val := escapeDiscordMarkdownBlock(f.Value)
		if name == "" || val == "" {
			continue
		}
		embed = embed.AddField(name, val, f.Inline)
	}

	if thumb, ok := ValidateMediaURL(p.Thumbnail); ok {
		embed = embed.WithThumbnail(thumb)
	}
	if img, ok := ValidateMediaURL(p.Image); ok {
		embed = embed.WithImage(img)
	}
	if footer := safeInlineLabel(p.Footer); footer != "" {
		embed = embed.WithFooterText(footer)
	}

	clampEmbed(&embed)
	if embedRuneLen(embed) == 0 && embed.Thumbnail == nil && embed.Image == nil {
		return disgodiscord.MessageCreate{
			Content:         RenderPlainText(p),
			AllowedMentions: mentions,
			Flags:           flags,
		}
	}

	return disgodiscord.MessageCreate{
		Embeds:          []disgodiscord.Embed{embed},
		AllowedMentions: mentions,
		Flags:           flags,
	}
}

// RenderDiscordMessageUpdate renders p into a Discord MessageUpdate payload for
// deferred interaction responses, explicitly disabling mention parsing.
func RenderDiscordMessageUpdate(p ResponsePresentation) disgodiscord.MessageUpdate {
	msg := RenderDiscordMessage(p, false)
	upd := disgodiscord.NewMessageUpdate().WithAllowedMentions(disabledAllowedMentions())
	if len(msg.Embeds) > 0 {
		return upd.WithEmbeds(msg.Embeds...)
	}
	return upd.WithContent(msg.Content).ClearEmbeds()
}

// RenderPlainText renders p into a narrow-window fenced `text` code block
// guaranteed not to exceed Discord's 2000-character message limit.
func RenderPlainText(p ResponsePresentation) string {
	var b strings.Builder
	prefix := identityPrefix(p.IdentityID)

	if title := safeInlineText(p.Title); title != "" {
		fmt.Fprintf(&b, "%s%s", prefix, title)
	} else if prefix != "" {
		b.WriteString(strings.TrimSpace(prefix))
	}

	if len(p.TextBlocks) > 0 {
		for _, block := range p.TextBlocks {
			trimmed := strings.Trim(block, "\n")
			if trimmed == "" {
				continue
			}
			if b.Len() > 0 {
				b.WriteString("\n\n")
			}
			b.WriteString(trimmed)
		}
	} else if desc := strings.TrimSpace(p.Description); desc != "" {
		for _, rawLine := range strings.Split(strings.ReplaceAll(desc, "\r\n", "\n"), "\n") {
			trimmed := strings.TrimSpace(rawLine)
			if trimmed == "" {
				continue
			}
			wrapped := wrapTextWithIndent(trimmed, narrowLineWidth, "", "  ")
			for _, line := range wrapped {
				if b.Len() > 0 {
					b.WriteByte('\n')
				}
				b.WriteString(line)
			}
		}
	}

	for _, f := range p.Fields {
		name := safeInlineText(f.Name)
		val := safeInlineText(f.Value)
		if name == "" || val == "" {
			continue
		}
		appendLabeledField(&b, name, val)
	}

	if titleURL, ok := ValidateMediaURL(p.TitleURL); ok {
		appendLabeledField(&b, "URL", safeInlineText(titleURL))
	}
	for _, l := range p.Links {
		validURL, ok := ValidateMediaURL(l.URL)
		if !ok {
			continue
		}
		label := safeInlineText(l.Label)
		if label == "" {
			label = "URL"
		}
		appendLabeledField(&b, label, safeInlineText(validURL))
	}

	if footer := safeInlineText(p.Footer); footer != "" {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		for i, line := range wrapTextWithIndent(footer, narrowLineWidth, "", "  ") {
			if i > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(line)
		}
	}

	if b.Len() == 0 {
		return wrapCodeBlock("No details available.")
	}
	return wrapCodeBlock(b.String())
}

func presentStatus(tone ResponseTone, id, msg string) ResponsePresentation {
	return ResponsePresentation{
		Tone:       tone,
		Style:      StyleTextOnly,
		IdentityID: id,
		Title:      strings.TrimSpace(msg),
	}
}

func presentStop(id string) ResponsePresentation {
	return ResponsePresentation{
		Tone:        ToneSuccess,
		IdentityID:  id,
		Title:       "Playback stopped.",
		Description: "Playback has stopped and the pending queue has been cleared.\nVoice connection remains active.",
	}
}

func presentError(id, summary string, err error) ResponsePresentation {
	if err == nil {
		return ResponsePresentation{
			Tone:       ToneError,
			IdentityID: id,
			Title:      strings.TrimSpace(summary),
		}
	}
	return ResponsePresentation{
		Tone:        ToneError,
		IdentityID:  id,
		Title:       strings.TrimSpace(summary),
		Description: presentUserError(err),
	}
}

func presentErrorReason(id, summary, reason string) ResponsePresentation {
	return ResponsePresentation{
		Tone:        ToneError,
		IdentityID:  id,
		Title:       strings.TrimSpace(summary),
		Description: strings.TrimSpace(reason),
	}
}

func presentTrackDetails(id, heading string, tone ResponseTone, t QueueTrack, pctx PlaybackContext, status, upNext string) ResponsePresentation {
	var metaLines []string
	if artist := strings.TrimSpace(t.Spec.Metadata.Artist); artist != "" {
		metaLines = append(metaLines, "Artist: "+artist)
	}
	if album := strings.TrimSpace(t.Spec.Metadata.Album); album != "" {
		metaLines = append(metaLines, "Album: "+album)
	}

	var detailParts []string
	if dur := formatTrackDuration(t.Spec.Metadata.Duration); dur != "" {
		detailParts = append(detailParts, "Duration: "+dur)
	}
	if prov := strings.TrimSpace(t.Spec.Metadata.Provider); prov != "" {
		detailParts = append(detailParts, "Source: "+prov)
	}

	var descParts []string
	if len(metaLines) > 0 {
		descParts = append(descParts, strings.Join(metaLines, "\n"))
	}
	if len(detailParts) > 0 {
		descParts = append(descParts, strings.Join(detailParts, " • "))
	}

	var fields []PresentationField
	addField := func(name, val string, inline bool) {
		val = strings.TrimSpace(val)
		if val == "" {
			return
		}
		fields = append(fields, PresentationField{Name: name, Value: val, Inline: inline})
	}

	addField("Channel", pctx.ChannelName, true)
	addField("Requested", t.RequestedByName, true)
	addField("Status", status, true)
	addField("Up next", upNext, true)

	return ResponsePresentation{
		Tone:        tone,
		IdentityID:  id,
		Title:       trackDisplayTitle(t),
		TitleURL:    t.Spec.Metadata.SourceURL,
		Description: strings.Join(descParts, "\n\n"),
		Thumbnail:   t.Spec.Metadata.ArtworkURL,
		Fields:      fields,
		Footer:      heading,
	}
}

func presentPlayStarted(id string, res EnqueueResult, pctx PlaybackContext) ResponsePresentation {
	return presentTrackDetails(id, "Now Playing", ToneSuccess, res.Track, pctx, "", "")
}

func presentPlayQueued(id string, res EnqueueResult) ResponsePresentation {
	var fields []PresentationField
	if artist := strings.TrimSpace(res.Track.Spec.Metadata.Artist); artist != "" {
		fields = append(fields, PresentationField{Name: "Artist", Value: artist, Inline: true})
	}
	if dur := formatTrackDuration(res.Track.Spec.Metadata.Duration); dur != "" {
		fields = append(fields, PresentationField{Name: "Duration", Value: dur, Inline: true})
	}
	if req := strings.TrimSpace(res.Track.RequestedByName); req != "" {
		fields = append(fields, PresentationField{Name: "Requested", Value: req, Inline: true})
	}
	return ResponsePresentation{
		Tone:       ToneSuccess,
		IdentityID: id,
		Title:      fmt.Sprintf("Queued #%d — %s", res.Position, trackDisplayTitle(res.Track)),
		TitleURL:   res.Track.Spec.Metadata.SourceURL,
		Thumbnail:  res.Track.Spec.Metadata.ArtworkURL,
		Fields:     fields,
	}
}

func presentNowPlaying(id string, snap PlaybackSnapshot, pctx PlaybackContext) ResponsePresentation {
	if snap.Current == nil {
		return presentStatus(ToneInfo, id, "Nothing is currently playing.")
	}
	return presentTrackDetails(
		id,
		"Now Playing",
		ToneInfo,
		*snap.Current,
		pctx,
		playbackStatusLabel(snap.State),
		pluralTracks(len(snap.Queue)),
	)
}

func presentQueue(id string, snap PlaybackSnapshot, pctx PlaybackContext) ResponsePresentation {
	if snap.Current == nil && len(snap.Queue) == 0 {
		return presentStatus(ToneInfo, id, "Playback queue is empty.")
	}

	var b strings.Builder
	total := len(snap.Queue)
	var thumb string
	if snap.Current != nil {
		total++
		thumb = snap.Current.Spec.Metadata.ArtworkURL
		header := playbackStatusLabel(snap.State)
		if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
			header = fmt.Sprintf("%s, %s", header, ch)
		}
		fmt.Fprintf(&b, "Now Playing (%s)\n%s", header, trackDisplayTitle(*snap.Current))
		if meta := trackMetaDetailLine(*snap.Current); meta != "" {
			fmt.Fprintf(&b, "\n%s", meta)
		}
	} else {
		fmt.Fprintf(&b, "Status: %s", playbackStatusLabel(snap.State))
	}

	if len(snap.Queue) == 0 {
		b.WriteString("\n\nUp Next: No upcoming tracks.")
	} else {
		const maxDisplay = 15
		fmt.Fprintf(&b, "\n\nUp Next (%d)", len(snap.Queue))
		shown := 0
		for i := 0; i < len(snap.Queue) && i < maxDisplay; i++ {
			t := snap.Queue[i]
			line := fmt.Sprintf("\n%d. %s", i+1, trackDisplayTitle(t))
			if meta := trackMetaDetailLine(t); meta != "" {
				line += fmt.Sprintf(" (%s)", meta)
			}
			b.WriteString(line)
			shown++
		}
		if omitted := len(snap.Queue) - shown; omitted > 0 {
			fmt.Fprintf(&b, "\n... and %d more", omitted)
		}
	}

	return ResponsePresentation{
		Tone:        ToneInfo,
		IdentityID:  id,
		Title:       "Playback Queue",
		Description: b.String(),
		Thumbnail:   thumb,
		Footer:      fmt.Sprintf("Total: %s", pluralTracks(total)),
	}
}

func presentSkip(id string, skipped QueueTrack, next *QueueTrack) ResponsePresentation {
	fields := []PresentationField{
		{Name: "Skipped", Value: trackDisplayTitle(skipped)},
	}
	var titleURL, thumb string
	if next == nil {
		fields = append(fields, PresentationField{Name: "Status", Value: "Queue is now empty."})
	} else {
		val := trackDisplayTitle(*next)
		if meta := trackMetaDetailLine(*next); meta != "" {
			val += "\n" + meta
		}
		fields = append(fields, PresentationField{Name: "Now playing", Value: val})
		titleURL = next.Spec.Metadata.SourceURL
		thumb = next.Spec.Metadata.ArtworkURL
	}
	return ResponsePresentation{
		Tone:       ToneInfo,
		IdentityID: id,
		Title:      "Skipped Track",
		TitleURL:   titleURL,
		Thumbnail:  thumb,
		Fields:     fields,
	}
}

func presentSkipWarning(id string, skipped QueueTrack, next QueueTrack, err error) ResponsePresentation {
	val := trackDisplayTitle(next)
	if meta := trackMetaDetailLine(next); meta != "" {
		val += "\n" + meta
	}
	fields := []PresentationField{
		{Name: "Skipped", Value: trackDisplayTitle(skipped)},
		{Name: "Now playing", Value: val},
	}
	if err != nil {
		fields = append(fields, PresentationField{Name: "Reason", Value: presentUserError(err)})
	}
	return ResponsePresentation{
		Tone:       ToneWarning,
		IdentityID: id,
		Title:      "Skipped Track (with warning)",
		TitleURL:   next.Spec.Metadata.SourceURL,
		Thumbnail:  next.Spec.Metadata.ArtworkURL,
		Fields:     fields,
	}
}
