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
	"time"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/rest"

	"gotcode.org/gotcode/cadence/internal/audio"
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

	if title := safeInlineText(p.Title); title != "" {
		b.WriteString(title)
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
	if prov := presentProviderLabel(t.Spec.Metadata.Provider); prov != "" {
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

	titleURL, _ := ValidateMediaURL(t.Spec.Metadata.SourceURL)

	return ResponsePresentation{
		Tone:        tone,
		IdentityID:  id,
		Title:       trackDisplayTitle(t),
		TitleURL:    titleURL,
		Description: strings.Join(descParts, "\n\n"),
		Thumbnail:   t.Spec.Metadata.ArtworkURL,
		Fields:      fields,
		Footer:      heading,
	}
}

func formatElapsedDuration(d time.Duration) string {
	if d <= 0 {
		return "00:00"
	}
	return formatTrackDuration(d)
}

// formatProgressBar renders a compact, mobile-friendly playback progress bar
// for elapsed/total durations. Negative elapsed values clamp to 0; when total
// is > 0, elapsed values beyond total clamp to total; when total <= 0, an
// elapsed-only label is returned.
func formatProgressBar(elapsed, total time.Duration) string {
	if elapsed < 0 {
		elapsed = 0
	}
	if total <= 0 {
		return fmt.Sprintf("%s elapsed", formatElapsedDuration(elapsed))
	}
	if elapsed > total {
		elapsed = total
	}

	const barWidth = 10
	pct := int(elapsed * 100 / total)
	if pct > 100 {
		pct = 100
	}
	filled := int(elapsed * barWidth / total)
	if filled > barWidth {
		filled = barWidth
	}
	bar := strings.Repeat("▓", filled) + strings.Repeat("░", barWidth-filled)
	remaining := total - elapsed
	return fmt.Sprintf("[%s] %s / %s (%d%%) • -%s",
		bar,
		formatElapsedDuration(elapsed),
		formatElapsedDuration(total),
		pct,
		formatElapsedDuration(remaining),
	)
}

func presentProviderLabel(provider string) string {
	p := strings.TrimSpace(provider)
	if strings.EqualFold(p, "local") {
		return "Local Library"
	}
	return p
}

func presentPlayStarted(id string, res EnqueueResult, pctx PlaybackContext) ResponsePresentation {
	return presentTrackDetails(id, "Now Playing", ToneSuccess, res.Track, pctx, "", "")
}

func presentPlayQueued(id string, res EnqueueResult) ResponsePresentation {
	var fields []PresentationField
	if artist := strings.TrimSpace(res.Track.Spec.Metadata.Artist); artist != "" {
		fields = append(fields, PresentationField{Name: "Artist", Value: artist, Inline: true})
	}
	if album := strings.TrimSpace(res.Track.Spec.Metadata.Album); album != "" {
		fields = append(fields, PresentationField{Name: "Album", Value: album, Inline: true})
	}
	if dur := formatTrackDuration(res.Track.Spec.Metadata.Duration); dur != "" {
		fields = append(fields, PresentationField{Name: "Duration", Value: dur, Inline: true})
	}
	if prov := presentProviderLabel(res.Track.Spec.Metadata.Provider); prov != "" {
		fields = append(fields, PresentationField{Name: "Source", Value: prov, Inline: true})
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

func presentPlayAmbiguous(id, query string, candidates []audio.SearchCandidate) ResponsePresentation {
	var lines []string
	for i, cand := range candidates {
		c := cand.Entry
		title := strings.TrimSpace(c.Metadata.Title)
		if title == "" {
			title = c.Filename
		}
		label := fmt.Sprintf("%d. [Track] %s", i+1, title)
		if artist := strings.TrimSpace(c.Metadata.Artist); artist != "" {
			label += " — " + artist
		}
		label += fmt.Sprintf(" (`%s`)", c.RelPath)
		lines = append(lines, label)
	}
	desc := fmt.Sprintf("Multiple local tracks matched %q. Refine your query or specify a relative path:\n\n%s",
		strings.TrimSpace(query), strings.Join(lines, "\n"))
	return ResponsePresentation{
		Tone:        ToneWarning,
		IdentityID:  id,
		Title:       "Multiple Local Matches",
		Description: desc,
	}
}

func presentPlayEntityAmbiguous(id, kindLabel, query string, lines []string) ResponsePresentation {
	desc := fmt.Sprintf("Multiple local %ss matched %q. Refine your query:\n\n%s",
		kindLabel, strings.TrimSpace(query), strings.Join(lines, "\n"))
	return ResponsePresentation{
		Tone:        ToneWarning,
		IdentityID:  id,
		Title:       "Multiple Local Matches",
		Description: desc,
	}
}

func presentAlbumPlay(id string, album audio.AlbumGroup, res BatchEnqueueResult, pctx PlaybackContext) ResponsePresentation {
	title := fmt.Sprintf("Now Playing Album — %s", album.Title)
	if !res.StartedNow {
		endPos := res.FirstPosition + len(res.Tracks) - 1
		if endPos > res.FirstPosition {
			title = fmt.Sprintf("Queued Album #%d–#%d — %s", res.FirstPosition, endPos, album.Title)
		} else {
			title = fmt.Sprintf("Queued Album #%d — %s", res.FirstPosition, album.Title)
		}
	}

	var fields []PresentationField
	if artist := strings.TrimSpace(album.Artist); artist != "" {
		fields = append(fields, PresentationField{Name: "Artist", Value: artist, Inline: true})
	}
	fields = append(fields, PresentationField{Name: "Tracks", Value: pluralTracks(album.TrackCount), Inline: true})
	if album.TotalDuration > 0 {
		fields = append(fields, PresentationField{Name: "Duration", Value: formatTrackDuration(album.TotalDuration), Inline: true})
	}
	if len(res.Tracks) > 0 {
		if req := strings.TrimSpace(res.Tracks[0].RequestedByName); req != "" {
			fields = append(fields, PresentationField{Name: "Requested", Value: req, Inline: true})
		}
	}
	if res.StartedNow {
		if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
			fields = append(fields, PresentationField{Name: "Channel", Value: ch, Inline: true})
		}
	}

	const maxPreview = 8
	var lines []string
	for i, tr := range album.Tracks {
		if i >= maxPreview {
			break
		}
		name := strings.TrimSpace(tr.Metadata.Title)
		if name == "" {
			name = tr.Filename
		}
		line := fmt.Sprintf("%d. %s", i+1, name)
		if tr.Metadata.Duration > 0 {
			line += fmt.Sprintf(" (%s)", formatTrackDuration(tr.Metadata.Duration))
		}
		lines = append(lines, line)
	}
	if len(album.Tracks) > maxPreview {
		lines = append(lines, fmt.Sprintf("...and %s more", pluralTracks(len(album.Tracks)-maxPreview)))
	}

	var thumb string
	for _, tr := range album.Tracks {
		if u := strings.TrimSpace(tr.Metadata.ArtworkURL); u != "" {
			thumb = u
			break
		}
	}

	return ResponsePresentation{
		Tone:        ToneSuccess,
		IdentityID:  id,
		Title:       title,
		Description: strings.Join(lines, "\n"),
		Thumbnail:   thumb,
		Fields:      fields,
	}
}

func presentArtistPlay(id string, artist audio.ArtistGroup, totalDur time.Duration, res BatchEnqueueResult, pctx PlaybackContext) ResponsePresentation {
	title := fmt.Sprintf("Now Playing Artist — %s", artist.Name)
	if !res.StartedNow {
		endPos := res.FirstPosition + len(res.Tracks) - 1
		if endPos > res.FirstPosition {
			title = fmt.Sprintf("Queued Artist #%d–#%d — %s", res.FirstPosition, endPos, artist.Name)
		} else {
			title = fmt.Sprintf("Queued Artist #%d — %s", res.FirstPosition, artist.Name)
		}
	}

	fields := []PresentationField{
		{Name: "Albums", Value: fmt.Sprintf("%d", len(artist.Albums)), Inline: true},
		{Name: "Tracks", Value: pluralTracks(len(res.Tracks)), Inline: true},
	}
	if totalDur > 0 {
		fields = append(fields, PresentationField{Name: "Duration", Value: formatTrackDuration(totalDur), Inline: true})
	}
	if len(res.Tracks) > 0 {
		if req := strings.TrimSpace(res.Tracks[0].RequestedByName); req != "" {
			fields = append(fields, PresentationField{Name: "Requested", Value: req, Inline: true})
		}
	}
	if res.StartedNow {
		if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
			fields = append(fields, PresentationField{Name: "Channel", Value: ch, Inline: true})
		}
	}

	const maxPreview = 8
	var lines []string
	var thumb string
	for i, qt := range res.Tracks {
		if thumb == "" {
			if u := strings.TrimSpace(qt.Spec.Metadata.ArtworkURL); u != "" {
				thumb = u
			}
		}
		if i >= maxPreview {
			continue
		}
		name := trackDisplayTitle(qt)
		line := fmt.Sprintf("%d. %s", i+1, name)
		if alb := strings.TrimSpace(qt.Spec.Metadata.Album); alb != "" {
			line += " — " + alb
		}
		if qt.Spec.Metadata.Duration > 0 {
			line += fmt.Sprintf(" (%s)", formatTrackDuration(qt.Spec.Metadata.Duration))
		}
		lines = append(lines, line)
	}
	if len(res.Tracks) > maxPreview {
		lines = append(lines, fmt.Sprintf("...and %s more", pluralTracks(len(res.Tracks)-maxPreview)))
	}

	return ResponsePresentation{
		Tone:        ToneSuccess,
		IdentityID:  id,
		Title:       title,
		Description: strings.Join(lines, "\n"),
		Thumbnail:   thumb,
		Fields:      fields,
	}
}

func stripMixTitlePrefix(title string) string {
	trimmed := strings.TrimSpace(title)
	lower := strings.ToLower(trimmed)
	for _, prefix := range []string{"mix — ", "mix - ", "mix – ", "mix: "} {
		if strings.HasPrefix(lower, prefix) {
			return strings.TrimSpace(trimmed[len(prefix):])
		}
	}
	if lower == "mix" {
		return ""
	}
	return trimmed
}

func presentYouTubePlaylistPlay(id string, pl audio.YouTubePlaylist, totalDur time.Duration, res BatchEnqueueResult, pctx PlaybackContext) ResponsePresentation {
	isRadio := pl.Kind == audio.PlaylistKindRadioMix
	plTitle := strings.TrimSpace(pl.Title)
	if isRadio {
		plTitle = stripMixTitlePrefix(plTitle)
	} else if plTitle == "" {
		plTitle = "YouTube Playlist"
	}
	kindLabel := "Playlist"
	if isRadio {
		kindLabel = "Mix"
	}
	title := fmt.Sprintf("Now Playing %s", kindLabel)
	if !res.StartedNow {
		endPos := res.FirstPosition + len(res.Tracks) - 1
		if endPos > res.FirstPosition {
			title = fmt.Sprintf("Queued %s #%d–#%d", kindLabel, res.FirstPosition, endPos)
		} else {
			title = fmt.Sprintf("Queued %s #%d", kindLabel, res.FirstPosition)
		}
	}
	if plTitle != "" {
		title = fmt.Sprintf("%s — %s", title, plTitle)
	}

	var fields []PresentationField
	if uploader := strings.TrimSpace(pl.Uploader); uploader != "" {
		fields = append(fields, PresentationField{Name: "Channel / Uploader", Value: uploader, Inline: true})
	}
	fields = append(fields, PresentationField{Name: "Tracks", Value: pluralTracks(len(res.Tracks)), Inline: true})
	if pl.SkippedCount > 0 {
		fields = append(fields, PresentationField{Name: "Skipped", Value: fmt.Sprintf("%d unavailable", pl.SkippedCount), Inline: true})
	}
	if totalDur > 0 {
		fields = append(fields, PresentationField{Name: "Duration", Value: formatTrackDuration(totalDur), Inline: true})
	}
	if len(res.Tracks) > 0 {
		if req := strings.TrimSpace(res.Tracks[0].RequestedByName); req != "" {
			fields = append(fields, PresentationField{Name: "Requested", Value: req, Inline: true})
		}
	}
	if res.StartedNow {
		if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
			fields = append(fields, PresentationField{Name: "Channel", Value: ch, Inline: true})
		}
	}

	const maxPreview = 8
	var lines []string
	var thumb string
	for i, qt := range res.Tracks {
		if thumb == "" {
			if u := strings.TrimSpace(qt.Spec.Metadata.ArtworkURL); u != "" {
				thumb = u
			}
		}
		if i >= maxPreview {
			continue
		}
		name := trackDisplayTitle(qt)
		line := fmt.Sprintf("%d. %s", i+1, name)
		if qt.Spec.Metadata.Duration > 0 {
			line += fmt.Sprintf(" (%s)", formatTrackDuration(qt.Spec.Metadata.Duration))
		}
		lines = append(lines, line)
	}
	if len(res.Tracks) > maxPreview {
		lines = append(lines, fmt.Sprintf("...and %s more", pluralTracks(len(res.Tracks)-maxPreview)))
	}
	if pl.SkippedCount > 0 {
		lines = append(lines, fmt.Sprintf("Note: Skipped %d unavailable or unsupported video(s).", pl.SkippedCount))
	}
	switch pl.Completeness {
	case audio.PlaylistTruncated:
		lines = append(lines, "Note: This mix reached the extraction limit; playback is using the available tracks.")
	case audio.PlaylistUncertain:
		if isRadio {
			lines = append(lines, "Note: YouTube returned a partial or dynamic mix, so completeness cannot be guaranteed.")
		} else {
			lines = append(lines, "Note: YouTube returned partial playlist data, so completeness cannot be guaranteed.")
		}
	}

	return ResponsePresentation{
		Tone:        ToneSuccess,
		IdentityID:  id,
		Title:       title,
		Description: strings.Join(lines, "\n"),
		Thumbnail:   thumb,
		Fields:      fields,
	}
}

func presentSearchResults(query string, modeLabel string, artists []audio.ArtistGroup, albums []audio.AlbumGroup, tracks []audio.MediaEntry) ResponsePresentation {
	if len(artists) == 0 && len(albums) == 0 && len(tracks) == 0 {
		msg := fmt.Sprintf("No matching %s found in the local media library for %q.", modeLabel, strings.TrimSpace(query))
		return ResponsePresentation{
			Tone:        ToneInfo,
			Title:       "No Search Results",
			Description: msg,
		}
	}

	var sections []string
	if len(artists) > 0 {
		var lines []string
		lines = append(lines, "Artists:")
		for i, a := range artists {
			line := fmt.Sprintf("%d. %s (%d album", i+1, a.Name, len(a.Albums))
			if len(a.Albums) != 1 {
				line += "s"
			}
			if a.TrackCount > 0 {
				line += ", " + pluralTracks(a.TrackCount)
			}
			if len(a.AppearsOn) > 0 {
				line += fmt.Sprintf(", +%d compilation", len(a.AppearsOn))
				if len(a.AppearsOn) != 1 {
					line += "s"
				}
			}
			line += ")"
			lines = append(lines, line)
		}
		sections = append(sections, strings.Join(lines, "\n"))
	}

	if len(albums) > 0 {
		var lines []string
		lines = append(lines, "Albums:")
		for i, alb := range albums {
			line := fmt.Sprintf("%d. %s", i+1, alb.Title)
			if artist := strings.TrimSpace(alb.Artist); artist != "" {
				line += " — " + artist
			}
			meta := pluralTracks(alb.TrackCount)
			if alb.TotalDuration > 0 {
				meta += ", " + formatTrackDuration(alb.TotalDuration)
			}
			line += fmt.Sprintf(" (%s)", meta)
			lines = append(lines, line)
		}
		sections = append(sections, strings.Join(lines, "\n"))
	}

	if len(tracks) > 0 {
		var lines []string
		lines = append(lines, "Tracks:")
		for i, tr := range tracks {
			title := strings.TrimSpace(tr.Metadata.Title)
			if title == "" {
				title = tr.Filename
			}
			line := fmt.Sprintf("%d. %s", i+1, title)
			if artist := strings.TrimSpace(tr.Metadata.Artist); artist != "" {
				line += " — " + artist
			}
			var details []string
			if album := strings.TrimSpace(tr.Metadata.Album); album != "" {
				details = append(details, album)
			}
			if tr.Metadata.TrackNumber > 0 {
				details = append(details, fmt.Sprintf("#%d", tr.Metadata.TrackNumber))
			}
			if dur := formatTrackDuration(tr.Metadata.Duration); dur != "" {
				details = append(details, dur)
			}
			if len(details) > 0 {
				line += " (" + strings.Join(details, ", ") + ")"
			}
			line += fmt.Sprintf(" (`%s`)", tr.RelPath)
			lines = append(lines, line)
		}
		sections = append(sections, strings.Join(lines, "\n"))
	}

	var fields []PresentationField
	if len(artists) > 0 {
		fields = append(fields, PresentationField{Name: "Artists", Value: fmt.Sprintf("%d", len(artists)), Inline: true})
	}
	if len(albums) > 0 {
		fields = append(fields, PresentationField{Name: "Albums", Value: fmt.Sprintf("%d", len(albums)), Inline: true})
	}
	if len(tracks) > 0 {
		fields = append(fields, PresentationField{Name: "Tracks", Value: fmt.Sprintf("%d", len(tracks)), Inline: true})
	}

	return ResponsePresentation{
		Tone:        ToneInfo,
		Title:       fmt.Sprintf("Search Results — %s", strings.TrimSpace(query)),
		Description: strings.Join(sections, "\n\n"),
		Fields:      fields,
		Footer:      "Use !play <query> or !play --album \"<album>\" to start playback.",
	}
}

func presentNowPlaying(id string, snap PlaybackSnapshot, pctx PlaybackContext) ResponsePresentation {
	if snap.Current == nil {
		return presentStatus(ToneInfo, id, "Nothing is currently playing.")
	}
	pres := presentTrackDetails(
		id,
		"Now Playing",
		ToneInfo,
		*snap.Current,
		pctx,
		playbackStatusLabel(snap.State),
		pluralTracks(len(snap.Queue)),
	)
	pres.Fields = append(pres.Fields, PresentationField{
		Name:   "Progress",
		Value:  formatProgressBar(snap.Elapsed, snap.Current.Spec.Metadata.Duration),
		Inline: false,
	})
	return pres
}

func formatUpNextSummary(queue []QueueTrack) string {
	if len(queue) == 0 {
		return "Queue empty"
	}
	limit := len(queue)
	if limit > 3 {
		limit = 3
	}
	lines := make([]string, 0, limit+1)
	for i := 0; i < limit; i++ {
		lines = append(lines, fmt.Sprintf("%d. %s", i+1, trackDisplayTitle(queue[i])))
	}
	if len(queue) > 3 {
		lines = append(lines, fmt.Sprintf("+ %s more", pluralTracks(len(queue)-3)))
	}
	return strings.Join(lines, "\n")
}

func presentSessionNowPlaying(id string, snap PlaybackSnapshot, pctx PlaybackContext, stopped bool) ResponsePresentation {
	if snap.Current == nil {
		if stopped {
			pres := presentStatus(ToneInfo, id, "Playback stopped. Queue tracks with `!play` or `/play` to resume.")
			pres.Title = "Playback Stopped"
			if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
				pres.Fields = append(pres.Fields, PresentationField{Name: "Channel", Value: ch, Inline: true})
			}
			pres.Fields = append(pres.Fields, PresentationField{Name: "Status", Value: "Stopped", Inline: true})
			return pres
		}
		pres := presentStatus(ToneInfo, id, "Nothing is currently playing.")
		pres.Title = "Playback Idle"
		if ch := strings.TrimSpace(pctx.ChannelName); ch != "" {
			pres.Fields = append(pres.Fields, PresentationField{Name: "Channel", Value: ch, Inline: true})
		}
		pres.Fields = append(pres.Fields, PresentationField{Name: "Status", Value: "Idle", Inline: true})
		return pres
	}

	status := playbackStatusLabel(snap.State)
	if stopped {
		status = "Stopped"
	}
	pres := presentTrackDetails(
		id,
		"Session Now Playing",
		ToneInfo,
		*snap.Current,
		pctx,
		status,
		formatUpNextSummary(snap.Queue),
	)
	pres.Fields = append(pres.Fields, PresentationField{
		Name:   "Progress",
		Value:  formatProgressBar(snap.Elapsed, snap.Current.Spec.Metadata.Duration),
		Inline: false,
	})
	return pres
}

func presentSessionCompleted(id string, track QueueTrack, pctx PlaybackContext) ResponsePresentation {
	pres := presentTrackDetails(
		id,
		"Session Now Playing",
		ToneInfo,
		track,
		pctx,
		"Completed",
		"",
	)
	progress := "100%"
	if dur := track.Spec.Metadata.Duration; dur > 0 {
		progress = formatProgressBar(dur, dur)
	}
	pres.Fields = append(pres.Fields, PresentationField{
		Name:   "Progress",
		Value:  progress,
		Inline: false,
	})
	return pres
}

func presentSessionSkipped(id string, track QueueTrack, pctx PlaybackContext, elapsed time.Duration) ResponsePresentation {
	return presentSessionEndedWithProgress(id, "Session Now Playing", track, pctx, "Skipped", elapsed)
}

func presentSessionStopped(id string, track QueueTrack, pctx PlaybackContext, elapsed time.Duration) ResponsePresentation {
	return presentSessionEndedWithProgress(id, "Playback Stopped", track, pctx, "Stopped", elapsed)
}

func presentSessionEndedWithProgress(id, title string, track QueueTrack, pctx PlaybackContext, status string, elapsed time.Duration) ResponsePresentation {
	pres := presentTrackDetails(
		id,
		title,
		ToneInfo,
		track,
		pctx,
		status,
		"",
	)
	if elapsed < 0 {
		elapsed = 0
	}
	var progress string
	if dur := track.Spec.Metadata.Duration; dur > 0 {
		pct := int(elapsed * 100 / dur)
		remaining := dur - elapsed
		if elapsed < dur && pct < 100 && remaining >= time.Second {
			progress = formatProgressBar(elapsed, dur)
		} else {
			progress = fmt.Sprintf("[▓▓▓▓▓▓▓▓▓░] %s / %s (%s)", formatElapsedDuration(elapsed), formatElapsedDuration(dur), status)
		}
	} else {
		progress = formatProgressBar(elapsed, 0)
	}
	pres.Fields = append(pres.Fields, PresentationField{
		Name:   "Progress",
		Value:  progress,
		Inline: false,
	})
	return pres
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
