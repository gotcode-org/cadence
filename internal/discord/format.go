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
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	codeFenceOpen   = "```text\n"
	codeFenceClose  = "\n```"
	narrowLineWidth = 46
)

// wrapTextWithIndent wraps text at word boundaries to at most maxWidth visible
// runes per line, applying firstIndent to the first line and contIndent to
// subsequent lines. Unbreakable tokens longer than the available line width
// are kept intact on their own line rather than split mid-token.
func wrapTextWithIndent(text string, maxWidth int, firstIndent, contIndent string) []string {
	words := strings.Fields(text)
	if len(words) == 0 {
		return nil
	}
	if maxWidth <= 0 {
		maxWidth = narrowLineWidth
	}

	var lines []string
	indent := firstIndent
	indentRunes := utf8.RuneCountInString(indent)
	var cur strings.Builder
	curRunes := 0

	flush := func() {
		lines = append(lines, indent+cur.String())
		cur.Reset()
		curRunes = 0
		indent = contIndent
		indentRunes = utf8.RuneCountInString(indent)
	}

	for _, w := range words {
		wRunes := utf8.RuneCountInString(w)
		if curRunes == 0 {
			cur.WriteString(w)
			curRunes = wRunes
			continue
		}
		if indentRunes+curRunes+1+wRunes <= maxWidth {
			cur.WriteByte(' ')
			cur.WriteString(w)
			curRunes += 1 + wRunes
			continue
		}
		flush()
		cur.WriteString(w)
		curRunes = wRunes
	}
	if curRunes > 0 {
		lines = append(lines, indent+cur.String())
	}
	return lines
}

// sanitizeCodeBlockText neutralizes triple backticks so untrusted text (such as
// filenames or error strings) cannot prematurely close a Discord fenced block.
func sanitizeCodeBlockText(s string) string {
	return strings.ReplaceAll(s, "```", "` ` `")
}

// safeInlineText strips control characters (including CR/LF) and neutralizes
// triple backticks so untrusted metadata cannot corrupt Discord fenced blocks.
func safeInlineText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	return sanitizeCodeBlockText(strings.TrimSpace(b.String()))
}

// safeFilename formats a track filename for display inside a fenced code block.
func safeFilename(name string) string {
	s := safeInlineText(name)
	if s == "" {
		return "unknown"
	}
	return s
}

func formatTrackDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	totalSec := int64(d.Round(time.Second) / time.Second)
	if totalSec <= 0 {
		return ""
	}
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func trackDisplayTitle(t QueueTrack) string {
	if title := safeInlineText(t.Spec.Metadata.Title); title != "" {
		return title
	}
	if name := safeInlineText(t.Spec.DisplayName); name != "" {
		return name
	}
	return "unknown"
}

func trackRequesterName(t QueueTrack) string {
	return safeInlineText(t.RequestedByName)
}

// truncateUTF8 returns s truncated to at most maxBytes without splitting a UTF-8 rune.
func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

// wrapCodeBlock wraps body in a Discord fenced `text` code block and guarantees
// the returned message never exceeds Discord's 2000-character limit.
func wrapCodeBlock(body string) string {
	clean := sanitizeCodeBlockText(strings.Trim(body, "\n"))
	maxBody := discordMessageMaxLen - len(codeFenceOpen) - len(codeFenceClose)
	if len(clean) <= maxBody {
		return codeFenceOpen + clean + codeFenceClose
	}

	const ellipsis = "\n..."
	budget := maxBody - len(ellipsis)
	if budget <= 0 {
		return codeFenceOpen + truncateUTF8(clean, maxBody) + codeFenceClose
	}

	lines := strings.Split(clean, "\n")
	var b strings.Builder
	for i, line := range lines {
		need := len(line)
		if i > 0 {
			need++ // newline separator
		}
		if b.Len()+need > budget {
			if b.Len() == 0 {
				b.WriteString(truncateUTF8(line, budget))
			}
			b.WriteString(ellipsis)
			return codeFenceOpen + b.String() + codeFenceClose
		}
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(line)
	}
	return codeFenceOpen + b.String() + codeFenceClose
}

// identityPrefix returns "[id] " when id is non-empty, or "" otherwise.
func identityPrefix(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	return fmt.Sprintf("[%s] ", id)
}

// formatIdentityMessage formats a single-line or multi-line confirmation/status
// message attributed to id inside a fenced `text` block, wrapping long lines
// for narrow Discord windows.
func formatIdentityMessage(id string, msg string) string {
	lines := wrapTextWithIndent(identityPrefix(id)+msg, narrowLineWidth, "", "  ")
	if len(lines) == 0 {
		return wrapCodeBlock(identityPrefix(id) + msg)
	}
	return wrapCodeBlock(strings.Join(lines, "\n"))
}

// cleanUserError strips internal Go package prefixes from error strings so user
// responses remain readable without discarding diagnostic detail.
func cleanUserError(err error) string {
	if err == nil {
		return "unknown error"
	}
	s := strings.TrimSpace(err.Error())
	for {
		trimmed := s
		for _, prefix := range []string{"discord: ", "audio: ", "voice: ", "ffmpeg: "} {
			trimmed = strings.TrimPrefix(trimmed, prefix)
		}
		if trimmed == s {
			break
		}
		s = trimmed
	}
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	if s == "" {
		return "unknown error"
	}
	return sanitizeCodeBlockText(s)
}

// formatIdentityError formats a failure response with an optional identity badge
// and a sanitized Reason line inside a fenced `text` block.
func formatIdentityError(id string, summary string, err error) string {
	if err == nil {
		return formatIdentityMessage(id, summary)
	}
	return formatIdentityErrorReason(id, summary, cleanUserError(err))
}

// formatIdentityErrorReason formats a failure response using a preformatted reason string.
func formatIdentityErrorReason(id string, summary string, reason string) string {
	reason = sanitizeCodeBlockText(strings.TrimSpace(reason))
	if reason == "" {
		return formatIdentityMessage(id, summary)
	}
	var lines []string
	lines = append(lines, wrapTextWithIndent(identityPrefix(id)+summary, narrowLineWidth, "", "  ")...)
	lines = append(lines, wrapTextWithIndent(reason, narrowLineWidth, "Reason: ", "  ")...)
	return wrapCodeBlock(strings.Join(lines, "\n"))
}

func pluralTracks(n int) string {
	if n == 1 {
		return "1 track"
	}
	return fmt.Sprintf("%d tracks", n)
}

func playbackStatusLabel(st PlaybackState) string {
	switch st {
	case PlaybackPlaying:
		return "Playing"
	case PlaybackPaused:
		return "Paused"
	case PlaybackIdle:
		return "Idle"
	default:
		return "Unknown"
	}
}

func trackMetaDetailLine(t QueueTrack) string {
	var parts []string
	if artist := safeInlineText(t.Spec.Metadata.Artist); artist != "" {
		parts = append(parts, artist)
	}
	if dur := formatTrackDuration(t.Spec.Metadata.Duration); dur != "" {
		parts = append(parts, dur)
	}
	if req := trackRequesterName(t); req != "" {
		parts = append(parts, "req: "+req)
	}
	return strings.Join(parts, " • ")
}

func appendLabeledField(b *strings.Builder, label, value string) {
	if value == "" {
		return
	}
	for _, line := range wrapTextWithIndent(value, narrowLineWidth, label+": ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
}

func formatTrackDetailsBlock(id, heading string, t QueueTrack, pctx PlaybackContext, status, upNext string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s— %s\n", identityPrefix(id), heading)
	appendLabeledField(&b, "Title", trackDisplayTitle(t))
	appendLabeledField(&b, "Artist", safeInlineText(t.Spec.Metadata.Artist))
	appendLabeledField(&b, "Album", safeInlineText(t.Spec.Metadata.Album))
	appendLabeledField(&b, "Duration", formatTrackDuration(t.Spec.Metadata.Duration))
	appendLabeledField(&b, "Source", safeInlineText(t.Spec.Metadata.Provider))
	appendLabeledField(&b, "URL", safeInlineText(t.Spec.Metadata.SourceURL))
	appendLabeledField(&b, "Requested", trackRequesterName(t))
	appendLabeledField(&b, "Channel", safeInlineText(pctx.ChannelName))
	appendLabeledField(&b, "Status", status)
	appendLabeledField(&b, "Up next", upNext)
	return wrapCodeBlock(b.String())
}

// formatPlayStartedResponse renders the `!play` / `/play` response when a track starts immediately.
func formatPlayStartedResponse(id string, res EnqueueResult, pctx PlaybackContext) string {
	return formatTrackDetailsBlock(id, "NOW PLAYING", res.Track, pctx, "", "")
}

// formatPlayQueuedResponse renders the `!play` / `/play` response when a track is queued.
func formatPlayQueuedResponse(id string, res EnqueueResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%sQueued #%d", identityPrefix(id), res.Position)
	for _, line := range wrapTextWithIndent(trackDisplayTitle(res.Track), narrowLineWidth, "  ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	var subParts []string
	if dur := formatTrackDuration(res.Track.Spec.Metadata.Duration); dur != "" {
		subParts = append(subParts, dur)
	}
	if req := trackRequesterName(res.Track); req != "" {
		subParts = append(subParts, "requested by "+req)
	}
	if len(subParts) > 0 {
		for _, line := range wrapTextWithIndent(strings.Join(subParts, " • "), narrowLineWidth, "  ", "  ") {
			b.WriteByte('\n')
			b.WriteString(line)
		}
	}
	return wrapCodeBlock(b.String())
}

// formatSkipResponse renders the `!skip` / `/skip` response in a stacked narrow-window layout.
func formatSkipResponse(id string, skipped QueueTrack, next *QueueTrack) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%sSkipped", identityPrefix(id))
	for _, line := range wrapTextWithIndent(trackDisplayTitle(skipped), narrowLineWidth, "  ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	if next == nil {
		b.WriteString("\n  Queue is now empty.")
		return wrapCodeBlock(b.String())
	}
	b.WriteString("\n\nNow playing:")
	for _, line := range wrapTextWithIndent(trackDisplayTitle(*next), narrowLineWidth, "  ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	if metaLine := trackMetaDetailLine(*next); metaLine != "" {
		for _, line := range wrapTextWithIndent(metaLine, narrowLineWidth, "  ", "  ") {
			b.WriteByte('\n')
			b.WriteString(line)
		}
	}
	return wrapCodeBlock(b.String())
}

// formatSkipWarningResponse renders a `!skip` / `/skip` response when advancement
// succeeded with a non-fatal warning.
func formatSkipWarningResponse(id string, skipped QueueTrack, next QueueTrack, err error) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%sSkipped", identityPrefix(id))
	for _, line := range wrapTextWithIndent(trackDisplayTitle(skipped), narrowLineWidth, "  ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	b.WriteString("\n\nNow playing:")
	for _, line := range wrapTextWithIndent(trackDisplayTitle(next), narrowLineWidth, "  ", "  ") {
		b.WriteByte('\n')
		b.WriteString(line)
	}
	if err != nil {
		for _, line := range wrapTextWithIndent(cleanUserError(err), narrowLineWidth, "Reason: ", "  ") {
			b.WriteByte('\n')
			b.WriteString(line)
		}
	}
	return wrapCodeBlock(b.String())
}

// formatNowPlayingResponse renders the `!np` / `/nowplaying` fenced `text` block.
func formatNowPlayingResponse(id string, snap PlaybackSnapshot, pctx PlaybackContext) string {
	if snap.Current == nil {
		return formatIdentityMessage(id, "Nothing is currently playing.")
	}
	return formatTrackDetailsBlock(
		id,
		"NOW PLAYING",
		*snap.Current,
		pctx,
		playbackStatusLabel(snap.State),
		pluralTracks(len(snap.Queue)),
	)
}

func formatQueuedEntryBlock(prefixIndent, contIndent string, t QueueTrack) string {
	var lines []string
	lines = append(lines, wrapTextWithIndent(trackDisplayTitle(t), narrowLineWidth, prefixIndent, contIndent)...)
	if metaLine := trackMetaDetailLine(t); metaLine != "" {
		lines = append(lines, wrapTextWithIndent(metaLine, narrowLineWidth, contIndent, contIndent)...)
	}
	return strings.Join(lines, "\n")
}

// formatQueueResponse renders the `!queue` / `/queue` fenced `text` block,
// cleanly truncating long queues while preserving omitted counts and total tracks.
func formatQueueResponse(id string, snap PlaybackSnapshot, pctx PlaybackContext) string {
	if snap.Current == nil && len(snap.Queue) == 0 {
		return formatIdentityMessage(id, "Playback queue is empty.")
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s— PLAYBACK QUEUE\n", identityPrefix(id))
	total := len(snap.Queue)
	if snap.Current != nil {
		total++
		header := playbackStatusLabel(snap.State)
		if ch := safeInlineText(pctx.ChannelName); ch != "" {
			header = fmt.Sprintf("%s, %s", header, ch)
		}
		fmt.Fprintf(&b, "\nNOW PLAYING (%s)\n%s", header, formatQueuedEntryBlock("  ", "    ", *snap.Current))
	} else {
		fmt.Fprintf(&b, "\nSTATUS\n  %s", playbackStatusLabel(snap.State))
	}

	if len(snap.Queue) == 0 {
		fmt.Fprintf(&b, "\n\nUP NEXT\n  No upcoming tracks.\n\nTotal: %s", pluralTracks(total))
		return wrapCodeBlock(b.String())
	}

	footerTotal := fmt.Sprintf("\n\nTotal: %s", pluralTracks(total))
	const maxDisplay = 15
	maxBody := discordMessageMaxLen - len(codeFenceOpen) - len(codeFenceClose)

	fmt.Fprintf(&b, "\n\nUP NEXT (%d)", len(snap.Queue))
	shown := 0
	for i := 0; i < len(snap.Queue) && i < maxDisplay; i++ {
		entry := "\n" + formatQueuedEntryBlock(fmt.Sprintf("  %d. ", i+1), "     ", snap.Queue[i])
		remaining := len(snap.Queue) - (i + 1)
		omitNotice := ""
		if remaining > 0 {
			omitNotice = fmt.Sprintf("\n  ... and %d more", remaining)
		}
		if b.Len()+len(entry)+len(omitNotice)+len(footerTotal) > maxBody {
			break
		}
		b.WriteString(entry)
		shown++
	}
	if omitted := len(snap.Queue) - shown; omitted > 0 {
		fmt.Fprintf(&b, "\n  ... and %d more", omitted)
	}
	b.WriteString(footerTotal)
	return wrapCodeBlock(b.String())
}
