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
	codeFenceOpen  = "```text\n"
	codeFenceClose = "\n```"
)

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
// message attributed to id inside a fenced `text` block.
func formatIdentityMessage(id string, msg string) string {
	return wrapCodeBlock(identityPrefix(id) + msg)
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
	return wrapCodeBlock(fmt.Sprintf("%s%s\nReason: %s", identityPrefix(id), summary, cleanUserError(err)))
}

// formatIdentityErrorReason formats a failure response using a preformatted reason string.
func formatIdentityErrorReason(id string, summary string, reason string) string {
	reason = sanitizeCodeBlockText(strings.TrimSpace(reason))
	if reason == "" {
		return formatIdentityMessage(id, summary)
	}
	return wrapCodeBlock(fmt.Sprintf("%s%s\nReason: %s", identityPrefix(id), summary, reason))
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

func formatTrackSummaryLine(t QueueTrack) string {
	var b strings.Builder
	b.WriteString(trackDisplayTitle(t))
	if artist := safeInlineText(t.Spec.Metadata.Artist); artist != "" {
		b.WriteString(" — ")
		b.WriteString(artist)
	}
	if dur := formatTrackDuration(t.Spec.Metadata.Duration); dur != "" {
		fmt.Fprintf(&b, " (%s)", dur)
	}
	if req := trackRequesterName(t); req != "" {
		fmt.Fprintf(&b, " [req: %s]", req)
	}
	return b.String()
}

func formatTrackDetailsBlock(id, heading string, t QueueTrack, pctx PlaybackContext, status, upNext string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s— %s\n\n", identityPrefix(id), heading)
	fmt.Fprintf(&b, "Title:      %s", trackDisplayTitle(t))
	if artist := safeInlineText(t.Spec.Metadata.Artist); artist != "" {
		fmt.Fprintf(&b, "\nArtist:     %s", artist)
	}
	if album := safeInlineText(t.Spec.Metadata.Album); album != "" {
		fmt.Fprintf(&b, "\nAlbum:      %s", album)
	}
	if dur := formatTrackDuration(t.Spec.Metadata.Duration); dur != "" {
		fmt.Fprintf(&b, "\nDuration:   %s", dur)
	}
	if provider := safeInlineText(t.Spec.Metadata.Provider); provider != "" {
		fmt.Fprintf(&b, "\nSource:     %s", provider)
	}
	if srcURL := safeInlineText(t.Spec.Metadata.SourceURL); srcURL != "" {
		fmt.Fprintf(&b, "\nURL:        %s", srcURL)
	}
	if req := trackRequesterName(t); req != "" {
		fmt.Fprintf(&b, "\nRequested:  %s", req)
	}
	if ch := safeInlineText(pctx.ChannelName); ch != "" {
		fmt.Fprintf(&b, "\nChannel:    %s", ch)
	}
	if status != "" {
		fmt.Fprintf(&b, "\nStatus:     %s", status)
	}
	if upNext != "" {
		fmt.Fprintf(&b, "\nUp next:    %s", upNext)
	}
	return wrapCodeBlock(b.String())
}

// formatPlayStartedResponse renders the `!play` / `/play` response when a track starts immediately.
func formatPlayStartedResponse(id string, res EnqueueResult, pctx PlaybackContext) string {
	return formatTrackDetailsBlock(id, "NOW PLAYING", res.Track, pctx, "", "")
}

// formatPlayQueuedResponse renders the `!play` / `/play` response when a track is queued.
func formatPlayQueuedResponse(id string, res EnqueueResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Queued #%d: %s", res.Position, trackDisplayTitle(res.Track))
	if dur := formatTrackDuration(res.Track.Spec.Metadata.Duration); dur != "" {
		fmt.Fprintf(&b, " (%s)", dur)
	}
	if req := trackRequesterName(res.Track); req != "" {
		fmt.Fprintf(&b, " — requested by %s", req)
	}
	return formatIdentityMessage(id, b.String())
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
		fmt.Fprintf(&b, "\nNOW PLAYING (%s)\n  %s", header, formatTrackSummaryLine(*snap.Current))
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
		line := fmt.Sprintf("\n  %d. %s", i+1, formatTrackSummaryLine(snap.Queue[i]))
		remaining := len(snap.Queue) - (i + 1)
		omitNotice := ""
		if remaining > 0 {
			omitNotice = fmt.Sprintf("\n  ... and %d more", remaining)
		}
		if b.Len()+len(line)+len(omitNotice)+len(footerTotal) > maxBody {
			break
		}
		b.WriteString(line)
		shown++
	}
	if omitted := len(snap.Queue) - shown; omitted > 0 {
		fmt.Fprintf(&b, "\n  ... and %d more", omitted)
	}
	b.WriteString(footerTotal)
	return wrapCodeBlock(b.String())
}
