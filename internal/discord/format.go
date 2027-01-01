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
