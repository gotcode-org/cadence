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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/voice"
)

func assertValidFencedText(t *testing.T, msg string) {
	t.Helper()
	if !strings.HasPrefix(msg, "```text\n") {
		t.Fatalf("missing opening ```text fence in:\n%s", msg)
	}
	if !strings.HasSuffix(msg, "\n```") {
		t.Fatalf("missing closing ``` fence in:\n%s", msg)
	}
	if len(msg) > discordMessageMaxLen {
		t.Fatalf("message length %d exceeds %d:\n%s", len(msg), discordMessageMaxLen, msg)
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(msg, "```text\n"), "\n```")
	if strings.Contains(inner, "```") {
		t.Fatalf("unescaped triple backtick inside fenced block:\n%s", msg)
	}
}

func TestFormatHelpersAndSafety(t *testing.T) {
	t.Run("WrapCodeBlockLongOutputTruncation", func(t *testing.T) {
		var lines []string
		for i := 0; i < 120; i++ {
			lines = append(lines, fmt.Sprintf("  %03d. very_long_track_name_with_*markdown*_and_```backticks```_%d.mp3", i+1, i))
		}
		out := wrapCodeBlock(strings.Join(lines, "\n"))
		assertValidFencedText(t, out)
		if !strings.Contains(out, "\n...\n```") {
			t.Fatalf("expected truncation ellipsis before closing fence:\n%s", out)
		}
	})

	t.Run("NowPlayingIdleAndActive", func(t *testing.T) {
		idle := formatNowPlayingResponse("Music Bot 1", PlaybackSnapshot{State: PlaybackIdle})
		assertValidFencedText(t, idle)
		if !strings.Contains(idle, "[Music Bot 1] Nothing is currently playing.") {
			t.Fatalf("unexpected idle response:\n%s", idle)
		}

		active := formatNowPlayingResponse("Music Bot 1", PlaybackSnapshot{
			State: PlaybackPlaying,
			Current: &QueueTrack{
				Spec: TrackSpec{DisplayName: "01_my *special* `track` ```mix```.mp3"},
			},
			Queue: []QueueTrack{{ID: 2}},
		})
		assertValidFencedText(t, active)
		if !strings.Contains(active, "[Music Bot 1] — NOW PLAYING") ||
			!strings.Contains(active, "Status:   Playing") ||
			!strings.Contains(active, "Up next:  1 track") ||
			!strings.Contains(active, "01_my *special* `track` ` ` `mix` ` `.mp3") {
			t.Fatalf("unexpected active nowplaying response:\n%s", active)
		}
	})

	t.Run("QueueEmptyPluralAndTruncation", func(t *testing.T) {
		empty := formatQueueResponse("Music Bot 1", PlaybackSnapshot{})
		assertValidFencedText(t, empty)
		if !strings.Contains(empty, "[Music Bot 1] Playback queue is empty.") {
			t.Fatalf("unexpected empty queue response:\n%s", empty)
		}

		longQueue := make([]QueueTrack, 25)
		for i := range longQueue {
			longQueue[i] = QueueTrack{
				ID:   uint64(i + 2),
				Spec: TrackSpec{DisplayName: fmt.Sprintf("track_%02d_%s.flac", i+1, strings.Repeat("x", 140))},
			}
		}
		truncated := formatQueueResponse("Music Bot 1", PlaybackSnapshot{
			State:   PlaybackPaused,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "current_song.mp3"}},
			Queue:   longQueue,
		})
		assertValidFencedText(t, truncated)
		if !strings.Contains(truncated, "NOW PLAYING (Paused)") ||
			!strings.Contains(truncated, "UP NEXT (25)") ||
			!strings.Contains(truncated, "... and ") ||
			!strings.Contains(truncated, "Total: 26 tracks") {
			t.Fatalf("unexpected truncated queue response:\n%s", truncated)
		}
	})

	t.Run("ErrorFormattingCleansInternalPrefixes", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
			want string
		}{
			{name: "single prefix", err: errors.New("discord: something failed"), want: "Reason: something failed"},
			{name: "nested voice discord", err: errors.New("voice: discord: something failed"), want: "Reason: something failed"},
			{name: "nested audio voice discord", err: errors.New("audio: voice: discord: something failed"), want: "Reason: something failed"},
			{name: "nested mixed order", err: errors.New("ffmpeg: voice: audio: discord: decoder failed"), want: "Reason: decoder failed"},
			{name: "unknown prefix preserved", err: errors.New("custom: something failed"), want: "Reason: custom: something failed"},
			{name: "ordinary message", err: errors.New("file not found"), want: "Reason: file not found"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				out := formatIdentityError("Music Bot 1", "Unable to play track.", tc.err)
				assertValidFencedText(t, out)
				if !strings.Contains(out, "[Music Bot 1] Unable to play track.") || !strings.Contains(out, tc.want) {
					t.Fatalf("got:\n%s\nwant substring %q", out, tc.want)
				}
			})
		}
	})

	t.Run("UTF8TruncationAndExactBoundaries", func(t *testing.T) {
		// 4-byte rune "🎵" repeated; verify truncateUTF8 never splits a rune.
		music := strings.Repeat("🎵", 10) // 40 bytes
		for limit := 0; limit <= len(music)+2; limit++ {
			got := truncateUTF8(music, limit)
			if !utf8.ValidString(got) {
				t.Fatalf("truncateUTF8(..., %d) produced invalid UTF-8: %q", limit, got)
			}
			if len(got) > limit {
				t.Fatalf("truncateUTF8(..., %d) len = %d > limit", limit, len(got))
			}
		}

		maxBody := discordMessageMaxLen - len(codeFenceOpen) - len(codeFenceClose)
		for _, body := range []string{
			strings.Repeat("a", maxBody-1),
			strings.Repeat("a", maxBody),
			strings.Repeat("a", maxBody+1),
			strings.Repeat("🎵", maxBody/4) + "a",     // exceeds maxBody on a single multi-byte line
			strings.Repeat("世", (maxBody/3)+5) + "x", // 3-byte runes exceeding maxBody
		} {
			out := wrapCodeBlock(body)
			assertValidFencedText(t, out)
			if !utf8.ValidString(out) {
				t.Fatalf("wrapCodeBlock produced invalid UTF-8 for len(body)=%d", len(body))
			}
		}
	})
}

func TestHelpSyncWithCatalogAndLength(t *testing.T) {
	overview, ok := FormatHelp("")
	if !ok {
		t.Fatal("FormatHelp(\"\") returned ok=false")
	}
	assertValidFencedText(t, overview)

	for _, def := range commandCatalog {
		if !strings.Contains(overview, def.PrefixUsage) {
			t.Fatalf("overview help missing %q", def.PrefixUsage)
		}
		topicOut, ok := FormatHelp(def.Name)
		if !ok {
			t.Fatalf("FormatHelp(%q) returned ok=false", def.Name)
		}
		assertValidFencedText(t, topicOut)
	}
}

func TestAllCommandPathsFencedAndParity(t *testing.T) {
	mediaDir := t.TempDir()
	specialFile := "01_test *song* `live`.mp3"
	for _, name := range []string{specialFile, "second.mp3"} {
		if err := os.WriteFile(filepath.Join(mediaDir, name), []byte("stub"), 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error: %v", name, err)
		}
	}

	reg, _ := makeReadyRegistry(t, mediaDir, "bot1")
	defer func() { _ = reg.Shutdown(context.Background()) }()
	bot1, _ := reg.Identity("bot1")
	bot1.Client.playback.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
		return &fakePlaybackTrack{name: spec.DisplayName}, nil
	}
	bot1.Client.playback.voice = newFakeVoiceTarget()

	router := reg.router
	inVoice := true
	router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		if !inVoice {
			return disgodiscord.VoiceState{}, false
		}
		ch := snowflake.ID(101)
		return disgodiscord.VoiceState{ChannelID: &ch}, true
	}
	router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }
	router.leaveFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error { return nil }
	router.sessionStateFn = func(_ *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		return voice.StateConnected, 101, true
	}

	// Prefix/slash parity and fenced block verification across all commands.
	for _, req := range []commandRequest{
		{Command: "help", GuildID: 1, AuthorID: 10},
		{Command: "help", Arg: "bogus", GuildID: 1, AuthorID: 10},
		{Command: "version", GuildID: 1, AuthorID: 10},
		{Command: "join", GuildID: 1, AuthorID: 10},
		{Command: "play", Arg: "", GuildID: 1, AuthorID: 10, IsSlash: false},
		{Command: "play", Arg: "", GuildID: 1, AuthorID: 10, IsSlash: true},
		{Command: "play", Arg: "missing.mp3", GuildID: 1, AuthorID: 10},
		{Command: "play", Arg: specialFile, GuildID: 1, AuthorID: 10},
		{Command: "play", Arg: "second.mp3", GuildID: 1, AuthorID: 10},
		{Command: "nowplaying", GuildID: 1, AuthorID: 10},
		{Command: "queue", GuildID: 1, AuthorID: 10},
		{Command: "pause", GuildID: 1, AuthorID: 10},
		{Command: "pause", GuildID: 1, AuthorID: 10}, // already paused
		{Command: "resume", GuildID: 1, AuthorID: 10},
		{Command: "resume", GuildID: 1, AuthorID: 10}, // not paused
		{Command: "clear", GuildID: 1, AuthorID: 10},  // 1 track singular
		{Command: "clear", GuildID: 1, AuthorID: 10},  // empty
		{Command: "skip", GuildID: 1, AuthorID: 10},
		{Command: "stop", GuildID: 1, AuthorID: 10},
		{Command: "leave", GuildID: 1, AuthorID: 10},
		{Command: "unknown", GuildID: 1, AuthorID: 10},
	} {
		out := router.executeCommand(context.Background(), bot1.Client, req)
		assertValidFencedText(t, out.Message)
	}

	// Verify singular pluralization on !clear ("1 track" not "1 tracks").
	_ = router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "play", Arg: specialFile, GuildID: 2, AuthorID: 10})
	_ = router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "play", Arg: "second.mp3", GuildID: 2, AuthorID: 10})
	clearOne := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "clear", GuildID: 2, AuthorID: 10})
	if !strings.Contains(clearOne.Message, "Cleared 1 track from queue.") {
		t.Fatalf("expected singular '1 track' in:\n%s", clearOne.Message)
	}
	_ = router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "leave", GuildID: 2, AuthorID: 10})

	// Not in voice channel error path.
	inVoice = false
	noVoice := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "join", GuildID: 1, AuthorID: 10})
	assertValidFencedText(t, noVoice.Message)

	// Queue-full (ErrQueueFull) response path.
	inVoice = true
	for i := 0; i < DefaultMaxQueueLen+1; i++ {
		out := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "play", Arg: specialFile, GuildID: 3, AuthorID: 10})
		assertValidFencedText(t, out.Message)
	}
	queueFull := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "play", Arg: "second.mp3", GuildID: 3, AuthorID: 10})
	assertValidFencedText(t, queueFull.Message)
	if !queueFull.Ephemeral || queueFull.Target != bot1 ||
		!strings.Contains(queueFull.Message, fmt.Sprintf("[bot1] Playback queue is full (maximum %d tracks).", DefaultMaxQueueLen)) {
		t.Fatalf("unexpected queue-full response: %+v", queueFull)
	}

	// Leave cleanup-pending response path when playback manager is closed.
	_ = bot1.Client.playback.Shutdown(context.Background())
	cleanupPending := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "leave", GuildID: 3, AuthorID: 10})
	assertValidFencedText(t, cleanupPending.Message)
	if !cleanupPending.Ephemeral || cleanupPending.Target != bot1 ||
		!strings.Contains(cleanupPending.Message, "[bot1] Leave cleanup pending; voice identity quarantined until teardown completes.") {
		t.Fatalf("unexpected cleanup-pending response: %+v", cleanupPending)
	}
}
