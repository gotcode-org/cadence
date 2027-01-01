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
	"time"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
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
		idle := formatNowPlayingResponse("Music Bot 1", PlaybackSnapshot{State: PlaybackIdle}, PlaybackContext{})
		assertValidFencedText(t, idle)
		if !strings.Contains(idle, "[Music Bot 1] Nothing is currently playing.") {
			t.Fatalf("unexpected idle response:\n%s", idle)
		}

		active := formatNowPlayingResponse("Music Bot 1", PlaybackSnapshot{
			State: PlaybackPlaying,
			Current: &QueueTrack{
				Spec: TrackSpec{
					DisplayName: "01_my *special* `track` ```mix```.mp3",
					Metadata: audio.TrackMetadata{
						Title:    "01_my *special*\n`track` ```mix```\x00.mp3",
						Artist:   "Synth\rArtist",
						Album:    "Night Album",
						Duration: 185 * time.Second,
						Provider: "local",
					},
				},
				RequestedByName: "Alice\nAdmin",
			},
			Queue: []QueueTrack{{ID: 2}},
		}, PlaybackContext{
			GuildID:     1,
			ChannelID:   50,
			ChannelName: "#music-1",
			IdentityID:  "Music Bot 1",
		})
		assertValidFencedText(t, active)
		if !strings.Contains(active, "[Music Bot 1] — NOW PLAYING") ||
			!strings.Contains(active, "Title: 01_my *special* `track` ` ` `mix` ` `") ||
			!strings.Contains(active, "Artist: Synth Artist") ||
			!strings.Contains(active, "Album: Night Album") ||
			!strings.Contains(active, "Duration: 03:05") ||
			!strings.Contains(active, "Source: local") ||
			!strings.Contains(active, "Requested: Alice Admin") ||
			!strings.Contains(active, "Channel: #music-1") ||
			!strings.Contains(active, "Status: Playing") ||
			!strings.Contains(active, "Up next: 1 track") {
			t.Fatalf("unexpected active nowplaying response:\n%s", active)
		}

		partial := formatNowPlayingResponse("Music Bot 1", PlaybackSnapshot{
			State: PlaybackPlaying,
			Current: &QueueTrack{
				Spec: TrackSpec{
					DisplayName: "demo.wav",
					Metadata:    audio.TrackMetadata{Title: "demo.wav", Provider: "local"},
				},
			},
		}, PlaybackContext{})
		assertValidFencedText(t, partial)
		if strings.Contains(partial, "Artist:") || strings.Contains(partial, "Album:") ||
			strings.Contains(partial, "Duration:") || strings.Contains(partial, "Requested:") ||
			strings.Contains(partial, "Channel:") {
			t.Fatalf("empty optional fields rendered in partial response:\n%s", partial)
		}
	})

	t.Run("QueueEmptyPluralAndTruncation", func(t *testing.T) {
		empty := formatQueueResponse("Music Bot 1", PlaybackSnapshot{}, PlaybackContext{})
		assertValidFencedText(t, empty)
		if !strings.Contains(empty, "[Music Bot 1] Playback queue is empty.") {
			t.Fatalf("unexpected empty queue response:\n%s", empty)
		}

		longQueue := make([]QueueTrack, 25)
		for i := range longQueue {
			longQueue[i] = QueueTrack{
				ID: uint64(i + 2),
				Spec: TrackSpec{
					DisplayName: fmt.Sprintf("track_%02d_%s.flac", i+1, strings.Repeat("x", 140)),
					Metadata: audio.TrackMetadata{
						Title:    fmt.Sprintf("track_%02d_%s.flac", i+1, strings.Repeat("x", 140)),
						Duration: 90 * time.Second,
					},
				},
				RequestedByName: "Bob",
			}
		}
		truncated := formatQueueResponse("Music Bot 1", PlaybackSnapshot{
			State:   PlaybackPaused,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "current_song.mp3"}, RequestedByName: "Alice"},
			Queue:   longQueue,
		}, PlaybackContext{ChannelName: "#music-1"})
		assertValidFencedText(t, truncated)
		if !strings.Contains(truncated, "NOW PLAYING (Paused, #music-1)") ||
			!strings.Contains(truncated, "  current_song.mp3") ||
			!strings.Contains(truncated, "    req: Alice") ||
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

	t.Run("WrapTextWithIndentUnicodeAndLongTokens", func(t *testing.T) {
		lines := wrapTextWithIndent("Play a local audio file immediately or add it to the queue.", 30, "  ", "  ")
		if len(lines) < 2 {
			t.Fatalf("expected wrapped lines, got %v", lines)
		}
		for _, line := range lines {
			if !strings.HasPrefix(line, "  ") {
				t.Fatalf("line %q missing indent", line)
			}
			if utf8.RuneCountInString(line) > 30 {
				t.Fatalf("line %q exceeds maxWidth 30", line)
			}
		}

		// Multi-byte UTF-8 and unbreakable long token must stay intact and valid UTF-8.
		longToken := strings.Repeat("🎵", 20)
		tokLines := wrapTextWithIndent("prefix "+longToken+" suffix", 24, "  ", "    ")
		if len(tokLines) != 3 || tokLines[1] != "    "+longToken {
			t.Fatalf("unexpected long-token wrapping: %#v", tokLines)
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
		if def.Name == "play" && (!strings.Contains(topicOut, "8,000") || !strings.Contains(topicOut, "pending")) {
			t.Fatalf("FormatHelp(\"play\") missing 8,000 pending-track limit: %q", topicOut)
		}
		assertValidFencedText(t, topicOut)
	}

	// Verify narrow-window line widths on stacked help overview (every description line <= narrowLineWidth).
	inner := strings.TrimSuffix(strings.TrimPrefix(overview, codeFenceOpen), codeFenceClose)
	for _, line := range strings.Split(inner, "\n") {
		if strings.HasPrefix(line, "  ") && utf8.RuneCountInString(line) > narrowLineWidth {
			t.Fatalf("help description line exceeds narrowLineWidth (%d): %q", narrowLineWidth, line)
		}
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
		!strings.Contains(queueFull.Message, fmt.Sprintf("Playback queue is full (maximum %d", DefaultMaxQueueLen)) ||
		strings.Contains(queueFull.Message, "[bot1]") ||
		!strings.Contains(queueFull.Message, "tracks).") {
		t.Fatalf("unexpected queue-full response: %+v", queueFull)
	}

	// Leave cleanup-pending response path when playback manager is closed.
	_ = bot1.Client.playback.Shutdown(context.Background())
	cleanupPending := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "leave", GuildID: 3, AuthorID: 10})
	assertValidFencedText(t, cleanupPending.Message)
	if !cleanupPending.Ephemeral || cleanupPending.Target != bot1 ||
		!strings.Contains(cleanupPending.Message, "Leave cleanup pending;") ||
		strings.Contains(cleanupPending.Message, "[bot1]") ||
		!strings.Contains(cleanupPending.Message, "teardown completes.") {
		t.Fatalf("unexpected cleanup-pending response: %+v", cleanupPending)
	}
}

func TestCommandRouterMetadataPresentationAndFFprobeWiring(t *testing.T) {
	mediaDir := t.TempDir()
	trackPath := filepath.Join(mediaDir, "song.mp3")
	if err := os.WriteFile(trackPath, []byte("stub"), 0o600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	gw := newStubGateway()
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "bot1", Token: "MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.bot1", Gateway: gw},
		},
		MediaRootDir: mediaDir,
		FFmpegPath:   "/opt/bin/ffmpeg",
		FFprobePath:  "/custom/bin/ffprobe",
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("reg.Open() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()

	bot1, _ := reg.Identity("bot1")
	bot1.Client.Raw().EventManager.HandleGatewayEvent(gw, gateway.EventTypeReady, 1, gateway.EventReady{
		User: disgodiscord.OAuth2User{ID: 1000},
	})
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := reg.WaitReady(waitCtx); err != nil {
		t.Fatalf("reg.WaitReady() error: %v", err)
	}
	bot1.Client.playback.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
		return &fakePlaybackTrack{name: spec.DisplayName}, nil
	}
	bot1.Client.playback.voice = newFakeVoiceTarget()

	router := reg.router
	router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		ch := snowflake.ID(707)
		return disgodiscord.VoiceState{ChannelID: &ch}, true
	}
	router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }
	router.leaveFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error { return nil }
	router.sessionStateFn = func(_ *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		return voice.StateConnected, 707, true
	}
	router.probeMetaFn = func(_ context.Context, _ string) audio.TrackMetadata {
		return audio.TrackMetadata{
			Title:    "Harder, Better, Faster",
			Artist:   "Daft Punk",
			Album:    "Discovery",
			Duration: 224 * time.Second,
			Provider: "local",
		}
	}

	// Prefix !play and slash /play share formatted NOW PLAYING / Queued output.
	playPrefix := router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:    "play",
		Arg:        "song.mp3",
		GuildID:    10,
		AuthorID:   1,
		AuthorName: "Justin",
		IsSlash:    false,
	})
	assertValidFencedText(t, playPrefix.Message)
	for _, want := range []string{
		"Harder, Better, Faster",
		"Artist: Daft Punk",
		"Album: Discovery",
		"Duration: 03:44",
		"Source: Local Library",
		"Requested: Justin",
		"Channel: #707",
		"Now Playing",
	} {
		if !strings.Contains(playPrefix.Message, want) {
			t.Fatalf("!play output missing %q:\n%s", want, playPrefix.Message)
		}
	}

	playSlash := router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:    "play",
		Arg:        "song.mp3",
		GuildID:    10,
		AuthorID:   2,
		AuthorName: "Alex",
		IsSlash:    true,
	})
	assertValidFencedText(t, playSlash.Message)
	if !strings.Contains(playSlash.Message, "Queued #1") ||
		strings.Contains(playSlash.Message, "[bot1]") ||
		!strings.Contains(playSlash.Message, "Harder, Better, Faster") ||
		!strings.Contains(playSlash.Message, "Duration: 03:44") ||
		!strings.Contains(playSlash.Message, "Requested: Alex") {
		t.Fatalf("unexpected /play queued output:\n%s", playSlash.Message)
	}

	npPrefix := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "nowplaying", GuildID: 10, AuthorID: 1, IsSlash: false})
	npSlash := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "nowplaying", GuildID: 10, AuthorID: 1, IsSlash: true})
	if npPrefix.Message != npSlash.Message {
		t.Fatalf("prefix/slash !nowplaying mismatch:\nprefix:\n%s\nslash:\n%s", npPrefix.Message, npSlash.Message)
	}

	qOut := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "queue", GuildID: 10, AuthorID: 1})
	assertValidFencedText(t, qOut.Message)
	if !strings.Contains(qOut.Message, "Playback Queue") ||
		strings.Contains(qOut.Message, "[bot1]") ||
		!strings.Contains(qOut.Message, "Now Playing (Playing, #707)") ||
		!strings.Contains(qOut.Message, "Harder, Better, Faster") ||
		!strings.Contains(qOut.Message, "Daft Punk • 03:44 • req: Justin") ||
		!strings.Contains(qOut.Message, "1. Harder, Better, Faster") ||
		!strings.Contains(qOut.Message, "req: Alex") {
		t.Fatalf("unexpected !queue output:\n%s", qOut.Message)
	}

	skipOut := router.executeCommand(context.Background(), bot1.Client, commandRequest{Command: "skip", GuildID: 10, AuthorID: 1})
	assertValidFencedText(t, skipOut.Message)
	if !strings.Contains(skipOut.Message, "Skipped Track") ||
		strings.Contains(skipOut.Message, "[bot1]") ||
		!strings.Contains(skipOut.Message, "Skipped: Harder, Better, Faster") ||
		!strings.Contains(skipOut.Message, "Now playing: Harder, Better, Faster") ||
		!strings.Contains(skipOut.Message, "req: Alex") {
		t.Fatalf("unexpected !skip output:\n%s", skipOut.Message)
	}
}
