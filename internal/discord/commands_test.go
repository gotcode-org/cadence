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
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type stubPCMFrameSource struct {
	closeCount atomic.Int32
}

func (s *stubPCMFrameSource) NextPCMFrame(ctx context.Context) ([]byte, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, io.EOF
}

func (s *stubPCMFrameSource) Close() error {
	s.closeCount.Add(1)
	return nil
}

func newTestMessageEvent(guildID, channelID, userID snowflake.ID, botUser, sysUser bool, content string) *events.GuildMessageCreate {
	return &events.GuildMessageCreate{
		GenericGuildMessage: &events.GenericGuildMessage{
			GuildID:   guildID,
			ChannelID: channelID,
			Message: disgodiscord.Message{
				Author: disgodiscord.User{
					ID:     userID,
					Bot:    botUser,
					System: sysUser,
				},
				Content: content,
			},
		},
	}
}

func TestParsePlaybackCommand(t *testing.T) {
	cases := []struct {
		in      string
		wantCmd string
		wantArg string
		wantOK  bool
	}{
		{"!join", "join", "", true},
		{"  !leave  ", "leave", "", true},
		{"!play song.mp3", "play", "song.mp3", true},
		{"  !play   sub/track 1.flac  ", "play", "sub/track 1.flac", true},
		{"!play", "play", "", true},
		{"!stop", "stop", "", true},
		{"  !stop  ", "stop", "", true},
		{"!joinme", "", "", false},
		{"!player foo", "", "", false},
		{"!stopnow", "", "", false},
		{"hello", "", "", false},
	}
	for _, tc := range cases {
		cmd, arg, ok := parsePlaybackCommand(tc.in)
		if cmd != tc.wantCmd || arg != tc.wantArg || ok != tc.wantOK {
			t.Fatalf("parsePlaybackCommand(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.in, cmd, arg, ok, tc.wantCmd, tc.wantArg, tc.wantOK)
		}
	}
}

func TestPlaybackCommandsFilteringAndValidation(t *testing.T) {
	root := t.TempDir()
	trackPath := filepath.Join(root, "track.wav")
	if err := os.WriteFile(trackPath, []byte("stub"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	c, err := NewClient(ClientOptions{
		Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:      newStubGateway(),
		MediaRootDir: root,
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	// Simulate authenticated bot user ID.
	c.mu.Lock()
	c.readyUserID = 999
	c.mu.Unlock()

	var repliesMu sync.Mutex
	var replies []string
	doneCh := make(chan string, 8)
	c.commands.replyFn = func(_ context.Context, _ snowflake.ID, content string) {
		repliesMu.Lock()
		replies = append(replies, content)
		repliesMu.Unlock()
		doneCh <- content
	}

	var pcmCalls atomic.Int32
	c.commands.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		pcmCalls.Add(1)
		return &stubPCMFrameSource{}, nil
	}

	// Bot, system, self, and non-guild messages must be ignored before any command runs.
	c.commands.handleGuildMessageCreate(newTestMessageEvent(0, 10, 1, false, false, "!play track.wav"))
	c.commands.handleGuildMessageCreate(newTestMessageEvent(1, 10, 2, true, false, "!play track.wav"))
	c.commands.handleGuildMessageCreate(newTestMessageEvent(1, 10, 3, false, true, "!play track.wav"))
	c.commands.handleGuildMessageCreate(newTestMessageEvent(1, 10, 999, false, false, "!play track.wav"))

	// Missing voice state must reply and not invoke decoder or Join.
	c.commands.voiceStateFn = func(_, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{}, false
	}
	c.commands.handleGuildMessageCreate(newTestMessageEvent(1, 10, 42, false, false, "!play track.wav"))
	msg := <-doneCh
	if !strings.Contains(msg, "Join a voice channel") {
		t.Fatalf("missing voice state reply = %q", msg)
	}

	// Path traversal must be rejected before decoder or Join.
	chID := snowflake.ID(55)
	c.commands.voiceStateFn = func(_, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{ChannelID: &chID}, true
	}
	c.commands.handleGuildMessageCreate(newTestMessageEvent(1, 10, 42, false, false, "!play ../secret.wav"))
	msg = <-doneCh
	if !strings.Contains(msg, "Invalid media file") {
		t.Fatalf("path traversal reply = %q", msg)
	}
	if pcmCalls.Load() != 0 {
		t.Fatalf("decoder was called %d times on rejected commands", pcmCalls.Load())
	}
}

func TestPlaybackCommandsLifecycleCleanupConcurrencyAndShutdown(t *testing.T) {
	root := t.TempDir()
	track1 := filepath.Join(root, "one.wav")
	track2 := filepath.Join(root, "two.wav")
	for _, p := range []string{track1, track2} {
		if err := os.WriteFile(p, []byte("stub"), 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", p, err)
		}
	}

	c, err := NewClient(ClientOptions{
		Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:      newStubGateway(),
		MediaRootDir: root,
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	replyCh := make(chan string, 16)
	c.commands.replyFn = func(_ context.Context, _ snowflake.ID, content string) {
		replyCh <- content
	}

	ch1 := snowflake.ID(100)
	c.commands.voiceStateFn = func(_, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{ChannelID: &ch1}, true
	}

	// Failed Join must close the untransferred PCM source.
	var created []*stubPCMFrameSource
	c.commands.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		s := &stubPCMFrameSource{}
		created = append(created, s)
		return s, nil
	}
	c.commands.joinFn = func(context.Context, snowflake.ID, snowflake.ID) error {
		return errors.New("join boom")
	}

	c.commands.handleGuildMessageCreate(newTestMessageEvent(7, 10, 42, false, false, "!play one.wav"))
	if msg := <-replyCh; !strings.Contains(msg, "Unable to connect to voice channel.") {
		t.Fatalf("join failure reply = %q", msg)
	}
	if len(created) != 1 || created[0].closeCount.Load() != 1 {
		t.Fatalf("failed Join did not close untransferred source (closeCount=%d)", created[0].closeCount.Load())
	}

	// Failed Move (when already connected to a different channel) must also close the untransferred source.
	c.commands.sessionFn = func(snowflake.ID) (*voice.GuildSession, bool) {
		return nil, false
	}
	c.commands.joinFn = func(context.Context, snowflake.ID, snowflake.ID) error {
		return voice.ErrAlreadyConnected
	}
	c.commands.moveFn = func(context.Context, snowflake.ID, snowflake.ID) error {
		return errors.New("move boom")
	}
	c.commands.handleGuildMessageCreate(newTestMessageEvent(7, 10, 42, false, false, "!play one.wav"))
	if msg := <-replyCh; !strings.Contains(msg, "Unable to connect to voice channel.") {
		t.Fatalf("move failure reply = %q", msg)
	}
	if len(created) != 2 || created[1].closeCount.Load() != 1 {
		t.Fatalf("failed Move did not close untransferred source (closeCount=%d)", created[1].closeCount.Load())
	}

	// Ownership transfer, replacement, !stop, and concurrent commands within one guild.
	var activeSrc audio.TrackSource
	var joinCalls, moveCalls atomic.Int32
	var seqMu sync.Mutex
	var maxConcurrent atomic.Int32
	var curConcurrent atomic.Int32

	c.commands.joinFn = func(_ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		joinCalls.Add(1)
		return nil
	}
	c.commands.moveFn = func(_ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		moveCalls.Add(1)
		return nil
	}
	c.commands.setSourceFn = func(_ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		cur := curConcurrent.Add(1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		seqMu.Lock()
		if activeSrc != nil {
			_ = activeSrc.Close()
		}
		activeSrc = src
		seqMu.Unlock()
		curConcurrent.Add(-1)
		return nil
	}
	c.commands.clearSrcFn = func(_ context.Context, _ snowflake.ID) error {
		seqMu.Lock()
		defer seqMu.Unlock()
		if activeSrc == nil {
			return voice.ErrSessionNotFound
		}
		err := activeSrc.Close()
		activeSrc = nil
		return err
	}

	c.commands.handleGuildMessageCreate(newTestMessageEvent(7, 10, 42, false, false, "!play one.wav"))
	c.commands.handleGuildMessageCreate(newTestMessageEvent(7, 10, 42, false, false, "!play two.wav"))

	r1 := <-replyCh
	r2 := <-replyCh
	if !strings.Contains(r1, "Playback queued:") || !strings.Contains(r2, "Playback queued:") {
		t.Fatalf("unexpected concurrent play replies: %q, %q", r1, r2)
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("concurrent commands in same guild were not serialized (max=%d)", maxConcurrent.Load())
	}
	if created[2].closeCount.Load() != 1 {
		t.Fatalf("replaced source was not closed (closeCount=%d)", created[2].closeCount.Load())
	}

	c.commands.handleGuildMessageCreate(newTestMessageEvent(7, 10, 42, false, false, "!stop"))
	if msg := <-replyCh; msg != wrapCodeBlock("Playback stopped.") {
		t.Fatalf("stop reply = %q, want fenced Playback stopped.", msg)
	}
	if created[3].closeCount.Load() != 1 {
		t.Fatalf("!stop did not close active source (closeCount=%d)", created[3].closeCount.Load())
	}

	// Shutdown must cancel and drain an in-flight command goroutine.
	inJoin := make(chan struct{})
	joinExited := make(chan struct{})
	c.commands.joinFn = func(ctx context.Context, _ snowflake.ID, _ snowflake.ID) error {
		close(inJoin)
		<-ctx.Done()
		close(joinExited)
		return ctx.Err()
	}
	c.commands.handleGuildMessageCreate(newTestMessageEvent(8, 10, 42, false, false, "!play one.wav"))
	<-inJoin

	shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	select {
	case <-joinExited:
	default:
		t.Fatal("Shutdown returned before draining active command goroutine")
	}
}

func TestHelpCatalogAndPrefixCommandParsing(t *testing.T) {
	cmds := BuildSlashCommands()
	if len(cmds) != 12 {
		t.Fatalf("BuildSlashCommands() len = %d, want 12", len(cmds))
	}
	gotNames := make(map[string]bool, len(cmds))
	for _, cmd := range cmds {
		gotNames[cmd.CommandName()] = true
	}
	for _, want := range []string{"play", "search", "nowplaying", "queue", "skip", "pause", "resume", "clear", "stop", "leave", "help", "settings"} {
		if !gotNames[want] {
			t.Fatalf("BuildSlashCommands() missing /%s", want)
		}
	}

	overview, ok := FormatHelp("")
	if !ok {
		t.Fatal("FormatHelp(\"\") returned ok=false")
	}
	if !strings.HasPrefix(overview, "```text\n") || !strings.HasSuffix(overview, "\n```") {
		t.Fatalf("overview help missing fenced text block:\n%s", overview)
	}
	for _, section := range []string{"PLAYBACK", "VOICE", "GENERAL", "!play", "/play", "!np", "/nowplaying"} {
		if !strings.Contains(overview, section) {
			t.Fatalf("overview help missing %q", section)
		}
	}

	playHelp, ok := FormatHelp("PLAY")
	if !ok || !strings.HasPrefix(playHelp, "```text\n") || !strings.HasSuffix(playHelp, "\n```") ||
		!strings.Contains(playHelp, "!play [--track|-t | --album|-a | --artist|-r] <query|local-file|youtube-url>") ||
		!strings.Contains(playHelp, "/play query:<name, local-file, or youtube-url> [mode:auto|track|album|artist]") {
		t.Fatalf("FormatHelp(\"PLAY\") = (%q, %v)", playHelp, ok)
	}
	npHelp, ok := FormatHelp("np")
	if !ok || !strings.Contains(npHelp, "NOWPLAYING") {
		t.Fatalf("FormatHelp(\"np\") = (%q, %v)", npHelp, ok)
	}
	unknownHelp, ok := FormatHelp("nonexistent")
	if ok || !strings.HasPrefix(unknownHelp, "```text\n") || !strings.HasSuffix(unknownHelp, "\n```") ||
		!strings.Contains(unknownHelp, "Unknown help topic") || !strings.Contains(unknownHelp, "play") {
		t.Fatalf("FormatHelp(\"nonexistent\") = (%q, %v)", unknownHelp, ok)
	}

	for _, tc := range []struct {
		in      string
		wantCmd string
		wantArg string
		wantOK  bool
	}{
		{"!play song.mp3", "play", "song.mp3", true},
		{"!play", "play", "", true},
		{"!player", "", "", false},
		{"!np", "nowplaying", "", true},
		{"!nowplaying", "nowplaying", "", true},
		{"!queue", "queue", "", true},
		{"!skip", "skip", "", true},
		{"!pause", "pause", "", true},
		{"!resume", "resume", "", true},
		{"!clear", "clear", "", true},
		{"!stop", "stop", "", true},
		{"!leave", "leave", "", true},
		{"!join", "join", "", true},
		{"!help", "help", "", true},
		{"!help skip", "help", "skip", true},
		{"!helpful", "", "", false},
		{"!version", "version", "", true},
		{"!version extra", "", "", false},
	} {
		cmd, arg, ok := parsePlaybackCommand(tc.in)
		if cmd != tc.wantCmd || arg != tc.wantArg || ok != tc.wantOK {
			t.Fatalf("parsePlaybackCommand(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.in, cmd, arg, ok, tc.wantCmd, tc.wantArg, tc.wantOK)
		}
	}

	verHelp, ok := FormatHelp("version")
	if !ok || !strings.Contains(verHelp, "!version") {
		t.Fatalf("FormatHelp(\"version\") = (%q, %v)", verHelp, ok)
	}
}
