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
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/rest"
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

func TestCommandRouterSessionThreadsIntegration(t *testing.T) {
	setupRouter := func(t *testing.T, r *fakeSessionThreadREST, root string, mediaIdx *audio.MediaIndex) (*CommandRouter, *Client, *BotIdentity) {
		t.Helper()
		c, err := NewClient(ClientOptions{
			IdentityID:        "primary",
			Token:             config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:           newStubGateway(),
			SessionThreadREST: r,
			MediaRootDir:      root,
			VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
				return &integrationVoiceConn{tr: integrationTransport{}}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		c.playback.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		}
		if err := c.Open(context.Background()); err != nil {
			t.Fatalf("Open() error: %v", err)
		}
		c.onReady(&events.Ready{
			User: disgodiscord.OAuth2User{ID: 999, Username: "cadence"},
		})
		t.Cleanup(func() { _ = c.Shutdown(context.Background()) })

		bi := &BotIdentity{ID: "primary", Client: c}
		reg := &BotRegistry{
			identities: []*BotIdentity{bi},
			byID:       map[string]*BotIdentity{"primary": bi},
			allocator:  NewIdentityAllocator(),
		}
		router := newCommandRouter(reg, root, "", "", "test")
		router.mediaIndex = mediaIdx
		router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
			vc := snowflake.ID(200)
			return disgodiscord.VoiceState{ChannelID: &vc}, true
		}
		router.joinFn = func(id *BotIdentity, ctx context.Context, guildID, channelID snowflake.ID) error {
			return id.Client.Join(ctx, guildID, channelID)
		}
		router.leaveFn = func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error {
			return id.Client.Leave(ctx, guildID)
		}
		router.sessionStateFn = func(id *BotIdentity, guildID snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
			sess, ok := id.Client.sessions.Get(guildID)
			if !ok {
				return voice.StateIdle, 0, false
			}
			snap := sess.Snapshot()
			return snap.State, snap.ChannelID, true
		}
		router.playbackFn = func(id *BotIdentity) *PlaybackManager {
			return id.Client.playback
		}
		return router, c, bi
	}

	t.Run("first_play_creates_reuses_stop_keeps_open_and_thread_origin_resolves_parent", func(t *testing.T) {
		root := t.TempDir()
		trackPath := filepath.Join(root, "song1.mp3")
		if err := os.WriteFile(trackPath, []byte("mp3"), 0o644); err != nil {
			t.Fatalf("write track: %v", err)
		}

		r := newFakeSessionThreadREST()
		const (
			guildID   = snowflake.ID(1001)
			parentCh  = snowflake.ID(3001)
			otherThCh = snowflake.ID(3002)
		)
		r.channels[parentCh] = mustTextChannel(t, parentCh)
		r.channels[otherThCh] = mustGuildThread(t, otherThCh, parentCh)

		router, c, _ := setupRouter(t, r, root, nil)
		ctx := context.Background()

		// 1. First playback via prefix !play creates 1 session thread in parentCh.
		var (
			replyMu       sync.Mutex
			prefixReplies []snowflake.ID
		)
		router.replyPresFn = func(_ *Client, _ context.Context, chID snowflake.ID, _ ResponsePresentation) {
			replyMu.Lock()
			prefixReplies = append(prefixReplies, chID)
			replyMu.Unlock()
		}
		router.HandleMessage(c, &events.GuildMessageCreate{
			GenericGuildMessage: &events.GenericGuildMessage{
				MessageID: 1,
				GuildID:   guildID,
				ChannelID: parentCh,
				Message: disgodiscord.Message{
					Author:  disgodiscord.User{ID: 42, Username: "alice"},
					Content: "!play song1.mp3",
				},
			},
		})
		waitThreadUntil(t, 2*time.Second, func() bool {
			replyMu.Lock()
			n := len(prefixReplies)
			replyMu.Unlock()
			return c.sessionThreads.ThreadID(guildID) != 0 && n == 1
		}, "expected first !play to create session thread and send prefix reply")

		thID := c.sessionThreads.ThreadID(guildID)
		replyMu.Lock()
		firstReply := prefixReplies[0]
		replyMu.Unlock()
		if firstReply != parentCh {
			t.Fatalf("prefix reply went to %d, want parentCh %d", firstReply, parentCh)
		}

		// 2. Subsequent !play from inside an existing thread resolves to parentCh (reuses thID),
		//    while the prefix reply stays in otherThCh!
		out2 := router.executeCommand(ctx, c, commandRequest{
			Command: "play", Arg: "song1.mp3", GuildID: guildID, TextChannelID: otherThCh, AuthorID: 42, AuthorName: "alice",
		})
		if out2.Presentation == nil || out2.Presentation.Tone != ToneSuccess {
			t.Fatalf("second play failed: %+v", out2.Presentation)
		}
		r.mu.Lock()
		if len(r.threadCreates) != 1 {
			t.Fatalf("expected thread reuse (1 CreateThread), got %d", len(r.threadCreates))
		}
		r.mu.Unlock()

		// 3. !stop updates presentation but does NOT archive the thread.
		stopOut := router.executeCommand(ctx, c, commandRequest{
			Command: "stop", GuildID: guildID, TextChannelID: parentCh, AuthorID: 42,
		})
		if stopOut.Presentation == nil || stopOut.Presentation.Tone != ToneSuccess {
			t.Fatalf("stop failed: %+v", stopOut.Presentation)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgUpdates) >= 1
		}, "expected NP message updated on !stop")
		r.mu.Lock()
		if len(r.archivedThreads) != 0 {
			t.Fatalf("!stop must not archive thread, got %+v", r.archivedThreads)
		}
		r.mu.Unlock()

		// 4. Slash /play from inside otherThCh keeps response in slash deferred interaction, not thread.
		var slashResponses int
		router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error { return nil }
		router.updatePresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
			slashResponses++
			return nil
		}
		slashOut := router.executeCommand(ctx, c, commandRequest{
			Command: "play", Arg: "song1.mp3", GuildID: guildID, TextChannelID: otherThCh, AuthorID: 42, IsSlash: true,
		})
		if slashOut.Presentation == nil || slashOut.Presentation.Tone != ToneSuccess {
			t.Fatalf("slash play failed: %+v", slashOut.Presentation)
		}
		if c.sessionThreads.ThreadID(guildID) != thID {
			t.Fatalf("expected thread %d reused, got %d", thID, c.sessionThreads.ThreadID(guildID))
		}
		// Ensure slash response was not posted as a thread message and no parent announcement was sent.
		r.mu.Lock()
		msgCreatesCount := len(r.msgCreates)
		var firstTarget snowflake.ID
		if msgCreatesCount > 0 {
			firstTarget = r.msgCreates[0].channelID
		}
		r.mu.Unlock()
		if msgCreatesCount != 1 || firstTarget != thID {
			t.Fatalf("expected only 1 NP message in thread %d (no parent notice or slash redirect), got count=%d target=%d", thID, msgCreatesCount, firstTarget)
		}
	})

	t.Run("all_four_enqueue_paths_and_thread_creation_failure_fallback", func(t *testing.T) {
		root := t.TempDir()
		albDir := filepath.Join(root, "ArtistA", "AlbumA")
		if err := os.MkdirAll(albDir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		relPath := filepath.Join("ArtistA", "AlbumA", "01.mp3")
		trackFile := filepath.Join(albDir, "01.mp3")
		if err := os.WriteFile(trackFile, []byte("mp3"), 0o644); err != nil {
			t.Fatalf("write 01.mp3: %v", err)
		}
		st, err := os.Stat(trackFile)
		if err != nil {
			t.Fatalf("stat 01.mp3: %v", err)
		}
		cat := &testMediaCatalogue{
			entries: []audio.MediaCatalogueEntry{
				{
					RelPath:   filepath.ToSlash(relPath),
					Filename:  "01",
					Size:      st.Size(),
					ModTimeNs: st.ModTime().UTC().UnixNano(),
					Metadata: audio.TrackMetadata{
						Title:       "01",
						Artist:      "ArtistA",
						AlbumArtist: "ArtistA",
						Album:       "AlbumA",
						TrackNumber: 1,
						Duration:    120 * time.Second,
						Provider:    "local",
					},
				},
			},
		}
		idx := audio.NewMediaIndex(audio.MediaIndexOptions{
			RootDir:      root,
			Catalogue:    cat,
			DisableProbe: true,
			RefreshTTL:   time.Hour,
		})
		t.Cleanup(func() { _ = idx.Close(context.Background()) })
		if err := idx.Refresh(context.Background()); err != nil {
			t.Fatalf("Refresh error: %v", err)
		}

		// Sub-check A: YouTube playlist, album, and artist enqueue paths all establish session thread.
		for _, tc := range []struct {
			name string
			req  commandRequest
		}{
			{
				name: "youtube_playlist",
				req:  commandRequest{Command: "play", Arg: "https://www.youtube.com/playlist?list=PL999", GuildID: 1002, TextChannelID: 3010, AuthorID: 42},
			},
			{
				name: "album",
				req:  commandRequest{Command: "play", Arg: "--album AlbumA", GuildID: 1003, TextChannelID: 3011, AuthorID: 42},
			},
			{
				name: "artist",
				req:  commandRequest{Command: "play", Arg: "--artist ArtistA", GuildID: 1004, TextChannelID: 3012, AuthorID: 42},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newFakeSessionThreadREST()
				r.channels[tc.req.TextChannelID] = mustTextChannel(t, tc.req.TextChannelID)
				router, c, _ := setupRouter(t, r, root, idx)
				router.youtubeResolvePlaylistFn = func(_ context.Context, rawURL string) (audio.YouTubePlaylist, error) {
					return audio.YouTubePlaylist{
						ID:        "PL999",
						Title:     "Test PL",
						SourceURL: rawURL,
						Entries: []audio.YouTubePlaylistEntry{
							{ID: "vid12345678", Metadata: audio.TrackMetadata{Title: "V1", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid12345678"}},
						},
					}, nil
				}
				out := router.executeCommand(context.Background(), c, tc.req)
				if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
					t.Fatalf("%s play failed: %+v", tc.name, out.Presentation)
				}
				waitThreadUntil(t, 2*time.Second, func() bool {
					return c.sessionThreads.ThreadID(tc.req.GuildID) != 0
				}, "expected session thread created for "+tc.name)
			})
		}

		// Sub-check B: CreateThread 403 Forbidden does not break playback and falls back to parent channel.
		rFail := newFakeSessionThreadREST()
		const parentCh = snowflake.ID(3020)
		rFail.channels[parentCh] = mustTextChannel(t, parentCh)
		rFail.createThreadErr = &rest.Error{
			Response: &http.Response{StatusCode: http.StatusForbidden},
			Code:     rest.JSONErrorCodeLackPermissionsToPerformAction,
			Message:  "Missing Permissions",
		}
		routerFail, cFail, _ := setupRouter(t, rFail, root, idx)
		out := routerFail.executeCommand(context.Background(), cFail, commandRequest{
			Command: "play", Arg: filepath.Join("ArtistA", "AlbumA", "01.mp3"), GuildID: 1005, TextChannelID: parentCh, AuthorID: 42,
		})
		if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
			t.Fatalf("expected playback to succeed despite CreateThread 403, got %+v", out.Presentation)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			rFail.mu.Lock()
			defer rFail.mu.Unlock()
			return len(rFail.msgCreates) == 1 && rFail.msgCreates[0].channelID == parentCh
		}, "expected fallback NP message in parentCh after CreateThread 403")
	})
}
