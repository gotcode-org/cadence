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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
)

type trackingStreamSource struct {
	frames     int
	idx        int
	closed     atomic.Bool
	closeCount atomic.Int32
}

func (s *trackingStreamSource) NextFrame(_ context.Context) ([]byte, error) {
	if s.closed.Load() {
		return nil, audio.ErrSourceClosed
	}
	if s.idx >= s.frames {
		return nil, errors.New("eof")
	}
	s.idx++
	return []byte{0xF8, 0xFF, 0xFE}, nil
}

func (s *trackingStreamSource) Close() error {
	s.closed.Store(true)
	s.closeCount.Add(1)
	return nil
}

func TestYouTubeOnlyModeAndLocalPlaybackCoexistence(t *testing.T) {
	// 1. YouTube-only registry with MediaRootDir == "" initializes CommandRouter and PlaybackManager.
	regNoMedia, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version: "v0.1.0",
	})
	if err != nil {
		t.Fatalf("NewBotRegistry(no media) error: %v", err)
	}
	defer func() { _ = regNoMedia.Shutdown(context.Background()) }()
	if err := regNoMedia.Open(context.Background()); err != nil {
		t.Fatalf("Open(no media) error: %v", err)
	}
	if regNoMedia.router == nil {
		t.Fatal("expected CommandRouter initialized when MediaRootDir is empty")
	}
	if regNoMedia.router.mediaIndex != nil {
		t.Fatal("expected mediaIndex == nil when MediaRootDir is empty")
	}
	bot1, _ := regNoMedia.Identity("primary")
	if bot1.Client.playback == nil {
		t.Fatal("expected PlaybackManager initialized when MediaRootDir is empty")
	}
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	chID := snowflake.ID(500)
	regNoMedia.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}
	regNoMedia.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }

	var openedSpecs []TrackSpec
	var openMu sync.Mutex
	var activeSources []*trackingStreamSource
	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: newFakeVoiceTarget(),
		OpenTrack: func(openCtx context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if openCtx == nil || openCtx.Err() != nil {
				return nil, context.Canceled
			}
			openMu.Lock()
			openedSpecs = append(openedSpecs, spec)
			src := &trackingStreamSource{frames: 100}
			activeSources = append(activeSources, src)
			openMu.Unlock()
			return src, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	regNoMedia.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }

	regNoMedia.router.youtubeResolveFn = func(_ context.Context, rawURL string) (audio.TrackMetadata, error) {
		return audio.TrackMetadata{
			Title:      "Test YouTube Song",
			Artist:     "YT Channel",
			Duration:   180 * time.Second,
			Provider:   "youtube",
			SourceURL:  rawURL,
			ArtworkURL: "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg",
		}, nil
	}

	ctx := context.Background()
	const guildID = snowflake.ID(10)

	// Local search/file clearly unavailable without MediaRootDir.
	localOut := regNoMedia.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "some local song", GuildID: guildID, AuthorID: 99,
	})
	if localOut.Presentation == nil || localOut.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*localOut.Presentation), "Local media library is not configured") {
		t.Fatalf("expected clear local-unavailable error, got %+v", localOut.Presentation)
	}

	// Radio/mix YouTube playlist URL rejected cleanly.
	plOut := regNoMedia.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=RD123456", GuildID: guildID, AuthorID: 99,
	})
	if plOut.Presentation == nil || plOut.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*plOut.Presentation), "RD...") {
		t.Fatalf("expected radio/mix-unsupported error, got %+v", plOut.Presentation)
	}

	// Video URL with v= and list= plays only the individual video.
	ytOut := regNoMedia.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL123456", GuildID: guildID, AuthorID: 99, AuthorName: "Tester", IsSlash: true,
	})
	if ytOut.Presentation == nil || ytOut.Presentation.Tone != ToneSuccess || ytOut.Presentation.Title != "Test YouTube Song" {
		t.Fatalf("YouTube play outcome = %+v", ytOut.Presentation)
	}
	openMu.Lock()
	if len(openedSpecs) != 1 || openedSpecs[0].Metadata.Provider != "youtube" ||
		openedSpecs[0].Source != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" {
		openMu.Unlock()
		t.Fatalf("unexpected openedSpecs: %+v", openedSpecs)
	}
	openMu.Unlock()

	// Skip, Stop, Leave, Shutdown cleanup closes TrackSource.
	if err := pb.Stop(ctx, guildID); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
	if err := pb.HandleLeave(ctx, guildID); err != nil {
		t.Fatalf("HandleLeave() error: %v", err)
	}

	// 2. Local-file playback regression with MediaRootDir configured + MediaTrackOpener error paths.
	mediaRoot := t.TempDir()
	localFile := filepath.Join(mediaRoot, "test.mp3")
	if err := os.WriteFile(localFile, []byte("not-real-mp3"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	opener := MediaTrackOpener("/nonexistent/ffmpeg", audio.YouTubeOptions{YTDLPPath: "/nonexistent/yt-dlp"})
	if _, err := opener(ctx, TrackSpec{Source: localFile, Metadata: audio.TrackMetadata{Provider: "local"}}); err == nil {
		t.Fatal("expected error for missing ffmpeg binary on local track")
	}
	if _, err := opener(ctx, TrackSpec{Source: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", Metadata: audio.TrackMetadata{Provider: "youtube"}}); !errors.Is(err, audio.ErrYouTubeExtractorUnavailable) {
		t.Fatalf("expected ErrYouTubeExtractorUnavailable for missing yt-dlp, got %v", err)
	}
}

type discordStartupCapture struct {
	mu     sync.Mutex
	events []map[string]any
}

func (h *discordStartupCapture) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *discordStartupCapture) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "youtube startup stage" {
		return nil
	}
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.events = append(h.events, attrs)
	h.mu.Unlock()
	return nil
}

func (h *discordStartupCapture) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *discordStartupCapture) WithGroup(_ string) slog.Handler      { return h }

func (h *discordStartupCapture) Events() []map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]map[string]any, len(h.events))
	copy(out, h.events)
	return out
}

func TestYouTubeStartupTimingInstrumentation(t *testing.T) {
	capture := &discordStartupCapture{}
	logger := slog.New(capture)

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version: "v0.1.0",
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	chID := snowflake.ID(500)
	reg.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }

	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: newFakeVoiceTarget(),
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if spec.Startup == nil {
				t.Fatal("expected Startup trace propagated to TrackSpec")
			}
			spec.Startup.LogStage(nil, "ytdlp_stream_open", "ok", 0, nil)
			spec.Startup.LogStage(nil, "ffmpeg_start", "ok", 0, nil)
			spec.Startup.MarkDecodeStart()
			return audio.NewStartupTrackSource(&trackingStreamSource{frames: 5}, spec.Startup), nil
		},
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }

	const secretQuery = "https://www.youtube.com/watch?v=dQw4w9WgXcQ&si=sensitiveToken123"
	reg.router.youtubeResolveFn = func(_ context.Context, rawURL string) (audio.TrackMetadata, error) {
		return audio.TrackMetadata{
			Title:     "Timed Track",
			Provider:  "youtube",
			SourceURL: rawURL,
		}, nil
	}

	out := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command: "play", Arg: secretQuery, GuildID: 77, AuthorID: 99, AuthorName: "Tester",
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("expected play success, got %+v", out.Presentation)
	}

	events := capture.Events()
	wantStages := []string{"youtube_resolve", "voice_connect", "ytdlp_stream_open", "ffmpeg_start"}
	if len(events) != len(wantStages) {
		t.Fatalf("got %d startup events, want %d: %+v", len(events), len(wantStages), events)
	}
	pbID := events[0]["playback_id"]
	for i, want := range wantStages {
		if events[i]["stage"] != want {
			t.Fatalf("event[%d] stage = %v, want %s", i, events[i]["stage"], want)
		}
		if events[i]["playback_id"] != pbID || pbID == "" {
			t.Fatalf("event[%d] playback_id = %v, want %v", i, events[i]["playback_id"], pbID)
		}
		for k, v := range events[i] {
			if s, ok := v.(string); ok && (strings.Contains(s, "youtube.com") || strings.Contains(s, "sensitiveToken123")) {
				t.Fatalf("event[%d] attr %s leaked URL/query: %q", i, k, s)
			}
		}
	}

	// Verify failure stage logging on resolve error and MediaTrackOpener failure.
	reg.router.youtubeResolveFn = func(_ context.Context, _ string) (audio.TrackMetadata, error) {
		return audio.TrackMetadata{}, audio.ErrYouTubeUnavailable
	}
	errOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command: "play", Arg: secretQuery, GuildID: 77, AuthorID: 99,
	})
	if errOut.Presentation == nil || errOut.Presentation.Tone != ToneError {
		t.Fatalf("expected error presentation, got %+v", errOut.Presentation)
	}
	events = capture.Events()
	last := events[len(events)-1]
	if last["stage"] != "youtube_resolve" || last["status"] != "error" {
		t.Fatalf("expected failed youtube_resolve event, got %+v", last)
	}

	opener := MediaTrackOpener("/nonexistent/ffmpeg", audio.YouTubeOptions{YTDLPPath: "/nonexistent/yt-dlp"})
	failTrace := audio.NewStartupTrace("youtube", 77, logger)
	_, err = opener(context.Background(), TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Startup:  failTrace,
	})
	if !errors.Is(err, audio.ErrYouTubeExtractorUnavailable) {
		t.Fatalf("expected ErrYouTubeExtractorUnavailable, got %v", err)
	}
	events = capture.Events()
	last = events[len(events)-1]
	if last["stage"] != "ytdlp_stream_open" || last["status"] != "error" || last["playback_id"] != failTrace.PlaybackID() {
		t.Fatalf("expected failed ytdlp_stream_open event, got %+v", last)
	}
}

type fakePCMFrameSource struct {
	frames int
	idx    int
	closed atomic.Bool
}

func (f *fakePCMFrameSource) NextPCMFrame(_ context.Context) ([]byte, error) {
	if f.idx >= f.frames {
		return nil, io.EOF
	}
	f.idx++
	return make([]byte, audio.PCMFrameBytes), nil
}

func (f *fakePCMFrameSource) Close() error {
	f.closed.Store(true)
	return nil
}

func TestDirectYouTubeStreamingAndFallback(t *testing.T) {
	freshStream := func(age time.Duration) *audio.YouTubeStreamInfo {
		return &audio.YouTubeStreamInfo{
			URL:        "https://cdn.example.invalid/audio.webm?sig=synthetic-secret",
			Protocol:   "https",
			Ext:        "webm",
			ResolvedAt: time.Now().Add(-age),
		}
	}

	// 1. Fresh eligible stream uses direct FFmpeg path without invoking yt-dlp fallback.
	var directCalls, ytdlpCalls, pipeCalls atomic.Int32
	var seenBudget time.Duration
	opener := mediaTrackOpenerWithHooks(
		"ffmpeg",
		audio.YouTubeOptions{DirectOpenTimeout: 1500 * time.Millisecond, StreamMaxAge: 5 * time.Minute},
		func(directCtx context.Context, _ *audio.YouTubeStreamInfo, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			directCalls.Add(1)
			if dl, ok := directCtx.Deadline(); ok {
				seenBudget = time.Until(dl)
			}
			return &fakePCMFrameSource{frames: 2}, nil
		},
		func(_ context.Context, _ string, _ audio.YouTubeOptions) (io.ReadCloser, error) {
			ytdlpCalls.Add(1)
			return io.NopCloser(strings.NewReader("fallback")), nil
		},
		func(_ context.Context, _ io.ReadCloser, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			pipeCalls.Add(1)
			return &fakePCMFrameSource{frames: 2}, nil
		},
		time.Now,
	)

	openCtx, openCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer openCancel()
	src, err := opener(openCtx, TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream:   freshStream(10 * time.Second),
	})
	if err != nil {
		t.Fatalf("opener(direct ok) error: %v", err)
	}
	_ = src.Close()
	if directCalls.Load() != 1 || ytdlpCalls.Load() != 0 || pipeCalls.Load() != 0 {
		t.Fatalf("unexpected calls on direct success: direct=%d ytdlp=%d pipe=%d", directCalls.Load(), ytdlpCalls.Load(), pipeCalls.Load())
	}
	if seenBudget <= 0 || seenBudget > 1600*time.Millisecond {
		t.Fatalf("expected direct budget ~1.5s (less than 10s openCtx), got %s", seenBudget)
	}

	// 2. Stale (>5m) or nil Stream skips direct attempt and uses yt-dlp fallback once.
	directCalls.Store(0)
	ytdlpCalls.Store(0)
	pipeCalls.Store(0)
	src, err = opener(openCtx, TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream:   freshStream(6 * time.Minute),
	})
	if err != nil {
		t.Fatalf("opener(stale) error: %v", err)
	}
	_ = src.Close()
	if directCalls.Load() != 0 || ytdlpCalls.Load() != 1 || pipeCalls.Load() != 1 {
		t.Fatalf("unexpected calls on stale stream: direct=%d ytdlp=%d pipe=%d", directCalls.Load(), ytdlpCalls.Load(), pipeCalls.Load())
	}

	// 3. Direct FFmpeg failure falls back exactly once when openCtx remains valid.
	directCalls.Store(0)
	ytdlpCalls.Store(0)
	pipeCalls.Store(0)
	failDirectOpener := mediaTrackOpenerWithHooks(
		"ffmpeg",
		audio.YouTubeOptions{DirectOpenTimeout: 1500 * time.Millisecond, StreamMaxAge: 5 * time.Minute},
		func(_ context.Context, _ *audio.YouTubeStreamInfo, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			directCalls.Add(1)
			return nil, errors.New("http 403")
		},
		func(_ context.Context, _ string, _ audio.YouTubeOptions) (io.ReadCloser, error) {
			ytdlpCalls.Add(1)
			return io.NopCloser(strings.NewReader("fallback")), nil
		},
		func(_ context.Context, _ io.ReadCloser, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			pipeCalls.Add(1)
			return &fakePCMFrameSource{frames: 2}, nil
		},
		time.Now,
	)
	src, err = failDirectOpener(openCtx, TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream:   freshStream(5 * time.Second),
	})
	if err != nil {
		t.Fatalf("opener(fallback after direct error) error: %v", err)
	}
	_ = src.Close()
	if directCalls.Load() != 1 || ytdlpCalls.Load() != 1 || pipeCalls.Load() != 1 {
		t.Fatalf("expected exactly-once fallback: direct=%d ytdlp=%d pipe=%d", directCalls.Load(), ytdlpCalls.Load(), pipeCalls.Load())
	}

	// 4. Caller cancellation during direct attempt aborts without invoking yt-dlp fallback.
	directCalls.Store(0)
	ytdlpCalls.Store(0)
	pipeCalls.Store(0)
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	cancelDuringDirectOpener := mediaTrackOpenerWithHooks(
		"ffmpeg",
		audio.YouTubeOptions{DirectOpenTimeout: time.Second, StreamMaxAge: 5 * time.Minute},
		func(dCtx context.Context, _ *audio.YouTubeStreamInfo, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			directCalls.Add(1)
			cancelFn()
			return nil, dCtx.Err()
		},
		func(_ context.Context, _ string, _ audio.YouTubeOptions) (io.ReadCloser, error) {
			ytdlpCalls.Add(1)
			return io.NopCloser(strings.NewReader("should-not-run")), nil
		},
		func(_ context.Context, _ io.ReadCloser, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			pipeCalls.Add(1)
			return &fakePCMFrameSource{frames: 2}, nil
		},
		time.Now,
	)
	if _, err := cancelDuringDirectOpener(cancelCtx, TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream:   freshStream(5 * time.Second),
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if directCalls.Load() != 1 || ytdlpCalls.Load() != 0 || pipeCalls.Load() != 0 {
		t.Fatalf("fallback ran after caller cancel: direct=%d ytdlp=%d pipe=%d", directCalls.Load(), ytdlpCalls.Load(), pipeCalls.Load())
	}
}

type fakeAdversarialOpenErr struct {
	err error
}

func (e fakeAdversarialOpenErr) Error() string   { return e.err.Error() }
func (e fakeAdversarialOpenErr) Unwrap() error   { return e.err }
func (e fakeAdversarialOpenErr) LogError() string { return "ERROR: [youtube] dQw4w9WgXcQ: Video unavailable" }
func (e fakeAdversarialOpenErr) DiagnosticAttrs() []slog.Attr {
	return []slog.Attr{
		slog.Int64("ytdlp_wait_ms", 120),
		slog.Int64("ytdlp_close_ms", 15),
		slog.String("ytdlp_stderr", "WARNING: retrying [redacted-url] | ERROR: [youtube] dQw4w9WgXcQ: Video unavailable"),
	}
}

func TestYouTubeFailureDiagnosticsInMediaTrackOpener(t *testing.T) {
	capture := &discordStartupCapture{}
	logger := slog.New(capture)
	trace := audio.NewStartupTrace("youtube", 88, logger)
	trace.SetTrackID(5)

	opener := mediaTrackOpenerWithHooks(
		"ffmpeg",
		audio.YouTubeOptions{DirectOpenTimeout: time.Second, StreamMaxAge: 5 * time.Minute},
		func(_ context.Context, _ *audio.YouTubeStreamInfo, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return nil, errors.New("http 403 forbidden")
		},
		func(_ context.Context, _ string, _ audio.YouTubeOptions) (io.ReadCloser, error) {
			return nil, fakeAdversarialOpenErr{
				err: fmt.Errorf("%w: Cookie: SID=SECRET_COOKIE https://rr1.googlevideo.com/x?sig=SECRET_SIG Bearer SECRET_BEARER pot=SECRET_POT", audio.ErrYouTubeUnavailable),
			}
		},
		func(_ context.Context, _ io.ReadCloser, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return nil, errors.New("unused")
		},
		time.Now,
	)

	_, err := opener(context.Background(), TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream: &audio.YouTubeStreamInfo{
			FormatID:    "251",
			URL:         "https://rr1.googlevideo.com/audio.webm?sig=DIRECT_SECRET",
			Protocol:    "https",
			Ext:         "webm",
			ACodec:      "opus",
			Extractor:   "Youtube",
			HTTPHeaders: map[string]string{"Cookie": "DIRECT_HEADER_SECRET"},
			ResolvedAt:  time.Now(),
		},
		Startup: trace,
	})
	if !errors.Is(err, audio.ErrYouTubeUnavailable) {
		t.Fatalf("expected ErrYouTubeUnavailable, got %v", err)
	}

	events := capture.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 failure stage events (direct + fallback), got %d: %+v", len(events), events)
	}

	directEv := events[0]
	if directEv["stage"] != "ffmpeg_direct_open" || directEv["format_id"] != "251" || directEv["ext"] != "webm" ||
		directEv["protocol"] != "https" || directEv["acodec"] != "opus" || directEv["extractor"] != "Youtube" ||
		directEv["has_headers"] != true || directEv["header_count"] != int64(1) {
		t.Fatalf("unexpected ffmpeg_direct_open diagnostic attrs: %+v", directEv)
	}

	fbEv := events[1]
	if fbEv["stage"] != "ytdlp_stream_open" || fbEv["ytdlp_wait_ms"] != int64(120) || fbEv["ytdlp_close_ms"] != int64(15) {
		t.Fatalf("unexpected ytdlp_stream_open diagnostic attrs: %+v", fbEv)
	}
	if !strings.Contains(fmt.Sprint(fbEv["ytdlp_stderr"]), "Video unavailable") {
		t.Fatalf("expected non-sensitive diagnostic in ytdlp_stderr, got %v", fbEv["ytdlp_stderr"])
	}

	for i, ev := range events {
		for k, v := range ev {
			s := fmt.Sprint(v)
			for _, secret := range []string{"DIRECT_SECRET", "DIRECT_HEADER_SECRET", "SECRET_COOKIE", "SECRET_SIG", "SECRET_BEARER", "SECRET_POT", "googlevideo.com"} {
				if strings.Contains(s, secret) {
					t.Fatalf("event[%d] field %s leaked %q: %q", i, k, secret, s)
				}
			}
		}
	}
}

func TestYouTubeTimeoutBudgetAndProviderClassification(t *testing.T) {
	// 1. Direct failure leaves remaining YouTubeOpenTimeout budget for yt-dlp fallback (same overall deadline).
	var directRem, fallbackRem time.Duration
	opener := mediaTrackOpenerWithHooks(
		"ffmpeg",
		audio.YouTubeOptions{DirectOpenTimeout: 40 * time.Millisecond, StreamMaxAge: 5 * time.Minute},
		func(directCtx context.Context, _ *audio.YouTubeStreamInfo, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			if dl, ok := directCtx.Deadline(); ok {
				directRem = time.Until(dl)
			}
			time.Sleep(15 * time.Millisecond)
			return nil, errors.New("http 403")
		},
		func(fbCtx context.Context, _ string, _ audio.YouTubeOptions) (io.ReadCloser, error) {
			if dl, ok := fbCtx.Deadline(); ok {
				fallbackRem = time.Until(dl)
			}
			// Must succeed within remaining ~235ms (> direct 40ms budget, < overall 250ms budget).
			select {
			case <-time.After(60 * time.Millisecond):
				return io.NopCloser(strings.NewReader("ok")), nil
			case <-fbCtx.Done():
				return nil, fbCtx.Err()
			}
		},
		func(_ context.Context, _ io.ReadCloser, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return &fakePCMFrameSource{frames: 2}, nil
		},
		time.Now,
	)

	overallCtx, overallCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer overallCancel()
	src, err := opener(overallCtx, TrackSpec{
		Source:   "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		Metadata: audio.TrackMetadata{Provider: "youtube"},
		Stream: &audio.YouTubeStreamInfo{
			URL:        "https://cdn.example.invalid/audio.webm",
			Protocol:   "https",
			Ext:        "webm",
			ResolvedAt: time.Now(),
		},
	})
	if err != nil {
		t.Fatalf("opener(fallback within remaining budget) error: %v", err)
	}
	_ = src.Close()
	if directRem <= 0 || directRem > 50*time.Millisecond {
		t.Fatalf("direct sub-budget = %s, want ~40ms", directRem)
	}
	if fallbackRem < 150*time.Millisecond || fallbackRem > 245*time.Millisecond {
		t.Fatalf("fallback remaining budget = %s, want ~235ms (not extended)", fallbackRem)
	}

	// 2. CommandRouter.runPlayTrack normalizes empty Provider to "youtube" before TrackSpec reaches PlaybackManager.
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version:                 "v0.1.0",
		TrackOpenTimeout:        20 * time.Millisecond,
		YouTubeTrackOpenTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	bot1, _ := reg.Identity("primary")
	if bot1.Client.playback.openTimeout != 20*time.Millisecond || bot1.Client.playback.youtubeOpenTimeout != 300*time.Millisecond {
		t.Fatalf("playback timeouts = (%s, %s), want (20ms, 300ms)", bot1.Client.playback.openTimeout, bot1.Client.playback.youtubeOpenTimeout)
	}
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	chID := snowflake.ID(500)
	reg.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }

	var seenProvider string
	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice:              newFakeVoiceTarget(),
		OpenTimeout:        20 * time.Millisecond,
		YouTubeOpenTimeout: 300 * time.Millisecond,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			seenProvider = spec.Metadata.Provider
			return &trackingStreamSource{frames: 5}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }
	reg.router.youtubeResolveFn = func(_ context.Context, rawURL string) (audio.TrackMetadata, error) {
		// Deliberately return empty Provider to verify runPlayTrack normalizes it.
		return audio.TrackMetadata{Title: "Empty Provider Video", SourceURL: rawURL}, nil
	}

	out := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", GuildID: 77, AuthorID: 99,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("expected play success, got %+v", out.Presentation)
	}
	if seenProvider != "youtube" {
		t.Fatalf("TrackSpec.Metadata.Provider = %q, want %q", seenProvider, "youtube")
	}
}

func TestYouTubePlaylistPrefixSlashParityOrderingLazyOpenAndErrors(t *testing.T) {
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version: "v0.1.0",
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	if reg.router.youtubeResolvePlaylistFn == nil {
		t.Fatal("expected NewBotRegistry to wire youtubeResolvePlaylistFn")
	}

	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	chID := snowflake.ID(500)
	reg.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}
	var joinCalls int
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		joinCalls++
		return nil
	}

	var (
		openedMu    sync.Mutex
		openedSpecs []TrackSpec
	)
	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: newFakeVoiceTarget(),
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			openedMu.Lock()
			openedSpecs = append(openedSpecs, spec)
			openedMu.Unlock()
			return &trackingStreamSource{frames: 5}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }

	var singleVideoCalls int
	reg.router.youtubeResolveStreamFn = func(_ context.Context, rawURL string) (audio.ResolvedYouTubeVideo, error) {
		singleVideoCalls++
		return audio.ResolvedYouTubeVideo{
			Metadata: audio.TrackMetadata{Title: "Single Video", Provider: "youtube", SourceURL: rawURL},
		}, nil
	}

	var playlistCalls int
	reg.router.youtubeResolvePlaylistFn = func(_ context.Context, rawURL string) (audio.YouTubePlaylist, error) {
		playlistCalls++
		return audio.YouTubePlaylist{
			ID:           "PL12345",
			Title:        "Synthwave Mix",
			Uploader:     "Channel One",
			SourceURL:    rawURL,
			SkippedCount: 2,
			Entries: []audio.YouTubePlaylistEntry{
				{
					ID: "aaaaaaaaaaa",
					Metadata: audio.TrackMetadata{
						Title:      "Track One",
						Artist:     "Artist A",
						Duration:   180 * time.Second,
						Provider:   "youtube",
						SourceURL:  "https://www.youtube.com/watch?v=aaaaaaaaaaa",
						ArtworkURL: "https://i.ytimg.com/vi/aaaaaaaaaaa/hqdefault.jpg",
					},
				},
				{
					ID: "bbbbbbbbbbb",
					Metadata: audio.TrackMetadata{
						Title:     "Track Two",
						Artist:    "Artist B",
						Duration:  240 * time.Second,
						Provider:  "youtube",
						SourceURL: "https://www.youtube.com/watch?v=bbbbbbbbbbb",
					},
				},
			},
		}, nil
	}

	const guildID = snowflake.ID(88)
	ctx := context.Background()

	// 1. --track/-t with playlist-only URL is rejected before extraction or voice join.
	trackReject := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "--track https://www.youtube.com/playlist?list=PL12345", GuildID: guildID, AuthorID: 99,
	})
	if trackReject.Presentation == nil || trackReject.Presentation.Tone != ToneError ||
		!strings.Contains(strings.Join(strings.Fields(RenderPlainText(*trackReject.Presentation)), " "), "--track (-t)") {
		t.Fatalf("expected --track rejection for playlist URL, got %+v", trackReject.Presentation)
	}
	if playlistCalls != 0 || joinCalls != 0 {
		t.Fatalf("rejected --track playlist should not resolve or join voice: playlistCalls=%d joinCalls=%d", playlistCalls, joinCalls)
	}

	// 2. RD... radio/mix URL is rejected before joining voice.
	radioReject := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=RD91w6Q2tytLc", GuildID: guildID, AuthorID: 99,
	})
	if radioReject.Presentation == nil || radioReject.Presentation.Tone != ToneError ||
		!strings.Contains(RenderPlainText(*radioReject.Presentation), "RD...") {
		t.Fatalf("expected RD... rejection, got %+v", radioReject.Presentation)
	}
	if joinCalls != 0 {
		t.Fatalf("RD... rejection should not join voice, got %d", joinCalls)
	}

	// 3. Prefix !play <playlist-url> queues ordered entries with Stream==nil and reports skipped count.
	plOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=PL12345", GuildID: guildID, AuthorID: 99, AuthorName: "Tester",
	})
	if plOut.Presentation == nil || plOut.Presentation.Tone != ToneSuccess {
		t.Fatalf("prefix playlist play failed: %+v", plOut.Presentation)
	}
	plPlain := RenderPlainText(*plOut.Presentation)
	for _, want := range []string{"Now Playing Playlist — Synthwave Mix", "Channel One", "2 tracks", "2 unavailable", "1. Track One", "2. Track Two"} {
		if !strings.Contains(plPlain, want) {
			t.Fatalf("playlist presentation missing %q:\n%s", want, plPlain)
		}
	}
	if plOut.Presentation.Thumbnail != "https://i.ytimg.com/vi/aaaaaaaaaaa/hqdefault.jpg" {
		t.Fatalf("unexpected playlist thumbnail: %q", plOut.Presentation.Thumbnail)
	}
	openedMu.Lock()
	gotOpened := append([]TrackSpec(nil), openedSpecs...)
	openedMu.Unlock()
	if len(gotOpened) < 1 || len(gotOpened) > 2 || gotOpened[0].Stream != nil || gotOpened[0].Source != "https://www.youtube.com/watch?v=aaaaaaaaaaa" {
		t.Fatalf("expected lazy Stream=nil open for first track (and at most one-track-ahead prep), got %+v", gotOpened)
	}
	if len(gotOpened) == 2 && (gotOpened[1].Stream != nil || gotOpened[1].Source != "https://www.youtube.com/watch?v=bbbbbbbbbbb") {
		t.Fatalf("unexpected second opened track: %+v", gotOpened[1])
	}
	snap := pb.Snapshot(guildID)
	if snap.Current == nil || snap.Current.Spec.Metadata.Title != "Track One" || len(snap.Queue) != 1 || snap.Queue[0].Spec.Metadata.Title != "Track Two" {
		t.Fatalf("unexpected queue after playlist: current=%+v queue=%+v", snap.Current, snap.Queue)
	}
	if snap.Queue[0].Spec.Stream != nil {
		t.Fatalf("expected queued playlist track to have Stream==nil, got %+v", snap.Queue[0].Spec.Stream)
	}

	// 4. watch?v=VIDEO&list=PLAYLIST still plays only the single video.
	vidOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL12345", GuildID: guildID, AuthorID: 99,
	})
	if vidOut.Presentation == nil || vidOut.Presentation.Tone != ToneSuccess || singleVideoCalls != 1 {
		t.Fatalf("watch?v=...&list=... should use single-video path: calls=%d out=%+v", singleVideoCalls, vidOut.Presentation)
	}

	// 5. Slash /play query:<playlist-url> parity.
	deferredCh := make(chan ResponsePresentation, 1)
	reg.router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error { return nil }
	reg.router.updatePresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
		deferredCh <- p
		return nil
	}
	slashPayload := map[string]any{
		"id": "1", "application_id": "2", "type": 2, "guild_id": guildID.String(),
		"channel": map[string]any{"id": "600", "type": 0},
		"member":  map[string]any{"user": map[string]any{"id": "99", "username": "u"}},
		"data": map[string]any{
			"id": "3", "name": "play", "type": 1,
			"options": []map[string]any{
				{"name": "query", "type": 3, "value": "https://www.youtube.com/playlist?list=PL12345"},
			},
		},
	}
	rawJSON, _ := json.Marshal(slashPayload)
	var appInter disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal(rawJSON, &appInter); err != nil {
		t.Fatalf("unmarshal slash interaction: %v", err)
	}
	reg.router.HandleInteraction(bot1.Client, &events.ApplicationCommandInteractionCreate{ApplicationCommandInteraction: appInter})
	select {
	case p := <-deferredCh:
		if p.Tone != ToneSuccess || !strings.Contains(p.Title, "Queued Playlist") {
			t.Fatalf("slash /play playlist outcome = %+v", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slash /play playlist")
	}

	// 6. Queue capacity failure aborts atomically without partial mutation.
	pbSmall, err := NewPlaybackManager(PlaybackOptions{
		Voice:       newFakeVoiceTarget(),
		OpenTrack:   func(_ context.Context, _ TrackSpec) (audio.TrackSource, error) { return &trackingStreamSource{frames: 1}, nil },
		MaxQueueLen: 1,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(small) error: %v", err)
	}
	defer func() { _ = pbSmall.Shutdown(ctx) }()
	_, _ = pbSmall.Play(ctx, guildID, TrackSpec{Source: "seed.mp3"})
	_, _ = pbSmall.Play(ctx, guildID, TrackSpec{Source: "q1.mp3"})
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pbSmall }

	capOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=PL12345", GuildID: guildID, AuthorID: 99,
	})
	if capOut.Presentation == nil || capOut.Presentation.Tone != ToneError ||
		!strings.Contains(RenderPlainText(*capOut.Presentation), "does not have room") {
		t.Fatalf("expected atomic ErrQueueFull rejection, got %+v", capOut.Presentation)
	}
	if len(pbSmall.Snapshot(guildID).Queue) != 1 {
		t.Fatalf("capacity failure mutated queue: %+v", pbSmall.Snapshot(guildID).Queue)
	}

	// 7. Empty playlist error does not join voice.
	joinBefore := joinCalls
	reg.router.youtubeResolvePlaylistFn = func(_ context.Context, _ string) (audio.YouTubePlaylist, error) {
		return audio.YouTubePlaylist{}, audio.ErrYouTubePlaylistEmpty
	}
	emptyOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=PLempty", GuildID: guildID, AuthorID: 99,
	})
	if emptyOut.Presentation == nil || emptyOut.Presentation.Tone != ToneError ||
		!strings.Contains(strings.Join(strings.Fields(RenderPlainText(*emptyOut.Presentation)), " "), "no playable videos") {
		t.Fatalf("expected empty playlist error, got %+v", emptyOut.Presentation)
	}
	if joinCalls != joinBefore {
		t.Fatalf("empty playlist should not join voice: %d -> %d", joinBefore, joinCalls)
	}
}

func TestCommandRouterYouTubeRadioMix(t *testing.T) {
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version: "v0.1.0",
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	vt := newFakeVoiceTarget()
	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &trackingStreamSource{frames: 1}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	var joinCalls int
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		joinCalls++
		return nil
	}

	const (
		guildID = snowflake.ID(89)
		voiceCh = snowflake.ID(989)
	)
	reg.router.voiceStateFn = func(_ *Client, _ snowflake.ID, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		ch := voiceCh
		return disgodiscord.VoiceState{ChannelID: &ch}, true
	}

	var (
		resolvedURL  string
		resolveCalls int
	)
	mixResp := audio.YouTubePlaylist{
		ID:           "RD91w6Q2tytLc",
		Title:        "Mix — Seed Song",
		Kind:         audio.PlaylistKindRadioMix,
		Completeness: audio.PlaylistUncertain,
		LimitApplied: 1000,
		Entries: []audio.YouTubePlaylistEntry{
			{ID: "vid11111111", Metadata: audio.TrackMetadata{Title: "Seed Song", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid11111111", Duration: 100 * time.Second}},
			{ID: "vid22222222", Metadata: audio.TrackMetadata{Title: "Second Song", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid22222222", Duration: 120 * time.Second}},
			{ID: "vid11111111", Metadata: audio.TrackMetadata{Title: "Seed Song", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid11111111", Duration: 100 * time.Second}},
			{ID: "vid33333333", Metadata: audio.TrackMetadata{Title: "Third Song", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid33333333", Duration: 90 * time.Second}},
			{ID: "vid22222222", Metadata: audio.TrackMetadata{Title: "Second Song", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=vid22222222", Duration: 120 * time.Second}},
		},
	}
	reg.router.youtubeResolvePlaylistFn = func(_ context.Context, rawURL string) (audio.YouTubePlaylist, error) {
		resolveCalls++
		resolvedURL = rawURL
		return mixResp, nil
	}

	ctx := context.Background()
	mixURL := "https://www.youtube.com/watch?v=91w6Q2tytLc&list=RD91w6Q2tytLc"

	// 1. Seeded RD Mix routes to playlist extraction, preserves seed URL, deduplicates first-seen order,
	//    does not mutate audio-layer Entries, and shows Uncertain notice without internal names.
	out := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: mixURL, GuildID: guildID, AuthorID: 99, AuthorName: "Tester",
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("seeded RD mix play failed: %+v", out.Presentation)
	}
	if resolvedURL != mixURL {
		t.Fatalf("resolvedURL = %q, want preserved seed URL %q", resolvedURL, mixURL)
	}
	if len(mixResp.Entries) != 5 {
		t.Fatalf("original audio-layer Entries mutated: len=%d, want 5", len(mixResp.Entries))
	}
	snap := pb.Snapshot(guildID)
	if snap.Current == nil || snap.Current.Spec.Metadata.Title != "Seed Song" ||
		len(snap.Queue) != 2 ||
		snap.Queue[0].Spec.Metadata.Title != "Second Song" ||
		snap.Queue[1].Spec.Metadata.Title != "Third Song" {
		t.Fatalf("unexpected deduplicated queue order: current=%+v queue=%+v", snap.Current, snap.Queue)
	}
	plain := RenderPlainText(*out.Presentation)
	if !strings.Contains(plain, "Now Playing Mix — Seed Song") ||
		strings.Contains(plain, "Mix — Mix") ||
		!strings.Contains(plain, "3 tracks") ||
		!strings.Contains(out.Presentation.Description, "partial or dynamic mix") {
		t.Fatalf("unexpected uncertain mix presentation:\n%s", plain)
	}
	for _, forbidden := range []string{"PlaylistUncertain", "PlaylistTruncated", "yt-dlp"} {
		if strings.Contains(plain, forbidden) {
			t.Fatalf("presentation leaked internal term %q:\n%s", forbidden, plain)
		}
	}

	// 2. Truncated mix produces extraction-limit notice.
	truncPres := presentYouTubePlaylistPlay("primary", audio.YouTubePlaylist{
		Title:        "Big Mix",
		Kind:         audio.PlaylistKindRadioMix,
		Completeness: audio.PlaylistTruncated,
	}, 200*time.Second, BatchEnqueueResult{
		StartedNow:    false,
		FirstPosition: 3,
		Tracks:        []QueueTrack{{ID: 10, Spec: TrackSpec{DisplayName: "A"}}},
	}, PlaybackContext{GuildID: guildID})
	truncPlain := RenderPlainText(truncPres)
	if !strings.Contains(truncPlain, "Queued Mix #3 — Big Mix") || !strings.Contains(truncPlain, "extraction limit") {
		t.Fatalf("unexpected truncated mix presentation:\n%s", truncPlain)
	}

	// 3. Complete ordinary playlist produces no partial/truncation notices.
	ordPres := presentYouTubePlaylistPlay("primary", audio.YouTubePlaylist{
		Title:        "Finite Playlist",
		Kind:         audio.PlaylistKindOrdinary,
		Completeness: audio.PlaylistComplete,
	}, 100*time.Second, BatchEnqueueResult{
		StartedNow: true,
		Tracks:     []QueueTrack{{ID: 11, Spec: TrackSpec{DisplayName: "B"}}},
	}, PlaybackContext{GuildID: guildID, ChannelName: "vc"})
	ordPlain := RenderPlainText(ordPres)
	if strings.Contains(ordPlain, "extraction limit") || strings.Contains(ordPlain, "completeness cannot be guaranteed") {
		t.Fatalf("complete ordinary playlist should not show partial notices:\n%s", ordPlain)
	}

	// 4. --track / -t is rejected for seeded RD Mix URLs before extraction or voice join.
	resolveBeforeTrack := resolveCalls
	joinBeforeTrack := joinCalls
	for _, flag := range []string{"--track", "-t"} {
		trackMixReject := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
			Command: "play", Arg: flag + " " + mixURL, GuildID: guildID, AuthorID: 99,
		})
		if trackMixReject.Presentation == nil || trackMixReject.Presentation.Tone != ToneError ||
			!strings.Contains(strings.Join(strings.Fields(RenderPlainText(*trackMixReject.Presentation)), " "), "--track (-t)") {
			t.Fatalf("expected %s rejection for seeded RD mix URL, got %+v", flag, trackMixReject.Presentation)
		}
	}
	if resolveCalls != resolveBeforeTrack || joinCalls != joinBeforeTrack {
		t.Fatalf("rejected --track/-t RD mix should not resolve or join voice: resolve %d->%d join %d->%d",
			resolveBeforeTrack, resolveCalls, joinBeforeTrack, joinCalls)
	}

	// 5. Empty entry.ID falls back to meta.SourceURL for RD Mix deduplication.
	const guildFallback = snowflake.ID(90)
	reg.router.youtubeResolvePlaylistFn = func(_ context.Context, _ string) (audio.YouTubePlaylist, error) {
		return audio.YouTubePlaylist{
			ID:           "RDfallback",
			Title:        "Fallback Dedupe Mix",
			Kind:         audio.PlaylistKindRadioMix,
			Completeness: audio.PlaylistUncertain,
			Entries: []audio.YouTubePlaylistEntry{
				{ID: "", Metadata: audio.TrackMetadata{Title: "First", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=fb111111111", Duration: 50 * time.Second}},
				{ID: "", Metadata: audio.TrackMetadata{Title: "First Dup", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=fb111111111", Duration: 50 * time.Second}},
				{ID: "", Metadata: audio.TrackMetadata{Title: "Second", Provider: "youtube", SourceURL: "https://www.youtube.com/watch?v=fb222222222", Duration: 60 * time.Second}},
			},
		}, nil
	}
	fbOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: mixURL, GuildID: guildFallback, AuthorID: 99,
	})
	if fbOut.Presentation == nil || fbOut.Presentation.Tone != ToneSuccess {
		t.Fatalf("fallback dedupe RD mix failed: %+v", fbOut.Presentation)
	}
	fbSnap := pb.Snapshot(guildFallback)
	if fbSnap.Current == nil || fbSnap.Current.Spec.Metadata.Title != "First" ||
		len(fbSnap.Queue) != 1 || fbSnap.Queue[0].Spec.Metadata.Title != "Second" {
		t.Fatalf("unexpected fallback-deduped queue: current=%+v queue=%+v", fbSnap.Current, fbSnap.Queue)
	}

	// 6. ErrQueueFull on RD Mix batch does not partially enter the queue.
	pbSmall, err := NewPlaybackManager(PlaybackOptions{
		Voice:       newFakeVoiceTarget(),
		OpenTrack:   func(_ context.Context, _ TrackSpec) (audio.TrackSource, error) { return &trackingStreamSource{frames: 1}, nil },
		MaxQueueLen: 1,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(small) error: %v", err)
	}
	defer func() { _ = pbSmall.Shutdown(ctx) }()
	const guildCap = snowflake.ID(91)
	_, _ = pbSmall.Play(ctx, guildCap, TrackSpec{Source: "seed.mp3"})
	_, _ = pbSmall.Play(ctx, guildCap, TrackSpec{Source: "q1.mp3"})
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pbSmall }

	capOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: mixURL, GuildID: guildCap, AuthorID: 99,
	})
	if capOut.Presentation == nil || capOut.Presentation.Tone != ToneError ||
		!strings.Contains(RenderPlainText(*capOut.Presentation), "does not have room") {
		t.Fatalf("expected atomic ErrQueueFull rejection for RD mix, got %+v", capOut.Presentation)
	}
	if q := pbSmall.Snapshot(guildCap).Queue; len(q) != 1 || q[0].Spec.Source != "q1.mp3" {
		t.Fatalf("ErrQueueFull partially mutated queue: %+v", q)
	}

	// 7. Playlist/Mix timeout returns playlist-specific message and logs structured failure details.
	var logBuf bytes.Buffer
	reg.router.logger = slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	reg.router.youtubeResolvePlaylistFn = func(_ context.Context, _ string) (audio.YouTubePlaylist, error) {
		return audio.YouTubePlaylist{}, fmt.Errorf("yt-dlp failed (WARNING: retrying): %w", context.DeadlineExceeded)
	}
	timeoutOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: mixURL, GuildID: guildCap, AuthorID: 99,
	})
	if timeoutOut.Presentation == nil || timeoutOut.Presentation.Tone != ToneError {
		t.Fatalf("expected ToneError on playlist timeout, got %+v", timeoutOut.Presentation)
	}
	timeoutPlain := RenderPlainText(*timeoutOut.Presentation)
	if !strings.Contains(timeoutPlain, "Timed out loading the YouTube playlist or mix.") || strings.Contains(timeoutPlain, "yt-dlp") {
		t.Fatalf("unexpected playlist timeout user message:\n%s", timeoutPlain)
	}
	logOut := logBuf.String()
	for _, wantLog := range []string{"youtube playlist resolution failed", "guild_id=91", "playlist_kind=radio_mix", "duration_ms="} {
		if !strings.Contains(logOut, wantLog) {
			t.Fatalf("expected %q in structured failure log:\n%s", wantLog, logOut)
		}
	}
}
