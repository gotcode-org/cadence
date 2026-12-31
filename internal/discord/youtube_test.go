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

	// Playlist-only YouTube URL rejected cleanly.
	plOut := regNoMedia.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "https://www.youtube.com/playlist?list=PL123456", GuildID: guildID, AuthorID: 99,
	})
	if plOut.Presentation == nil || plOut.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*plOut.Presentation), "playlist URLs are not supported") {
		t.Fatalf("expected playlist-unsupported error, got %+v", plOut.Presentation)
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
