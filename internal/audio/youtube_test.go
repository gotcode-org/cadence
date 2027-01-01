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

package audio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestYTDLPHelperProcess(t *testing.T) {
	if os.Getenv("CADENCE_YTDLP_HELPER") != "1" {
		return
	}
	mode := os.Getenv("CADENCE_YTDLP_MODE")
	switch mode {
	case "meta_ok":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Sample Video","channel":"Sample Channel","duration":125.5,"thumbnail":"https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg","extractor_key":"Youtube","is_live":false,"format_id":"251","url":"https://cdn.example.invalid/audio.webm?sig=synthetic-secret","protocol":"https","ext":"webm","vcodec":"none","acodec":"opus","http_headers":{"User-Agent":"SyntheticAgent/1.0","X-Custom":"val"}}`)
		os.Exit(0)
	case "meta_req_downloads":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Req Downloads Video","channel":"Sample Channel","duration":90,"url":"https://cdn.example.invalid/top.webm","protocol":"https","ext":"webm","vcodec":"none","acodec":"opus","requested_downloads":[{"url":"https://cdn.example.invalid/req.m4a?token=synthetic-token","protocol":"https","ext":"m4a","vcodec":"none","acodec":"mp4a.40.2","http_headers":{"User-Agent":"SyntheticReq/1.0"}}]}`)
		os.Exit(0)
	case "meta_multi_req_downloads":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Multi Req Video","channel":"Sample Channel","duration":90,"requested_downloads":[{"url":"https://cdn.example.invalid/a.m4a","protocol":"https","ext":"m4a"},{"url":"https://cdn.example.invalid/b.m4a","protocol":"https","ext":"m4a"}]}`)
		os.Exit(0)
	case "meta_req_formats":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Split Formats Video","channel":"Sample Channel","duration":90,"requested_formats":[{"url":"https://cdn.example.invalid/v.mp4","protocol":"https","ext":"mp4"},{"url":"https://cdn.example.invalid/a.m4a","protocol":"https","ext":"m4a"}]}`)
		os.Exit(0)
	case "meta_empty_url":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Empty URL Video","channel":"Sample Channel","duration":60,"url":"","protocol":"https","ext":"webm","vcodec":"none"}`)
		os.Exit(0)
	case "meta_userinfo_url":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Userinfo URL Video","channel":"Sample Channel","duration":60,"url":"https://user:pass@cdn.example.invalid/audio.webm","protocol":"https","ext":"webm","vcodec":"none"}`)
		os.Exit(0)
	case "meta_header_injection":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Bad Header Video","channel":"Sample Channel","duration":60,"url":"https://cdn.example.invalid/audio.webm","protocol":"https","ext":"webm","vcodec":"none","http_headers":{"X-Test":"ok\r\nInjected: bad"}}`)
		os.Exit(0)
	case "meta_invalid_header_name":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Bad Header Name Video","channel":"Sample Channel","duration":60,"url":"https://cdn.example.invalid/audio.webm","protocol":"https","ext":"webm","vcodec":"none","http_headers":{"Bad:Name":"ok"}}`)
		os.Exit(0)
	case "meta_video_format":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Video Format","channel":"Sample Channel","duration":60,"url":"https://cdn.example.invalid/video.mp4","protocol":"https","ext":"mp4","vcodec":"avc1.42001E","acodec":"mp4a.40.2"}`)
		os.Exit(0)
	case "meta_unsupported_proto":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"HLS Video","channel":"Sample Channel","duration":60,"url":"https://cdn.example.invalid/playlist.m3u8","protocol":"m3u8_native","ext":"mp4"}`)
		os.Exit(0)
	case "meta_bad_stream":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Bad Stream Video","channel":"Sample Channel","duration":60,"url":"http://insecure.example.invalid/audio","protocol":"https","ext":"webm"}`)
		os.Exit(0)
	case "meta_missing_stream":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"No Stream Video","channel":"Sample Channel","duration":60}`)
		os.Exit(0)
	case "meta_live":
		_, _ = os.Stdout.WriteString(`{"id":"dQw4w9WgXcQ","title":"Live Stream","is_live":true,"live_status":"is_live"}`)
		os.Exit(0)
	case "meta_exact_oversized":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{'x'}, maxYouTubeMetadataBytes+1))
		os.Exit(0)
	case "meta_oversized":
		_, _ = os.Stdout.WriteString(`{"title":"` + strings.Repeat("a", maxYouTubeMetadataBytes+32) + `"}`)
		os.Exit(0)
	case "meta_oversized_streaming":
		// Write slightly more than maxYouTubeMetadataBytes then keep writing/blocking to verify prompt close+reap.
		chunk := strings.Repeat("a", 64*1024)
		_, _ = os.Stdout.WriteString(`{"title":"`)
		for written := 0; written <= maxYouTubeMetadataBytes; written += len(chunk) {
			if _, err := os.Stdout.WriteString(chunk); err != nil {
				os.Exit(1)
			}
		}
		select {}
	case "meta_large_ok":
		// Realistic >1 MiB (<8 MiB) single-video JSON payload with large unused formats/captions fields.
		padding := strings.Repeat("x", 1500*1024)
		_, _ = os.Stdout.WriteString(`{"id":"U2waT9TxPU0","title":"Large Metadata Video","channel":"Sample Channel","duration":210,"is_live":false,"url":"https://cdn.example.invalid/audio.webm?sig=synthetic-secret","protocol":"https","ext":"webm","vcodec":"none","acodec":"opus","description":"` + padding + `"}`)
		os.Exit(0)
	case "meta_private":
		_, _ = os.Stderr.WriteString("ERROR: [youtube] dQw4w9WgXcQ: Private video. Sign in if you've been granted access to this video")
		os.Exit(1)
	case "stream_frames":
		// Emit 2 PCM-sized chunks and keep running until killed or finished.
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x21}, PCMFrameBytes))
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x22}, PCMFrameBytes))
		os.Exit(0)
	case "stream_then_block":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x41}, PCMFrameBytes))
		select {}
	case "stream_stall":
		select {}
	case "stream_fail":
		_, _ = os.Stderr.WriteString("ERROR: [youtube] dQw4w9WgXcQ: Video unavailable")
		os.Exit(1)
	case "stream_adversarial_fail":
		_, _ = os.Stderr.WriteString("WARNING: https://rr1---sn-abc.googlevideo.com/videoplayback?expire=1700000000&sig=SIGSECRET123&pot=POTSECRET456\n" +
			"Cookie: SID=COOKIESECRET789; HSID=HSIDSECRET\n" +
			"Authorization: Bearer BEARERSECRET999\n" +
			"ERROR: [youtube] dQw4w9WgXcQ: Video unavailable\n")
		os.Exit(1)
	case "stream_adversarial_stall":
		_, _ = os.Stderr.WriteString("Cookie: SID=STALLCOOKIE123\n" +
			"WARNING: retrying https://rr2---sn-xyz.googlevideo.com/videoplayback?sig=STALLSIG456&pot=STALLPOT789\n")
		select {}
	case "playlist_ok":
		_, _ = os.Stdout.WriteString(`{"id":"PL1234567890","title":"Test Playlist","channel":"Playlist Owner","entries":[` +
			`{"id":"dQw4w9WgXcQ","title":"First Track","channel":"Artist One","duration":120,"ie_key":"Youtube"},` +
			`{"id":"aaaaaaaaaaa","title":"[Private video]","ie_key":"Youtube"},` +
			`{"id":"bbbbbbbbbbb","title":"Deleted Track","availability":"needs_auth","ie_key":"Youtube"},` +
			`{"id":"ccccccccccc","title":"Live Entry","is_live":true,"live_status":"is_live","ie_key":"Youtube"},` +
			`{"id":"bad-id","title":"Bad ID","ie_key":"Youtube"},` +
			`{"id":"9bZkp7q19f0","title":"Second Track","uploader":"Artist Two","duration":240,"thumbnail":"https://i.ytimg.com/vi/9bZkp7q19f0/hqdefault.jpg","ie_key":"Youtube"}` +
			`]}`)
		os.Exit(0)
	case "playlist_empty":
		_, _ = os.Stdout.WriteString(`{"id":"PLempty","title":"Empty Playlist","entries":[{"id":"aaaaaaaaaaa","title":"[Deleted video]"}]}`)
		os.Exit(0)
	case "playlist_private":
		_, _ = os.Stdout.WriteString(`{"id":"PLpriv","title":"Private Playlist","availability":"private","entries":[]}`)
		os.Exit(0)
	case "playlist_four":
		_, _ = os.Stdout.WriteString(`{"id":"PLfour","title":"Four Tracks","entries":[` +
			`{"id":"11111111111","title":"T1"},{"id":"22222222222","title":"T2"},{"id":"33333333333","title":"T3"},{"id":"44444444444","title":"T4"}]}`)
		os.Exit(0)
	case "playlist_warn_ok":
		_, _ = os.Stderr.WriteString("WARNING: [youtube:tab] Incomplete data received\n")
		_, _ = os.Stdout.WriteString(`{"id":"PLwarn","title":"Warn Playlist","entries":[{"id":"11111111111","title":"T1"}]}`)
		os.Exit(0)
	case "playlist_incomplete_fatal":
		_, _ = os.Stderr.WriteString("ERROR: [youtube:tab] Incomplete data received\n")
		os.Exit(1)
	case "playlist_dups":
		_, _ = os.Stdout.WriteString(`{"id":"RD91w6Q2tytLc","title":"Mix With Dups","entries":[` +
			`{"id":"11111111111","title":"T1"},` +
			`{"id":"22222222222","title":"T2"},` +
			`{"id":"11111111111","title":"T1"},` +
			`{"id":"33333333333","title":"T3"},` +
			`{"id":"11111111111","title":"T1"}]}`)
		os.Exit(0)
	case "radio_sentinel_hit":
		var b strings.Builder
		b.WriteString(`{"id":"RD91w6Q2tytLc","title":"Mix Sentinel","entries":[`)
		for i := 0; i < defaultYouTubeRadioMaxEntries+1; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"id":"%011d","title":"Track %d"}`, i+1, i+1)
		}
		b.WriteString(`]}`)
		_, _ = os.Stdout.WriteString(b.String())
		os.Exit(0)
	default:
		os.Exit(1)
	}
}

func ytdlpHelperFactory(mode string) func(context.Context, string, ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		cs := append([]string{"-test.run=^TestYTDLPHelperProcess$", "--"}, args...)
		cmd := exec.CommandContext(ctx, os.Args[0], cs...)
		cmd.Env = append(os.Environ(),
			"CADENCE_YTDLP_HELPER=1",
			"CADENCE_YTDLP_MODE="+mode,
		)
		return cmd
	}
}

func TestParseYouTubeVideoURL(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"https://www.youtube.com/watch?v=dQw4w9WgXcQ", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"https://youtube.com/watch?v=dQw4w9WgXcQ&t=42s", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"https://music.youtube.com/watch?v=dQw4w9WgXcQ&list=PL12345", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"https://youtu.be/dQw4w9WgXcQ?si=abc", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"https://m.youtube.com/shorts/dQw4w9WgXcQ", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"https://www.youtube-nocookie.com/embed/dQw4w9WgXcQ", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
	}
	for _, tc := range valid {
		got, err := ParseYouTubeVideoURL(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseYouTubeVideoURL(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}

	invalid := []struct {
		in      string
		wantErr error
	}{
		{"http://www.youtube.com/watch?v=dQw4w9WgXcQ", ErrInvalidYouTubeURL},
		{"https://evil.example.com/watch?v=dQw4w9WgXcQ", ErrInvalidYouTubeURL},
		{"https://user:pass@www.youtube.com/watch?v=dQw4w9WgXcQ", ErrInvalidYouTubeURL},
		{"https://www.youtube.com/playlist?list=PL123456", ErrYouTubePlaylistUnsupported},
		{"https://www.youtube.com/watch?list=PL123456", ErrYouTubePlaylistUnsupported},
		{"https://www.youtube.com/@SomeChannel", ErrInvalidYouTubeURL},
		{"https://www.youtube.com/channel/UC12345", ErrInvalidYouTubeURL},
		{"https://www.youtube.com/watch?v=bad", ErrInvalidYouTubeURL},
		{"--exec=evil", ErrInvalidYouTubeURL},
	}
	for _, tc := range invalid {
		if _, err := ParseYouTubeVideoURL(tc.in); !errors.Is(err, tc.wantErr) {
			t.Fatalf("ParseYouTubeVideoURL(%q) = %v, want %v", tc.in, err, tc.wantErr)
		}
	}
}

func TestYouTubeResolverMetadataAndErrors(t *testing.T) {
	ctx := context.Background()
	const url = "https://youtu.be/dQw4w9WgXcQ"

	okRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_ok")})
	meta, err := okRes.ResolveVideo(ctx, url)
	if err != nil {
		t.Fatalf("ResolveVideo(ok) error: %v", err)
	}
	if meta.Provider != "youtube" || meta.Title != "Sample Video" || meta.Artist != "Sample Channel" ||
		meta.SourceURL != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" || meta.Duration <= 0 {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	liveRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_live")})
	if _, err := liveRes.ResolveVideo(ctx, url); !errors.Is(err, ErrYouTubeLiveStream) {
		t.Fatalf("ResolveVideo(live) = %v, want ErrYouTubeLiveStream", err)
	}

	exactBigRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_exact_oversized")})
	if _, err := exactBigRes.ResolveVideo(ctx, url); !errors.Is(err, ErrYouTubeMetadataTooLarge) {
		t.Fatalf("ResolveVideo(exact_oversized) = %v, want ErrYouTubeMetadataTooLarge", err)
	}

	bigRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_oversized")})
	if _, err := bigRes.ResolveVideo(ctx, url); !errors.Is(err, ErrYouTubeMetadataTooLarge) {
		t.Fatalf("ResolveVideo(oversized) = %v, want ErrYouTubeMetadataTooLarge", err)
	}

	// Realistic >1 MiB (<8 MiB) single-video JSON resolves successfully.
	largeRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_large_ok")})
	largeOut, err := largeRes.ResolveVideoStream(ctx, "https://www.youtube.com/watch?v=U2waT9TxPU0")
	if err != nil {
		t.Fatalf("ResolveVideoStream(large_ok) error: %v", err)
	}
	if largeOut.Metadata.Title != "Large Metadata Video" || largeOut.Stream == nil || largeOut.Stream.Ext != "webm" {
		t.Fatalf("unexpected large_ok result: %+v", largeOut)
	}

	// Oversized streaming subprocess (>8 MiB) fails promptly with ErrYouTubeMetadataTooLarge without waiting for ResolveTimeout.
	streamBigRes := NewYouTubeResolver(YouTubeOptions{
		ResolveTimeout: 5 * time.Second,
		cmdFn:          ytdlpHelperFactory("meta_oversized_streaming"),
	})
	start := time.Now()
	if _, err := streamBigRes.ResolveVideo(ctx, url); !errors.Is(err, ErrYouTubeMetadataTooLarge) {
		t.Fatalf("ResolveVideo(oversized_streaming) = %v, want ErrYouTubeMetadataTooLarge", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("oversized_streaming took %s, expected prompt failure before ResolveTimeout", elapsed)
	}

	privRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_private")})
	if _, err := privRes.ResolveVideo(ctx, url); !errors.Is(err, ErrYouTubeUnavailable) {
		t.Fatalf("ResolveVideo(private) = %v, want ErrYouTubeUnavailable", err)
	}
}

func TestOpenYouTubeAudioStreamLifecycleAndCmdWaitSafeguards(t *testing.T) {
	const url = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

	// 1. Successful OpenYouTubeAudioStream followed by openCtx cancellation continues streaming.
	openCtx, openCancel := context.WithTimeout(context.Background(), 2*time.Second)
	stream, err := OpenYouTubeAudioStream(openCtx, url, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        ytdlpHelperFactory("stream_then_block"),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(then_block) error: %v", err)
	}
	openCancel() // Canceling openCtx after opening must NOT kill yt-dlp!

	buf := make([]byte, PCMFrameBytes)
	n, err := io.ReadFull(stream, buf)
	if err != nil || n != PCMFrameBytes || buf[0] != 0x41 {
		t.Fatalf("ReadFull after openCancel = (%d, %v, 0x%x)", n, err, buf[0])
	}

	// 2. Concurrent Read() and Close(), plus repeated Close().
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		tmp := make([]byte, 256)
		_, _ = stream.Read(tmp)
	}()
	go func() {
		defer wg.Done()
		if cerr := stream.Close(); cerr != nil {
			t.Errorf("Close(1) error: %v", cerr)
		}
	}()
	wg.Wait()
	if cerr := stream.Close(); cerr != nil {
		t.Fatalf("Close(2) error: %v", cerr)
	}

	// 3. Startup timeout while waiting for initial audio bytes.
	toCtx, toCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer toCancel()
	if _, err := OpenYouTubeAudioStream(toCtx, url, YouTubeOptions{
		CloseTimeout: 200 * time.Millisecond,
		cmdFn:        ytdlpHelperFactory("stream_stall"),
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("OpenYouTubeAudioStream(stall timeout) = %v, want context.DeadlineExceeded", err)
	}

	// 4. Pre-canceled startup context.
	cCtx, cCancel := context.WithCancel(context.Background())
	cCancel()
	if _, err := OpenYouTubeAudioStream(cCtx, url, YouTubeOptions{
		cmdFn: ytdlpHelperFactory("stream_frames"),
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenYouTubeAudioStream(canceled) = %v, want context.Canceled", err)
	}

	// 5. Extractor exit without audio returns classified error.
	if _, err := OpenYouTubeAudioStream(context.Background(), url, YouTubeOptions{
		cmdFn: ytdlpHelperFactory("stream_fail"),
	}); !errors.Is(err, ErrYouTubeUnavailable) {
		t.Fatalf("OpenYouTubeAudioStream(fail) = %v, want ErrYouTubeUnavailable", err)
	}

	// 6. FFmpeg startup failure after yt-dlp has started closes and reaps yt-dlp.
	stream2, err := OpenYouTubeAudioStream(context.Background(), url, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        ytdlpHelperFactory("stream_then_block"),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(for ffmpeg fail) error: %v", err)
	}
	if _, err := NewFFmpegPipePCMSource(context.Background(), stream2, FFmpegOptions{
		BinaryPath: "/nonexistent/ffmpeg-binary",
	}); err == nil {
		t.Fatal("expected FFmpeg startup error")
	}
	// stream2 must already be closed & reaped by NewFFmpegPipePCMSource failure.
	if cerr := stream2.Close(); cerr != nil {
		t.Fatalf("stream2.Close() after ffmpeg failure = %v, want nil", cerr)
	}

	// 7. Full yt-dlp -> NewFFmpegPipePCMSource -> NewPCMEncoderSource pipeline:
	//    openCtx cancellation after Open does not kill playback, and TrackSource.Close()
	//    terminates and reaps both yt-dlp and FFmpeg.
	opCtx, opCancel := context.WithTimeout(context.Background(), 2*time.Second)
	stream3, err := OpenYouTubeAudioStream(opCtx, url, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        ytdlpHelperFactory("stream_then_block"),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(full) error: %v", err)
	}
	pcm3, err := NewFFmpegPipePCMSource(context.Background(), stream3, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		_ = stream3.Close()
		t.Fatalf("NewFFmpegPipePCMSource(full) error: %v", err)
	}
	enc3, err := NewPCMEncoderSource(pcm3, PCMEncoderOptions{})
	if err != nil {
		_ = pcm3.Close()
		t.Fatalf("NewPCMEncoderSource(full) error: %v", err)
	}
	opCancel() // Simulate openTrackBounded canceling openCtx after OpenTrack returns.

	pkt, err := enc3.NextFrame(context.Background())
	if err != nil || len(pkt) == 0 {
		t.Fatalf("NextFrame after openCancel = (%d, %v)", len(pkt), err)
	}
	if err := enc3.Close(); err != nil {
		t.Fatalf("enc3.Close() error: %v", err)
	}
}

func TestYTDLPCacheConfigurationAndFallback(t *testing.T) {
	const rawURL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
	const canonicalURL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

	captureFactory := func(mode string, mu *sync.Mutex, seen *[][]string) func(context.Context, string, ...string) *exec.Cmd {
		base := ytdlpHelperFactory(mode)
		return func(ctx context.Context, name string, args ...string) *exec.Cmd {
			mu.Lock()
			*seen = append(*seen, append([]string(nil), args...))
			mu.Unlock()
			return base(ctx, name, args...)
		}
	}

	// 1. Default shared cache directory is created with 0700 and shared by resolver and stream opener.
	var mu sync.Mutex
	var defaultArgs [][]string
	res := NewYouTubeResolver(YouTubeOptions{cmdFn: captureFactory("meta_ok", &mu, &defaultArgs)})
	if _, err := res.ResolveVideo(context.Background(), rawURL); err != nil {
		t.Fatalf("ResolveVideo(default cache) error: %v", err)
	}
	stream, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        captureFactory("stream_frames", &mu, &defaultArgs),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(default cache) error: %v", err)
	}
	_ = stream.Close()

	if len(defaultArgs) != 2 {
		t.Fatalf("captured %d invocations, want 2", len(defaultArgs))
	}
	wantCache := defaultYTDLPCacheDir()
	info, err := os.Stat(wantCache)
	if err != nil || !info.IsDir() {
		t.Fatalf("expected cache directory %q to exist, err=%v", wantCache, err)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Fatalf("cache directory %q perm = %o, want 700", wantCache, perm)
	}
	extractCacheFlag := func(args []string) string {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "--cache-dir" {
				return args[i+1]
			}
		}
		return ""
	}
	if got := extractCacheFlag(defaultArgs[0]); got != wantCache {
		t.Fatalf("ResolveVideo cache dir = %q, want %q (args=%v)", got, wantCache, defaultArgs[0])
	}
	if got := extractCacheFlag(defaultArgs[1]); got != wantCache {
		t.Fatalf("OpenYouTubeAudioStream cache dir = %q, want %q (args=%v)", got, wantCache, defaultArgs[1])
	}
	if slices.Contains(defaultArgs[1], "--no-cache-dir") {
		t.Fatalf("OpenYouTubeAudioStream unexpectedly passed --no-cache-dir: %v", defaultArgs[1])
	}
	// Existing arguments remain intact.
	for _, req := range []string{"--no-playlist", "--skip-download", "--dump-single-json", "-f", "bestaudio/best", "--no-warnings", "--", canonicalURL} {
		if !slices.Contains(defaultArgs[0], req) {
			t.Fatalf("ResolveVideo missing arg %q in %v", req, defaultArgs[0])
		}
	}
	for _, req := range []string{"--no-playlist", "--no-part", "--no-warnings", "-f", "bestaudio/best", "-o", "-", "--", canonicalURL} {
		if !slices.Contains(defaultArgs[1], req) {
			t.Fatalf("OpenYouTubeAudioStream missing arg %q in %v", req, defaultArgs[1])
		}
	}

	// 2. Uncreatable cache dir (e.g. path is an existing regular file) safely falls back to --no-cache-dir.
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	var fallbackArgs [][]string
	fbRes := NewYouTubeResolver(YouTubeOptions{
		CacheDir: blockingFile,
		cmdFn:    captureFactory("meta_ok", &mu, &fallbackArgs),
	})
	if _, err := fbRes.ResolveVideo(context.Background(), rawURL); err != nil {
		t.Fatalf("ResolveVideo(fallback) error: %v", err)
	}
	fbStream, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
		CacheDir:     blockingFile,
		CloseTimeout: time.Second,
		cmdFn:        captureFactory("stream_frames", &mu, &fallbackArgs),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(fallback) error: %v", err)
	}
	_ = fbStream.Close()
	for i, args := range fallbackArgs {
		if !slices.Contains(args, "--no-cache-dir") || slices.Contains(args, "--cache-dir") {
			t.Fatalf("fallback invocation %d args = %v, want --no-cache-dir without --cache-dir", i, args)
		}
	}

	// 3. Concurrent resolver and stream opener calls share one CacheDir without races.
	sharedDir := filepath.Join(t.TempDir(), "shared-ytdlp-cache")
	var concArgs [][]string
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := NewYouTubeResolver(YouTubeOptions{
				CacheDir: sharedDir,
				cmdFn:    captureFactory("meta_ok", &mu, &concArgs),
			})
			if _, err := r.ResolveVideo(context.Background(), rawURL); err != nil {
				t.Errorf("concurrent ResolveVideo error: %v", err)
				return
			}
			s, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
				CacheDir:     sharedDir,
				CloseTimeout: time.Second,
				cmdFn:        captureFactory("stream_frames", &mu, &concArgs),
			})
			if err != nil {
				t.Errorf("concurrent OpenYouTubeAudioStream error: %v", err)
				return
			}
			_ = s.Close()
		}()
	}
	wg.Wait()
	if len(concArgs) != 16 {
		t.Fatalf("concurrent invocations = %d, want 16", len(concArgs))
	}
	for i, args := range concArgs {
		if got := extractCacheFlag(args); got != sharedDir {
			t.Fatalf("concurrent invocation %d cache dir = %q, want %q", i, got, sharedDir)
		}
	}

	// 4. Symlink cache path is rejected and safely falls back to --no-cache-dir.
	symTarget := t.TempDir()
	if err := os.Chmod(symTarget, 0o700); err != nil {
		t.Fatalf("Chmod(symTarget) error: %v", err)
	}
	symLink := filepath.Join(t.TempDir(), "cache-symlink")
	if err := os.Symlink(symTarget, symLink); err != nil {
		t.Fatalf("Symlink error: %v", err)
	}
	var symArgs [][]string
	symRes := NewYouTubeResolver(YouTubeOptions{
		CacheDir: symLink,
		cmdFn:    captureFactory("meta_ok", &mu, &symArgs),
	})
	if _, err := symRes.ResolveVideo(context.Background(), rawURL); err != nil {
		t.Fatalf("ResolveVideo(symlink) error: %v", err)
	}
	symStream, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
		CacheDir:     symLink,
		CloseTimeout: time.Second,
		cmdFn:        captureFactory("stream_frames", &mu, &symArgs),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(symlink) error: %v", err)
	}
	_ = symStream.Close()
	for i, args := range symArgs {
		if !slices.Contains(args, "--no-cache-dir") || slices.Contains(args, "--cache-dir") {
			t.Fatalf("symlink invocation %d args = %v, want --no-cache-dir without --cache-dir", i, args)
		}
	}

	// 5. Existing overly-permissive (0777) directory is rejected and falls back to --no-cache-dir.
	permDir := filepath.Join(t.TempDir(), "permissive-cache")
	if err := os.MkdirAll(permDir, 0o777); err != nil {
		t.Fatalf("MkdirAll(permDir) error: %v", err)
	}
	if err := os.Chmod(permDir, 0o777); err != nil {
		t.Fatalf("Chmod(permDir) error: %v", err)
	}
	var permArgs [][]string
	permRes := NewYouTubeResolver(YouTubeOptions{
		CacheDir: permDir,
		cmdFn:    captureFactory("meta_ok", &mu, &permArgs),
	})
	if _, err := permRes.ResolveVideo(context.Background(), rawURL); err != nil {
		t.Fatalf("ResolveVideo(permissive) error: %v", err)
	}
	permStream, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
		CacheDir:     permDir,
		CloseTimeout: time.Second,
		cmdFn:        captureFactory("stream_frames", &mu, &permArgs),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(permissive) error: %v", err)
	}
	_ = permStream.Close()
	for i, args := range permArgs {
		if !slices.Contains(args, "--no-cache-dir") || slices.Contains(args, "--cache-dir") {
			t.Fatalf("permissive invocation %d args = %v, want --no-cache-dir without --cache-dir", i, args)
		}
	}

	// 6. Existing correctly secured (0700) directory owned by current user is accepted.
	secDir := filepath.Join(t.TempDir(), "secure-cache")
	if err := os.MkdirAll(secDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(secDir) error: %v", err)
	}
	if err := os.Chmod(secDir, 0o700); err != nil {
		t.Fatalf("Chmod(secDir) error: %v", err)
	}
	var secArgs [][]string
	secRes := NewYouTubeResolver(YouTubeOptions{
		CacheDir: secDir,
		cmdFn:    captureFactory("meta_ok", &mu, &secArgs),
	})
	if _, err := secRes.ResolveVideo(context.Background(), rawURL); err != nil {
		t.Fatalf("ResolveVideo(secure) error: %v", err)
	}
	secStream, err := OpenYouTubeAudioStream(context.Background(), rawURL, YouTubeOptions{
		CacheDir:     secDir,
		CloseTimeout: time.Second,
		cmdFn:        captureFactory("stream_frames", &mu, &secArgs),
	})
	if err != nil {
		t.Fatalf("OpenYouTubeAudioStream(secure) error: %v", err)
	}
	_ = secStream.Close()
	if got := extractCacheFlag(secArgs[0]); got != secDir {
		t.Fatalf("ResolveVideo(secure) cache dir = %q, want %q", got, secDir)
	}
	if got := extractCacheFlag(secArgs[1]); got != secDir {
		t.Fatalf("OpenYouTubeAudioStream(secure) cache dir = %q, want %q", got, secDir)
	}
}

func TestResolveVideoStreamMetadataAndRedaction(t *testing.T) {
	ctx := context.Background()
	const rawURL = "https://youtu.be/dQw4w9WgXcQ"

	// 1. Top-level URL, protocol, and HTTP headers parsed and validated.
	res := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_ok")})
	got, err := res.ResolveVideoStream(ctx, rawURL)
	if err != nil {
		t.Fatalf("ResolveVideoStream(meta_ok) error: %v", err)
	}
	if got.Metadata.Title != "Sample Video" || got.Metadata.Provider != "youtube" {
		t.Fatalf("unexpected Metadata: %+v", got.Metadata)
	}
	if got.Stream == nil {
		t.Fatal("expected non-nil Stream for meta_ok")
	}
	if got.Stream.URL != "https://cdn.example.invalid/audio.webm?sig=synthetic-secret" ||
		got.Stream.Protocol != "https" ||
		got.Stream.HTTPHeaders["User-Agent"] != "SyntheticAgent/1.0" ||
		got.Stream.HTTPHeaders["X-Custom"] != "val" {
		t.Fatalf("unexpected Stream fields")
	}

	// Verify String() and slog LogValue() redact signed URLs and headers.
	strVal := got.Stream.String()
	if strings.Contains(strVal, "synthetic-secret") || strings.Contains(strVal, "cdn.example.invalid") || strings.Contains(strVal, "SyntheticAgent") {
		t.Fatalf("Stream.String() leaked sensitive info: %q", strVal)
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	logger.Info("resolved", slog.Any("stream", *got.Stream))
	logged := logBuf.String()
	if strings.Contains(logged, "synthetic-secret") || strings.Contains(logged, "cdn.example.invalid") || strings.Contains(logged, "SyntheticAgent") {
		t.Fatalf("slog output leaked sensitive info: %q", logged)
	}
	if fmt.Sprint(got.Metadata) != "" && strings.Contains(fmt.Sprint(got.Metadata), "synthetic-secret") {
		t.Fatalf("TrackMetadata unexpectedly contains stream URL")
	}

	// 2. requested_downloads takes precedence over top-level stream fields.
	reqRes := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_req_downloads")})
	reqGot, err := reqRes.ResolveVideoStream(ctx, rawURL)
	if err != nil {
		t.Fatalf("ResolveVideoStream(req_downloads) error: %v", err)
	}
	if reqGot.Stream == nil || reqGot.Stream.URL != "https://cdn.example.invalid/req.m4a?token=synthetic-token" ||
		reqGot.Stream.Ext != "m4a" || reqGot.Stream.HTTPHeaders["User-Agent"] != "SyntheticReq/1.0" {
		t.Fatalf("unexpected requested_downloads Stream")
	}
	if !reqGot.Stream.IsFresh(time.Now(), DefaultYouTubeStreamMaxAge) {
		t.Fatal("expected freshly resolved stream to be fresh")
	}
	if reqGot.Stream.IsFresh(reqGot.Stream.ResolvedAt.Add(DefaultYouTubeStreamMaxAge+time.Second), DefaultYouTubeStreamMaxAge) {
		t.Fatal("expected expired stream to report IsFresh == false")
	}

	// 3. Unsupported, ambiguous, malformed, or unsafe stream metadata omits Stream without failing resolution.
	omittedModes := []string{
		"meta_multi_req_downloads",
		"meta_req_formats",
		"meta_empty_url",
		"meta_userinfo_url",
		"meta_header_injection",
		"meta_invalid_header_name",
		"meta_video_format",
		"meta_unsupported_proto",
		"meta_bad_stream",
		"meta_missing_stream",
	}
	for _, mode := range omittedModes {
		r := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory(mode)})
		out, err := r.ResolveVideoStream(ctx, rawURL)
		if err != nil {
			t.Fatalf("ResolveVideoStream(%s) unexpected error: %v", mode, err)
		}
		if out.Metadata.Title == "" {
			t.Fatalf("ResolveVideoStream(%s) missing Metadata.Title", mode)
		}
		if out.Stream != nil {
			t.Fatalf("ResolveVideoStream(%s) expected Stream == nil, got non-nil", mode)
		}
	}
}

func TestYouTubeFailureDiagnosticsAndSanitization(t *testing.T) {
	ctx := context.Background()
	const rawURL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

	// 1. FormatID, ACodec, and Extractor are populated on Stream without leaking into TrackMetadata.
	res := NewYouTubeResolver(YouTubeOptions{cmdFn: ytdlpHelperFactory("meta_ok")})
	got, err := res.ResolveVideoStream(ctx, rawURL)
	if err != nil {
		t.Fatalf("ResolveVideoStream(meta_ok) error: %v", err)
	}
	if got.Stream == nil || got.Stream.FormatID != "251" || got.Stream.ACodec != "opus" || got.Stream.Extractor != "Youtube" {
		t.Fatalf("unexpected diagnostic fields on Stream: %+v", got.Stream)
	}
	metaStr := fmt.Sprintf("%+v", got.Metadata)
	if strings.Contains(metaStr, "251") || strings.Contains(metaStr, "synthetic-secret") {
		t.Fatalf("TrackMetadata leaked stream/format internals: %q", metaStr)
	}

	// 2. Adversarial sanitization covers URLs, headers, tokens, opaque blobs, control chars, and 512-byte cap.
	adversarial := strings.Join([]string{
		"ERROR:\x07 [youtube] dQw4w9WgXcQ: Video unavailable",
		"https://rr1---sn-abc.googlevideo.com/videoplayback?expire=1700000000&sig=SIGSECRET123&pot=POTSECRET456",
		"Cookie: SID=COOKIESECRET789; HSID=HSIDSECRET",
		"Set-Cookie: PREF=SETCOOKIESECRET; Path=/",
		"Authorization: Bearer BEARERSECRET999",
		"Proxy-Authorization: Basic QkFTSUNTRUNSRVQxMjM=",
		"X-Goog-AuthUser: 0",
		"po_token=POTOKENASSIGNMENT sig=SIGASSIGNMENT token=TOKENASSIGNMENT",
		"opaque " + strings.Repeat("A", 60),
		"tail " + strings.Repeat("note ", 150),
	}, "\n")
	sanitized := sanitizeYTDLPDiagnostic(adversarial, maxYTDLPDiagnosticBytes)
	if len(sanitized) > maxYTDLPDiagnosticBytes {
		t.Fatalf("sanitized length = %d, want <= %d", len(sanitized), maxYTDLPDiagnosticBytes)
	}
	for _, secret := range []string{
		"googlevideo.com", "SIGSECRET123", "POTSECRET456", "COOKIESECRET789", "HSIDSECRET",
		"SETCOOKIESECRET", "BEARERSECRET999", "QkFTSUNTRUNSRVQxMjM=", "POTOKENASSIGNMENT",
		"SIGASSIGNMENT", "TOKENASSIGNMENT", strings.Repeat("A", 48), "\x07",
	} {
		if strings.Contains(sanitized, secret) {
			t.Fatalf("sanitized diagnostic leaked %q: %q", secret, sanitized)
		}
	}
	if !strings.Contains(sanitized, "Video unavailable") {
		t.Fatalf("expected non-sensitive diagnostic text preserved, got %q", sanitized)
	}

	// 3. Exit failure wraps in ytdlpOpenError, preserves ErrYouTubeUnavailable, and redacts LogError/LogValue.
	_, err = OpenYouTubeAudioStream(ctx, rawURL, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        ytdlpHelperFactory("stream_adversarial_fail"),
	})
	if !errors.Is(err, ErrYouTubeUnavailable) {
		t.Fatalf("expected errors.Is(ErrYouTubeUnavailable), got %v", err)
	}
	var openErr *ytdlpOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("expected errors.As(*ytdlpOpenError), got %T", err)
	}
	for _, secret := range []string{"googlevideo.com", "SIGSECRET123", "POTSECRET456", "COOKIESECRET789", "BEARERSECRET999"} {
		if strings.Contains(openErr.LogError(), secret) || strings.Contains(openErr.LogValue().String(), secret) || strings.Contains(openErr.stderr, secret) {
			t.Fatalf("ytdlpOpenError log representation leaked %q", secret)
		}
	}
	if !strings.Contains(openErr.stderr, "Video unavailable") {
		t.Fatalf("expected non-sensitive diagnostic in openErr.stderr, got %q", openErr.stderr)
	}

	// 4. Timeout wraps context.DeadlineExceeded with wait/close timing and sanitized stderr.
	toCtx, toCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer toCancel()
	_, err = OpenYouTubeAudioStream(toCtx, rawURL, YouTubeOptions{
		CloseTimeout: time.Second,
		cmdFn:        ytdlpHelperFactory("stream_adversarial_stall"),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(context.DeadlineExceeded), got %v", err)
	}
	if !errors.As(err, &openErr) {
		t.Fatalf("expected errors.As(*ytdlpOpenError) on timeout, got %T", err)
	}
	if openErr.waitDur <= 0 || openErr.closeDur < 0 {
		t.Fatalf("unexpected wait/close durations: wait=%s close=%s", openErr.waitDur, openErr.closeDur)
	}
	for _, secret := range []string{"STALLCOOKIE123", "STALLSIG456", "STALLPOT789", "googlevideo.com"} {
		if strings.Contains(openErr.stderr, secret) || strings.Contains(openErr.LogError(), secret) {
			t.Fatalf("timeout ytdlpOpenError leaked %q", secret)
		}
	}

	// 5. StartupTrace.LogStage uses LogError() so err log field never emits unsanitized stderr.
	handler := &startupSlogHandler{}
	trace := NewStartupTrace("youtube", 99, slog.New(handler))
	advErr := &ytdlpOpenError{
		err:      errors.New("yt-dlp failed: Cookie: SID=RAWCOOKIE https://cdn.googlevideo.com/x?pot=RAWPOT"),
		waitDur:  25 * time.Millisecond,
		closeDur: 5 * time.Millisecond,
		stderr:   "ERROR: Video unavailable",
	}
	trace.LogStage(nil, "ytdlp_stream_open", "error", 30*time.Millisecond, advErr, advErr.DiagnosticAttrs()...)
	events := handler.Events()
	if len(events) != 1 {
		t.Fatalf("expected 1 startup event, got %d", len(events))
	}
	loggedErr, _ := events[0].Attrs["err"].(string)
	if strings.Contains(loggedErr, "RAWCOOKIE") || strings.Contains(loggedErr, "RAWPOT") || strings.Contains(loggedErr, "googlevideo.com") {
		t.Fatalf("LogStage err field leaked unsanitized stderr: %q", loggedErr)
	}
}

func TestParseYouTubePlaylistURL(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"https://www.youtube.com/playlist?list=PL1234567890abcdef", "https://www.youtube.com/playlist?list=PL1234567890abcdef"},
		{"https://youtube.com/playlist?list=OLAK5uy_k9example123&si=abc", "https://www.youtube.com/playlist?list=OLAK5uy_k9example123"},
		{"https://music.youtube.com/playlist?list=PL_music-99", "https://www.youtube.com/playlist?list=PL_music-99"},
		{"https://m.youtube.com/watch?list=PLwatchonly123", "https://www.youtube.com/playlist?list=PLwatchonly123"},
	}
	for _, tc := range valid {
		got, err := ParseYouTubePlaylistURL(tc.in)
		if err != nil {
			t.Fatalf("ParseYouTubePlaylistURL(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseYouTubePlaylistURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Seeded Radio/mix URLs (watch?v=VIDEO&list=RD...) are accepted with seed preserved;
	// seedless RD... URLs (/playlist?list=RD..., /watch?list=RD...) remain rejected with ErrYouTubeRadioUnsupported.
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"https://www.youtube.com/watch?v=91w6Q2tytLc&list=RD91w6Q2tytLc", "https://www.youtube.com/watch?v=91w6Q2tytLc&list=RD91w6Q2tytLc"},
		{"https://music.youtube.com/watch?v=91w6Q2tytLc&list=RDMM&index=1", "https://www.youtube.com/watch?v=91w6Q2tytLc&list=RDMM"},
	} {
		got, err := ParseYouTubePlaylistURL(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseYouTubePlaylistURL(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
		if _, vErr := ParseYouTubeVideoURL(tc.in); !errors.Is(vErr, ErrYouTubePlaylistUnsupported) {
			t.Fatalf("ParseYouTubeVideoURL(%q) = %v, want ErrYouTubePlaylistUnsupported", tc.in, vErr)
		}
	}
	for _, raw := range []string{
		"https://www.youtube.com/playlist?list=RD91w6Q2tytLc",
		"https://music.youtube.com/playlist?list=rdMM12345",
		"https://www.youtube.com/watch?list=RDCLAK5uy_test",
	} {
		if _, err := ParseYouTubePlaylistURL(raw); !errors.Is(err, ErrYouTubeRadioUnsupported) {
			t.Fatalf("ParseYouTubePlaylistURL(%q) = %v, want ErrYouTubeRadioUnsupported", raw, err)
		}
	}

	// Video-plus-playlist URLs remain single-video (ParseYouTubeVideoURL succeeds, ParseYouTubePlaylistURL rejects).
	vWithList := "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL12345"
	if got, err := ParseYouTubeVideoURL(vWithList); err != nil || got != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("ParseYouTubeVideoURL(%q) = (%q, %v)", vWithList, got, err)
	}
	if _, err := ParseYouTubePlaylistURL(vWithList); !errors.Is(err, ErrInvalidYouTubeURL) {
		t.Fatalf("ParseYouTubePlaylistURL(%q) = %v, want ErrInvalidYouTubeURL", vWithList, err)
	}

	// Reject insecure, malformed, and non-playlist URLs.
	for _, raw := range []string{
		"",
		"http://www.youtube.com/playlist?list=PL12345",
		"https://evil.example.com/playlist?list=PL12345",
		"https://user:pass@www.youtube.com/playlist?list=PL12345",
		"https://www.youtube.com:443/playlist?list=PL12345",
		"https://youtu.be/dQw4w9WgXcQ",
		"https://www.youtube.com/playlist",
		"https://www.youtube.com/playlist?list=bad!id",
		"-https://www.youtube.com/playlist?list=PL12345",
	} {
		if _, err := ParseYouTubePlaylistURL(raw); !errors.Is(err, ErrInvalidYouTubeURL) {
			t.Fatalf("ParseYouTubePlaylistURL(%q) = %v, want ErrInvalidYouTubeURL", raw, err)
		}
	}
}

func TestYouTubeResolverResolvePlaylist(t *testing.T) {
	ctx := context.Background()
	playlistURL := "https://www.youtube.com/playlist?list=PL1234567890"

	// 1. Ordered extraction, --flat-playlist args, and unavailable/live/invalid filtering.
	var capturedArgs []string
	r := NewYouTubeResolver(YouTubeOptions{
		CacheDir: t.TempDir(),
		cmdFn: func(c context.Context, name string, args ...string) *exec.Cmd {
			capturedArgs = append([]string(nil), args...)
			return ytdlpHelperFactory("playlist_ok")(c, name, args...)
		},
	})
	pl, err := r.ResolvePlaylist(ctx, playlistURL)
	if err != nil {
		t.Fatalf("ResolvePlaylist(ok) error: %v", err)
	}
	argLine := strings.Join(capturedArgs, " ")
	for _, wantArg := range []string{"--flat-playlist", "--skip-download", "--dump-single-json", "--extractor-args youtube:raise_incomplete_data", "-- " + playlistURL} {
		if !strings.Contains(argLine, wantArg) {
			t.Fatalf("expected arg %q in %q", wantArg, argLine)
		}
	}
	if strings.Contains(argLine, "--no-playlist") || strings.Contains(argLine, "bestaudio") || strings.Contains(argLine, "--no-warnings") || strings.Contains(argLine, "--verbose") || strings.Contains(argLine, "--playlist-end") {
		t.Fatalf("unexpected arg in ordinary playlist extraction: %q", argLine)
	}
	if pl.Title != "Test Playlist" || pl.Uploader != "Playlist Owner" || pl.SkippedCount != 4 || pl.Kind != PlaylistKindOrdinary || pl.Completeness != PlaylistComplete || pl.RawEntryCount != 6 || pl.DuplicateCount != 0 {
		t.Fatalf("unexpected playlist header/metadata: %+v", pl)
	}
	if len(pl.Entries) != 2 ||
		pl.Entries[0].ID != "dQw4w9WgXcQ" || pl.Entries[0].Metadata.SourceURL != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" ||
		pl.Entries[1].ID != "9bZkp7q19f0" || pl.Entries[1].Metadata.SourceURL != "https://www.youtube.com/watch?v=9bZkp7q19f0" {
		t.Fatalf("unexpected playlist entries/ordering: %+v", pl.Entries)
	}

	// 2. Empty / all-unavailable and private playlists.
	rEmpty := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("playlist_empty")})
	if _, err := rEmpty.ResolvePlaylist(ctx, playlistURL); !errors.Is(err, ErrYouTubePlaylistEmpty) {
		t.Fatalf("ResolvePlaylist(empty) = %v, want ErrYouTubePlaylistEmpty", err)
	}
	rPriv := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("playlist_private")})
	if _, err := rPriv.ResolvePlaylist(ctx, playlistURL); !errors.Is(err, ErrYouTubeUnavailable) {
		t.Fatalf("ResolvePlaylist(private) = %v, want ErrYouTubeUnavailable", err)
	}

	// 3. Optional PlaylistMaxEntries is applied after filtering unavailable entries without silent truncation.
	//    playlist_ok has 6 raw entries but only 2 playable entries after filtering 4 unavailable/live/invalid entries.
	rFilteredOK := NewYouTubeResolver(YouTubeOptions{
		CacheDir:           t.TempDir(),
		PlaylistMaxEntries: 2,
		cmdFn:              ytdlpHelperFactory("playlist_ok"),
	})
	plFiltered, err := rFilteredOK.ResolvePlaylist(ctx, playlistURL)
	if err != nil {
		t.Fatalf("ResolvePlaylist(6 raw, 2 playable, max 2) unexpected error: %v", err)
	}
	if len(plFiltered.Entries) != 2 || plFiltered.SkippedCount != 4 {
		t.Fatalf("ResolvePlaylist(filtered within max) = (entries=%d, skipped=%d), want (2, 4)", len(plFiltered.Entries), plFiltered.SkippedCount)
	}

	rBounded := NewYouTubeResolver(YouTubeOptions{
		CacheDir:           t.TempDir(),
		PlaylistMaxEntries: 3,
		cmdFn:              ytdlpHelperFactory("playlist_four"),
	})
	if _, err := rBounded.ResolvePlaylist(ctx, playlistURL); !errors.Is(err, ErrYouTubePlaylistTooLarge) {
		t.Fatalf("ResolvePlaylist(exceeds max) = %v, want ErrYouTubePlaylistTooLarge", err)
	}

	rUnbounded := NewYouTubeResolver(YouTubeOptions{
		CacheDir: t.TempDir(),
		cmdFn:    ytdlpHelperFactory("playlist_four"),
	})
	plFour, err := rUnbounded.ResolvePlaylist(ctx, playlistURL)
	if err != nil || len(plFour.Entries) != 4 {
		t.Fatalf("ResolvePlaylist(unset PlaylistMaxEntries) = (len=%d, %v), want (4, nil)", len(plFour.Entries), err)
	}

	// 4. Oversized JSON response returns ErrYouTubeMetadataTooLarge.
	rOversized := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("meta_oversized_streaming")})
	if _, err := rOversized.ResolvePlaylist(ctx, playlistURL); !errors.Is(err, ErrYouTubeMetadataTooLarge) {
		t.Fatalf("ResolvePlaylist(oversized) = %v, want ErrYouTubeMetadataTooLarge", err)
	}

	// 5. Timeout and cancellation.
	if DefaultYouTubePlaylistResolveTimeout != 2*time.Minute {
		t.Fatalf("DefaultYouTubePlaylistResolveTimeout = %v, want 2m", DefaultYouTubePlaylistResolveTimeout)
	}
	rStall := NewYouTubeResolver(YouTubeOptions{
		CacheDir:               t.TempDir(),
		PlaylistResolveTimeout: 40 * time.Millisecond,
		cmdFn:                  ytdlpHelperFactory("stream_adversarial_stall"),
	})
	_, err = rStall.ResolvePlaylist(ctx, playlistURL)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ResolvePlaylist(timeout) = %v, want context.DeadlineExceeded", err)
	}
	for _, secret := range []string{"STALLCOOKIE123", "STALLSIG456", "STALLPOT789", "googlevideo.com"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("ResolvePlaylist timeout error leaked %q: %q", secret, err.Error())
		}
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rStall.ResolvePlaylist(cctx, playlistURL); !errors.Is(err, context.Canceled) {
		t.Fatalf("ResolvePlaylist(canceled) = %v, want context.Canceled", err)
	}

	// 6. Stderr redaction on playlist failure.
	rFail := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("stream_adversarial_fail")})
	_, err = rFail.ResolvePlaylist(ctx, playlistURL)
	if !errors.Is(err, ErrYouTubeUnavailable) {
		t.Fatalf("ResolvePlaylist(adversarial fail) = %v, want ErrYouTubeUnavailable", err)
	}
	for _, secret := range []string{"googlevideo.com", "SIGSECRET123", "POTSECRET456", "COOKIESECRET789", "BEARERSECRET999"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("ResolvePlaylist error leaked %q: %q", secret, err.Error())
		}
	}

	// 7. Incomplete-data warning marks ordinary playlist Uncertain; fatal incomplete-data returns error.
	rWarn := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("playlist_warn_ok")})
	plWarn, err := rWarn.ResolvePlaylist(ctx, playlistURL)
	if err != nil || plWarn.Completeness != PlaylistUncertain {
		t.Fatalf("ResolvePlaylist(warn) = (completeness=%q, %v), want (uncertain, nil)", plWarn.Completeness, err)
	}
	rFatalInc := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("playlist_incomplete_fatal")})
	if _, err := rFatalInc.ResolvePlaylist(ctx, playlistURL); err == nil {
		t.Fatal("expected error on fatal incomplete-data failure")
	}
}

func TestYouTubeResolverResolveRadioMix(t *testing.T) {
	ctx := context.Background()
	mixURL := "https://www.youtube.com/watch?v=91w6Q2tytLc&list=RD91w6Q2tytLc"

	// 1. Below-limit RD Mix preserves seed URL, sets --playlist-end M+1, preserves duplicates, and classifies as Uncertain.
	var capturedArgs []string
	rDup := NewYouTubeResolver(YouTubeOptions{
		CacheDir: t.TempDir(),
		cmdFn: func(c context.Context, name string, args ...string) *exec.Cmd {
			capturedArgs = append([]string(nil), args...)
			return ytdlpHelperFactory("playlist_dups")(c, name, args...)
		},
	})
	pl, err := rDup.ResolvePlaylist(ctx, mixURL)
	if err != nil {
		t.Fatalf("ResolvePlaylist(mix) error: %v", err)
	}
	argLine := strings.Join(capturedArgs, " ")
	for _, wantArg := range []string{"--flat-playlist", "--skip-download", "--dump-single-json", "--extractor-args youtube:raise_incomplete_data", "--playlist-end 1001", "-- " + mixURL} {
		if !strings.Contains(argLine, wantArg) {
			t.Fatalf("expected arg %q in %q", wantArg, argLine)
		}
	}
	if strings.Contains(argLine, "--no-warnings") || strings.Contains(argLine, "--verbose") || strings.Contains(argLine, "/playlist?list=") {
		t.Fatalf("unexpected arg or rewritten URL in mix extraction: %q", argLine)
	}
	if pl.Kind != PlaylistKindRadioMix || pl.Completeness != PlaylistUncertain || pl.LimitApplied != defaultYouTubeRadioMaxEntries || pl.RawEntryCount != 5 || pl.DuplicateCount != 2 || len(pl.Entries) != 5 {
		t.Fatalf("unexpected mix metadata: %+v", pl)
	}
	if pl.Entries[0].ID != "11111111111" || pl.Entries[2].ID != "11111111111" || pl.Entries[4].ID != "11111111111" {
		t.Fatalf("duplicates/order not preserved: %+v", pl.Entries)
	}

	// 2. M+1 sentinel hit classifies as Truncated and retains exactly M entries.
	rTrunc := NewYouTubeResolver(YouTubeOptions{CacheDir: t.TempDir(), cmdFn: ytdlpHelperFactory("radio_sentinel_hit")})
	plTrunc, err := rTrunc.ResolvePlaylist(ctx, mixURL)
	if err != nil {
		t.Fatalf("ResolvePlaylist(mix sentinel) error: %v", err)
	}
	if plTrunc.Kind != PlaylistKindRadioMix || plTrunc.Completeness != PlaylistTruncated || plTrunc.LimitApplied != defaultYouTubeRadioMaxEntries || plTrunc.RawEntryCount != defaultYouTubeRadioMaxEntries || len(plTrunc.Entries) != defaultYouTubeRadioMaxEntries {
		t.Fatalf("expected Truncated with %d entries, got kind=%q comp=%q raw=%d len=%d", defaultYouTubeRadioMaxEntries, plTrunc.Kind, plTrunc.Completeness, plTrunc.RawEntryCount, len(plTrunc.Entries))
	}
}
