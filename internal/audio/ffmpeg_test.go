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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestFFmpegHelperProcess acts as a deterministic fake FFmpeg subprocess for unit tests.
func TestFFmpegHelperProcess(t *testing.T) {
	if os.Getenv("CADENCE_FFMPEG_HELPER") != "1" {
		return
	}
	mode := os.Getenv("CADENCE_FFMPEG_MODE")
	switch mode {
	case "frames":
		// Emit 1.5 aligned frames in irregular chunks: 3840 + 1920 bytes = 5760 bytes.
		part1 := bytes.Repeat([]byte{0x11}, 1000)
		part2 := bytes.Repeat([]byte{0x11}, PCMFrameBytes-1000)
		part3 := bytes.Repeat([]byte{0x22}, 1920)
		_, _ = os.Stdout.Write(part1)
		_, _ = os.Stdout.Write(part2)
		_, _ = os.Stdout.Write(part3)
		os.Exit(0)
	case "unaligned":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x33}, PCMFrameBytes+3))
		os.Exit(0)
	case "fail_stderr":
		_, _ = os.Stderr.Write(bytes.Repeat([]byte("E"), 6000))
		os.Exit(2)
	case "block":
		// Emit 1 frame, then block until killed by Close().
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x44}, PCMFrameBytes))
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x55}, PCMFrameBytes))
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x66}, PCMFrameBytes))
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x77}, PCMFrameBytes))
		select {}
	case "pipe_echo":
		// Copy stdin directly to stdout incrementally to simulate pipe decoding.
		buf := make([]byte, PCMFrameBytes)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				_, _ = os.Stdout.Write(buf[:n])
			}
			if err != nil {
				break
			}
		}
		os.Exit(0)
	case "pipe_early_exit":
		_, _ = os.Stderr.WriteString("invalid stream header")
		os.Exit(2)
	case "url_ok":
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x51}, PCMFrameBytes))
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{0x52}, PCMFrameBytes))
		select {}
	case "url_http_403":
		_, _ = os.Stderr.WriteString("https://cdn.example.invalid/audio.webm?sig=synthetic-secret: Server returned 403 Forbidden (HeaderValSecret)")
		os.Exit(1)
	case "url_empty":
		os.Exit(0)
	case "url_stall":
		select {}
	default:
		os.Exit(1)
	}
}

func helperCmdFactory(mode string) func(ctx context.Context, name string, args ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		cs := append([]string{"-test.run=^TestFFmpegHelperProcess$", "--"}, args...)
		cmd := exec.CommandContext(ctx, os.Args[0], cs...)
		cmd.Env = append(os.Environ(),
			"CADENCE_FFMPEG_HELPER=1",
			"CADENCE_FFMPEG_MODE="+mode,
		)
		return cmd
	}
}

func TestResolveMediaPathContainmentAndSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	sub := filepath.Join(root, "album")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	validFile := filepath.Join(sub, "track.mp3")
	if err := os.WriteFile(validFile, []byte("audio"), 0o644); err != nil {
		t.Fatalf("WriteFile(valid): %v", err)
	}
	outsideFile := filepath.Join(outside, "secret.mp3")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o644); err != nil {
		t.Fatalf("WriteFile(outside): %v", err)
	}
	escapeLink := filepath.Join(root, "escape.mp3")
	if err := os.Symlink(outsideFile, escapeLink); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	got, err := ResolveMediaPath(root, filepath.Join("album", "track.mp3"))
	if err != nil {
		t.Fatalf("ResolveMediaPath(valid) error: %v", err)
	}
	if !strings.HasSuffix(got, filepath.Join("album", "track.mp3")) {
		t.Fatalf("ResolveMediaPath(valid) = %q", got)
	}

	cases := []struct {
		name string
		path string
	}{
		{"empty", ""},
		{"null_byte", "track\x00.mp3"},
		{"absolute", validFile},
		{"dot", "."},
		{"traversal", filepath.Join("..", filepath.Base(outside), "secret.mp3")},
		{"directory", "album"},
		{"missing", "missing.mp3"},
		{"symlink_escape", "escape.mp3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ResolveMediaPath(root, tc.path); !errors.Is(err, ErrInvalidMediaPath) {
				t.Fatalf("ResolveMediaPath(%q) = %v, want ErrInvalidMediaPath", tc.path, err)
			}
		})
	}
}

func TestFFmpegPCMSourceFramingPaddingAndEncoderIntegration(t *testing.T) {
	root := t.TempDir()
	mediaFile := filepath.Join(root, "song.wav")
	if err := os.WriteFile(mediaFile, []byte("stub"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	src, err := NewFFmpegPCMSource(context.Background(), mediaFile, FFmpegOptions{
		cmdFn: helperCmdFactory("frames"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPCMSource() error: %v", err)
	}
	defer func() { _ = src.Close() }()

	f1, err := src.NextPCMFrame(context.Background())
	if err != nil {
		t.Fatalf("NextPCMFrame(1) error: %v", err)
	}
	if len(f1) != PCMFrameBytes || !bytes.Equal(f1, bytes.Repeat([]byte{0x11}, PCMFrameBytes)) {
		t.Fatalf("frame 1 mismatch (len=%d)", len(f1))
	}

	f2, err := src.NextPCMFrame(context.Background())
	if err != nil {
		t.Fatalf("NextPCMFrame(2) error: %v", err)
	}
	if len(f2) != PCMFrameBytes {
		t.Fatalf("frame 2 len = %d, want %d", len(f2), PCMFrameBytes)
	}
	if !bytes.Equal(f2[:1920], bytes.Repeat([]byte{0x22}, 1920)) || !bytes.Equal(f2[1920:], make([]byte, PCMFrameBytes-1920)) {
		t.Fatalf("frame 2 zero-padding mismatch")
	}

	if _, err := src.NextPCMFrame(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("NextPCMFrame(3) = %v, want io.EOF", err)
	}

	// Verify PCMEncoderSource integration with FFmpegPCMSource.
	pcm2, err := NewFFmpegPCMSource(context.Background(), mediaFile, FFmpegOptions{
		cmdFn: helperCmdFactory("frames"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPCMSource(enc) error: %v", err)
	}
	enc, err := NewPCMEncoderSource(pcm2, PCMEncoderOptions{})
	if err != nil {
		_ = pcm2.Close()
		t.Fatalf("NewPCMEncoderSource() error: %v", err)
	}
	defer func() { _ = enc.Close() }()

	for i := 0; i < 2; i++ {
		pkt, err := enc.NextFrame(context.Background())
		if err != nil {
			t.Fatalf("enc.NextFrame(%d) error: %v", i, err)
		}
		if len(pkt) == 0 {
			t.Fatalf("enc.NextFrame(%d) returned empty packet", i)
		}
	}
	if _, err := enc.NextFrame(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("enc.NextFrame(EOF) = %v, want io.EOF", err)
	}
}

func TestFFmpegPCMSourceMalformedAndFailureModes(t *testing.T) {
	root := t.TempDir()
	mediaFile := filepath.Join(root, "bad.wav")
	if err := os.WriteFile(mediaFile, []byte("stub"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	t.Run("UnalignedTrailingBytes", func(t *testing.T) {
		src, err := NewFFmpegPCMSource(context.Background(), mediaFile, FFmpegOptions{
			cmdFn: helperCmdFactory("unaligned"),
		})
		if err != nil {
			t.Fatalf("NewFFmpegPCMSource() error: %v", err)
		}
		defer func() { _ = src.Close() }()

		if _, err := src.NextPCMFrame(context.Background()); err != nil {
			t.Fatalf("NextPCMFrame(1) error: %v", err)
		}
		if _, err := src.NextPCMFrame(context.Background()); !errors.Is(err, ErrMalformedPCM) {
			t.Fatalf("NextPCMFrame(2) = %v, want ErrMalformedPCM", err)
		}
	})

	t.Run("NonZeroExitWithBoundedStderr", func(t *testing.T) {
		src, err := NewFFmpegPCMSource(context.Background(), mediaFile, FFmpegOptions{
			cmdFn: helperCmdFactory("fail_stderr"),
		})
		if err != nil {
			t.Fatalf("NewFFmpegPCMSource() error: %v", err)
		}
		defer func() { _ = src.Close() }()

		_, err = src.NextPCMFrame(context.Background())
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("NextPCMFrame() = %v, want non-EOF failure", err)
		}
		if len(err.Error()) > maxFFmpegStderrBytes+256 {
			t.Fatalf("stderr error exceeded bounded size: %d", len(err.Error()))
		}
		if !strings.Contains(err.Error(), "EEEE") {
			t.Fatalf("expected stderr excerpt in %q", err.Error())
		}
	})
}

func TestFFmpegPCMSourcePauseCancelPreservesProcessAndCloseTerminates(t *testing.T) {
	root := t.TempDir()
	mediaFile := filepath.Join(root, "stream.wav")
	if err := os.WriteFile(mediaFile, []byte("stub"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Short startup context must not kill the subprocess after NewFFmpegPCMSource returns.
	startCtx, startCancel := context.WithCancel(context.Background())
	src, err := NewFFmpegPCMSource(startCtx, mediaFile, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("block"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPCMSource() error: %v", err)
	}
	startCancel()

	f1, err := src.NextPCMFrame(context.Background())
	if err != nil || f1[0] != 0x44 {
		t.Fatalf("frame 1 = (%v, %v), want 0x44/nil", f1[:1], err)
	}

	// Per-read context cancellation simulates AudioSender.PauseTransport and must preserve source.
	pauseCtx, pauseCancel := context.WithCancel(context.Background())
	pauseCancel()
	if _, err := src.NextPCMFrame(pauseCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("NextPCMFrame(canceled) = %v, want context.Canceled", err)
	}

	// Resuming with a fresh context reads subsequent frames from the same process.
	f2, err := src.NextPCMFrame(context.Background())
	if err != nil || f2[0] != 0x55 {
		t.Fatalf("frame 2 after pause = (%v, %v), want 0x55/nil", f2[:1], err)
	}

	// Close terminates the blocked subprocess idempotently and bounds subsequent reads.
	if err := src.Close(); err != nil {
		t.Fatalf("Close(1) error: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close(2) error: %v", err)
	}
	if _, err := src.NextPCMFrame(context.Background()); !errors.Is(err, ErrSourceClosed) {
		t.Fatalf("NextPCMFrame after Close = %v, want ErrSourceClosed", err)
	}
	_ = fmt.Sprint(strconv.Itoa(SampleRate))
}

type blockingReadCloser struct {
	mu          sync.Mutex
	readStarted chan struct{}
	startOnce   sync.Once
	closed      chan struct{}
	closeOnce   sync.Once
	closeCalls  atomic.Int32
	ignoreClose bool
	unblockCh   chan struct{}
	readErr     error
}

func newBlockingReadCloser(ignoreClose bool) *blockingReadCloser {
	return &blockingReadCloser{
		readStarted: make(chan struct{}),
		closed:      make(chan struct{}),
		ignoreClose: ignoreClose,
		unblockCh:   make(chan struct{}),
	}
}

func (b *blockingReadCloser) Read(_ []byte) (int, error) {
	b.startOnce.Do(func() { close(b.readStarted) })
	if b.ignoreClose {
		<-b.unblockCh
	} else {
		select {
		case <-b.closed:
		case <-b.unblockCh:
		}
	}
	b.mu.Lock()
	err := b.readErr
	b.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return 0, io.EOF
}

func (b *blockingReadCloser) Close() error {
	b.closeCalls.Add(1)
	b.closeOnce.Do(func() { close(b.closed) })
	return nil
}

type chunkedErrReader struct {
	chunks [][]byte
	idx    int
	err    error
	closed atomic.Bool
}

func (r *chunkedErrReader) Read(p []byte) (int, error) {
	if r.idx < len(r.chunks) {
		n := copy(p, r.chunks[r.idx])
		r.chunks[r.idx] = r.chunks[r.idx][n:]
		if len(r.chunks[r.idx]) == 0 {
			r.idx++
		}
		return n, nil
	}
	if r.err != nil {
		return 0, r.err
	}
	return 0, io.EOF
}

func (r *chunkedErrReader) Close() error {
	r.closed.Store(true)
	return nil
}

func TestFFmpegPipePCMSourceStreamingEOFErrorAndPauseResume(t *testing.T) {
	// 1. Nil input & canceled startup context close input cleanly.
	if _, err := NewFFmpegPipePCMSource(context.Background(), nil, FFmpegOptions{}); !errors.Is(err, ErrNilSource) {
		t.Fatalf("NewFFmpegPipePCMSource(nil) = %v, want ErrNilSource", err)
	}
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	inCanceled := &chunkedErrReader{}
	if _, err := NewFFmpegPipePCMSource(cctx, inCanceled, FFmpegOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewFFmpegPipePCMSource(canceled) = %v, want context.Canceled", err)
	}
	if !inCanceled.closed.Load() {
		t.Fatal("expected canceled startup to close input")
	}

	// 2. Irregular input chunks, clean EOF, and PCMEncoderSource integration.
	inValid := &chunkedErrReader{
		chunks: [][]byte{
			bytes.Repeat([]byte{0x11}, 1000),
			bytes.Repeat([]byte{0x11}, PCMFrameBytes-1000),
			bytes.Repeat([]byte{0x22}, PCMFrameBytes),
		},
	}
	src, err := NewFFmpegPipePCMSource(context.Background(), inValid, FFmpegOptions{
		cmdFn: helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource() error: %v", err)
	}
	enc, err := NewPCMEncoderSource(src, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource() error: %v", err)
	}
	pkt1, err := enc.NextFrame(context.Background())
	if err != nil || len(pkt1) == 0 {
		t.Fatalf("NextFrame(1) = (%d, %v)", len(pkt1), err)
	}
	// Per-call pause cancellation must NOT kill pipe source.
	pauseCtx, pauseCancel := context.WithCancel(context.Background())
	pauseCancel()
	if _, err := enc.NextFrame(pauseCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("NextFrame(paused) = %v, want context.Canceled", err)
	}
	pkt2, err := enc.NextFrame(context.Background())
	if err != nil || len(pkt2) == 0 {
		t.Fatalf("NextFrame(2 after pause) = (%d, %v)", len(pkt2), err)
	}
	if _, err := enc.NextFrame(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("NextFrame(EOF) = %v, want io.EOF", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("enc.Close() error: %v", err)
	}
	if !inValid.closed.Load() {
		t.Fatal("expected input to be closed after EOF/Close")
	}

	// 3. Input read failure surfaces error after buffered frames.
	wantReadErr := errors.New("upstream network reset")
	inFail := &chunkedErrReader{
		chunks: [][]byte{bytes.Repeat([]byte{0x33}, PCMFrameBytes)},
		err:    wantReadErr,
	}
	failSrc, err := NewFFmpegPipePCMSource(context.Background(), inFail, FFmpegOptions{
		cmdFn: helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(inFail) error: %v", err)
	}
	defer func() { _ = failSrc.Close() }()
	f, err := failSrc.NextPCMFrame(context.Background())
	if err != nil || len(f) != PCMFrameBytes {
		t.Fatalf("first frame before read failure = (%d, %v)", len(f), err)
	}
	if _, err := failSrc.NextPCMFrame(context.Background()); !errors.Is(err, wantReadErr) {
		t.Fatalf("NextPCMFrame after input failure = %v, want %v", err, wantReadErr)
	}

	// 4. Bounded buffering: slow consumer blocks pipe writer without unbounded memory growth.
	pr, pw := io.Pipe()
	bufSrc, err := NewFFmpegPipePCMSource(context.Background(), pr, FFmpegOptions{
		cmdFn: helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(io.Pipe) error: %v", err)
	}
	// Write enough frames to fill FFmpeg stdout pipe + frameCh; subsequent writes block until read or Close.
	writeDone := make(chan error, 1)
	go func() {
		frame := bytes.Repeat([]byte{0x55}, PCMFrameBytes)
		for i := 0; i < 64; i++ {
			if _, werr := pw.Write(frame); werr != nil {
				writeDone <- werr
				return
			}
		}
		writeDone <- nil
	}()
	// Read 1 frame to prove incremental streaming works, then Close() unblocks pw.Write cleanly.
	if _, err := bufSrc.NextPCMFrame(context.Background()); err != nil {
		t.Fatalf("bufSrc.NextPCMFrame error: %v", err)
	}
	if err := bufSrc.Close(); err != nil {
		t.Fatalf("bufSrc.Close() error: %v", err)
	}
	_ = pw.Close()
	<-writeDone
}

func TestFFmpegPipeEarlyExitParentCancelAndSharedDeadline(t *testing.T) {
	// 1. FFmpeg early exit while feedLoop is blocked in input.Read() must NOT deadlock.
	blk := newBlockingReadCloser(false)
	earlySrc, err := NewFFmpegPipePCMSource(context.Background(), blk, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("pipe_early_exit"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(early) error: %v", err)
	}
	_, err = earlySrc.NextPCMFrame(context.Background())
	if err == nil || !strings.Contains(err.Error(), "invalid stream header") {
		t.Fatalf("early exit NextPCMFrame = %v, want stderr 'invalid stream header'", err)
	}
	if blk.closeCalls.Load() != 1 {
		t.Fatalf("expected input closed once on early exit, got %d", blk.closeCalls.Load())
	}
	if cerr := earlySrc.Close(); cerr != nil {
		t.Fatalf("earlySrc.Close() = %v, want nil", cerr)
	}

	// 2. Parent context cancellation after startup terminates FFmpeg and closes input.
	parentCtx, parentCancel := context.WithCancel(context.Background())
	blkParent := newBlockingReadCloser(false)
	pSrc, err := NewFFmpegPipePCMSource(parentCtx, blkParent, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(parent) error: %v", err)
	}
	<-blkParent.readStarted
	parentCancel()
	if _, err := pSrc.NextPCMFrame(context.Background()); !errors.Is(err, ErrSourceClosed) {
		t.Fatalf("NextPCMFrame after parent cancel = %v, want ErrSourceClosed", err)
	}
	if blkParent.closeCalls.Load() != 1 {
		t.Fatalf("expected input closed on parent cancel, got %d", blkParent.closeCalls.Load())
	}
	_ = pSrc.Close()

	// 3. Close racing with NextPCMFrame.
	blkRace := newBlockingReadCloser(false)
	rSrc, err := NewFFmpegPipePCMSource(context.Background(), blkRace, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(race) error: %v", err)
	}
	<-blkRace.readStarted
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = rSrc.NextPCMFrame(context.Background())
	}()
	go func() {
		defer wg.Done()
		_ = rSrc.Close()
	}()
	wg.Wait()

	// 4. Shared shutdown deadline + repeated Close() after timeout + late feedErr write under -race.
	const timeout = 60 * time.Millisecond
	blkUncoop := newBlockingReadCloser(true) // Read() ignores Close()!
	blkUncoop.readErr = errors.New("late input failure")
	tSrc, err := NewFFmpegPipePCMSource(context.Background(), blkUncoop, FFmpegOptions{
		CloseTimeout: timeout,
		cmdFn:        helperCmdFactory("pipe_echo"),
	})
	if err != nil {
		t.Fatalf("NewFFmpegPipePCMSource(timeout) error: %v", err)
	}
	<-blkUncoop.readStarted

	start := time.Now()
	err1 := tSrc.Close()
	elapsed := time.Since(start)
	if !errors.Is(err1, ErrDecoderCloseTimeout) {
		t.Fatalf("Close(1) = %v, want ErrDecoderCloseTimeout", err1)
	}
	// Shared deadline must not wait 2 * timeout.
	if elapsed > 3*timeout {
		t.Fatalf("Close() took %s, expected near single shared deadline %s", elapsed, timeout)
	}
	// Repeated Close() must return the exact same stored ErrDecoderCloseTimeout.
	if err2 := tSrc.Close(); !errors.Is(err2, ErrDecoderCloseTimeout) {
		t.Fatalf("Close(2) = %v, want ErrDecoderCloseTimeout", err2)
	}
	// Unblock late feedLoop write to verify race-free feedErr under -race.
	close(blkUncoop.unblockCh)
	<-tSrc.feedDone
}

func TestNewFFmpegURLPCMSourceLifecycleAndRedaction(t *testing.T) {
	stream := &YouTubeStreamInfo{
		URL:      "https://cdn.example.invalid/audio.webm?sig=synthetic-secret",
		Protocol: "https",
		Ext:      "webm",
		HTTPHeaders: map[string]string{
			"User-Agent": "HeaderValSecret",
			"Accept":     "*/*",
		},
		ResolvedAt: time.Now(),
	}

	// 1. Valid direct URL waits for first PCM frame, preserves it for NextPCMFrame, and outlives openCtx.
	var capturedArgs []string
	openCtx, openCancel := context.WithTimeout(context.Background(), 2*time.Second)
	src, err := NewFFmpegURLPCMSource(openCtx, stream, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			capturedArgs = append([]string(nil), args...)
			return helperCmdFactory("url_ok")(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("NewFFmpegURLPCMSource(ok) error: %v", err)
	}
	openCancel() // Canceling openCtx after readiness must not terminate active playback.

	var foundHeaders, foundURL bool
	for i := 0; i < len(capturedArgs)-1; i++ {
		if capturedArgs[i] == "-headers" {
			foundHeaders = true
			if capturedArgs[i+1] != "Accept: */*\r\nUser-Agent: HeaderValSecret\r\n" {
				t.Fatalf("unexpected -headers arg: %q", capturedArgs[i+1])
			}
		}
		if capturedArgs[i] == "-i" && capturedArgs[i+1] == stream.URL {
			foundURL = true
		}
	}
	if !foundHeaders || !foundURL {
		t.Fatalf("missing expected -headers or -i URL in args: %v", capturedArgs)
	}

	f1, err := src.NextPCMFrame(context.Background())
	if err != nil || len(f1) != PCMFrameBytes || f1[0] != 0x51 {
		t.Fatalf("first NextPCMFrame = (%d, %v, 0x%x), want prefetched 0x51", len(f1), err, f1[0])
	}
	f2, err := src.NextPCMFrame(context.Background())
	if err != nil || len(f2) != PCMFrameBytes || f2[0] != 0x52 {
		t.Fatalf("second NextPCMFrame = (%d, %v, 0x%x), want 0x52", len(f2), err, f2[0])
	}
	if err := src.Close(); err != nil {
		t.Fatalf("src.Close() error: %v", err)
	}

	// 2. HTTP 403 / early exit before first frame fails, redacts URL/header secrets, and reaps process.
	_, err = NewFFmpegURLPCMSource(context.Background(), stream, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("url_http_403"),
	})
	if err == nil {
		t.Fatal("expected error for url_http_403")
	}
	if strings.Contains(err.Error(), "synthetic-secret") || strings.Contains(err.Error(), "HeaderValSecret") {
		t.Fatalf("error leaked secret URL or header value: %v", err)
	}

	// 3. Empty output before first frame returns ErrUnexpectedEOF.
	if _, err := NewFFmpegURLPCMSource(context.Background(), stream, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("url_empty"),
	}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("NewFFmpegURLPCMSource(empty) = %v, want io.ErrUnexpectedEOF", err)
	}

	// 4. Caller cancellation / timeout during startup stall aborts and reaps cleanly.
	stallCtx, stallCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer stallCancel()
	if _, err := NewFFmpegURLPCMSource(stallCtx, stream, FFmpegOptions{
		CloseTimeout: time.Second,
		cmdFn:        helperCmdFactory("url_stall"),
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewFFmpegURLPCMSource(stall) = %v, want context.DeadlineExceeded", err)
	}
}
