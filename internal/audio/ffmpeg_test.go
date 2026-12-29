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
