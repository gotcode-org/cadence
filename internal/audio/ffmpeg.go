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
	"time"
)

const (
	// DefaultFFmpegBinary is the default FFmpeg executable name resolved via PATH.
	DefaultFFmpegBinary = "ffmpeg"
	// DefaultFFmpegCloseTimeout bounds FFmpeg process termination and reader exit on Close.
	DefaultFFmpegCloseTimeout = 2 * time.Second

	defaultFFmpegFrameBuffer = 2
	maxFFmpegStderrBytes     = 4096
)

var (
	// ErrInvalidMediaPath indicates a media path is empty, malformed, missing, or escapes the media root.
	ErrInvalidMediaPath = errors.New("audio: invalid media path")
	// ErrMalformedPCM indicates an FFmpeg stream ended with an unaligned partial PCM sample.
	ErrMalformedPCM = errors.New("audio: malformed PCM stream")
	// ErrDecoderCloseTimeout indicates FFmpeg did not exit within CloseTimeout during Close.
	ErrDecoderCloseTimeout = errors.New("audio: decoder close timed out")
)

// ======================================================================================
// ResolveMediaPath
// ======================================================================================
// ResolveMediaPath validates relPath against rootDir, resolving symlinks and rejecting
// empty paths, absolute paths, directory targets, and escapes outside rootDir.
func ResolveMediaPath(rootDir, relPath string) (string, error) {
	if strings.TrimSpace(rootDir) == "" || strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: root and relative path are required", ErrInvalidMediaPath)
	}
	if strings.ContainsRune(rootDir, '\x00') || strings.ContainsRune(relPath, '\x00') {
		return "", fmt.Errorf("%w: null byte in path", ErrInvalidMediaPath)
	}
	if filepath.IsAbs(relPath) {
		return "", fmt.Errorf("%w: absolute paths are not allowed", ErrInvalidMediaPath)
	}

	evalRoot, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve media root: %w", ErrInvalidMediaPath, err)
	}
	rootInfo, err := os.Stat(evalRoot)
	if err != nil {
		return "", fmt.Errorf("%w: stat media root: %w", ErrInvalidMediaPath, err)
	}
	if !rootInfo.IsDir() {
		return "", fmt.Errorf("%w: media root is not a directory", ErrInvalidMediaPath)
	}

	cleaned := filepath.Clean(relPath)
	joined := filepath.Join(evalRoot, cleaned)
	evalTarget, err := filepath.EvalSymlinks(joined)
	if err != nil {
		return "", fmt.Errorf("%w: resolve target: %w", ErrInvalidMediaPath, err)
	}

	rel, err := filepath.Rel(evalRoot, evalTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: path escapes media root", ErrInvalidMediaPath)
	}

	info, err := os.Stat(evalTarget)
	if err != nil {
		return "", fmt.Errorf("%w: stat target: %w", ErrInvalidMediaPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: target is not a regular file", ErrInvalidMediaPath)
	}
	return evalTarget, nil
}

// ======================================================================================
// FFmpegOptions
// ======================================================================================
// FFmpegOptions configures an FFmpegPCMSource.
type FFmpegOptions struct {
	BinaryPath   string
	CloseTimeout time.Duration

	// Deterministic test seam for subprocess creation.
	cmdFn func(ctx context.Context, name string, args ...string) *exec.Cmd
}

type limitedBuffer struct {
	mu  sync.Mutex
	max int
	buf bytes.Buffer
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.max > 0 && b.buf.Len() < b.max {
		rem := b.max - b.buf.Len()
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	s := strings.TrimSpace(b.buf.String())
	b.mu.Unlock()
	return s
}

// ======================================================================================
// FFmpegPCMSource
// ======================================================================================
// FFmpegPCMSource decodes a local audio file via an external FFmpeg subprocess into
// owned 48 kHz stereo s16le 20 ms PCM frames (PCMFrameBytes bytes).
//
// Ownership and Lifecycle:
//
// The subprocess is owned by an internal process context canceled only by Close(),
// allowing per-read NextPCMFrame(ctx) cancellation during transport pauses without
// terminating the decoder.
type FFmpegPCMSource struct {
	procCtx      context.Context
	procCancel   context.CancelFunc
	closeTimeout time.Duration

	frameCh    chan []byte
	closedCh   chan struct{}
	readerDone chan struct{}
	termErr    error

	closeOnce sync.Once
	closeErr  error
}

var _ PCMFrameSource = (*FFmpegPCMSource)(nil)

// NewFFmpegPCMSource validates path and starts an FFmpeg subprocess decoding it to PCM.
func NewFFmpegPCMSource(ctx context.Context, path string, opts FFmpegOptions) (*FFmpegPCMSource, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(path) == "" || strings.ContainsRune(path, '\x00') {
		return nil, fmt.Errorf("%w: invalid file path", ErrInvalidMediaPath)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMediaPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: target is not a regular file", ErrInvalidMediaPath)
	}

	bin := strings.TrimSpace(opts.BinaryPath)
	if bin == "" {
		bin = DefaultFFmpegBinary
	}
	closeTimeout := opts.CloseTimeout
	if closeTimeout < 0 {
		return nil, fmt.Errorf("audio: invalid close timeout %s", closeTimeout)
	}
	if closeTimeout == 0 {
		closeTimeout = DefaultFFmpegCloseTimeout
	}
	cmdFn := opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}

	procCtx, procCancel := context.WithCancel(context.Background())
	cmd := cmdFn(
		procCtx,
		bin,
		"-nostdin",
		"-hide_banner",
		"-loglevel", "error",
		"-i", path,
		"-f", "s16le",
		"-ar", strconv.Itoa(SampleRate),
		"-ac", strconv.Itoa(Channels),
		"pipe:1",
	)
	cmd.WaitDelay = closeTimeout

	stderr := &limitedBuffer{max: maxFFmpegStderrBytes}
	cmd.Stderr = stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		procCancel()
		return nil, fmt.Errorf("create ffmpeg stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		procCancel()
		return nil, fmt.Errorf("start ffmpeg: %w", err)
	}

	src := &FFmpegPCMSource{
		procCtx:      procCtx,
		procCancel:   procCancel,
		closeTimeout: closeTimeout,
		frameCh:      make(chan []byte, defaultFFmpegFrameBuffer),
		closedCh:     make(chan struct{}),
		readerDone:   make(chan struct{}),
	}
	go src.readLoop(cmd, stdout, stderr)
	return src, nil
}

func (s *FFmpegPCMSource) readLoop(cmd *exec.Cmd, stdout io.ReadCloser, stderr *limitedBuffer) {
	defer close(s.readerDone)
	defer close(s.frameCh)

	const sampleAlign = Channels * BytesPerSample
	var readErr error

	for {
		buf := make([]byte, PCMFrameBytes)
		n, err := io.ReadFull(stdout, buf)
		if err == nil {
			select {
			case s.frameCh <- buf:
			case <-s.procCtx.Done():
				goto waitProc
			}
			continue
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			if n%sampleAlign != 0 {
				readErr = fmt.Errorf("%w: %d trailing unaligned bytes", ErrMalformedPCM, n)
				break
			}
			if n > 0 {
				select {
				case s.frameCh <- buf:
				case <-s.procCtx.Done():
				}
			}
			break
		}
		readErr = fmt.Errorf("read ffmpeg stdout: %w", err)
		break
	}

waitProc:
	waitErr := cmd.Wait()
	if s.procCtx.Err() != nil {
		s.termErr = ErrSourceClosed
		return
	}
	if readErr != nil {
		if waitErr != nil {
			s.termErr = fmt.Errorf("%w (exit: %w; stderr: %s)", readErr, waitErr, stderr.String())
			return
		}
		s.termErr = readErr
		return
	}
	if waitErr != nil {
		msg := stderr.String()
		if msg != "" {
			s.termErr = fmt.Errorf("ffmpeg failed: %w: %s", waitErr, msg)
		} else {
			s.termErr = fmt.Errorf("ffmpeg failed: %w", waitErr)
		}
	}
}

// NextPCMFrame returns the next owned 20 ms PCM frame, io.EOF at clean stream end,
// ctx.Err() if ctx is canceled, or ErrSourceClosed after Close.
func (s *FFmpegPCMSource) NextPCMFrame(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-s.closedCh:
		return nil, ErrSourceClosed
	default:
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.closedCh:
		return nil, ErrSourceClosed
	case frame, ok := <-s.frameCh:
		if !ok {
			if s.termErr != nil {
				return nil, s.termErr
			}
			return nil, io.EOF
		}
		return frame, nil
	}
}

// Close terminates the FFmpeg subprocess and waits boundedly for reader exit.
func (s *FFmpegPCMSource) Close() error {
	s.closeOnce.Do(func() {
		close(s.closedCh)
		s.procCancel()

		timer := time.NewTimer(s.closeTimeout)
		defer timer.Stop()
		select {
		case <-s.readerDone:
		case <-timer.C:
			s.closeErr = ErrDecoderCloseTimeout
		}
	})
	return s.closeErr
}
