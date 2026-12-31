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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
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
// FFmpegPCMSource decodes a local audio file or piped audio stream via an external
// FFmpeg subprocess into owned 48 kHz stereo s16le 20 ms PCM frames (PCMFrameBytes bytes).
//
// Ownership and Lifecycle:
//
// The subprocess is owned by an internal process context canceled by Close() or
// (for pipe sources) cancellation of the parent lifetime context, allowing per-read
// NextPCMFrame(ctx) cancellation during transport pauses without terminating the decoder.
type FFmpegPCMSource struct {
	procCtx         context.Context
	procCancel      context.CancelFunc
	stopParentWatch func() bool
	closeTimeout    time.Duration

	input          io.ReadCloser
	closeInputOnce sync.Once
	feedDone       chan struct{}
	feedMu         sync.Mutex
	feedErr        error

	frameCh         chan []byte
	closedCh        chan struct{}
	readerDone      chan struct{}
	termErr         error
	prefetchMu      sync.Mutex
	prefetchedFrame []byte

	closeOnce sync.Once
	closeErr  error
}

var _ PCMFrameSource = (*FFmpegPCMSource)(nil)

func (s *FFmpegPCMSource) closeInput() {
	if s.input == nil {
		return
	}
	s.closeInputOnce.Do(func() {
		_ = s.input.Close()
	})
}

// NewFFmpegPCMSource validates path and starts an FFmpeg subprocess decoding it to PCM.
// The subprocess outlives open ctx and remains active until Close().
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
	return startFFmpegSource(ctx, context.Background(), path, nil, opts)
}

// NewFFmpegPipePCMSource takes ownership of input and starts an FFmpeg subprocess
// decoding the streamed input on stdin into 20 ms PCM frames.
// Canceling ctx terminates the source and closes input; per-call NextPCMFrame(ctx)
// cancellation only cancels that read call (supporting pause/resume).
func NewFFmpegPipePCMSource(ctx context.Context, input io.ReadCloser, opts FFmpegOptions) (*FFmpegPCMSource, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		if input != nil {
			_ = input.Close()
		}
		return nil, err
	}
	if input == nil {
		return nil, ErrNilSource
	}
	return startFFmpegSource(ctx, ctx, "", input, opts)
}

// NewFFmpegURLPCMSource opens a validated progressive HTTPS audio stream directly
// with FFmpeg, waiting under openCtx for the first decoded PCM frame before returning.
// After returning, the FFmpeg process outlives openCtx and runs until Close().
func NewFFmpegURLPCMSource(openCtx context.Context, stream *YouTubeStreamInfo, opts FFmpegOptions) (*FFmpegPCMSource, error) {
	if openCtx == nil {
		openCtx = context.Background()
	}
	if err := openCtx.Err(); err != nil {
		return nil, err
	}
	if stream == nil {
		return nil, fmt.Errorf("%w: nil stream info", ErrInvalidMediaPath)
	}
	rawURL := strings.TrimSpace(stream.URL)
	if rawURL == "" || strings.ContainsAny(rawURL, "\x00\r\n \t") {
		return nil, fmt.Errorf("%w: invalid stream url", ErrInvalidMediaPath)
	}
	if !strings.EqualFold(strings.TrimSpace(stream.Protocol), "https") {
		return nil, fmt.Errorf("%w: unsupported stream protocol", ErrInvalidMediaPath)
	}
	u, err := url.Parse(rawURL)
	if err != nil || u == nil || !strings.EqualFold(u.Scheme, "https") || u.User != nil || strings.TrimSpace(u.Hostname()) == "" {
		return nil, fmt.Errorf("%w: invalid https stream url", ErrInvalidMediaPath)
	}
	hdrs, err := formatFFmpegHeaders(stream.HTTPHeaders)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidMediaPath, err)
	}

	args := []string{
		"-nostdin",
		"-hide_banner",
		"-loglevel", "error",
		"-reconnect", "1",
		"-reconnect_streamed", "1",
		"-reconnect_delay_max", "5",
		"-rw_timeout", "2000000",
	}
	if hdrs != "" {
		args = append(args, "-headers", hdrs)
	}
	args = append(args,
		"-i", rawURL,
		"-f", "s16le",
		"-ar", strconv.Itoa(SampleRate),
		"-ac", strconv.Itoa(Channels),
		"pipe:1",
	)

	src, err := startFFmpegArgs(openCtx, context.Background(), args, nil, opts)
	if err != nil {
		return nil, redactStreamSecrets(err, rawURL, stream.HTTPHeaders)
	}

	select {
	case <-openCtx.Done():
		_ = src.Close()
		return nil, openCtx.Err()
	case frame, ok := <-src.frameCh:
		if !ok {
			termErr := src.termErr
			_ = src.Close()
			if termErr != nil {
				return nil, redactStreamSecrets(termErr, rawURL, stream.HTTPHeaders)
			}
			return nil, io.ErrUnexpectedEOF
		}
		src.prefetchedFrame = frame
		return src, nil
	}
}

func formatFFmpegHeaders(headers map[string]string) (string, error) {
	if len(headers) == 0 {
		return "", nil
	}
	keys := make([]string, 0, len(headers))
	for k, v := range headers {
		cleanK := strings.TrimSpace(k)
		if cleanK == "" || strings.ContainsAny(cleanK, "\x00\r\n: \t") || strings.ContainsAny(v, "\x00\r\n") {
			return "", errors.New("invalid http header")
		}
		keys = append(keys, cleanK)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteString(": ")
		b.WriteString(headers[k])
		b.WriteString("\r\n")
	}
	return b.String(), nil
}

func redactStreamSecrets(err error, rawURL string, headers map[string]string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if rawURL != "" {
		msg = strings.ReplaceAll(msg, rawURL, "[redacted-url]")
	}
	for _, v := range headers {
		if v != "" {
			msg = strings.ReplaceAll(msg, v, "[redacted-header]")
		}
	}
	return errors.New(msg)
}

func startFFmpegSource(openCtx, lifetimeCtx context.Context, inputPath string, input io.ReadCloser, opts FFmpegOptions) (*FFmpegPCMSource, error) {
	if openCtx == nil {
		openCtx = context.Background()
	}
	if lifetimeCtx == nil {
		lifetimeCtx = context.Background()
	}
	closeOnErr := func() {
		if input != nil {
			_ = input.Close()
		}
	}
	if err := openCtx.Err(); err != nil {
		closeOnErr()
		return nil, err
	}
	if err := lifetimeCtx.Err(); err != nil {
		closeOnErr()
		return nil, err
	}

	bin := strings.TrimSpace(opts.BinaryPath)
	if bin == "" {
		bin = DefaultFFmpegBinary
	}
	closeTimeout := opts.CloseTimeout
	if closeTimeout < 0 {
		closeOnErr()
		return nil, fmt.Errorf("audio: invalid close timeout %s", closeTimeout)
	}
	if closeTimeout == 0 {
		closeTimeout = DefaultFFmpegCloseTimeout
	}
	cmdFn := opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}

	var args []string
	if input != nil {
		args = []string{
			"-hide_banner",
			"-loglevel", "error",
			"-i", "pipe:0",
			"-f", "s16le",
			"-ar", strconv.Itoa(SampleRate),
			"-ac", strconv.Itoa(Channels),
			"pipe:1",
		}
	} else {
		args = []string{
			"-nostdin",
			"-hide_banner",
			"-loglevel", "error",
			"-i", inputPath,
			"-f", "s16le",
			"-ar", strconv.Itoa(SampleRate),
			"-ac", strconv.Itoa(Channels),
			"pipe:1",
		}
	}
	return startFFmpegArgs(openCtx, lifetimeCtx, args, input, opts)
}

func startFFmpegArgs(openCtx, lifetimeCtx context.Context, args []string, input io.ReadCloser, opts FFmpegOptions) (*FFmpegPCMSource, error) {
	if openCtx == nil {
		openCtx = context.Background()
	}
	if lifetimeCtx == nil {
		lifetimeCtx = context.Background()
	}
	closeOnErr := func() {
		if input != nil {
			_ = input.Close()
		}
	}
	if err := openCtx.Err(); err != nil {
		closeOnErr()
		return nil, err
	}
	if err := lifetimeCtx.Err(); err != nil {
		closeOnErr()
		return nil, err
	}

	bin := strings.TrimSpace(opts.BinaryPath)
	if bin == "" {
		bin = DefaultFFmpegBinary
	}
	closeTimeout := opts.CloseTimeout
	if closeTimeout < 0 {
		closeOnErr()
		return nil, fmt.Errorf("audio: invalid close timeout %s", closeTimeout)
	}
	if closeTimeout == 0 {
		closeTimeout = DefaultFFmpegCloseTimeout
	}
	cmdFn := opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}

	procCtx, procCancel := context.WithCancel(lifetimeCtx)
	cmd := cmdFn(procCtx, bin, args...)
	cmd.WaitDelay = closeTimeout

	stderr := &limitedBuffer{max: maxFFmpegStderrBytes}
	cmd.Stderr = stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		procCancel()
		closeOnErr()
		return nil, fmt.Errorf("create ffmpeg stdout pipe: %w", err)
	}

	var stdin io.WriteCloser
	if input != nil {
		stdin, err = cmd.StdinPipe()
		if err != nil {
			procCancel()
			closeOnErr()
			return nil, fmt.Errorf("create ffmpeg stdin pipe: %w", err)
		}
	}

	if err := cmd.Start(); err != nil {
		procCancel()
		closeOnErr()
		return nil, fmt.Errorf("start ffmpeg: %w", err)
	}

	src := &FFmpegPCMSource{
		procCtx:      procCtx,
		procCancel:   procCancel,
		closeTimeout: closeTimeout,
		input:        input,
		frameCh:      make(chan []byte, defaultFFmpegFrameBuffer),
		closedCh:     make(chan struct{}),
		readerDone:   make(chan struct{}),
	}
	if input != nil {
		src.feedDone = make(chan struct{})
		go src.feedLoop(stdin)
	}
	src.stopParentWatch = context.AfterFunc(lifetimeCtx, func() {
		_ = src.Close()
	})
	go src.readLoop(cmd, stdout, stderr)
	return src, nil
}

func (s *FFmpegPCMSource) feedLoop(stdin io.WriteCloser) {
	defer close(s.feedDone)
	defer s.closeInput()
	defer func() { _ = stdin.Close() }()

	_, err := io.Copy(stdin, s.input)
	if err != nil && s.procCtx.Err() == nil {
		s.feedMu.Lock()
		s.feedErr = err
		s.feedMu.Unlock()
	}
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
	// Interrupt feedLoop if FFmpeg exited early while input.Read() is blocked.
	s.closeInput()
	if s.feedDone != nil {
		timer := time.NewTimer(s.closeTimeout)
		select {
		case <-s.feedDone:
		case <-timer.C:
		}
		timer.Stop()
	}

	if s.procCtx.Err() != nil {
		s.termErr = ErrSourceClosed
		return
	}

	s.feedMu.Lock()
	fErr := s.feedErr
	s.feedMu.Unlock()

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
		switch {
		case fErr != nil && msg != "":
			s.termErr = fmt.Errorf("ffmpeg failed (input: %w): %w: %s", fErr, waitErr, msg)
		case fErr != nil:
			s.termErr = fmt.Errorf("ffmpeg failed (input: %w): %w", fErr, waitErr)
		case msg != "":
			s.termErr = fmt.Errorf("ffmpeg failed: %w: %s", waitErr, msg)
		default:
			s.termErr = fmt.Errorf("ffmpeg failed: %w", waitErr)
		}
		return
	}
	if fErr != nil {
		s.termErr = fmt.Errorf("read media input: %w", fErr)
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

	s.prefetchMu.Lock()
	if len(s.prefetchedFrame) > 0 {
		frame := s.prefetchedFrame
		s.prefetchedFrame = nil
		s.prefetchMu.Unlock()
		return frame, nil
	}
	s.prefetchMu.Unlock()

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

// Close terminates the FFmpeg subprocess and waits boundedly for reader and feeder exit
// using one shared shutdown deadline.
func (s *FFmpegPCMSource) Close() error {
	s.closeOnce.Do(func() {
		if s.stopParentWatch != nil {
			s.stopParentWatch()
		}
		s.procCancel()
		s.closeInput()
		close(s.closedCh)

		timer := time.NewTimer(s.closeTimeout)
		defer timer.Stop()

		select {
		case <-s.readerDone:
		case <-timer.C:
			s.closeErr = ErrDecoderCloseTimeout
			return
		}
		if s.feedDone != nil {
			select {
			case <-s.feedDone:
			case <-timer.C:
				s.closeErr = ErrDecoderCloseTimeout
			}
		}
	})
	return s.closeErr
}
