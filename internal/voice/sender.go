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

package voice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
)

const (
	// DefaultFrameInterval is the fixed 20 ms Discord voice pacing interval.
	DefaultFrameInterval = audio.FrameDuration
	// DefaultResyncThreshold bounds lateness before the pacer resynchronizes without bursting.
	DefaultResyncThreshold = 3 * DefaultFrameInterval
	// DefaultSilenceTrailFrames is the number of 20 ms silence frames sent after speech stops.
	DefaultSilenceTrailFrames = 5
	// DefaultSpeakTimeout bounds speaking-flag gateway updates.
	DefaultSpeakTimeout = time.Second
)

var (
	// ErrAlreadyStarted indicates Start was called more than once on an AudioSender.
	ErrAlreadyStarted = errors.New("voice: audio sender already started")
	// ErrSenderClosed indicates an operation was attempted on a closed AudioSender.
	ErrSenderClosed = errors.New("voice: audio sender closed")
	// ErrSenderNotStarted indicates an operation was attempted before Start.
	ErrSenderNotStarted = errors.New("voice: audio sender not started")
	// ErrPauseTimeout indicates PauseTransport expired before the sender became quiescent.
	ErrPauseTimeout = errors.New("voice: pause transport timed out")
	// ErrSenderNotQuiescent indicates ResumeTransport was attempted before quiescence was verified.
	ErrSenderNotQuiescent = errors.New("voice: audio sender not quiescent")
	// ErrSenderShutdownTimeout indicates WaitClosed expired before the sender loop exited.
	ErrSenderShutdownTimeout = errors.New("voice: audio sender shutdown timed out")
	// ErrEmptyAudioFrame indicates a TrackSource returned an empty packet without an error.
	ErrEmptyAudioFrame = errors.New("voice: empty audio frame")
)

// TrackFirstFrameFunc is invoked outside AudioSender locks when a TrackSource transmits
// its first Opus packet to the voice transport.
type TrackFirstFrameFunc func(guildID snowflake.ID, trackID uint64, sourceGen uint64)

// TrackEndReason describes why an active TrackSource ended naturally.
type TrackEndReason uint8

const (
	// TrackEndEOF indicates the TrackSource reached io.EOF.
	TrackEndEOF TrackEndReason = iota + 1
	// TrackEndError indicates the TrackSource returned a non-EOF read error.
	TrackEndError
	// TrackEndEmptyFrame indicates the TrackSource returned an empty packet without an error.
	TrackEndEmptyFrame
)

// TrackEndedFunc is invoked outside AudioSender locks when an active TrackSource
// ends naturally (EOF, read error, or empty frame). Implementations must return
// promptly and must not block on AudioSender commands or FFmpeg startup.
type TrackEndedFunc func(guildID snowflake.ID, trackID uint64, reason TrackEndReason, err error)

func discordSilenceFrame() []byte {
	return []byte{0xF8, 0xFF, 0xFE}
}

// ======================================================================================
// SenderOptions
// ======================================================================================
// SenderOptions configures a persistent per-guild AudioSender.
type SenderOptions struct {
	GuildID            snowflake.ID
	Logger             *slog.Logger
	FrameInterval      time.Duration
	ResyncThreshold    time.Duration
	SilenceTrailFrames int
	SpeakTimeout       time.Duration

	// OnTrackEnded is invoked outside AudioSender locks when a TrackSource ends
	// naturally (EOF, read error, or empty frame). Callbacks must return promptly.
	OnTrackEnded TrackEndedFunc

	// OnFirstFrame is invoked outside AudioSender locks when a TrackSource
	// transmits its first Opus frame. Callbacks must return promptly.
	OnFirstFrame TrackFirstFrameFunc

	// Deterministic test hooks.
	nowFn func() time.Time
}

type senderCmd interface {
	isSenderCmd()
}

type sourceCmd struct {
	trackID  uint64
	src      audio.TrackSource
	clear    bool
	mu       sync.Mutex
	accepted bool
	canceled bool
	done     chan struct{}
	err      error
}

func (*sourceCmd) isSenderCmd() {}

type pauseCmd struct {
	ctx  context.Context
	done chan struct{}
	err  error
}

func (*pauseCmd) isSenderCmd() {}

type playbackPauseCmd struct {
	ctx  context.Context
	done chan struct{}
	err  error
}

func (*playbackPauseCmd) isSenderCmd() {}

// ======================================================================================
// AudioSender
// ======================================================================================
// AudioSender owns a single 20 ms pacing goroutine that pulls Opus packets from an
// owned audio.TrackSource and writes them through a SwitchableTransport.
type AudioSender struct {
	tr     *SwitchableTransport
	opts   SenderOptions
	logger *slog.Logger

	loopCtx    context.Context
	loopCancel context.CancelFunc
	doneCh     chan struct{}
	cmdCh      chan senderCmd
	wakeCh     chan struct{}

	mu                sync.Mutex
	started           bool
	closing           bool
	closed            bool
	transportPaused   bool
	playbackPaused    bool
	pendingSourceCmds int
	inRead            bool
	quiescent         bool
	pauseFaulted      bool
	resetTick         bool
	readCancel        context.CancelFunc
	err               error

	// Loop-private state (accessed solely by the pacing goroutine).
	source            audio.TrackSource
	sourceID          uint64
	sourceGen         uint64
	nextFallbackGen   uint64
	stashedFrame      []byte
	speaking          bool
	spokenEpoch       uint64
	nextTick          time.Time
	firstFrameLogged      bool
	daveWaitingLogged     bool
	daveReadyLogged       bool
	daveWaitStart         time.Time
	speakErrLogged        bool
	writeErrLogged        bool
	lastEOFAt             time.Time
	lastEOFTrackID        uint64
	transitionStartAt     time.Time
	transitionPrevTrackID uint64
}

type transitionMarker interface {
	TransitionPrevTrackID() uint64
}

type startupTraceProvider interface {
	StartupTrace() *audio.StartupTrace
}

type sourceGenProvider interface {
	SourceGen() uint64
}

func startupTraceFromSource(src audio.TrackSource) *audio.StartupTrace {
	if p, ok := src.(startupTraceProvider); ok && p != nil {
		return p.StartupTrace()
	}
	return nil
}

// NewAudioSender constructs an unstarted AudioSender bound to tr.
func NewAudioSender(tr *SwitchableTransport, opts SenderOptions) (*AudioSender, error) {
	if tr == nil {
		return nil, ErrNilTransport
	}
	if opts.FrameInterval < 0 || opts.ResyncThreshold < 0 || opts.SpeakTimeout < 0 {
		return nil, ErrInvalidTimeout
	}
	if opts.FrameInterval == 0 {
		opts.FrameInterval = DefaultFrameInterval
	}
	if opts.ResyncThreshold == 0 {
		opts.ResyncThreshold = DefaultResyncThreshold
	}
	if opts.SilenceTrailFrames == 0 {
		opts.SilenceTrailFrames = DefaultSilenceTrailFrames
	}
	if opts.SpeakTimeout == 0 {
		opts.SpeakTimeout = DefaultSpeakTimeout
	}
	if opts.nowFn == nil {
		opts.nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if opts.GuildID != 0 {
		logger = logger.With(slog.Uint64("guild_id", uint64(opts.GuildID)))
	}

	loopCtx, loopCancel := context.WithCancel(context.Background())
	return &AudioSender{
		tr:              tr,
		opts:            opts,
		logger:          logger,
		loopCtx:         loopCtx,
		loopCancel:      loopCancel,
		doneCh:          make(chan struct{}),
		cmdCh:           make(chan senderCmd),
		wakeCh:          make(chan struct{}, 1),
		transportPaused: true,
		quiescent:       true,
	}, nil
}

// Start launches the single AudioSender pacing goroutine.
func (s *AudioSender) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.closed {
		return ErrSenderClosed
	}
	if s.started {
		return ErrAlreadyStarted
	}
	s.started = true
	go s.runLoop()
	return nil
}

// Done returns a channel closed when the AudioSender pacing goroutine exits.
func (s *AudioSender) Done() <-chan struct{} {
	return s.doneCh
}

// Err returns any terminal error recorded by the AudioSender.
func (s *AudioSender) Err() error {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return err
}

// SetSource atomically transfers ownership of src to AudioSender.
//
// Description:
//
// Ownership transfers only when err == nil. If SetSource returns a non-nil error
// (including context cancellation before acceptance), the caller retains ownership
// of src and must close it.
func (s *AudioSender) SetSource(ctx context.Context, src audio.TrackSource) error {
	return s.SetSourceWithID(ctx, 0, src)
}

// SetSourceWithID atomically transfers ownership of src to AudioSender and
// associates trackID with it for natural track-completion notifications.
func (s *AudioSender) SetSourceWithID(ctx context.Context, trackID uint64, src audio.TrackSource) error {
	if src == nil {
		return audio.ErrNilSource
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSenderNotStarted
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	s.pendingSourceCmds++
	rc := s.readCancel
	s.mu.Unlock()

	if rc != nil {
		rc()
	}

	cmd := &sourceCmd{
		trackID: trackID,
		src:     src,
		done:    make(chan struct{}),
	}

	select {
	case s.cmdCh <- cmd:
	case <-s.doneCh:
		s.mu.Lock()
		s.pendingSourceCmds--
		s.mu.Unlock()
		return ErrSenderClosed
	case <-ctx.Done():
		s.mu.Lock()
		s.pendingSourceCmds--
		s.mu.Unlock()
		return ctx.Err()
	}

	select {
	case <-cmd.done:
		return cmd.err
	case <-s.doneCh:
		cmd.mu.Lock()
		acc := cmd.accepted
		cmd.mu.Unlock()
		if acc {
			return nil
		}
		return ErrSenderClosed
	case <-ctx.Done():
		cmd.mu.Lock()
		if !cmd.accepted {
			cmd.canceled = true
			cmd.mu.Unlock()
			return ctx.Err()
		}
		cmd.mu.Unlock()
		return nil
	}
}

// ClearSource stops and closes the currently owned TrackSource, if any.
func (s *AudioSender) ClearSource(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSenderNotStarted
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	s.pendingSourceCmds++
	rc := s.readCancel
	s.mu.Unlock()

	if rc != nil {
		rc()
	}

	cmd := &sourceCmd{
		clear: true,
		done:  make(chan struct{}),
	}

	select {
	case s.cmdCh <- cmd:
	case <-s.doneCh:
		s.mu.Lock()
		s.pendingSourceCmds--
		s.mu.Unlock()
		return ErrSenderClosed
	case <-ctx.Done():
		s.mu.Lock()
		s.pendingSourceCmds--
		s.mu.Unlock()
		return ctx.Err()
	}

	select {
	case <-cmd.done:
		return cmd.err
	case <-s.doneCh:
		cmd.mu.Lock()
		acc := cmd.accepted
		cmd.mu.Unlock()
		if acc {
			return nil
		}
		return ErrSenderClosed
	case <-ctx.Done():
		cmd.mu.Lock()
		if !cmd.accepted {
			cmd.canceled = true
			cmd.mu.Unlock()
			return ctx.Err()
		}
		cmd.mu.Unlock()
		return nil
	}
}

// PauseTransport stops frame scheduling, cancels any active source read, flushes
// a bounded silence trail + speaking disablement if the transport permits, and
// awaits sender quiescence within ctx.
func (s *AudioSender) PauseTransport(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSenderNotStarted
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	s.transportPaused = true
	// Even if already quiescent before any active read, we still send pauseCmd
	// so silence/speaking disablement runs if speaking was active.
	rc := s.readCancel
	s.mu.Unlock()

	if rc != nil {
		rc()
	}

	cmd := &pauseCmd{
		ctx:  ctx,
		done: make(chan struct{}),
	}

	select {
	case s.cmdCh <- cmd:
	case <-s.doneCh:
		return ErrSenderClosed
	case <-ctx.Done():
		s.mu.Lock()
		s.pauseFaulted = true
		s.quiescent = false
		s.mu.Unlock()
		return errors.Join(ErrPauseTimeout, ctx.Err())
	}

	select {
	case <-cmd.done:
		return cmd.err
	case <-s.doneCh:
		return ErrSenderClosed
	case <-ctx.Done():
		s.mu.Lock()
		s.pauseFaulted = true
		s.quiescent = false
		s.mu.Unlock()
		return errors.Join(ErrPauseTimeout, ctx.Err())
	}
}

// ResumeTransport clears transport pause after verifying the sender is quiescent.
func (s *AudioSender) ResumeTransport() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSenderNotStarted
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	if !s.quiescent || s.pauseFaulted || s.inRead {
		s.mu.Unlock()
		return ErrSenderNotQuiescent
	}
	s.transportPaused = false
	s.quiescent = false
	s.resetTick = true
	s.mu.Unlock()

	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
	return nil
}

// SetPlaybackPaused sets user-initiated playback pause independently of voice
// transport pause (Move/Leave/Disconnect). Pausing cancels any active read
// without closing the source and flushes silence/speaking state within ctx.
func (s *AudioSender) SetPlaybackPaused(ctx context.Context, paused bool) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return ErrSenderNotStarted
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	if !paused {
		s.playbackPaused = false
		s.resetTick = true
		s.mu.Unlock()
		select {
		case s.wakeCh <- struct{}{}:
		default:
		}
		return nil
	}
	s.playbackPaused = true
	rc := s.readCancel
	s.mu.Unlock()

	if rc != nil {
		rc()
	}

	cmd := &playbackPauseCmd{
		ctx:  ctx,
		done: make(chan struct{}),
	}

	select {
	case s.cmdCh <- cmd:
	case <-s.doneCh:
		return ErrSenderClosed
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-cmd.done:
		return cmd.err
	case <-s.doneCh:
		return ErrSenderClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PlaybackPaused reports whether user-initiated playback pause is currently active.
func (s *AudioSender) PlaybackPaused() bool {
	s.mu.Lock()
	paused := s.playbackPaused
	s.mu.Unlock()
	return paused
}

// EnsureQuiescent guarantees the sender is paused and quiescent before attaching
// a replacement transport.
func (s *AudioSender) EnsureQuiescent(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	if s.closing || s.closed {
		s.mu.Unlock()
		return ErrSenderClosed
	}
	ready := s.transportPaused && s.quiescent && !s.pauseFaulted && !s.inRead
	s.mu.Unlock()
	if ready {
		return nil
	}
	return s.PauseTransport(ctx)
}

// BeginClose marks the AudioSender closing and cancels its active read and loop
// contexts without waiting for goroutine exit.
func (s *AudioSender) BeginClose() {
	s.mu.Lock()
	if !s.started {
		s.closing = true
		s.closed = true
		s.transportPaused = true
		s.mu.Unlock()
		s.loopCancel()
		select {
		case <-s.doneCh:
		default:
			close(s.doneCh)
		}
		return
	}
	s.closing = true
	s.transportPaused = true
	rc := s.readCancel
	s.mu.Unlock()

	if rc != nil {
		rc()
	}
	s.loopCancel()
}

// WaitClosed waits for the AudioSender pacing goroutine to exit within ctx.
func (s *AudioSender) WaitClosed(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-s.doneCh:
		return s.Err()
	case <-ctx.Done():
		return errors.Join(ErrSenderShutdownTimeout, ctx.Err())
	}
}

// Close initiates shutdown via BeginClose and waits for exit via WaitClosed.
func (s *AudioSender) Close(ctx context.Context) error {
	s.BeginClose()
	return s.WaitClosed(ctx)
}

func (s *AudioSender) isPaused() bool {
	s.mu.Lock()
	p := s.transportPaused || s.playbackPaused || s.closing
	s.mu.Unlock()
	return p
}

func (s *AudioSender) isPlaybackPaused() bool {
	s.mu.Lock()
	p := s.playbackPaused || s.closing
	s.mu.Unlock()
	return p
}

func (s *AudioSender) runLoop() {
	defer func() {
		if s.source != nil {
			if closeErr := s.source.Close(); closeErr != nil {
				s.logger.Warn("audio source close failed during sender shutdown", slog.Any("err", closeErr))
			}
			s.source = nil
		}
		s.mu.Lock()
		s.inRead = false
		s.closed = true
		s.quiescent = true
		termErr := s.err
		s.mu.Unlock()
		if termErr != nil {
			s.logger.Warn("audio sender stopped with error", slog.Any("err", termErr))
		} else {
			s.logger.Debug("audio sender stopped")
		}
		close(s.doneCh)
	}()

	for {
		if s.loopCtx.Err() != nil {
			return
		}

		// Drain pending commands whenever paused or idle without a source.
		if s.isPaused() || (s.source == nil && len(s.stashedFrame) == 0) {
			select {
			case cmd := <-s.cmdCh:
				s.handleCmd(cmd)
			case <-s.wakeCh:
			case <-s.loopCtx.Done():
				return
			}
			continue
		}

		// Non-blocking command check before pacing the next frame.
		select {
		case cmd := <-s.cmdCh:
			s.handleCmd(cmd)
			continue
		case <-s.loopCtx.Done():
			return
		default:
		}

		s.mu.Lock()
		if s.resetTick {
			s.resetTick = false
			s.nextTick = time.Time{}
		}
		s.mu.Unlock()

		now := s.opts.nowFn()
		if s.nextTick.IsZero() {
			s.nextTick = now
		}
		if wait := s.nextTick.Sub(now); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case cmd := <-s.cmdCh:
				timer.Stop()
				s.handleCmd(cmd)
				continue
			case <-timer.C:
			case <-s.loopCtx.Done():
				timer.Stop()
				return
			}
		}

		// Advance pacing target with bounded resync on overrun (no bursting).
		now = s.opts.nowFn()
		if now.Sub(s.nextTick) > s.opts.ResyncThreshold {
			s.nextTick = now.Add(s.opts.FrameInterval)
		} else {
			s.nextTick = s.nextTick.Add(s.opts.FrameInterval)
		}

		s.stepFrame()
	}
}

func (s *AudioSender) handleCmd(cmd senderCmd) {
	switch c := cmd.(type) {
	case *sourceCmd:
		s.mu.Lock()
		if s.pendingSourceCmds > 0 {
			s.pendingSourceCmds--
		}
		s.mu.Unlock()

		c.mu.Lock()
		if c.canceled {
			c.mu.Unlock()
			close(c.done)
			return
		}
		c.accepted = true
		c.mu.Unlock()

		var closeErr error
		if s.source != nil {
			closeErr = s.source.Close()
			if closeErr != nil {
				s.logger.Warn("audio source close failed during replacement", slog.Any("err", closeErr))
			}
			s.source = nil
		}
		s.stashedFrame = nil
		s.firstFrameLogged = false
		s.daveReadyLogged = false
		s.speakErrLogged = false
		s.writeErrLogged = false
		if !c.clear {
			s.source = c.src
			s.sourceID = c.trackID
			if p, ok := c.src.(sourceGenProvider); ok && p != nil && p.SourceGen() != 0 {
				s.sourceGen = p.SourceGen()
			} else {
				s.nextFallbackGen++
				s.sourceGen = s.nextFallbackGen
			}
			if tm, ok := c.src.(transitionMarker); ok && tm.TransitionPrevTrackID() != 0 && tm.TransitionPrevTrackID() == s.lastEOFTrackID && !s.lastEOFAt.IsZero() {
				s.transitionStartAt = s.lastEOFAt
				s.transitionPrevTrackID = s.lastEOFTrackID
			} else {
				s.transitionStartAt = time.Time{}
				s.transitionPrevTrackID = 0
			}
			s.lastEOFAt = time.Time{}
			s.lastEOFTrackID = 0
			s.mu.Lock()
			s.err = nil
			s.mu.Unlock()
		} else {
			s.sourceID = 0
			s.sourceGen = 0
			s.lastEOFAt = time.Time{}
			s.lastEOFTrackID = 0
			s.transitionStartAt = time.Time{}
			s.transitionPrevTrackID = 0
			if s.speaking {
				ctx, cancel := context.WithTimeout(s.loopCtx, 120*time.Millisecond)
				if flushErr := s.flushSilenceAndStopSpeaking(ctx); flushErr != nil {
					s.logger.Warn("failed to flush silence and stop speaking during clear", slog.Any("err", flushErr))
				}
				cancel()
			}
			c.err = closeErr
		}
		close(c.done)

	case *playbackPauseCmd:
		var err error
		if s.speaking && s.isPlaybackPaused() {
			err = s.flushSilenceAndStopSpeaking(c.ctx)
		}
		s.nextTick = time.Time{}
		c.err = err
		close(c.done)

	case *pauseCmd:
		var err error
		if s.speaking {
			err = s.flushSilenceAndStopSpeaking(c.ctx)
		}
		s.mu.Lock()
		s.transportPaused = true
		s.inRead = false
		s.quiescent = true
		s.pauseFaulted = false
		s.mu.Unlock()
		s.nextTick = time.Time{}
		c.err = err
		close(c.done)
	}
}

func (s *AudioSender) stepFrame() {
	if s.source == nil && len(s.stashedFrame) == 0 {
		return
	}
	if !s.tr.DAVEReady() {
		if !s.daveWaitingLogged {
			s.daveWaitStart = s.opts.nowFn()
			s.logger.Info("audio sender waiting for DAVE readiness")
			s.daveWaitingLogged = true
		}
		return
	}
	if s.daveWaitingLogged {
		waitDur := s.opts.nowFn().Sub(s.daveWaitStart)
		s.logger.Info("audio sender DAVE readiness active")
		if st := startupTraceFromSource(s.source); st != nil && !s.daveReadyLogged {
			st.LogStage(s.logger, "dave_ready", "ok", waitDur, nil, slog.Bool("waited", true))
			s.daveReadyLogged = true
		}
		s.daveWaitingLogged = false
	} else if st := startupTraceFromSource(s.source); st != nil && !s.daveReadyLogged {
		st.LogStage(s.logger, "dave_ready", "ok", 0, nil, slog.Bool("waited", false))
		s.daveReadyLogged = true
	}

	var frame []byte
	if len(s.stashedFrame) > 0 {
		frame = s.stashedFrame
		s.stashedFrame = nil
	} else if s.source != nil {
		readCtx, readCancel := context.WithCancel(s.loopCtx)
		s.mu.Lock()
		if s.transportPaused || s.playbackPaused || s.closing || s.pendingSourceCmds > 0 {
			s.mu.Unlock()
			readCancel()
			return
		}
		s.readCancel = readCancel
		s.inRead = true
		s.quiescent = false
		s.mu.Unlock()

		pkt, err := s.source.NextFrame(readCtx)

		s.mu.Lock()
		s.readCancel = nil
		s.inRead = false
		pausedNow := s.transportPaused || s.playbackPaused || s.closing
		preemptedNow := s.pendingSourceCmds > 0
		s.mu.Unlock()
		readCancel()

		if err != nil {
			if errors.Is(err, context.Canceled) && pausedNow {
				// Paused during active read; preserve s.source for resume.
				return
			}
			if errors.Is(err, context.Canceled) && preemptedNow {
				// Preempted by SetSource/ClearSource; close without natural-completion event.
				if closeErr := s.source.Close(); closeErr != nil {
					s.logger.Warn("audio source close failed after preemption", slog.Any("err", closeErr))
				}
				s.source = nil
				s.sourceID = 0
				return
			}
			trackID := s.sourceID
			eofAt := s.opts.nowFn()
			if closeErr := s.source.Close(); closeErr != nil {
				s.logger.Warn("audio source close failed after read end", slog.Any("err", closeErr))
			}
			s.source = nil
			s.sourceID = 0
			s.lastEOFAt = eofAt
			s.lastEOFTrackID = trackID
			var (
				reason TrackEndReason
				endErr error
			)
			if errors.Is(err, io.EOF) {
				reason = TrackEndEOF
			} else {
				s.logger.Error("audio source read failed", slog.Any("err", err))
				s.mu.Lock()
				s.err = err
				s.mu.Unlock()
				reason = TrackEndError
				endErr = err
			}
			var flushDur time.Duration
			if s.speaking {
				flushStart := s.opts.nowFn()
				ctx, cancel := context.WithTimeout(s.loopCtx, 120*time.Millisecond)
				if flushErr := s.flushSilenceAndStopSpeaking(ctx); flushErr != nil {
					s.logger.Warn("failed to flush silence and stop speaking after track end", slog.Any("err", flushErr))
				}
				cancel()
				flushDur = s.opts.nowFn().Sub(flushStart)
			}
			if reason == TrackEndEOF {
				s.logger.Info("audio track reached end of stream",
					slog.Uint64("track_id", trackID),
					slog.Int64("flush_silence_ms", flushDur.Milliseconds()),
				)
			}
			if s.opts.OnTrackEnded != nil {
				s.opts.OnTrackEnded(s.opts.GuildID, trackID, reason, endErr)
			}
			return
		}
		if len(pkt) == 0 {
			trackID := s.sourceID
			if closeErr := s.source.Close(); closeErr != nil {
				s.logger.Warn("audio source close failed after empty frame", slog.Any("err", closeErr))
			}
			s.source = nil
			s.sourceID = 0
			s.logger.Error("audio source returned empty frame", slog.Any("err", ErrEmptyAudioFrame))
			s.mu.Lock()
			s.err = ErrEmptyAudioFrame
			s.mu.Unlock()
			if s.speaking {
				ctx, cancel := context.WithTimeout(s.loopCtx, 120*time.Millisecond)
				if flushErr := s.flushSilenceAndStopSpeaking(ctx); flushErr != nil {
					s.logger.Warn("failed to flush silence and stop speaking after empty frame", slog.Any("err", flushErr))
				}
				cancel()
			}
			if s.opts.OnTrackEnded != nil {
				s.opts.OnTrackEnded(s.opts.GuildID, trackID, TrackEndEmptyFrame, ErrEmptyAudioFrame)
			}
			return
		}
		if pausedNow {
			// A frame completed concurrently with PauseTransport: stash for ResumeTransport.
			s.stashedFrame = pkt
			return
		}
		frame = pkt
	} else {
		return
	}

	ep := s.tr.Epoch()
	if !s.speaking || s.spokenEpoch != ep {
		speakCtx, cancel := context.WithTimeout(s.loopCtx, s.opts.SpeakTimeout)
		newEp, err := s.tr.SetSpeakingEpoch(speakCtx, disgovoice.SpeakingFlagMicrophone)
		cancel()
		if err != nil {
			if !errors.Is(err, ErrTransportDetached) && !errors.Is(err, ErrTransportClosed) {
				s.stashedFrame = frame
				if !s.speakErrLogged {
					s.logger.Error("failed to set Discord speaking state",
						slog.Uint64("epoch", ep),
						slog.Any("err", err),
					)
					s.speakErrLogged = true
				}
			}
			return
		}
		s.speakErrLogged = false
		s.speaking = true
		s.spokenEpoch = newEp
		ep = newEp
	}

	writeCtx, cancel := context.WithTimeout(s.loopCtx, DefaultWriteTimeout)
	err := s.tr.WriteOpusEpoch(writeCtx, ep, frame)
	cancel()
	if err != nil {
		if !errors.Is(err, ErrTransportDetached) && !errors.Is(err, ErrStaleTransportEpoch) && !errors.Is(err, ErrTransportClosed) {
			s.mu.Lock()
			s.err = fmt.Errorf("write opus frame: %w", err)
			s.mu.Unlock()
			if !s.writeErrLogged {
				s.logger.Error("failed to write Opus frame",
					slog.Uint64("epoch", ep),
					slog.Any("err", err),
				)
				if !s.firstFrameLogged {
					if st := startupTraceFromSource(s.source); st != nil {
						st.LogStage(s.logger, "first_packet_sent", "error", st.SinceFirstFrame(), err)
					}
				}
				s.writeErrLogged = true
			}
		}
		return
	}
	s.writeErrLogged = false
	if !s.firstFrameLogged {
		attrs := []slog.Attr{
			slog.Uint64("epoch", ep),
			slog.Int("packet_bytes", len(frame)),
		}
		if s.sourceID != 0 {
			attrs = append(attrs, slog.Uint64("track_id", s.sourceID))
		}
		if !s.transitionStartAt.IsZero() {
			transitionTotal := s.opts.nowFn().Sub(s.transitionStartAt)
			attrs = append(attrs,
				slog.Uint64("prev_track_id", s.transitionPrevTrackID),
				slog.Int64("transition_total_ms", transitionTotal.Milliseconds()),
			)
			s.transitionStartAt = time.Time{}
			s.transitionPrevTrackID = 0
		}
		s.logger.LogAttrs(context.Background(), slog.LevelInfo, "audio sender transmitted first Opus frame", attrs...)
		if st := startupTraceFromSource(s.source); st != nil {
			st.LogStage(s.logger, "first_packet_sent", "ok", st.SinceFirstFrame(), nil, slog.Int("packet_bytes", len(frame)))
			st.LogStage(s.logger, "startup_complete", "ok", st.Elapsed(), nil)
		}
		s.firstFrameLogged = true
		if s.opts.OnFirstFrame != nil && s.sourceID != 0 {
			s.opts.OnFirstFrame(s.opts.GuildID, s.sourceID, s.sourceGen)
		}
	}
}

func (s *AudioSender) flushSilenceAndStopSpeaking(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !s.speaking {
		return nil
	}
	s.speaking = false

	if !s.tr.DAVEReady() {
		return nil
	}

	deadline, hasDeadline := ctx.Deadline()
	silence := discordSilenceFrame()
	ep := s.spokenEpoch

	for i := 0; i < s.opts.SilenceTrailFrames; i++ {
		if hasDeadline && time.Until(deadline) < s.opts.FrameInterval {
			break
		}
		var (
			writeCtx context.Context
			cancel   context.CancelFunc
		)
		if hasDeadline {
			rem := time.Until(deadline)
			if rem > DefaultWriteTimeout {
				rem = DefaultWriteTimeout
			}
			writeCtx, cancel = context.WithTimeout(ctx, rem)
		} else {
			writeCtx, cancel = context.WithTimeout(ctx, DefaultWriteTimeout)
		}
		err := s.tr.WriteOpusEpoch(writeCtx, ep, silence)
		cancel()
		if err != nil {
			if errors.Is(err, ErrTransportDetached) || errors.Is(err, ErrStaleTransportEpoch) || errors.Is(err, ErrTransportClosed) {
				return nil
			}
			return err
		}
	}

	if hasDeadline && time.Until(deadline) < 10*time.Millisecond {
		return nil
	}
	speakCtx, cancel := context.WithTimeout(ctx, s.opts.SpeakTimeout)
	defer cancel()
	_, err := s.tr.SetSpeakingEpoch(speakCtx, disgovoice.SpeakingFlagNone)
	if errors.Is(err, ErrTransportDetached) || errors.Is(err, ErrTransportClosed) {
		return nil
	}
	return err
}
