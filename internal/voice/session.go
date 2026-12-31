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

// Package voice manages per-guild Discord voice connectivity, channel moves,
// disconnect-echo synchronization, DAVE inspection boundaries, and multi-guild
// session lifecycle isolation.
//
// Note on configuration timeouts:
//   - Voice.CloseTimeout bounds per-session connection teardown and close waits.
//   - Voice.MoveDisconnectTimeout bounds waiting for Discord's disconnect echo during Move.
//   - Voice.DAVEReadyTimeout and Voice.DAVERecoveryTimeout govern DAVE readiness and recovery
//     in internal/dave.
//   - Voice.DetachTimeout is reserved for future audio-sender transport detachment and is not
//     used by this connectivity-only layer.
package voice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/dave"
)

const (
	defaultCloseTimeout          = 3 * time.Second
	defaultMoveDisconnectTimeout = 3 * time.Second
	defaultDetachTimeout         = 250 * time.Millisecond
)

// ======================================================================================
// SessionState
// ======================================================================================
// SessionState describes the connectivity lifecycle state of a single-guild voice session.
type SessionState string

const (
	// StateIdle indicates the session has no active voice connection.
	StateIdle SessionState = "idle"
	// StateConnecting indicates Join is opening a voice connection.
	StateConnecting SessionState = "connecting"
	// StateConnected indicates the session holds an open voice connection.
	StateConnected SessionState = "connected"
	// StateMoving indicates Move is tearing down the old connection and opening a replacement.
	StateMoving SessionState = "moving"
	// StateDisconnected indicates the session was disconnected externally or after a failed Move.
	StateDisconnected SessionState = "disconnected"
	// StateClosed indicates the session was permanently closed.
	StateClosed SessionState = "closed"
)

var (
	// ErrInvalidGuildID indicates a zero guild snowflake ID was supplied.
	ErrInvalidGuildID = errors.New("voice: guild ID must be positive")
	// ErrInvalidChannelID indicates a zero channel snowflake ID was supplied.
	ErrInvalidChannelID = errors.New("voice: channel ID must be positive")
	// ErrNilConnFactory indicates a nil ConnFactory was supplied.
	ErrNilConnFactory = errors.New("voice: connection factory is nil")
	// ErrNilVoiceManager indicates a nil DisGo voice.Manager was supplied.
	ErrNilVoiceManager = errors.New("voice: disgo voice manager is nil")
	// ErrNilDAVEFactory indicates a nil DAVE factory was supplied.
	ErrNilDAVEFactory = errors.New("voice: DAVE factory is nil")
	// ErrSessionClosed indicates an operation was attempted on a closed GuildSession.
	ErrSessionClosed = errors.New("voice: guild session closed")
	// ErrAlreadyConnected indicates Join was called for a different channel while connected.
	ErrAlreadyConnected = errors.New("voice: guild session already connected to another channel")
	// ErrNotConnected indicates a connected-only operation was attempted while disconnected/idle.
	ErrNotConnected = errors.New("voice: guild session is not connected")
	// ErrOperationInProgress indicates Join or Move is already running on the session.
	ErrOperationInProgress = errors.New("voice: connection operation already in progress")
	// ErrExternalDisconnect indicates Discord disconnected the bot from the voice channel.
	ErrExternalDisconnect = errors.New("voice: disconnected externally by Discord")
	// ErrMoveDisconnectAckTimeout indicates Move or Leave timed out waiting for the old connection's disconnect echo.
	ErrMoveDisconnectAckTimeout = errors.New("voice: timed out waiting for move disconnect acknowledgment")
	// ErrConnCloseTimeout indicates VoiceConn.Close exceeded its bounded cleanup deadline.
	ErrConnCloseTimeout = errors.New("voice: connection close timed out")
	// ErrOldConnStillRegistered indicates the old DisGo voice connection remained registered after teardown.
	ErrOldConnStillRegistered = errors.New("voice: old voice connection still registered in voice manager")
	// ErrInvalidTimeout indicates a negative timeout configuration value.
	ErrInvalidTimeout = errors.New("voice: timeout must be non-negative")
)

// ======================================================================================
// VoiceConn
// ======================================================================================
// VoiceConn abstracts the per-guild DisGo voice connection operations owned by GuildSession.
type VoiceConn interface {
	Open(ctx context.Context, channelID snowflake.ID, selfMute, selfDeaf bool) error
	Close(ctx context.Context) error
	ChannelID() *snowflake.ID
}

// ConnFactory creates a fresh per-guild VoiceConn.
type ConnFactory func(guildID snowflake.ID) (VoiceConn, error)

// DAVEInspectable is an optional VoiceConn extension exposing key-free DAVE observability
// and explicit E2EE readiness waiting.
type DAVEInspectable interface {
	DAVESnapshot() (dave.Snapshot, bool)
	EpochCode(ctx context.Context) (string, error)
	WaitDAVEReady(ctx context.Context) (time.Duration, error)
}

type disconnectAckConn interface {
	expectsDisconnectAck() bool
}

type managerRemovalChecker interface {
	removedFromManager() bool
}

type transportProvider interface {
	voiceTransport() Transport
}

type ownedVoiceConn struct {
	VoiceConn
	closeOnce sync.Once
	closeErr  error
}

func newOwnedVoiceConn(raw VoiceConn) *ownedVoiceConn {
	if raw == nil {
		return nil
	}
	if owned, ok := raw.(*ownedVoiceConn); ok {
		return owned
	}
	return &ownedVoiceConn{VoiceConn: raw}
}

// Close closes the underlying VoiceConn at most once across concurrent teardown paths
// and returns the cached close error.
func (c *ownedVoiceConn) Close(ctx context.Context) error {
	if c == nil || c.VoiceConn == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closeErr = c.VoiceConn.Close(ctx)
	})
	return c.closeErr
}

func (c *ownedVoiceConn) expectsDisconnectAck() bool {
	if c == nil || c.VoiceConn == nil {
		return false
	}
	if ack, ok := c.VoiceConn.(disconnectAckConn); ok {
		return ack.expectsDisconnectAck()
	}
	return false
}

func (c *ownedVoiceConn) removedFromManager() bool {
	if c == nil || c.VoiceConn == nil {
		return true
	}
	if rem, ok := c.VoiceConn.(managerRemovalChecker); ok {
		return rem.removedFromManager()
	}
	return true
}

func (c *ownedVoiceConn) daveInspectable() (DAVEInspectable, bool) {
	if c == nil || c.VoiceConn == nil {
		return nil, false
	}
	ins, ok := c.VoiceConn.(DAVEInspectable)
	return ins, ok
}

func (c *ownedVoiceConn) voiceTransport() Transport {
	if c == nil || c.VoiceConn == nil {
		return nil
	}
	if tp, ok := c.VoiceConn.(transportProvider); ok {
		return tp.voiceTransport()
	}
	return nil
}

// ======================================================================================
// DisGoVoiceConn
// ======================================================================================
// DisGoVoiceConn adapts a DisGo voice.Conn to VoiceConn, Transport, and DAVEInspectable.
type DisGoVoiceConn struct {
	*DisGoTransport
	conn        disgovoice.Conn
	mgr         disgovoice.Manager
	daveFactory *dave.Factory
}

var (
	_ VoiceConn       = (*DisGoVoiceConn)(nil)
	_ DAVEInspectable = (*DisGoVoiceConn)(nil)
)

func (c *DisGoVoiceConn) expectsDisconnectAck() bool {
	return true
}

func (c *DisGoVoiceConn) voiceTransport() Transport {
	if c == nil || c.DisGoTransport == nil {
		return nil
	}
	return c.DisGoTransport
}

func (c *DisGoVoiceConn) removedFromManager() bool {
	if c.mgr == nil || c.conn == nil {
		return true
	}
	return c.mgr.GetConn(c.conn.GuildID()) == nil
}

// Open opens the DisGo voice connection for channelID.
func (c *DisGoVoiceConn) Open(ctx context.Context, channelID snowflake.ID, selfMute, selfDeaf bool) error {
	return c.conn.Open(ctx, channelID, selfMute, selfDeaf)
}

// Close closes the DisGo voice connection and ensures its associated DAVE session
// is closed and untracked within ctx, returning any DAVE cleanup error.
func (c *DisGoVoiceConn) Close(ctx context.Context) error {
	c.conn.Close(ctx)
	if c.daveFactory != nil {
		if sess := c.conn.DAVE(); sess != nil {
			return c.daveFactory.CloseSession(ctx, sess)
		}
	}
	return nil
}

// ChannelID returns the currently connected voice channel ID, or nil if disconnected.
func (c *DisGoVoiceConn) ChannelID() *snowflake.ID {
	return c.conn.ChannelID()
}

// DAVESnapshot returns a key-free DAVE status snapshot for this connection.
func (c *DisGoVoiceConn) DAVESnapshot() (dave.Snapshot, bool) {
	snap, err := dave.Inspect(c.conn.DAVE())
	if err != nil {
		return dave.Snapshot{}, false
	}
	return snap, true
}

// EpochCode returns the public DAVE verification code for this connection.
func (c *DisGoVoiceConn) EpochCode(ctx context.Context) (string, error) {
	return dave.EpochCode(ctx, c.conn.DAVE())
}

// WaitDAVEReady blocks until the connection's first DAVE E2EE epoch activates or
// the factory's bounded ReadyTimeout expires (failing closed on failure).
func (c *DisGoVoiceConn) WaitDAVEReady(ctx context.Context) (time.Duration, error) {
	if c.daveFactory != nil {
		return c.daveFactory.WaitSessionReady(ctx, c.conn.DAVE())
	}
	return dave.WaitReady(ctx, c.conn.DAVE())
}

// NewDisGoConnFactory builds a ConnFactory backed by mgr and daveFactory for
// bounded per-connection DAVE session shutdown and inspection.
func NewDisGoConnFactory(mgr disgovoice.Manager, daveFactory *dave.Factory) (ConnFactory, error) {
	if mgr == nil {
		return nil, ErrNilVoiceManager
	}
	if daveFactory == nil {
		return nil, ErrNilDAVEFactory
	}
	return func(guildID snowflake.ID) (VoiceConn, error) {
		conn := mgr.CreateConn(guildID)
		tr, err := NewDisGoTransport(conn, DefaultWriteTimeout)
		if err != nil {
			return nil, err
		}
		return &DisGoVoiceConn{
			DisGoTransport: tr,
			conn:           conn,
			mgr:            mgr,
			daveFactory:    daveFactory,
		}, nil
	}, nil
}

// ======================================================================================
// SessionOptions & SessionSnapshot
// ======================================================================================
// SessionOptions configures timeouts for a single-guild GuildSession.
type SessionOptions struct {
	CloseTimeout          time.Duration
	MoveDisconnectTimeout time.Duration
	DetachTimeout         time.Duration
	Logger                *slog.Logger
	OnTrackEnded          TrackEndedFunc
	OnFirstFrame          TrackFirstFrameFunc
}

// SessionSnapshot holds a concurrency-safe point-in-time view of a GuildSession.
type SessionSnapshot struct {
	GuildID             snowflake.ID
	ChannelID           snowflake.ID
	State               SessionState
	LastErr             error
	VoiceServerEndpoint string
	VoiceServerUpdates  uint64
	GatewayReconnects   uint64
	GatewayResumes      uint64
	DAVE                dave.Snapshot
	HasDAVE             bool
}

// ======================================================================================
// GuildSession
// ======================================================================================
// GuildSession owns the voice connection lifecycle for a single Discord guild.
type GuildSession struct {
	guildID     snowflake.ID
	connFactory ConnFactory
	opts        SessionOptions
	transport   *SwitchableTransport
	sender      *AudioSender

	mu                  sync.Mutex
	state               SessionState
	channelID           snowflake.ID
	conn                *ownedVoiceConn
	lastErr             error
	voiceServerEndpoint string
	voiceServerUpdates  uint64
	gatewayReconnects   uint64
	gatewayResumes      uint64
	closing             bool
	closeDone           chan struct{}
	closeErr            error

	opGen          uint64
	opCancel       context.CancelFunc
	opDone         chan struct{}
	moveAckGen     uint64
	moveAckCh      chan struct{}
	leaveAcking    bool
	pendingCleanup map[chan struct{}]struct{}

	// Unexported deterministic test hooks (always invoked outside s.mu).
	onWaitCleanup      func(point string)
	onAfterWaitCleanup func(point string)
	onWaitMoveAck      func()
	onMoveBeforeDetach func()
	onMoveBeforeAttach func()
	onWaitQuiescent    func()
}

// NewGuildSession constructs an idle GuildSession with a persistent SwitchableTransport
// and AudioSender.
func NewGuildSession(guildID snowflake.ID, connFactory ConnFactory, opts SessionOptions) (*GuildSession, error) {
	if guildID == 0 {
		return nil, ErrInvalidGuildID
	}
	if connFactory == nil {
		return nil, ErrNilConnFactory
	}
	norm, err := normalizeSessionOptions(opts)
	if err != nil {
		return nil, err
	}
	tr := NewSwitchableTransport()
	sender, err := NewAudioSender(tr, SenderOptions{
		GuildID:      guildID,
		Logger:       norm.Logger,
		OnTrackEnded: norm.OnTrackEnded,
		OnFirstFrame: norm.OnFirstFrame,
	})
	if err != nil {
		return nil, err
	}
	if err := sender.Start(); err != nil {
		return nil, err
	}
	return &GuildSession{
		guildID:        guildID,
		connFactory:    connFactory,
		opts:           norm,
		transport:      tr,
		sender:         sender,
		state:          StateIdle,
		pendingCleanup: make(map[chan struct{}]struct{}),
	}, nil
}

// SetSource assigns and transfers ownership of src to the session's persistent AudioSender.
func (s *GuildSession) SetSource(ctx context.Context, src audio.TrackSource) error {
	return s.SetSourceWithID(ctx, 0, src)
}

// SetSourceWithID assigns and transfers ownership of src to the session's persistent
// AudioSender and tags it with trackID for natural track-completion notifications.
func (s *GuildSession) SetSourceWithID(ctx context.Context, trackID uint64, src audio.TrackSource) error {
	s.mu.Lock()
	closed := s.state == StateClosed || s.closing
	s.mu.Unlock()
	if closed {
		return ErrSessionClosed
	}
	return s.sender.SetSourceWithID(ctx, trackID, src)
}

// ClearSource stops and closes any active TrackSource on the session's AudioSender.
func (s *GuildSession) ClearSource(ctx context.Context) error {
	s.mu.Lock()
	closed := s.state == StateClosed || s.closing
	s.mu.Unlock()
	if closed {
		return ErrSessionClosed
	}
	return s.sender.ClearSource(ctx)
}

// SetPlaybackPaused sets user-initiated playback pause independently of transport lifecycle.
func (s *GuildSession) SetPlaybackPaused(ctx context.Context, paused bool) error {
	s.mu.Lock()
	closed := s.state == StateClosed || s.closing
	s.mu.Unlock()
	if closed {
		return ErrSessionClosed
	}
	return s.sender.SetPlaybackPaused(ctx, paused)
}

// PlaybackPaused reports whether user-initiated playback pause is active on the session's sender.
func (s *GuildSession) PlaybackPaused() bool {
	return s.sender.PlaybackPaused()
}

// SenderDone returns the channel closed when the session's AudioSender pacing loop exits
// and closes any owned TrackSource.
func (s *GuildSession) SenderDone() <-chan struct{} {
	return s.sender.Done()
}

// GuildID returns the guild snowflake ID owned by this session.
func (s *GuildSession) GuildID() snowflake.ID {
	return s.guildID
}

// ChannelID returns the currently assigned voice channel snowflake ID.
func (s *GuildSession) ChannelID() snowflake.ID {
	s.mu.Lock()
	ch := s.channelID
	s.mu.Unlock()
	return ch
}

// State returns the current connectivity lifecycle state.
func (s *GuildSession) State() SessionState {
	s.mu.Lock()
	st := s.state
	s.mu.Unlock()
	return st
}

// Snapshot returns a concurrency-safe snapshot of session and DAVE state.
func (s *GuildSession) Snapshot() SessionSnapshot {
	s.mu.Lock()
	snap := SessionSnapshot{
		GuildID:             s.guildID,
		ChannelID:           s.channelID,
		State:               s.state,
		LastErr:             s.lastErr,
		VoiceServerEndpoint: s.voiceServerEndpoint,
		VoiceServerUpdates:  s.voiceServerUpdates,
		GatewayReconnects:   s.gatewayReconnects,
		GatewayResumes:      s.gatewayResumes,
	}
	conn := s.conn
	s.mu.Unlock()

	if ins, ok := conn.daveInspectable(); ok {
		if daveSnap, hasDAVE := ins.DAVESnapshot(); hasDAVE {
			snap.DAVE = daveSnap
			snap.HasDAVE = true
		}
	}
	return snap
}

func (s *GuildSession) inspectableConn() (DAVEInspectable, error) {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return nil, ErrSessionClosed
	}
	conn := s.conn
	s.mu.Unlock()

	ins, ok := conn.daveInspectable()
	if !ok {
		return nil, ErrNotConnected
	}
	return ins, nil
}

// EpochCode returns the public DAVE verification code for the active connection.
func (s *GuildSession) EpochCode(ctx context.Context) (string, error) {
	ins, err := s.inspectableConn()
	if err != nil {
		return "", err
	}
	return ins.EpochCode(ctx)
}

// WaitDAVEReady waits for the active connection's DAVE E2EE epoch to activate.
func (s *GuildSession) WaitDAVEReady(ctx context.Context) (time.Duration, error) {
	ins, err := s.inspectableConn()
	if err != nil {
		return 0, err
	}
	return ins.WaitDAVEReady(ctx)
}

// Join connects the guild session to channelID.
//
// Description:
//
// Join is idempotent when already connected to channelID, returns
// ErrAlreadyConnected when connected to a different channel, and returns
// ErrOperationInProgress if another Join or Move is currently running.
func (s *GuildSession) Join(ctx context.Context, channelID snowflake.ID) error {
	if channelID == 0 {
		return ErrInvalidChannelID
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		s.mu.Lock()
		if s.state == StateClosed || s.closing {
			s.mu.Unlock()
			return ErrSessionClosed
		}
		if s.opDone != nil {
			s.mu.Unlock()
			return ErrOperationInProgress
		}
		if len(s.pendingCleanup) > 0 {
			prior := s.snapshotCleanupLocked()
			onWait := s.onWaitCleanup
			s.mu.Unlock()
			if onWait != nil {
				onWait("join_pending_cleanup")
			}
			if err := waitAllCtx(ctx, prior); err != nil {
				return err
			}
			continue
		}
		break
	}

	if s.state == StateConnected {
		ch := s.channelID
		s.mu.Unlock()
		if ch == channelID {
			return nil
		}
		return ErrAlreadyConnected
	}

	prevState := s.state
	s.opGen++
	myGen := s.opGen
	opCtx, opCancel := context.WithCancel(ctx)
	opDone := make(chan struct{})
	s.state = StateConnecting
	s.lastErr = nil
	s.opCancel = opCancel
	s.opDone = opDone
	s.mu.Unlock()

	defer func() {
		opCancel()
		s.mu.Lock()
		if s.opDone == opDone {
			s.opCancel = nil
			s.opDone = nil
		}
		s.mu.Unlock()
		close(opDone)
	}()

	revertJoinErr := func(err error) error {
		s.mu.Lock()
		if s.opGen == myGen && s.state == StateConnecting && !s.closing {
			s.state = prevState
			s.lastErr = err
		}
		s.mu.Unlock()
		return err
	}

	s.mu.Lock()
	onWaitQuiescent := s.onWaitQuiescent
	s.mu.Unlock()
	if onWaitQuiescent != nil {
		onWaitQuiescent()
	}

	if err := s.sender.EnsureQuiescent(opCtx); err != nil {
		return revertJoinErr(err)
	}
	if s.transport.Draining() {
		return revertJoinErr(ErrTransportDetaching)
	}

	rawConn, err := s.connFactory(s.guildID)
	if err != nil {
		return revertJoinErr(err)
	}
	conn := newOwnedVoiceConn(rawConn)

	if err := conn.Open(opCtx, channelID, false, false); err != nil {
		closeErr := s.closeConnBounded(context.Background(), conn)
		return revertJoinErr(errors.Join(err, closeErr))
	}

	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateConnecting {
		closing := s.closing
		s.mu.Unlock()
		closeErr := s.closeConnBounded(context.Background(), conn)
		return errors.Join(preemptedErr(closing, opCtx), closeErr)
	}
	if tr := conn.voiceTransport(); tr != nil {
		if err := s.transport.Attach(tr); err != nil {
			s.state = prevState
			s.lastErr = err
			s.mu.Unlock()
			closeErr := s.closeConnBounded(context.Background(), conn)
			return errors.Join(err, closeErr)
		}
	}
	if err := s.sender.ResumeTransport(); err != nil {
		s.mu.Unlock()
		detachCtx, cancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
		_, _ = s.transport.Detach(detachCtx)
		cancel()
		closeErr := s.closeConnBounded(context.Background(), conn)
		return revertJoinErr(errors.Join(err, closeErr))
	}
	s.conn = conn
	s.channelID = channelID
	s.lastErr = nil
	s.state = StateConnected
	s.mu.Unlock()
	return nil
}

// Move transitions an active voice connection to targetChannelID using the
// rejoin strategy with disconnect-echo synchronization.
func (s *GuildSession) Move(ctx context.Context, targetChannelID snowflake.ID) error {
	if targetChannelID == 0 {
		return ErrInvalidChannelID
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	if s.opDone != nil {
		s.mu.Unlock()
		return ErrOperationInProgress
	}
	if s.state != StateConnected {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.channelID == targetChannelID {
		s.mu.Unlock()
		return nil
	}

	oldConn := s.conn
	s.conn = nil
	prior := s.snapshotCleanupLocked()

	var moveAckCh chan struct{}
	if oldConn.expectsDisconnectAck() {
		moveAckCh = make(chan struct{})
	}

	s.opGen++
	myGen := s.opGen
	opCtx, opCancel := context.WithCancel(ctx)
	opDone := make(chan struct{})
	s.state = StateMoving
	s.lastErr = nil
	s.opCancel = opCancel
	s.opDone = opDone
	if moveAckCh != nil {
		s.moveAckGen = myGen
		s.moveAckCh = moveAckCh
	} else {
		s.moveAckGen = 0
		s.moveAckCh = nil
	}
	onBeforeDetach := s.onMoveBeforeDetach
	onBeforeAttach := s.onMoveBeforeAttach
	s.mu.Unlock()

	defer func() {
		opCancel()
		s.mu.Lock()
		if s.moveAckGen == myGen {
			s.moveAckGen = 0
			s.moveAckCh = nil
		}
		if s.opDone == opDone {
			s.opCancel = nil
			s.opDone = nil
		}
		s.mu.Unlock()
		close(opDone)
	}()

	waitAll(prior)

	if onBeforeDetach != nil {
		onBeforeDetach()
	}

	// Step 1: Pause sender and detach old transport under a shared independent DetachTimeout
	// budget, then close oldConn with its own CloseTimeout budget (preserving I-2).
	detachCtx, detachCancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
	pauseErr := s.sender.PauseTransport(detachCtx)
	_, detachErr := s.transport.Detach(detachCtx)
	detachCancel()

	var oldCloseErr error
	if oldConn != nil {
		oldCloseErr = s.closeConnBounded(context.Background(), oldConn)
	}

	combinedTearErr := errors.Join(pauseErr, detachErr, oldCloseErr)
	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		return errors.Join(preemptedErr(closing, opCtx), combinedTearErr)
	}
	s.mu.Unlock()

	if combinedTearErr != nil {
		return s.finalizeFailedMove(myGen, combinedTearErr)
	}

	// Step 2: Wait boundedly for Discord's expected disconnect echo.
	if moveAckCh != nil {
		if err := s.waitMoveDisconnectAck(opCtx, myGen, moveAckCh); err != nil {
			return s.finalizeFailedMove(myGen, err)
		}
	}

	// Step 3: Verify old connection is no longer registered in DisGo's VoiceManager.
	if !oldConn.removedFromManager() {
		return s.finalizeFailedMove(myGen, ErrOldConnStillRegistered)
	}

	s.mu.Lock()
	if s.moveAckGen == myGen {
		s.moveAckGen = 0
		s.moveAckCh = nil
	}
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		return preemptedErr(closing, opCtx)
	}
	s.mu.Unlock()

	// Step 4: Create and open replacement VoiceConn.
	rawNewConn, err := s.connFactory(s.guildID)
	if err != nil {
		return s.finalizeFailedMove(myGen, err)
	}
	newConn := newOwnedVoiceConn(rawNewConn)

	if err := newConn.Open(opCtx, targetChannelID, false, false); err != nil {
		closeErr := s.closeConnBounded(context.Background(), newConn)
		return s.finalizeFailedMove(myGen, errors.Join(err, closeErr))
	}

	if onBeforeAttach != nil {
		onBeforeAttach()
	}

	// Step 5: Atomic preemption check, transport Attach, sender Resume, and state publication.
	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		closeErr := s.closeConnBounded(context.Background(), newConn)
		return errors.Join(preemptedErr(closing, opCtx), closeErr)
	}
	if tr := newConn.voiceTransport(); tr != nil {
		if err := s.transport.Attach(tr); err != nil {
			s.mu.Unlock()
			closeErr := s.closeConnBounded(context.Background(), newConn)
			return s.finalizeFailedMove(myGen, errors.Join(err, closeErr))
		}
	}
	if err := s.sender.ResumeTransport(); err != nil {
		s.mu.Unlock()
		detachCtx, cancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
		_, _ = s.transport.Detach(detachCtx)
		cancel()
		closeErr := s.closeConnBounded(context.Background(), newConn)
		return s.finalizeFailedMove(myGen, errors.Join(err, closeErr))
	}
	s.conn = newConn
	s.channelID = targetChannelID
	s.lastErr = nil
	s.state = StateConnected
	s.mu.Unlock()
	return nil
}

// Leave disconnects an active voice connection and returns the session to StateIdle.
func (s *GuildSession) Leave(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		closeDone := s.closeDone
		onWait := s.onWaitCleanup
		s.mu.Unlock()
		if closeDone != nil {
			if onWait != nil {
				onWait("leave_close_done")
			}
			if err := waitDoneCtx(ctx, closeDone); err != nil {
				return err
			}
		}
		return ErrSessionClosed
	}
	if (s.state == StateIdle || s.state == StateDisconnected) && s.opDone == nil && s.conn == nil {
		prior := s.snapshotCleanupLocked()
		onWait := s.onWaitCleanup
		onAfter := s.onAfterWaitCleanup
		s.state = StateIdle
		s.channelID = 0
		s.lastErr = nil
		s.mu.Unlock()
		if len(prior) > 0 && onWait != nil {
			onWait("leave_fast_prior")
		}
		waitAll(prior)
		if len(prior) > 0 && onAfter != nil {
			onAfter("leave_fast_after_wait")
		}
		return nil
	}

	s.opGen++
	leaveGen := s.opGen
	opCancel := s.opCancel
	opDone := s.opDone
	conn := s.conn
	s.opCancel = nil
	s.opDone = nil
	var leaveAckCh chan struct{}
	if conn != nil && conn.expectsDisconnectAck() {
		leaveAckCh = make(chan struct{})
		s.moveAckGen = leaveGen
		s.moveAckCh = leaveAckCh
		s.leaveAcking = true
	} else {
		s.moveAckGen = 0
		s.moveAckCh = nil
		s.leaveAcking = false
	}
	s.conn = nil
	s.channelID = 0
	s.lastErr = nil
	s.state = StateIdle
	prior := s.snapshotCleanupLocked()
	leaveDone := s.registerCleanupLocked()
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if s.moveAckGen == leaveGen {
			s.moveAckGen = 0
			s.moveAckCh = nil
			s.leaveAcking = false
		}
		delete(s.pendingCleanup, leaveDone)
		s.mu.Unlock()
		close(leaveDone)
	}()

	if (opDone != nil || len(prior) > 0) && onWait != nil {
		onWait("leave_wait")
	}
	if opCancel != nil {
		opCancel()
	}
	if opDone != nil {
		<-opDone
	}
	waitAll(prior)

	detachCtx, detachCancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
	pauseErr := s.sender.PauseTransport(detachCtx)
	_, detachErr := s.transport.Detach(detachCtx)
	detachCancel()

	var closeErr error
	if conn != nil {
		closeErr = s.closeConnBounded(ctx, conn)
	}
	var ackErr error
	if leaveAckCh != nil && closeErr == nil {
		ackErr = s.waitLeaveDisconnectAck(ctx, leaveGen, leaveAckCh)
	}
	return errors.Join(pauseErr, detachErr, closeErr, ackErr)
}

// Close permanently terminates the session and closes any active VoiceConn.
// Close is idempotent across concurrent and repeated callers.
func (s *GuildSession) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.closeDone != nil {
		closeDone := s.closeDone
		onWait := s.onWaitCleanup
		s.mu.Unlock()
		if onWait != nil {
			onWait("close_wait_done")
		}
		if err := waitDoneCtx(ctx, closeDone); err != nil {
			return err
		}
		s.mu.Lock()
		err := s.closeErr
		s.mu.Unlock()
		return err
	}

	closeDone := make(chan struct{})
	s.closeDone = closeDone
	s.closing = true
	s.opGen++
	opCancel := s.opCancel
	opDone := s.opDone
	conn := s.conn
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.conn = nil
	s.channelID = 0
	s.state = StateClosed
	prior := s.snapshotCleanupLocked()
	s.ensurePendingCleanupLocked(closeDone)
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	budgetCtx, budgetCancel := s.newCloseBudgetCtx(ctx)
	defer budgetCancel()

	if (opDone != nil || len(prior) > 0) && onWait != nil {
		onWait("close_wait_prior")
	}
	// Step 1: Preempt ops and stop new sender scheduling.
	if opCancel != nil {
		opCancel()
	}

	var preWaitErr error
	if opDone != nil {
		if err := waitDoneCtx(budgetCtx, opDone); err != nil {
			preWaitErr = errors.Join(preWaitErr, fmt.Errorf("wait operation exit: %w", err))
		}
	}
	if len(prior) > 0 {
		if err := waitAllCtx(budgetCtx, prior); err != nil {
			preWaitErr = errors.Join(preWaitErr, fmt.Errorf("wait prior cleanup: %w", err))
		}
	}

	s.sender.BeginClose()

	// Step 2: Reject new transport ops and attempt bounded drain.
	detachCtx, detachCancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
	_, trCloseErr := s.transport.Close(detachCtx)
	detachCancel()

	// Step 3: Close owned VoiceConn to unblock any wedged transport write.
	var connCloseErr error
	if conn != nil {
		connCloseErr = s.closeConnWithBudget(budgetCtx, conn)
	}

	// Step 4: Confirm transport drain after VoiceConn closure if Step 2 timed out.
	var drainErr error
	if trCloseErr != nil {
		drainErr = s.transport.WaitDrained(budgetCtx)
	}

	// Step 5: Await AudioSender loop exit and owned TrackSource closure.
	senderErr := s.sender.WaitClosed(budgetCtx)

	err := errors.Join(preWaitErr, trCloseErr, connCloseErr, drainErr, senderErr)
	s.mu.Lock()
	s.closeErr = err
	delete(s.pendingCleanup, closeDone)
	s.mu.Unlock()
	close(closeDone)
	return err
}

// TryAckMoveDisconnect atomically consumes a pending intentional Move disconnect
// acknowledgment if one is currently armed.
func (s *GuildSession) TryAckMoveDisconnect() bool {
	s.mu.Lock()
	consumed := s.consumeMoveDisconnectAckLocked()
	s.mu.Unlock()
	return consumed
}

func (s *GuildSession) consumeMoveDisconnectAckLocked() bool {
	if (s.state != StateMoving && !s.leaveAcking) || s.moveAckCh == nil || s.closing {
		return false
	}
	ch := s.moveAckCh
	s.moveAckCh = nil
	s.moveAckGen = 0
	s.leaveAcking = false
	close(ch)
	return true
}

func (s *GuildSession) waitLeaveDisconnectAck(ctx context.Context, leaveGen uint64, ackCh chan struct{}) error {
	s.mu.Lock()
	onWait := s.onWaitMoveAck
	s.mu.Unlock()

	select {
	case <-ackCh:
		return nil
	default:
	}

	if onWait != nil {
		onWait()
	}

	timer := time.NewTimer(s.opts.MoveDisconnectTimeout)
	defer timer.Stop()

	select {
	case <-ackCh:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if s.moveAckGen == leaveGen {
			s.moveAckGen = 0
			s.moveAckCh = nil
			s.leaveAcking = false
		}
		s.mu.Unlock()
		return ctx.Err()
	case <-timer.C:
		s.mu.Lock()
		if s.moveAckGen == leaveGen && s.moveAckCh == ackCh {
			s.moveAckGen = 0
			s.moveAckCh = nil
			s.leaveAcking = false
		}
		s.mu.Unlock()
		select {
		case <-ackCh:
			return nil
		default:
			return ErrMoveDisconnectAckTimeout
		}
	}
}

func (s *GuildSession) waitMoveDisconnectAck(opCtx context.Context, myGen uint64, moveAckCh chan struct{}) error {
	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		if s.moveAckGen == myGen {
			s.moveAckGen = 0
			s.moveAckCh = nil
		}
		closing := s.closing
		s.mu.Unlock()
		return preemptedErr(closing, opCtx)
	}
	onWait := s.onWaitMoveAck
	s.mu.Unlock()

	select {
	case <-moveAckCh:
		return nil
	default:
	}

	if onWait != nil {
		onWait()
	}

	timer := time.NewTimer(s.opts.MoveDisconnectTimeout)
	defer timer.Stop()

	select {
	case <-moveAckCh:
		return nil
	case <-opCtx.Done():
		s.mu.Lock()
		if s.moveAckGen == myGen {
			s.moveAckGen = 0
			s.moveAckCh = nil
		}
		closing := s.closing
		s.mu.Unlock()
		return preemptedErr(closing, opCtx)
	case <-timer.C:
		s.mu.Lock()
		preempted := s.opGen != myGen || s.closing || s.state != StateMoving
		closing := s.closing
		if s.moveAckGen == myGen && s.moveAckCh == moveAckCh {
			s.moveAckGen = 0
			s.moveAckCh = nil
			s.mu.Unlock()
			return ErrMoveDisconnectAckTimeout
		}
		s.mu.Unlock()

		select {
		case <-moveAckCh:
			return nil
		default:
			if preempted {
				return preemptedErr(closing, opCtx)
			}
			return ErrMoveDisconnectAckTimeout
		}
	}
}

func (s *GuildSession) finalizeFailedMove(myGen uint64, err error) error {
	s.mu.Lock()
	if s.moveAckGen == myGen {
		s.moveAckGen = 0
		s.moveAckCh = nil
	}
	if s.opGen == myGen && s.state == StateMoving && !s.closing {
		s.state = StateDisconnected
		s.channelID = 0
		s.lastErr = err
	}
	s.mu.Unlock()
	return err
}

// OnVoiceStateUpdate processes bot voice state events from Discord.
// A nil channelID signals an external disconnect unless consumed as an expected Move ack.
func (s *GuildSession) OnVoiceStateUpdate(channelID *snowflake.ID) {
	if channelID != nil {
		return
	}

	s.mu.Lock()
	if s.consumeMoveDisconnectAckLocked() {
		s.mu.Unlock()
		return
	}
	if s.state == StateIdle || s.state == StateDisconnected || s.state == StateClosed || s.closing {
		prior := s.snapshotCleanupLocked()
		closeDone := s.closeDone
		onWait := s.onWaitCleanup
		s.mu.Unlock()
		if (closeDone != nil || len(prior) > 0) && onWait != nil {
			onWait("disconnect_wait")
		}
		if closeDone != nil {
			<-closeDone
		}
		waitAll(prior)
		return
	}

	s.opGen++
	opCancel := s.opCancel
	opDone := s.opDone
	conn := s.conn
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.conn = nil
	s.channelID = 0
	s.lastErr = ErrExternalDisconnect
	s.state = StateDisconnected
	prior := s.snapshotCleanupLocked()
	discDone := s.registerCleanupLocked()
	s.mu.Unlock()

	defer func() {
		s.unregisterCleanup(discDone)
		close(discDone)
	}()

	if opCancel != nil {
		opCancel()
	}
	if opDone != nil {
		<-opDone
	}
	waitAll(prior)

	detachCtx, detachCancel := context.WithTimeout(context.Background(), s.opts.DetachTimeout)
	pauseErr := s.sender.PauseTransport(detachCtx)
	_, detachErr := s.transport.Detach(detachCtx)
	detachCancel()

	var closeErr error
	if conn != nil {
		closeErr = s.closeConnBounded(context.Background(), conn)
	}
	if tearErr := errors.Join(pauseErr, detachErr, closeErr); tearErr != nil {
		s.mu.Lock()
		if s.state == StateDisconnected && !s.closing {
			s.lastErr = errors.Join(s.lastErr, tearErr)
		}
		s.mu.Unlock()
	}
}

// OnVoiceServerUpdate records the latest voice server endpoint for the guild.
func (s *GuildSession) OnVoiceServerUpdate(endpoint string) {
	s.mu.Lock()
	if s.state != StateClosed && !s.closing {
		s.voiceServerEndpoint = endpoint
		s.voiceServerUpdates++
	}
	s.mu.Unlock()
}

// OnGatewayReconnect records a main-gateway Ready/Resumed event without tearing down
// healthy voice sessions.
func (s *GuildSession) OnGatewayReconnect(resumed bool) {
	s.mu.Lock()
	if s.state != StateClosed && !s.closing {
		s.gatewayReconnects++
		if resumed {
			s.gatewayResumes++
		}
	}
	s.mu.Unlock()
}

func (s *GuildSession) newCloseBudgetCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, s.opts.CloseTimeout)
}

func (s *GuildSession) closeConnBounded(ctx context.Context, conn VoiceConn) error {
	budgetCtx, cancel := s.newCloseBudgetCtx(ctx)
	defer cancel()
	return s.closeConnWithBudget(budgetCtx, conn)
}

// closeConnWithBudget bounds waiting on conn.Close(budgetCtx). If conn.Close
// ignores budgetCtx, the helper goroutine remains running until conn.Close
// returns, while the caller immediately receives ErrConnCloseTimeout.
func (s *GuildSession) closeConnWithBudget(budgetCtx context.Context, conn VoiceConn) error {
	if conn == nil {
		return nil
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- conn.Close(budgetCtx)
	}()
	select {
	case err := <-errCh:
		return err
	case <-budgetCtx.Done():
		return fmt.Errorf("%w: %w", ErrConnCloseTimeout, budgetCtx.Err())
	}
}

func (s *GuildSession) snapshotCleanupLocked() []chan struct{} {
	if len(s.pendingCleanup) == 0 {
		return nil
	}
	chans := make([]chan struct{}, 0, len(s.pendingCleanup))
	for ch := range s.pendingCleanup {
		chans = append(chans, ch)
	}
	return chans
}

func (s *GuildSession) registerCleanupLocked() chan struct{} {
	done := make(chan struct{})
	s.pendingCleanup[done] = struct{}{}
	return done
}

func (s *GuildSession) ensurePendingCleanupLocked(done chan struct{}) {
	s.pendingCleanup[done] = struct{}{}
}

func (s *GuildSession) unregisterCleanup(done chan struct{}) {
	s.mu.Lock()
	delete(s.pendingCleanup, done)
	s.mu.Unlock()
}

func (s *GuildSession) waitClosed(ctx context.Context) error {
	s.mu.Lock()
	closeDone := s.closeDone
	s.mu.Unlock()
	if closeDone == nil {
		return nil
	}
	return waitDoneCtx(ctx, closeDone)
}

func waitAll(chans []chan struct{}) {
	for _, ch := range chans {
		<-ch
	}
}

func waitAllCtx(ctx context.Context, chans []chan struct{}) error {
	for _, ch := range chans {
		if err := waitDoneCtx(ctx, ch); err != nil {
			return err
		}
	}
	return nil
}

func waitDoneCtx(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func preemptedErr(closing bool, opCtx context.Context) error {
	if closing {
		return ErrSessionClosed
	}
	if err := opCtx.Err(); err != nil {
		return err
	}
	return ErrExternalDisconnect
}

func normalizeSessionOptions(opts SessionOptions) (SessionOptions, error) {
	if opts.CloseTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("%w: close timeout %s", ErrInvalidTimeout, opts.CloseTimeout)
	}
	if opts.MoveDisconnectTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("%w: move disconnect timeout %s", ErrInvalidTimeout, opts.MoveDisconnectTimeout)
	}
	if opts.DetachTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("%w: detach timeout %s", ErrInvalidTimeout, opts.DetachTimeout)
	}
	if opts.CloseTimeout == 0 {
		opts.CloseTimeout = defaultCloseTimeout
	}
	if opts.MoveDisconnectTimeout == 0 {
		opts.MoveDisconnectTimeout = defaultMoveDisconnectTimeout
	}
	if opts.DetachTimeout == 0 {
		opts.DetachTimeout = defaultDetachTimeout
	}
	return opts, nil
}
