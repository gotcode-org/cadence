package voice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const defaultCloseTimeout = 5 * time.Second

// SessionState describes the lifecycle state of a single-guild voice session.
type SessionState string

const (
	StateIdle         SessionState = "idle"
	StateConnecting   SessionState = "connecting"
	StatePlaying      SessionState = "playing"
	StatePaused       SessionState = "paused"
	StateMoving       SessionState = "moving"
	StateDisconnected SessionState = "disconnected"
	StateClosed       SessionState = "closed"
)

var (
	// ErrInvalidGuildID indicates a zero guild snowflake ID was supplied.
	ErrInvalidGuildID = errors.New("guild ID must be positive")
	// ErrInvalidChannelID indicates a zero channel snowflake ID was supplied.
	ErrInvalidChannelID = errors.New("channel ID must be positive")
	// ErrNilConnFactory indicates a nil ConnFactory was supplied.
	ErrNilConnFactory = errors.New("voice connection factory is nil")
	// ErrNilVoiceManager indicates a nil disgo voice.Manager was supplied.
	ErrNilVoiceManager = errors.New("disgo voice manager is nil")
	// ErrNilDAVEFactory indicates a nil DAVE factory was supplied.
	ErrNilDAVEFactory = errors.New("DAVE factory is nil")
	// ErrSessionClosed indicates an operation was attempted on a closed GuildSession.
	ErrSessionClosed = errors.New("guild session closed")
	// ErrAlreadyConnected indicates Join was called for a different channel while connected.
	ErrAlreadyConnected = errors.New("guild session already connected to another channel")
	// ErrNotConnected indicates a connected-only operation was attempted while disconnected/idle.
	ErrNotConnected = errors.New("guild session is not connected")
	// ErrOperationInProgress indicates Join or Move is already running on the session.
	ErrOperationInProgress = errors.New("voice connection operation already in progress")
	// ErrUnsupportedMoveStrategy indicates an unsupported MoveStrategy was configured.
	ErrUnsupportedMoveStrategy = errors.New("unsupported channel move strategy")
	// ErrSourceExhausted indicates the finite audio source reached EOF and cannot resume/skip.
	ErrSourceExhausted = errors.New("audio source exhausted")
	// ErrExternalDisconnect indicates Discord disconnected the bot from the voice channel.
	ErrExternalDisconnect = errors.New("disconnected externally by Discord")
	// ErrMoveDisconnectAckTimeout indicates MoveStrategyRejoin timed out waiting for the old connection's disconnect event.
	ErrMoveDisconnectAckTimeout = errors.New("timed out waiting for move disconnect acknowledgment")
	// ErrOldConnStillRegistered indicates the old DisGo voice connection remained registered after disconnect teardown.
	ErrOldConnStillRegistered = errors.New("old voice connection still registered in voice manager")
)

// VoiceConn abstracts the per-guild DisGo voice connection operations owned by GuildSession.
type VoiceConn interface {
	Transport
	Open(ctx context.Context, channelID snowflake.ID, selfMute, selfDeaf bool) error
	Close(ctx context.Context)
	ChannelID() *snowflake.ID
}

// ConnFactory creates a fresh per-guild VoiceConn.
type ConnFactory func(guildID snowflake.ID) (VoiceConn, error)

// DAVEInspectable is an optional VoiceConn extension exposing key-free guild DAVE observability.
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

// DisGoVoiceConn adapts a DisGo voice.Conn to VoiceConn and optional DAVEInspectable.
type DisGoVoiceConn struct {
	*DisGoTransport
	conn        disgovoice.Conn
	mgr         disgovoice.Manager
	daveFactory *dave.Factory
}

var (
	_ VoiceConn             = (*DisGoVoiceConn)(nil)
	_ DAVEInspectable       = (*DisGoVoiceConn)(nil)
	_ disconnectAckConn     = (*DisGoVoiceConn)(nil)
	_ managerRemovalChecker = (*DisGoVoiceConn)(nil)
)

func (c *DisGoVoiceConn) expectsDisconnectAck() bool {
	return true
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

// Close closes the DisGo voice connection and awaits bounded DAVE session cleanup when wired.
func (c *DisGoVoiceConn) Close(ctx context.Context) {
	c.conn.Close(ctx)
	if c.daveFactory != nil {
		if sess := c.conn.DAVE(); sess != nil {
			_ = c.daveFactory.CloseSession(ctx, sess)
		}
	}
}

// ChannelID returns the currently connected voice channel ID, or nil if disconnected.
func (c *DisGoVoiceConn) ChannelID() *snowflake.ID {
	return c.conn.ChannelID()
}

// DAVESnapshot returns a key-free DAVE status snapshot for this connection.
func (c *DisGoVoiceConn) DAVESnapshot() (dave.Snapshot, bool) {
	return dave.Inspect(c.conn.DAVE())
}

// EpochCode returns the public 30-digit DAVE verification code for this connection.
func (c *DisGoVoiceConn) EpochCode(ctx context.Context) (string, error) {
	return dave.EpochCode(ctx, c.conn.DAVE())
}

// WaitDAVEReady blocks until the connection's first DAVE E2EE epoch activates or ctx is done.
func (c *DisGoVoiceConn) WaitDAVEReady(ctx context.Context) (time.Duration, error) {
	return dave.WaitReady(ctx, c.conn.DAVE())
}

// NewDisGoConnFactory builds a ConnFactory backed by a DisGo voice.Manager.
func NewDisGoConnFactory(mgr disgovoice.Manager, writeTimeout time.Duration) (ConnFactory, error) {
	return newDisGoConnFactory(mgr, writeTimeout, nil)
}

// NewDisGoConnFactoryWithDAVE builds a ConnFactory backed by mgr and wires daveFactory for
// bounded per-connection DAVE session shutdown and pruning on Close.
func NewDisGoConnFactoryWithDAVE(mgr disgovoice.Manager, writeTimeout time.Duration, daveFactory *dave.Factory) (ConnFactory, error) {
	if daveFactory == nil {
		return nil, ErrNilDAVEFactory
	}
	return newDisGoConnFactory(mgr, writeTimeout, daveFactory)
}

func newDisGoConnFactory(mgr disgovoice.Manager, writeTimeout time.Duration, daveFactory *dave.Factory) (ConnFactory, error) {
	if mgr == nil {
		return nil, ErrNilVoiceManager
	}
	if writeTimeout < 0 {
		return nil, fmt.Errorf("write timeout must be non-negative, got %s", writeTimeout)
	}
	return func(guildID snowflake.ID) (VoiceConn, error) {
		conn := mgr.CreateConn(guildID)
		tr, err := NewDisGoTransport(conn, writeTimeout)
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

// SessionSource extends audio.FrameSource with per-session playback controls.
type SessionSource interface {
	audio.FrameSource
	SetFrequency(hz float64) error
	SetPaused(paused bool)
	Paused() bool
}

var _ SessionSource = (*audio.ToneSource)(nil)

// SourceFactory creates a fresh SessionSource initialized at freqHz.
type SourceFactory func(freqHz float64) (SessionSource, error)

// SessionOptions configures a single-guild GuildSession.
type SessionOptions struct {
	MoveStrategy          config.MoveStrategy
	Tone                  audio.ToneOptions
	Sender                SenderOptions
	SourceFactory         SourceFactory
	CloseTimeout          time.Duration
	MoveDisconnectTimeout time.Duration
}

// SessionSnapshot captures an immutable point-in-time view of a GuildSession.
type SessionSnapshot struct {
	GuildID             snowflake.ID
	ChannelID           snowflake.ID
	State               SessionState
	FrequencyHz         float64
	SourceEOF           bool
	LastErr             error
	VoiceServerEndpoint string
	VoiceServerUpdates  uint64
	GatewayReconnects   uint64
	GatewayResumes      uint64
	DAVEAvailable       bool
	DAVE                dave.Snapshot
	Stats               observe.SenderStatsSnapshot
}

// GuildSession owns the voice connection, audio source, AudioSender, and metrics for one guild.
type GuildSession struct {
	guildID       snowflake.ID
	connFactory   ConnFactory
	sourceFactory SourceFactory
	opts          SessionOptions
	metrics       *observe.SenderMetrics

	mu                  sync.Mutex
	state               SessionState
	closing             bool
	channelID           snowflake.ID
	freqHz              float64
	sourceEOF           bool
	lastErr             error
	conn                VoiceConn
	source              SessionSource
	sender              *AudioSender
	opGen               uint64
	opCancel            context.CancelFunc
	opDone              chan struct{}
	moveAckGen          uint64
	moveAckCh           chan struct{}
	voiceServerEndpoint string
	voiceServerUpdates  uint64
	gatewayReconnects   uint64
	gatewayResumes      uint64

	watchDone          chan struct{}
	pendingCleanup     map[chan struct{}]struct{}
	closeDone          chan struct{}
	closeErr           error
	onWatcherExit      func()
	onWaitCleanup      func(point string)
	onAfterWaitCleanup func(point string)
	onWaitMoveAck      func()
}

// NewGuildSession validates options and creates an idle GuildSession for guildID.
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

	freqHz := norm.Tone.FrequencyHz
	if freqHz == 0 {
		freqHz = audio.DefaultFrequencyHz
	}

	srcFactory := norm.SourceFactory
	if srcFactory == nil {
		baseTone := norm.Tone
		srcFactory = func(hz float64) (SessionSource, error) {
			toneOpts := baseTone
			toneOpts.FrequencyHz = hz
			return audio.NewToneSource(toneOpts)
		}
	}

	return &GuildSession{
		guildID:        guildID,
		connFactory:    connFactory,
		sourceFactory:  srcFactory,
		opts:           norm,
		metrics:        observe.NewSenderMetrics(),
		state:          StateIdle,
		freqHz:         freqHz,
		pendingCleanup: make(map[chan struct{}]struct{}),
	}, nil
}

// GuildID returns the guild snowflake ID owned by this session.
func (s *GuildSession) GuildID() snowflake.ID {
	return s.guildID
}

// State returns the current lifecycle state.
func (s *GuildSession) State() SessionState {
	s.mu.Lock()
	st := s.state
	s.mu.Unlock()
	return st
}

// Stats returns an immutable snapshot of this guild's sender metrics.
func (s *GuildSession) Stats() observe.SenderStatsSnapshot {
	return s.metrics.Snapshot()
}

// Snapshot returns an immutable point-in-time view of session state and metrics.
func (s *GuildSession) Snapshot() SessionSnapshot {
	s.mu.Lock()
	snap := SessionSnapshot{
		GuildID:             s.guildID,
		ChannelID:           s.channelID,
		State:               s.state,
		FrequencyHz:         s.freqHz,
		SourceEOF:           s.sourceEOF,
		LastErr:             s.lastErr,
		VoiceServerEndpoint: s.voiceServerEndpoint,
		VoiceServerUpdates:  s.voiceServerUpdates,
		GatewayReconnects:   s.gatewayReconnects,
		GatewayResumes:      s.gatewayResumes,
	}
	conn := s.conn
	s.mu.Unlock()
	snap.Stats = s.metrics.Snapshot()
	if ins, ok := conn.(DAVEInspectable); ok {
		snap.DAVE, snap.DAVEAvailable = ins.DAVESnapshot()
	}
	return snap
}

func (s *GuildSession) inspectableConn() (DAVEInspectable, error) {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return nil, ErrSessionClosed
	}
	if s.conn == nil || (s.state != StatePlaying && s.state != StatePaused) {
		s.mu.Unlock()
		return nil, ErrNotConnected
	}
	conn := s.conn
	s.mu.Unlock()

	ins, ok := conn.(DAVEInspectable)
	if !ok {
		return nil, dave.ErrNotInspectable
	}
	return ins, nil
}

// EpochCode returns the public 30-digit DAVE verification code for the active guild connection.
func (s *GuildSession) EpochCode(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ins, err := s.inspectableConn()
	if err != nil {
		return "", err
	}
	return ins.EpochCode(ctx)
}

// WaitDAVEReady blocks until the guild connection's first DAVE E2EE epoch activates or ctx is done.
func (s *GuildSession) WaitDAVEReady(ctx context.Context) (time.Duration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	ins, err := s.inspectableConn()
	if err != nil {
		return 0, err
	}
	return ins.WaitDAVEReady(ctx)
}

// Join connects to channelID and starts audio delivery for this guild.
// Join is idempotent when already connected to channelID.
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
	if s.state == StatePlaying || s.state == StatePaused {
		ch := s.channelID
		s.mu.Unlock()
		if ch == channelID {
			return nil
		}
		return ErrAlreadyConnected
	}

	prevState := s.state
	freqHz := s.freqHz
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

	conn, source, sender, err := s.openAndStartPipeline(opCtx, myGen, StateConnecting, channelID, freqHz, false)
	if err != nil {
		s.mu.Lock()
		if s.opGen == myGen && s.state == StateConnecting && !s.closing {
			s.state = prevState
			s.lastErr = err
		}
		s.mu.Unlock()
		return err
	}

	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateConnecting {
		closing := s.closing
		s.mu.Unlock()
		s.teardownTuple(ctx, sender, source, conn, nil, nil)
		return preemptedErr(closing, opCtx)
	}
	s.conn = conn
	s.source = source
	s.sender = sender
	s.channelID = channelID
	s.sourceEOF = false
	s.lastErr = nil
	s.state = StatePlaying
	s.startSenderWatcherLocked(sender)
	s.mu.Unlock()
	return nil
}

// Move moves an active session to targetChannelID using MoveStrategyRejoin.
// MoveStrategyInPlace is explicitly rejected with ErrUnsupportedMoveStrategy.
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
	if s.opts.MoveStrategy != config.MoveStrategyRejoin {
		st := s.opts.MoveStrategy
		s.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrUnsupportedMoveStrategy, st)
	}
	if s.opDone != nil {
		s.mu.Unlock()
		return ErrOperationInProgress
	}
	if s.state != StatePlaying && s.state != StatePaused {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.channelID == targetChannelID {
		s.mu.Unlock()
		return nil
	}

	wasPaused := s.state == StatePaused
	freqHz := s.freqHz
	oldSender := s.sender
	oldSource := s.source
	oldConn := s.conn
	oldWatchDone := s.watchDone
	s.sender = nil
	s.source = nil
	s.conn = nil
	s.watchDone = nil
	prior := s.snapshotCleanupLocked()

	var moveAckCh chan struct{}
	if ackConn, ok := oldConn.(disconnectAckConn); ok && ackConn.expectsDisconnectAck() {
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

	// Rejoin step 1-3: stop old sender, wait for old watcher/cleanup, close old source, close old connection.
	s.teardownTuple(ctx, oldSender, oldSource, oldConn, oldWatchDone, prior)

	// Rejoin step 4: wait boundedly for the expected disconnect echo before creating any replacement conn.
	if moveAckCh != nil {
		if err := s.waitMoveDisconnectAck(opCtx, myGen, moveAckCh); err != nil {
			s.finalizeFailedMove(myGen, err)
			return err
		}
	}

	// Rejoin step 5: verify old connection is no longer registered in DisGo's VoiceManager.
	if remConn, ok := oldConn.(managerRemovalChecker); ok && !remConn.removedFromManager() {
		err := ErrOldConnStillRegistered
		s.finalizeFailedMove(myGen, err)
		return err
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

	// Rejoin step 6: create fresh conn, open target channel, start new AudioSender.
	newConn, newSource, newSender, err := s.openAndStartPipeline(opCtx, myGen, StateMoving, targetChannelID, freqHz, wasPaused)
	if err != nil {
		s.finalizeFailedMove(myGen, err)
		return err
	}

	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		s.teardownTuple(ctx, newSender, newSource, newConn, nil, nil)
		return preemptedErr(closing, opCtx)
	}
	s.conn = newConn
	s.source = newSource
	s.sender = newSender
	s.channelID = targetChannelID
	s.sourceEOF = false
	s.lastErr = nil
	if wasPaused {
		s.state = StatePaused
	} else {
		s.state = StatePlaying
	}
	s.startSenderWatcherLocked(newSender)
	s.mu.Unlock()
	return nil
}

// Pause pauses audio output while retaining the voice connection.
func (s *GuildSession) Pause() error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	if s.state == StatePaused {
		s.mu.Unlock()
		return nil
	}
	if s.state != StatePlaying || s.source == nil {
		s.mu.Unlock()
		return ErrNotConnected
	}
	src := s.source
	s.state = StatePaused
	s.mu.Unlock()

	src.SetPaused(true)
	return nil
}

// Resume resumes audio output on a paused session whose source has not exhausted.
func (s *GuildSession) Resume() error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	if s.state == StatePlaying {
		s.mu.Unlock()
		return nil
	}
	if s.state != StatePaused {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.sourceEOF || s.source == nil {
		s.mu.Unlock()
		return ErrSourceExhausted
	}
	src := s.source
	s.state = StatePlaying
	s.mu.Unlock()

	src.SetPaused(false)
	return nil
}

// Skip updates the tone frequency in Hz on an active session without rebuilding transport.
func (s *GuildSession) Skip(freqHz float64) error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	if s.state != StatePlaying && s.state != StatePaused {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.sourceEOF || s.source == nil {
		s.mu.Unlock()
		return ErrSourceExhausted
	}
	src := s.source
	s.mu.Unlock()

	if err := src.SetFrequency(freqHz); err != nil {
		return err
	}

	s.mu.Lock()
	if s.source == src {
		s.freqHz = freqHz
	}
	s.mu.Unlock()
	return nil
}

// Leave disconnects from any active voice channel, cleans up owned resources, and transitions to Idle.
// Leave is idempotent on Idle or Disconnected sessions.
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
	if (s.state == StateIdle || s.state == StateDisconnected) &&
		s.opDone == nil && s.sender == nil && s.source == nil && s.conn == nil {
		prior := s.snapshotCleanupLocked()
		onWait := s.onWaitCleanup
		onAfter := s.onAfterWaitCleanup
		s.state = StateIdle
		s.channelID = 0
		s.sourceEOF = false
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
	opCancel := s.opCancel
	opDone := s.opDone
	sender := s.sender
	source := s.source
	conn := s.conn
	watchDone := s.watchDone
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.sender = nil
	s.source = nil
	s.conn = nil
	s.watchDone = nil
	s.channelID = 0
	s.sourceEOF = false
	s.lastErr = nil
	s.state = StateIdle
	prior := s.snapshotCleanupLocked()
	leaveDone := s.registerCleanupLocked()
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	defer func() {
		s.unregisterCleanup(leaveDone)
		close(leaveDone)
	}()

	if (opDone != nil || watchDone != nil || len(prior) > 0) && onWait != nil {
		onWait("leave_wait")
	}
	if opCancel != nil {
		opCancel()
	}
	if opDone != nil {
		<-opDone
	}

	return s.teardownTuple(ctx, sender, source, conn, watchDone, prior)
}

// Close permanently terminates the session, stops its sender, and releases all owned resources.
// Close is idempotent.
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
		<-closeDone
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
	sender := s.sender
	source := s.source
	conn := s.conn
	watchDone := s.watchDone
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.sender = nil
	s.source = nil
	s.conn = nil
	s.watchDone = nil
	s.channelID = 0
	s.sourceEOF = false
	s.state = StateClosed
	prior := s.snapshotCleanupLocked()
	s.ensurePendingCleanupLocked(closeDone)
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	if (opDone != nil || watchDone != nil || len(prior) > 0) && onWait != nil {
		onWait("close_wait_prior")
	}
	if opCancel != nil {
		opCancel()
	}
	if opDone != nil {
		<-opDone
	}

	err := s.teardownTuple(ctx, sender, source, conn, watchDone, prior)

	s.mu.Lock()
	s.closeErr = err
	delete(s.pendingCleanup, closeDone)
	s.mu.Unlock()
	close(closeDone)
	return err
}

// TryAckMoveDisconnect atomically consumes a pending intentional Move disconnect
// acknowledgment if one is currently armed. It returns true when the nil voice-state
// event matched an expected MoveStrategyRejoin teardown and was consumed without
// disturbing session state or canceling Move.
func (s *GuildSession) TryAckMoveDisconnect() bool {
	s.mu.Lock()
	consumed := s.consumeMoveDisconnectAckLocked()
	s.mu.Unlock()
	return consumed
}

func (s *GuildSession) consumeMoveDisconnectAckLocked() bool {
	if s.state != StateMoving || s.moveAckCh == nil || s.closing {
		return false
	}
	ch := s.moveAckCh
	s.moveAckCh = nil
	s.moveAckGen = 0
	close(ch)
	return true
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

func (s *GuildSession) finalizeFailedMove(myGen uint64, err error) {
	s.mu.Lock()
	if s.moveAckGen == myGen {
		s.moveAckGen = 0
		s.moveAckCh = nil
	}
	if s.opGen == myGen && s.state == StateMoving && !s.closing {
		s.state = StateDisconnected
		s.channelID = 0
		s.sourceEOF = false
		s.lastErr = err
	}
	s.mu.Unlock()
}

// OnVoiceStateUpdate processes bot voice state events from Discord.
// A nil channelID signals an external disconnect and tears down owned resources idempotently.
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
	sender := s.sender
	source := s.source
	conn := s.conn
	watchDone := s.watchDone
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.sender = nil
	s.source = nil
	s.conn = nil
	s.watchDone = nil
	s.channelID = 0
	s.sourceEOF = false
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
	_ = s.teardownTuple(context.Background(), sender, source, conn, watchDone, prior)
}

// OnVoiceServerUpdate records the updated voice server endpoint without tearing down healthy sessions.
func (s *GuildSession) OnVoiceServerUpdate(endpoint string) {
	s.mu.Lock()
	if s.state != StateClosed && !s.closing {
		s.voiceServerEndpoint = endpoint
		s.voiceServerUpdates++
	}
	s.mu.Unlock()
}

// OnGatewayReconnect records a main-gateway Ready/Resumed event without speculative teardown.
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

func (s *GuildSession) openAndStartPipeline(
	opCtx context.Context,
	myGen uint64,
	expectedState SessionState,
	channelID snowflake.ID,
	freqHz float64,
	paused bool,
) (VoiceConn, SessionSource, *AudioSender, error) {
	conn, err := s.connFactory(s.guildID)
	if err != nil {
		return nil, nil, nil, err
	}

	if err := conn.Open(opCtx, channelID, false, true); err != nil {
		s.closeConnBounded(context.Background(), conn)
		return nil, nil, nil, err
	}

	s.mu.Lock()
	preempted := s.opGen != myGen || s.closing || s.state != expectedState
	closing := s.closing
	s.mu.Unlock()
	if preempted {
		s.closeConnBounded(context.Background(), conn)
		return nil, nil, nil, preemptedErr(closing, opCtx)
	}

	source, err := s.sourceFactory(freqHz)
	if err != nil {
		s.closeConnBounded(context.Background(), conn)
		return nil, nil, nil, err
	}
	if paused {
		source.SetPaused(true)
	}

	senderOpts := s.opts.Sender
	senderOpts.Metrics = s.metrics
	sender, err := NewAudioSender(source, conn, senderOpts)
	if err != nil {
		_ = source.Close()
		s.closeConnBounded(context.Background(), conn)
		return nil, nil, nil, err
	}

	if err := sender.Start(context.Background()); err != nil {
		_ = sender.Close()
		s.closeConnBounded(context.Background(), conn)
		return nil, nil, nil, err
	}

	return conn, source, sender, nil
}

func (s *GuildSession) startSenderWatcherLocked(sender *AudioSender) {
	watchDone := make(chan struct{})
	s.watchDone = watchDone
	onExit := s.onWatcherExit
	go func() {
		defer func() {
			if onExit != nil {
				onExit()
			}
			s.unregisterCleanup(watchDone)
			close(watchDone)
		}()
		<-sender.Done()
		s.onSenderExited(sender, sender.Err(), watchDone)
	}()
}

func (s *GuildSession) onSenderExited(sender *AudioSender, err error, watchDone chan struct{}) {
	s.mu.Lock()
	if s.sender != sender || s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return
	}
	s.sender = nil
	if s.watchDone == watchDone {
		s.watchDone = nil
	}
	src := s.source
	s.source = nil
	prior := s.snapshotCleanupLocked()
	s.ensurePendingCleanupLocked(watchDone)

	if err == nil {
		// Finite source reached io.EOF cleanly: retain VoiceConn and pause session.
		s.sourceEOF = true
		s.lastErr = nil
		s.state = StatePaused
		s.mu.Unlock()
		waitAll(prior)
		if src != nil {
			_ = src.Close()
		}
		return
	}

	// Terminal sender error: tear down resources and enter Disconnected.
	conn := s.conn
	s.conn = nil
	s.channelID = 0
	s.sourceEOF = false
	s.lastErr = err
	s.state = StateDisconnected
	s.mu.Unlock()

	waitAll(prior)
	if src != nil {
		_ = src.Close()
	}
	if conn != nil {
		s.closeConnBounded(context.Background(), conn)
	}
}

func (s *GuildSession) teardownTuple(ctx context.Context, sender *AudioSender, source SessionSource, conn VoiceConn, watchDone chan struct{}, prior []chan struct{}) error {
	if sender != nil {
		sender.Stop()
	}
	if watchDone != nil {
		<-watchDone
	}
	waitAll(prior)
	var srcErr error
	if source != nil {
		srcErr = source.Close()
	}
	if conn != nil {
		s.closeConnBounded(ctx, conn)
	}
	return srcErr
}

func (s *GuildSession) snapshotCleanupLocked() []chan struct{} {
	if len(s.pendingCleanup) == 0 {
		return nil
	}
	out := make([]chan struct{}, 0, len(s.pendingCleanup))
	for ch := range s.pendingCleanup {
		out = append(out, ch)
	}
	return out
}

func (s *GuildSession) registerCleanupLocked() chan struct{} {
	done := make(chan struct{})
	s.ensurePendingCleanupLocked(done)
	return done
}

func (s *GuildSession) ensurePendingCleanupLocked(done chan struct{}) {
	if s.pendingCleanup == nil {
		s.pendingCleanup = make(map[chan struct{}]struct{})
	}
	s.pendingCleanup[done] = struct{}{}
}

func (s *GuildSession) unregisterCleanup(done chan struct{}) {
	s.mu.Lock()
	delete(s.pendingCleanup, done)
	s.mu.Unlock()
}

func waitAll(chans []chan struct{}) {
	for _, ch := range chans {
		if ch != nil {
			<-ch
		}
	}
}

func waitAllCtx(ctx context.Context, chans []chan struct{}) error {
	for _, ch := range chans {
		if ch == nil {
			continue
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func waitDoneCtx(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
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

func (s *GuildSession) waitClosed(ctx context.Context) error {
	s.mu.Lock()
	closeDone := s.closeDone
	s.mu.Unlock()
	return waitDoneCtx(ctx, closeDone)
}

func (s *GuildSession) closeConnBounded(ctx context.Context, conn VoiceConn) {
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	closeCtx, cancel := context.WithTimeout(ctx, s.opts.CloseTimeout)
	defer cancel()
	conn.Close(closeCtx)
}

func preemptedErr(closing bool, opCtx context.Context) error {
	if closing {
		return ErrSessionClosed
	}
	if err := opCtx.Err(); err != nil {
		return err
	}
	return ErrOperationInProgress
}

func normalizeSessionOptions(opts SessionOptions) (SessionOptions, error) {
	switch opts.MoveStrategy {
	case "":
		opts.MoveStrategy = config.MoveStrategyRejoin
	case config.MoveStrategyRejoin, config.MoveStrategyInPlace:
	default:
		return SessionOptions{}, fmt.Errorf("%w: %s", ErrUnsupportedMoveStrategy, opts.MoveStrategy)
	}
	if opts.CloseTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("close timeout must be non-negative, got %s", opts.CloseTimeout)
	}
	if opts.CloseTimeout == 0 {
		opts.CloseTimeout = defaultCloseTimeout
	}
	if opts.MoveDisconnectTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("move disconnect timeout must be non-negative, got %s", opts.MoveDisconnectTimeout)
	}
	if opts.MoveDisconnectTimeout == 0 {
		opts.MoveDisconnectTimeout = opts.CloseTimeout
	}
	return opts, nil
}
