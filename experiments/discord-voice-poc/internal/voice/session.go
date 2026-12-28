package voice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const (
	defaultCloseTimeout  = 5 * time.Second
	defaultDetachTimeout = 1 * time.Second
)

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
	// ErrWatcherShutdownTimeout indicates Close expired before the sender watcher goroutine exited.
	ErrWatcherShutdownTimeout = errors.New("timed out waiting for sender watcher exit")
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

type ownedVoiceConn struct {
	VoiceConn
	closeOnce sync.Once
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

func (c *ownedVoiceConn) Close(ctx context.Context) {
	if c == nil || c.VoiceConn == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.VoiceConn.Close(ctx)
	})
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
	TrackProvider         TrackProvider
	Controller            ControllerOptions
	Retirer               RetirerOptions
	CloseTimeout          time.Duration
	MoveDisconnectTimeout time.Duration
	DetachTimeout         time.Duration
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

// GuildSession owns the persistent playback transport/controller pipeline and
// active Discord voice connection for one guild.
type GuildSession struct {
	guildID         snowflake.ID
	connFactory     ConnFactory
	sourceFactory   SourceFactory
	opts            SessionOptions
	toneMode        bool
	metrics         *observe.SenderMetrics
	playbackMetrics *observe.PlaybackMetrics
	transport       *SwitchableTransport

	mu                  sync.Mutex
	state               SessionState
	closing             bool
	channelID           snowflake.ID
	freqHz              float64
	sourceEOF           bool
	lastErr             error
	conn                *ownedVoiceConn
	pipeGen             uint64
	retirer             *StreamRetirer
	sender              *AudioSender
	controller          *PlaybackController
	toneProv            *sessionToneProvider
	pipelineFailed      bool
	activeToneSrc       *sessionToneTrackSource
	activeToneTrackID   string
	toneSeq             uint64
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
	onMoveBeforeDetach func()
	onMoveBeforeAttach func()
}

type sessionToneTrackSource struct {
	base      SessionSource
	tone      *audio.ToneSource
	closeOnce sync.Once
	closeErr  error
	sawEOF    atomic.Bool
	errMu     sync.Mutex
	errVal    error
}

func newSessionToneTrackSource(base SessionSource) *sessionToneTrackSource {
	tone, _ := base.(*audio.ToneSource)
	return &sessionToneTrackSource{
		base: base,
		tone: tone,
	}
}

func (a *sessionToneTrackSource) setReadErr(err error) {
	a.errMu.Lock()
	if a.errVal == nil {
		a.errVal = err
	}
	a.errMu.Unlock()
}

func (a *sessionToneTrackSource) readErr() error {
	a.errMu.Lock()
	err := a.errVal
	a.errMu.Unlock()
	return err
}

func (a *sessionToneTrackSource) readNextFrame(ctx context.Context) ([]byte, error) {
	if a.tone != nil {
		return a.tone.NextFrameContext(ctx)
	}
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		frame, err := a.base.NextFrame()
		if err != nil || len(frame) > 0 {
			return frame, err
		}
		timer := time.NewTimer(5 * time.Millisecond)
		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}
		select {
		case <-timer.C:
		case <-ctxDone:
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

func (a *sessionToneTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	frame, err := a.readNextFrame(ctx)
	if err != nil {
		if errors.Is(err, io.EOF) {
			a.sawEOF.Store(true)
		} else if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			a.setReadErr(err)
		}
	}
	return frame, err
}

func (a *sessionToneTrackSource) Close() error {
	a.closeOnce.Do(func() {
		a.closeErr = a.base.Close()
	})
	return a.closeErr
}

type sessionToneProvider struct {
	sess        *GuildSession
	mu          sync.Mutex
	lastTrackID string
	lastSrc     *sessionToneTrackSource
}

func (p *sessionToneProvider) Open(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	p.sess.mu.Lock()
	freqHz := p.sess.freqHz
	p.sess.mu.Unlock()

	src, err := p.sess.sourceFactory(freqHz)
	if err != nil {
		return nil, err
	}
	wrapped := newSessionToneTrackSource(src)

	p.mu.Lock()
	p.lastTrackID = track.TrackID
	p.lastSrc = wrapped
	p.mu.Unlock()

	return wrapped, nil
}

func (p *sessionToneProvider) take(trackID string) *sessionToneTrackSource {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastTrackID != trackID {
		return nil
	}
	src := p.lastSrc
	p.lastTrackID = ""
	p.lastSrc = nil
	return src
}

func (p *sessionToneProvider) clear(trackID string) {
	p.mu.Lock()
	if p.lastTrackID == trackID {
		p.lastTrackID = ""
		p.lastSrc = nil
	}
	p.mu.Unlock()
}

// NewGuildSession validates options and creates an idle GuildSession for guildID
// with an initialized persistent SwitchableTransport, AudioSender, StreamRetirer,
// and PlaybackController pipeline.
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

	playMetrics := norm.Controller.Metrics
	if playMetrics == nil {
		playMetrics = norm.Retirer.Metrics
	}
	if playMetrics == nil {
		playMetrics = observe.NewPlaybackMetrics()
	}

	s := &GuildSession{
		guildID:         guildID,
		connFactory:     connFactory,
		sourceFactory:   srcFactory,
		opts:            norm,
		toneMode:        norm.TrackProvider == nil,
		metrics:         observe.NewSenderMetrics(),
		playbackMetrics: playMetrics,
		transport:       NewSwitchableTransport(),
		state:           StateIdle,
		freqHz:          freqHz,
		pendingCleanup:  make(map[chan struct{}]struct{}),
	}

	s.mu.Lock()
	err = s.initPipelineLocked()
	s.mu.Unlock()
	if err != nil {
		_, _ = s.transport.Close(context.Background())
		return nil, err
	}
	return s, nil
}

func (s *GuildSession) initPipelineLocked() error {
	retOpts := s.opts.Retirer
	if retOpts.Metrics == nil {
		retOpts.Metrics = s.playbackMetrics
	}
	retirer, err := NewStreamRetirer(retOpts)
	if err != nil {
		return err
	}

	senderOpts := s.opts.Sender
	senderOpts.Metrics = s.metrics
	sender, err := NewPersistentAudioSender(s.transport, senderOpts)
	if err != nil {
		retirer.Close()
		return err
	}
	if err := sender.Start(context.Background()); err != nil {
		_ = sender.Close()
		retirer.Close()
		return err
	}

	nextGen := s.pipeGen + 1
	var toneProv *sessionToneProvider
	provider := s.opts.TrackProvider
	if provider == nil {
		toneProv = &sessionToneProvider{sess: s}
		provider = toneProv
	}

	ctrlOpts := s.opts.Controller
	ctrlOpts.Metrics = s.playbackMetrics
	ctrlOpts.SharedRetirer = false

	ctrl, err := NewPlaybackController(sender, retirer, provider, ctrlOpts)
	if err != nil {
		_ = sender.Close()
		retirer.Close()
		return err
	}

	s.pipeGen = nextGen
	s.retirer = retirer
	s.sender = sender
	s.controller = ctrl
	s.toneProv = toneProv
	s.pipelineFailed = false
	s.activeToneSrc = nil
	s.activeToneTrackID = ""
	s.startSenderWatcherLocked(sender, nextGen)
	return nil
}

// Controller returns the session's current PlaybackController.
// Preserved across ordinary Join, Move, and Leave transitions; rebuilt only on
// a subsequent Join after a terminal sender failure, or cleared when closed.
func (s *GuildSession) Controller() *PlaybackController {
	s.mu.Lock()
	ctrl := s.controller
	s.mu.Unlock()
	return ctrl
}

// PlaybackSnapshot returns an immutable snapshot from the session's active PlaybackController.
func (s *GuildSession) PlaybackSnapshot() PlaybackSnapshot {
	ctrl := s.Controller()
	if ctrl == nil {
		return PlaybackSnapshot{State: PlaybackClosed}
	}
	return ctrl.Snapshot()
}

// GuildID returns the guild snowflake ID owned by this session.
func (s *GuildSession) GuildID() snowflake.ID {
	return s.guildID
}

// State returns the current lifecycle state.
func (s *GuildSession) State() SessionState {
	s.mu.Lock()
	s.reconcileConnectedStateLocked()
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
	s.reconcileConnectedStateLocked()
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
	if ins, ok := conn.daveInspectable(); ok {
		snap.DAVE, snap.DAVEAvailable = ins.DAVESnapshot()
	}
	return snap
}

func (s *GuildSession) inspectableConn() (DAVEInspectable, error) {
	s.mu.Lock()
	s.reconcileConnectedStateLocked()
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

	ins, ok := conn.daveInspectable()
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

// Join connects to channelID and ensures the guild's persistent playback pipeline
// is attached. Join is idempotent when already connected to channelID.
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
	s.opGen++
	myGen := s.opGen
	opCtx, opCancel := context.WithCancel(ctx)
	opDone := make(chan struct{})
	s.state = StateConnecting
	s.lastErr = nil
	s.opCancel = opCancel
	s.opDone = opDone
	pipelineFailed := s.pipelineFailed || s.controller == nil
	var oldCtrl *PlaybackController
	var oldWatch chan struct{}
	if pipelineFailed {
		oldCtrl = s.controller
		oldWatch = s.watchDone
		s.controller = nil
		s.sender = nil
		s.retirer = nil
		s.watchDone = nil
		s.activeToneSrc = nil
	}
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

	if pipelineFailed {
		if oldCtrl != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), s.opts.CloseTimeout)
			_ = oldCtrl.Close(shutCtx)
			cancel()
		}
		if oldWatch != nil {
			<-oldWatch
		}

		s.mu.Lock()
		if s.opGen != myGen || s.closing || s.state != StateConnecting {
			closing := s.closing
			s.mu.Unlock()
			return preemptedErr(closing, opCtx)
		}
		if err := s.initPipelineLocked(); err != nil {
			s.pipelineFailed = true
			if s.opGen == myGen && s.state == StateConnecting && !s.closing {
				s.state = prevState
				s.lastErr = err
			}
			s.mu.Unlock()
			return err
		}
		s.mu.Unlock()
	}

	if s.transport.Draining() {
		return revertJoinErr(ErrTransportDetaching)
	}

	rawConn, err := s.connFactory(s.guildID)
	if err != nil {
		return revertJoinErr(err)
	}
	conn := newOwnedVoiceConn(rawConn)

	if err := conn.Open(opCtx, channelID, false, true); err != nil {
		s.closeConnBounded(context.Background(), conn)
		return revertJoinErr(err)
	}

	s.mu.Lock()
	preempted := s.opGen != myGen || s.closing || s.state != StateConnecting
	closing := s.closing
	ctrl := s.controller
	toneProv := s.toneProv
	var toneTrack TrackDescriptor
	if !preempted && s.toneMode {
		s.toneSeq++
		toneTrack = TrackDescriptor{
			TrackID: fmt.Sprintf("tone-%d-%d", s.guildID, s.toneSeq),
		}
	}
	s.mu.Unlock()
	if preempted {
		s.closeConnBounded(context.Background(), conn)
		return preemptedErr(closing, opCtx)
	}

	var toneSrc *sessionToneTrackSource
	if s.toneMode {
		if err := ctrl.Play(opCtx, toneTrack); err != nil {
			if toneProv != nil {
				toneProv.clear(toneTrack.TrackID)
			}
			s.closeConnBounded(context.Background(), conn)
			return revertJoinErr(err)
		}
		if toneProv != nil {
			toneSrc = toneProv.take(toneTrack.TrackID)
		}
	}

	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateConnecting || s.pipelineFailed {
		closing := s.closing
		failed := s.pipelineFailed
		errOut := s.lastErr
		s.mu.Unlock()
		if s.toneMode && !closing {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		s.closeConnBounded(context.Background(), conn)
		if failed && errOut != nil {
			return errOut
		}
		return preemptedErr(closing, opCtx)
	}
	if err := s.transport.Attach(conn); err != nil {
		closing := s.closing
		if !closing {
			s.state = prevState
			s.lastErr = err
		}
		s.mu.Unlock()
		if s.toneMode && !closing {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		s.closeConnBounded(context.Background(), conn)
		return err
	}
	s.conn = conn
	s.channelID = channelID
	s.activeToneSrc = toneSrc
	s.activeToneTrackID = toneTrack.TrackID
	s.sourceEOF = false
	s.lastErr = nil
	s.state = StatePlaying
	s.reconcileConnectedStateLocked()
	s.mu.Unlock()
	return nil
}

// Move moves an active session to targetChannelID using MoveStrategyRejoin while
// preserving the persistent SwitchableTransport, AudioSender, StreamRetirer,
// PlaybackController, and active TrackStream.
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

	// Rejoin step 1: detach old transport from persistent AudioSender (force-closing on timeout).
	detachBudgetCtx, detachBudgetCancel := s.newCloseBudgetCtx(opCtx)
	connToClose, detachErr := s.detachTransportForTeardown(detachBudgetCtx, oldConn)
	detachBudgetCancel()
	if connToClose != nil {
		s.closeConnBounded(opCtx, connToClose)
	}

	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		return preemptedErr(closing, opCtx)
	}
	if s.pipelineFailed {
		errOut := s.lastErr
		if errOut == nil {
			errOut = ErrSenderClosed
		}
		s.mu.Unlock()
		return s.finalizeFailedMove(myGen, errOut)
	}
	s.mu.Unlock()

	if detachErr != nil {
		s.stopPlaybackAndWaitRetirer(context.Background())
		return s.finalizeFailedMove(myGen, detachErr)
	}

	// Rejoin step 2: wait boundedly for the expected disconnect echo before creating any replacement conn.
	if moveAckCh != nil {
		if err := s.waitMoveDisconnectAck(opCtx, myGen, moveAckCh); err != nil {
			if !s.movePreempted(myGen) {
				s.stopPlaybackAndWaitRetirer(context.Background())
			}
			return s.finalizeFailedMove(myGen, err)
		}
	}

	// Rejoin step 3: verify old connection is no longer registered in DisGo's VoiceManager.
	if !oldConn.removedFromManager() {
		err := ErrOldConnStillRegistered
		if !s.movePreempted(myGen) {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		return s.finalizeFailedMove(myGen, err)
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
	if s.pipelineFailed {
		errOut := s.lastErr
		s.mu.Unlock()
		if errOut == nil {
			errOut = ErrSenderClosed
		}
		return s.finalizeFailedMove(myGen, errOut)
	}
	s.mu.Unlock()

	if s.transport.Draining() {
		s.stopPlaybackAndWaitRetirer(context.Background())
		return s.finalizeFailedMove(myGen, ErrTransportDetaching)
	}

	// Rejoin step 4: create and open replacement VoiceConn without touching sender/controller.
	rawNewConn, err := s.connFactory(s.guildID)
	if err != nil {
		if !s.movePreempted(myGen) {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		return s.finalizeFailedMove(myGen, err)
	}
	newConn := newOwnedVoiceConn(rawNewConn)

	if err := newConn.Open(opCtx, targetChannelID, false, true); err != nil {
		s.closeConnBounded(context.Background(), newConn)
		if !s.movePreempted(myGen) {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		return s.finalizeFailedMove(myGen, err)
	}

	if onBeforeAttach != nil {
		onBeforeAttach()
	}

	// Rejoin step 5: atomic preemption check, transport Attach, and controller-reconciled publication under s.mu.
	s.mu.Lock()
	if s.opGen != myGen || s.closing || s.state != StateMoving {
		closing := s.closing
		s.mu.Unlock()
		s.closeConnBounded(context.Background(), newConn)
		return preemptedErr(closing, opCtx)
	}
	if s.pipelineFailed {
		errOut := s.lastErr
		s.mu.Unlock()
		if errOut == nil {
			errOut = ErrSenderClosed
		}
		s.closeConnBounded(context.Background(), newConn)
		return s.finalizeFailedMove(myGen, errOut)
	}
	if err := s.transport.Attach(newConn); err != nil {
		closing := s.closing
		s.mu.Unlock()
		s.closeConnBounded(context.Background(), newConn)
		if !closing && !s.movePreempted(myGen) {
			s.stopPlaybackAndWaitRetirer(context.Background())
		}
		return s.finalizeFailedMove(myGen, err)
	}
	s.conn = newConn
	s.channelID = targetChannelID
	s.lastErr = nil
	s.state = StatePlaying
	s.reconcileConnectedStateLocked()
	s.mu.Unlock()
	return nil
}

func (s *GuildSession) movePreempted(myGen uint64) bool {
	s.mu.Lock()
	preempted := s.opGen != myGen || s.closing || s.state != StateMoving
	s.mu.Unlock()
	return preempted
}

// Pause pauses audio output while retaining the voice connection.
func (s *GuildSession) Pause() error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	s.reconcileConnectedStateLocked()
	if (s.state != StatePlaying && s.state != StatePaused && s.state != StateMoving) || s.pipelineFailed || s.controller == nil {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.toneMode && s.sourceEOF {
		s.mu.Unlock()
		return nil
	}
	ctrl := s.controller
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), s.opts.CloseTimeout)
	err := ctrl.Pause(ctx)
	cancel()

	s.mu.Lock()
	s.reconcileConnectedStateLocked()
	eof := s.toneMode && s.sourceEOF
	s.mu.Unlock()

	if err != nil {
		if errors.Is(err, ErrNothingPlaying) && eof {
			return nil
		}
		return err
	}
	return nil
}

// Resume resumes audio output on a paused session whose source has not exhausted.
func (s *GuildSession) Resume() error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	s.reconcileConnectedStateLocked()
	if (s.state != StatePlaying && s.state != StatePaused && s.state != StateMoving) || s.pipelineFailed || s.controller == nil {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.toneMode && s.sourceEOF {
		s.mu.Unlock()
		return ErrSourceExhausted
	}
	ctrl := s.controller
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), s.opts.CloseTimeout)
	err := ctrl.Resume(ctx)
	cancel()

	s.mu.Lock()
	s.reconcileConnectedStateLocked()
	eof := s.toneMode && s.sourceEOF
	s.mu.Unlock()

	if err != nil {
		if eof && errors.Is(err, ErrNothingPlaying) {
			return ErrSourceExhausted
		}
		return err
	}
	return nil
}

// Skip updates the tone frequency in Hz on an active tone-mode session without
// rebuilding transport.
func (s *GuildSession) Skip(freqHz float64) error {
	s.mu.Lock()
	if s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	s.reconcileConnectedStateLocked()
	if s.state != StatePlaying && s.state != StatePaused {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.sourceEOF {
		s.mu.Unlock()
		return ErrSourceExhausted
	}
	if s.activeToneSrc == nil {
		s.mu.Unlock()
		return ErrNothingPlaying
	}
	src := s.activeToneSrc
	s.mu.Unlock()

	if err := src.base.SetFrequency(freqHz); err != nil {
		return err
	}

	s.mu.Lock()
	if s.activeToneSrc == src {
		s.freqHz = freqHz
	}
	s.mu.Unlock()
	return nil
}

// Leave disconnects from any active voice channel, detaches the transport, stops
// active playback, closes the VoiceConn, and transitions to Idle while keeping
// the persistent transport/sender/controller pipeline reusable.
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
		s.opDone == nil && s.conn == nil && s.activeToneSrc == nil && !s.transport.Draining() {
		prior := s.snapshotCleanupLocked()
		onWait := s.onWaitCleanup
		onAfter := s.onAfterWaitCleanup
		s.state = StateIdle
		s.channelID = 0
		s.sourceEOF = false
		s.lastErr = nil
		s.activeToneTrackID = ""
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
	conn := s.conn
	toneSrc := s.activeToneSrc
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.conn = nil
	s.activeToneSrc = nil
	s.activeToneTrackID = ""
	s.channelID = 0
	s.sourceEOF = false
	s.lastErr = nil
	s.state = StateIdle
	prior := s.snapshotCleanupLocked()
	leaveDone := s.registerCleanupLocked()
	hasWatch := s.watchDone != nil
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	defer func() {
		s.unregisterCleanup(leaveDone)
		close(leaveDone)
	}()

	if (opDone != nil || hasWatch || len(prior) > 0) && onWait != nil {
		onWait("leave_wait")
	}
	if opCancel != nil {
		opCancel()
	}
	if opDone != nil {
		<-opDone
	}
	waitAll(prior)

	budgetCtx, budgetCancel := s.newCloseBudgetCtx(ctx)
	defer budgetCancel()

	connToClose, _ := s.detachTransportForTeardown(budgetCtx, conn)
	s.stopPlaybackAndWaitRetirer(budgetCtx)

	var srcErr error
	if toneSrc != nil {
		srcErr = toneSrc.Close()
	}
	if connToClose != nil {
		s.closeConnForce(budgetCtx, connToClose)
	}
	return srcErr
}

// Close permanently terminates the session, detaches transport, stops its
// PlaybackController (owning AudioSender and StreamRetirer), closes SwitchableTransport,
// closes any active VoiceConn, and awaits bounded watcher exit.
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
	toneSrc := s.activeToneSrc
	ctrl := s.controller
	watchDone := s.watchDone
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.conn = nil
	s.activeToneSrc = nil
	s.activeToneTrackID = ""
	s.controller = nil
	s.sender = nil
	s.retirer = nil
	s.toneProv = nil
	s.watchDone = nil
	s.channelID = 0
	s.sourceEOF = false
	s.state = StateClosed
	prior := s.snapshotCleanupLocked()
	s.ensurePendingCleanupLocked(closeDone)
	onWait := s.onWaitCleanup
	s.mu.Unlock()

	budgetCtx, budgetCancel := s.newCloseBudgetCtx(ctx)
	defer budgetCancel()

	if (opDone != nil || watchDone != nil || len(prior) > 0) && onWait != nil {
		onWait("close_wait_prior")
	}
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

	// Phase 1: Detach transport (forcing old VoiceConn close if wedged so controller/sender Close unblocks).
	connToClose, detachErr := s.detachTransportForTeardown(budgetCtx, conn)

	// Phase 2: Close PlaybackController (owns AudioSender, StreamRetirer, scheduler, observer shutdown).
	var ctrlErr error
	if ctrl != nil {
		ctrlErr = ctrl.Close(budgetCtx)
	}

	// Phase 3: Permanently close SwitchableTransport.
	trConn, trCloseErr := s.transport.Close(budgetCtx)
	if connToClose == nil && trConn != nil {
		connToClose, _ = trConn.(*ownedVoiceConn)
	}

	// Phase 4: Bounded wait for session watcher exit before final VoiceConn close.
	var watchErr error
	if watchDone != nil {
		if err := waitDoneCtx(budgetCtx, watchDone); err != nil {
			watchErr = fmt.Errorf("%w: %w", ErrWatcherShutdownTimeout, err)
		}
	}

	// Phase 5: Close VoiceConn at most once (no-op if already force-closed during Phase 1).
	if connToClose != nil {
		s.closeConnForce(budgetCtx, connToClose)
	}

	var srcErr error
	if toneSrc != nil {
		srcErr = toneSrc.Close()
	}

	err := errors.Join(preWaitErr, srcErr, ctrlErr, detachErr, trCloseErr, watchErr)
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

func (s *GuildSession) finalizeFailedMove(myGen uint64, err error) error {
	s.mu.Lock()
	if s.moveAckGen == myGen {
		s.moveAckGen = 0
		s.moveAckCh = nil
	}
	outErr := err
	if s.opGen == myGen && s.state == StateMoving && !s.closing {
		if s.pipelineFailed && s.lastErr != nil {
			outErr = s.lastErr
		}
		s.state = StateDisconnected
		s.channelID = 0
		s.sourceEOF = false
		s.activeToneSrc = nil
		s.activeToneTrackID = ""
		s.lastErr = outErr
	}
	s.mu.Unlock()
	return outErr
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
	if (s.state == StateIdle || s.state == StateDisconnected || s.state == StateClosed || s.closing) && !s.transport.Draining() {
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
	if s.state == StateClosed || s.closing {
		closeDone := s.closeDone
		onWait := s.onWaitCleanup
		s.mu.Unlock()
		if closeDone != nil && onWait != nil {
			onWait("disconnect_wait")
		}
		if closeDone != nil {
			<-closeDone
		}
		return
	}

	s.opGen++
	opCancel := s.opCancel
	opDone := s.opDone
	conn := s.conn
	toneSrc := s.activeToneSrc
	s.opCancel = nil
	s.opDone = nil
	s.moveAckGen = 0
	s.moveAckCh = nil
	s.conn = nil
	s.activeToneSrc = nil
	s.activeToneTrackID = ""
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
	waitAll(prior)

	budgetCtx, budgetCancel := s.newCloseBudgetCtx(context.Background())
	defer budgetCancel()

	connToClose, _ := s.detachTransportForTeardown(budgetCtx, conn)
	s.stopPlaybackAndWaitRetirer(budgetCtx)
	if toneSrc != nil {
		_ = toneSrc.Close()
	}
	if connToClose != nil {
		s.closeConnForce(budgetCtx, connToClose)
	}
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

func (s *GuildSession) reconcileConnectedStateLocked() {
	if s.closing || s.conn == nil || s.pipelineFailed || s.controller == nil || (s.state != StatePlaying && s.state != StatePaused) {
		return
	}
	ctrlSnap := s.controller.Snapshot()
	if !s.toneMode {
		if ctrlSnap.State == PlaybackPaused {
			s.state = StatePaused
		} else {
			s.state = StatePlaying
		}
		return
	}

	src := s.activeToneSrc
	if src == nil {
		if ctrlSnap.State == PlaybackPlaying {
			s.state = StatePlaying
		} else {
			s.state = StatePaused
		}
		return
	}

	switch ctrlSnap.State {
	case PlaybackPlaying:
		s.sourceEOF = false
		s.lastErr = nil
		s.state = StatePlaying
	case PlaybackPaused:
		s.state = StatePaused
	case PlaybackIdle:
		if s.sourceEOF {
			s.state = StatePaused
			return
		}
		if ctrlSnap.LastErr != nil {
			s.sourceEOF = false
			s.lastErr = ctrlSnap.LastErr
			s.activeToneSrc = nil
			s.activeToneTrackID = ""
			s.state = StatePaused
			return
		}
		if readErr := src.readErr(); readErr != nil {
			s.sourceEOF = false
			s.lastErr = readErr
			s.activeToneSrc = nil
			s.activeToneTrackID = ""
			s.state = StatePaused
			return
		}
		if src.sawEOF.Load() {
			s.sourceEOF = true
			s.lastErr = nil
			s.state = StatePaused
			return
		}
		s.sourceEOF = false
		s.activeToneSrc = nil
		s.activeToneTrackID = ""
		s.state = StatePaused
	}
}

func (s *GuildSession) startSenderWatcherLocked(sender *AudioSender, pipeGen uint64) {
	watchDone := make(chan struct{})
	s.watchDone = watchDone
	go func() {
		defer func() {
			s.mu.Lock()
			onExit := s.onWatcherExit
			s.mu.Unlock()
			if onExit != nil {
				onExit()
			}
			s.unregisterCleanup(watchDone)
			close(watchDone)
		}()
		<-sender.Done()
		s.onSenderExited(sender, pipeGen, sender.Err(), watchDone)
	}()
}

func (s *GuildSession) onSenderExited(sender *AudioSender, pipeGen uint64, err error, watchDone chan struct{}) {
	s.mu.Lock()
	if s.sender != sender || s.pipeGen != pipeGen || s.state == StateClosed || s.closing {
		s.mu.Unlock()
		return
	}
	if err == nil {
		// Persistent sender only exits with nil when stopped/closed by session lifecycle.
		s.mu.Unlock()
		return
	}

	s.pipelineFailed = true
	if s.watchDone == watchDone {
		s.watchDone = nil
	}
	s.lastErr = err
	prior := s.snapshotCleanupLocked()
	s.ensurePendingCleanupLocked(watchDone)

	if s.state == StateMoving || s.state == StateConnecting {
		opCancel := s.opCancel
		s.mu.Unlock()
		if opCancel != nil {
			opCancel()
		}
		return
	}

	conn := s.conn
	s.conn = nil
	toneSrc := s.activeToneSrc
	s.activeToneSrc = nil
	s.activeToneTrackID = ""
	s.channelID = 0
	s.sourceEOF = false
	s.state = StateDisconnected
	s.mu.Unlock()

	waitAll(prior)
	budgetCtx, budgetCancel := s.newCloseBudgetCtx(context.Background())
	defer budgetCancel()

	connToClose, _ := s.detachTransportForTeardown(budgetCtx, conn)
	if toneSrc != nil {
		_ = toneSrc.Close()
	}
	if connToClose != nil {
		s.closeConnForce(budgetCtx, connToClose)
	}
}

func (s *GuildSession) detachTransportForTeardown(budgetCtx context.Context, ownedConn *ownedVoiceConn) (*ownedVoiceConn, error) {
	detachCtx, detachCancel := context.WithTimeout(budgetCtx, s.opts.DetachTimeout)
	detached, detachErr := s.transport.Detach(detachCtx)
	detachCancel()

	connToClose := ownedConn
	if connToClose == nil && detached != nil {
		connToClose, _ = detached.(*ownedVoiceConn)
	}
	if detachErr == nil {
		return connToClose, nil
	}

	if errors.Is(detachErr, ErrTransportDetachTimeout) {
		if connToClose != nil {
			s.closeConnForce(budgetCtx, connToClose)
		}
		if budgetCtx.Err() != nil {
			return connToClose, detachErr
		}
		reDrainTimeout := s.opts.DetachTimeout
		if reDrainTimeout <= 0 || reDrainTimeout > 250*time.Millisecond {
			reDrainTimeout = 250 * time.Millisecond
		}
		reDrainCtx, reDrainCancel := context.WithTimeout(budgetCtx, reDrainTimeout)
		_, reDrainErr := s.transport.Detach(reDrainCtx)
		reDrainCancel()
		return connToClose, reDrainErr
	}
	return connToClose, detachErr
}

func (s *GuildSession) stopPlaybackAndWaitRetirer(ctx context.Context) {
	s.mu.Lock()
	ctrl := s.controller
	ret := s.retirer
	failed := s.pipelineFailed
	s.mu.Unlock()
	if ctrl == nil || failed {
		return
	}

	stopCtx, stopCancel := s.newCloseBudgetCtx(ctx)
	_ = ctrl.Stop(stopCtx)
	if ret != nil {
		_ = ret.WaitAll(stopCtx)
	}
	stopCancel()
}

func (s *GuildSession) newCloseBudgetCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil || ctx.Err() != nil {
		return context.WithTimeout(context.Background(), s.opts.CloseTimeout)
	}
	return context.WithTimeout(ctx, s.opts.CloseTimeout)
}

func (s *GuildSession) closeConnForce(budgetCtx context.Context, conn *ownedVoiceConn) {
	if conn == nil {
		return
	}
	if budgetCtx != nil && budgetCtx.Err() == nil {
		conn.Close(budgetCtx)
		return
	}
	grace := min(s.opts.CloseTimeout, 50*time.Millisecond)
	if grace <= 0 {
		grace = 50 * time.Millisecond
	}
	forceCtx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	conn.Close(forceCtx)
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
	if opts.DetachTimeout < 0 {
		return SessionOptions{}, fmt.Errorf("detach timeout must be non-negative, got %s", opts.DetachTimeout)
	}
	if opts.DetachTimeout == 0 {
		opts.DetachTimeout = min(defaultDetachTimeout, opts.CloseTimeout)
	}
	return opts, nil
}
