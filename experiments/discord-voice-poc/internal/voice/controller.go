package voice

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const (
	// DefaultOpenTimeout is the default maximum duration allowed for TrackProvider.Open.
	DefaultOpenTimeout = 10 * time.Second
	// DefaultControllerCmdTimeout bounds individual synchronous controller-to-sender commands.
	DefaultControllerCmdTimeout = 2 * time.Second
	// DefaultMaxStuckProviderCalls bounds concurrently live provider-open workers,
	// including stuck workers and superseded/abandoned workers still performing off-loop cleanup.
	DefaultMaxStuckProviderCalls = 4
)

var (
	// ErrNilAudioSender indicates a nil AudioSender was passed to NewPlaybackController.
	ErrNilAudioSender = errors.New("audio sender is nil")
	// ErrNilStreamRetirer indicates a nil StreamRetirer was passed to NewPlaybackController.
	ErrNilStreamRetirer = errors.New("stream retirer is nil")
	// ErrNilTrackProvider indicates a nil TrackProvider was passed to NewPlaybackController.
	ErrNilTrackProvider = errors.New("track provider is nil")
	// ErrInvalidTrackID indicates an empty TrackDescriptor.TrackID was supplied to Play.
	ErrInvalidTrackID = errors.New("track ID must be non-empty")
	// ErrControllerClosed indicates an operation was attempted on a closing or closed PlaybackController.
	ErrControllerClosed = errors.New("playback controller closed")
	// ErrNothingPlaying indicates Pause or Resume was called with no active track.
	ErrNothingPlaying = errors.New("no track is currently playing")
	// ErrProviderOpenTimeout indicates TrackProvider.Open exceeded OpenTimeout or shutdown wait bounds.
	ErrProviderOpenTimeout = errors.New("timed out opening track source")
	// ErrTooManyStuckProviderCalls indicates live provider-open workers have reached MaxStuckProviderCalls.
	ErrTooManyStuckProviderCalls = errors.New("stuck provider open call limit reached")
	// ErrCommandSuperseded indicates an in-flight Play open was superseded by a newer command.
	ErrCommandSuperseded = errors.New("playback command superseded by newer command")
	// ErrSenderShutdownTimeout indicates AudioSender.Close did not finish before Close(ctx) expired.
	ErrSenderShutdownTimeout = errors.New("timed out waiting for audio sender close")
)

// PlaybackState describes the controller's high-level playback lifecycle.
type PlaybackState string

const (
	PlaybackIdle    PlaybackState = "idle"
	PlaybackOpening PlaybackState = "opening"
	PlaybackPlaying PlaybackState = "playing"
	PlaybackPaused  PlaybackState = "paused"
	PlaybackClosed  PlaybackState = "closed"
)

// TrackEndReason classifies why a started track ended.
type TrackEndReason string

const (
	TrackEndFinished TrackEndReason = "finished"
	TrackEndSkipped  TrackEndReason = "skipped"
	TrackEndStopped  TrackEndReason = "stopped"
	TrackEndReplaced TrackEndReason = "replaced"
	TrackEndFailed   TrackEndReason = "failed"
	TrackEndDetached TrackEndReason = "detached"
)

// TrackDescriptor identifies a track opened and played by PlaybackController.
type TrackDescriptor struct {
	TrackID  string
	URI      string
	Title    string
	Duration time.Duration
}

// TrackProvider opens an audio.TrackSource for a requested TrackDescriptor.
// Implementations MUST honor ctx cancellation and return promptly on ctx.Done().
type TrackProvider interface {
	Open(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error)
}

// ControllerOptions configures a single-guild PlaybackController.
type ControllerOptions struct {
	Metrics           *observe.PlaybackMetrics
	TrackBufferFrames int
	OpenTimeout       time.Duration
	CommandTimeout    time.Duration
	// MaxStuckProviderCalls bounds all concurrently live provider-open workers,
	// including stuck workers and superseded workers still performing off-loop cleanup.
	// Defaults to DefaultMaxStuckProviderCalls (4); >= 2 is recommended when rapid Play supersession is expected.
	MaxStuckProviderCalls int
	SharedRetirer         bool
	Scheduler             TrackScheduler
	// MaxConsecutiveFailures bounds consecutive provider or mid-track failures before
	// automatic advancement / Skip halts. Defaults to DefaultMaxConsecutiveFailures (3).
	MaxConsecutiveFailures int
	// Observer optionally receives bounded, asynchronous, best-effort lifecycle events.
	// Untyped nil disables observer dispatch (zero goroutines).
	Observer PlaybackObserver
	// ObserverQueueCapacity configures the bounded observer ring capacity (default 64).
	ObserverQueueCapacity int
	clock                 senderClock
	hooks                 *controllerTestHooks
	randReader            io.Reader
}

// PlaybackSnapshot captures an immutable point-in-time view of PlaybackController state.
type PlaybackSnapshot struct {
	State                   PlaybackState
	Generation              uint64
	ActiveStreamID          uint64
	ActiveTrack             *TrackDescriptor
	HasPendingOpen          bool
	ActiveProviderCalls     int
	StuckProviderCalls      int
	SenderFailed            bool
	LastErr                 error
	ObserverPanics          uint64
	LastObserverErr         error
	ConsecutiveFailures     int
	FailureCutoffReached    bool
	SchedulerUnresolved     bool
	SchedulerFaulted        bool
	UnconfirmedFinalization bool
	UnconfirmedEndEvent     *TrackEndEvent
	Metrics                 observe.PlaybackStatsSnapshot
}

type controllerTestHooks struct {
	beforeOpenSelect       func(h *openWorkerHandle) (maskResult bool)
	beforeOpenCallerSelect func(h *openWorkerHandle) (maskCallerDone bool)
	beforeCompletionSelect func() (maskCompletion bool)
	beforeSenderDoneSelect func() (maskSenderDone bool)
	beforeReconcileSelect  func() (maskReconcile bool)
	beforeStopSkipFinalize func()
	afterCompletionHandled func()
	afterSenderDone        func()
	afterReconcileHandled  func()
	afterWorkerExit        func(h *openWorkerHandle)
}

type ctrlCmdKind uint8

const (
	ctrlCmdPlay ctrlCmdKind = iota + 1
	ctrlCmdStop
	ctrlCmdSkip
	ctrlCmdPause
	ctrlCmdResume
)

type openOrigin uint8

const (
	openOriginDirectPlay openOrigin = iota + 1
	openOriginSkip
	openOriginAutoAdvance
)

type commitReconcileState struct {
	op             *schedOp
	streamID       uint64
	res            QueueReservation
	endedWhileOpen *TrackEndEvent
}

type shutdownCommitObserverPlan struct {
	op          *schedOp
	commitEndEv TrackEndEvent
	otherEndEv  *TrackEndEvent
	prevState   PlaybackState
	opGen       uint64
}

type activeTrackRef struct {
	track     TrackDescriptor
	streamID  uint64
	resID     ReservationID
	committed bool
}

type ctrlCommand struct {
	kind  ctrlCmdKind
	ctx   context.Context
	track TrackDescriptor
	reply chan error
}

type openWorkerState uint8

const (
	openWorkerRunning openWorkerState = iota + 1
	openWorkerReady
	openWorkerAbandoned
	openWorkerStuck
	openWorkerExited
)

type openWorkerHandle struct {
	gen       uint64
	state     openWorkerState
	completed bool
	decided   bool
	src       audio.TrackSource
	err       error
	resultCh  chan struct{}
	decision  chan bool
}

type openAttempt struct {
	gen              uint64
	origin           openOrigin
	reservation      QueueReservation
	handle           *openWorkerHandle
	track            TrackDescriptor
	lease            *RetirementLease
	openCancel       context.CancelFunc
	timer            senderTimer
	callerCtx        context.Context
	callerDone       <-chan struct{}
	stopCallerCancel func() bool
	reply            chan error
}

func (a *openAttempt) stopWaiters() {
	if a.timer != nil {
		a.timer.Stop()
	}
	if a.stopCallerCancel != nil {
		a.stopCallerCancel()
	}
}

func (a *openAttempt) cancelAll() {
	a.stopWaiters()
	if a.openCancel != nil {
		a.openCancel()
	}
}

// PlaybackController orchestrates single-guild track opening, replacement,
// pause/resume, stop, natural completion recovery, and bounded shutdown across
// persistent AudioSender, TrackStream, and StreamRetirer.
type PlaybackController struct {
	controllerID [16]byte
	sender       *AudioSender
	retirer      *StreamRetirer
	provider     TrackProvider
	sched        *schedulerRunner
	observer     *ObserverDispatcher
	opts         ControllerOptions
	metrics      *observe.PlaybackMetrics
	clock        senderClock
	hooks        *controllerTestHooks

	workCtx    context.Context
	workCancel context.CancelFunc
	cmdCh      chan ctrlCommand
	closingCh  chan struct{}
	shutdownCh chan context.Context
	loopDone   chan struct{}
	done       chan struct{}

	mu       sync.Mutex
	closing  bool
	closeErr error

	openMu              sync.Mutex
	activeProviderCalls int
	stuckProviderCalls  int
	liveWorkers         map[*openWorkerHandle]struct{}
	openDrainCh         chan struct{}

	snapMu   sync.RWMutex
	snapshot PlaybackSnapshot

	// Event-loop-owned fields (mutated solely on run goroutine).
	state                PlaybackState
	opGen                uint64
	nextStreamID         uint64
	nextEndEventSeq      uint64
	activeTrack          *TrackDescriptor
	activeStreamID       uint64
	activeResID          ReservationID
	activeTrackCommitted bool
	inFlightOpen         *openAttempt
	senderFailed         bool
	lastErr              error
	consecutiveFailures  int
	failureCutoffReached bool
	schedFaulted         bool
	schedFaultErr        error
	schedUnresolved      *schedOp
	pendingCommit        *commitReconcileState
	pendingAbortResIDs   []ReservationID
	inShutdownCleanup    bool
	lastEmittedState     PlaybackState
	schedFaultEmitted    bool
	senderFailEmitted    bool
	shutdownCommitPlan   *shutdownCommitObserverPlan
}

// NewPlaybackController validates dependencies/options and starts the single-owner
// PlaybackController event loop. sender must be created via NewPersistentAudioSender.
func NewPlaybackController(
	sender *AudioSender,
	retirer *StreamRetirer,
	provider TrackProvider,
	opts ControllerOptions,
) (*PlaybackController, error) {
	if sender == nil {
		return nil, ErrNilAudioSender
	}
	if !sender.persistent {
		return nil, ErrNotPersistentSender
	}
	if retirer == nil {
		return nil, ErrNilStreamRetirer
	}
	if provider == nil {
		return nil, ErrNilTrackProvider
	}
	norm, err := normalizeControllerOptions(opts)
	if err != nil {
		return nil, err
	}

	var ctrlID [16]byte
	if _, err := io.ReadFull(norm.randReader, ctrlID[:]); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrControllerIDGeneration, err)
	}
	if ctrlID == ([16]byte{}) {
		return nil, ErrControllerIDGeneration
	}

	var obs *ObserverDispatcher
	if norm.Observer != nil {
		obs, err = NewObserverDispatcher(norm.Observer, ObserverDispatcherOptions{
			QueueCapacity: norm.ObserverQueueCapacity,
			Metrics:       norm.Metrics,
			clock:         norm.clock,
		})
		if err != nil {
			return nil, err
		}
	}

	var sched *schedulerRunner
	if norm.Scheduler != nil {
		sched = newSchedulerRunner(norm.Scheduler, norm.CommandTimeout, norm.Metrics)
	}

	workCtx, workCancel := context.WithCancel(context.Background())
	c := &PlaybackController{
		controllerID:     ctrlID,
		sender:           sender,
		retirer:          retirer,
		provider:         provider,
		sched:            sched,
		observer:         obs,
		opts:             norm,
		metrics:          norm.Metrics,
		clock:            norm.clock,
		hooks:            norm.hooks,
		workCtx:          workCtx,
		workCancel:       workCancel,
		cmdCh:            make(chan ctrlCommand),
		closingCh:        make(chan struct{}),
		shutdownCh:       make(chan context.Context, 1),
		loopDone:         make(chan struct{}),
		done:             make(chan struct{}),
		liveWorkers:      make(map[*openWorkerHandle]struct{}),
		openDrainCh:      make(chan struct{}),
		state:            PlaybackIdle,
		lastEmittedState: PlaybackIdle,
		snapshot: PlaybackSnapshot{
			State:   PlaybackIdle,
			Metrics: norm.Metrics.Snapshot(),
		},
	}

	go c.run()
	return c, nil
}

// Play opens track asynchronously and attaches it to the persistent AudioSender.
// If a track is already playing or paused, it continues playing while the
// replacement opens; a failed replacement leaves the existing track undisturbed.
func (c *PlaybackController) Play(ctx context.Context, track TrackDescriptor) error {
	if track.TrackID == "" {
		return ErrInvalidTrackID
	}
	return c.sendCommand(ctrlCommand{
		kind:  ctrlCmdPlay,
		ctx:   ctx,
		track: track,
	})
}

// Stop cancels any in-flight open, detaches any active track, drains any pending
// completion, and transitions to PlaybackIdle without closing AudioSender or transport.
// Stop preserves any configured TrackScheduler queue.
func (c *PlaybackController) Stop(ctx context.Context) error {
	return c.sendCommand(ctrlCommand{
		kind: ctrlCmdStop,
		ctx:  ctx,
	})
}

// Skip cancels any in-flight open, detaches the active track (if any), and
// attempts to open and start the next candidate from TrackScheduler.
// Returns ErrNothingPlaying when idle with an empty queue (or no scheduler).
func (c *PlaybackController) Skip(ctx context.Context) error {
	return c.sendCommand(ctrlCommand{
		kind: ctrlCmdSkip,
		ctx:  ctx,
	})
}

// Pause pauses active playback without detaching or destroying the current TrackStream.
func (c *PlaybackController) Pause(ctx context.Context) error {
	return c.sendCommand(ctrlCommand{
		kind: ctrlCmdPause,
		ctx:  ctx,
	})
}

// Resume resumes paused playback from the active TrackStream's next available frame.
func (c *PlaybackController) Resume(ctx context.Context) error {
	return c.sendCommand(ctrlCommand{
		kind: ctrlCmdResume,
		ctx:  ctx,
	})
}

// Snapshot returns an immutable point-in-time snapshot of controller state and metrics.
func (c *PlaybackController) Snapshot() PlaybackSnapshot {
	c.snapMu.RLock()
	snap := c.snapshot
	snap.ActiveTrack = cloneTrackDescriptor(c.snapshot.ActiveTrack)
	c.snapMu.RUnlock()

	c.openMu.Lock()
	snap.ActiveProviderCalls = c.activeProviderCalls
	snap.StuckProviderCalls = c.stuckProviderCalls
	c.openMu.Unlock()

	if c.sched != nil {
		ss := c.sched.snapshot()
		snap.SchedulerUnresolved = ss.unresolved || ss.faulted
		snap.SchedulerFaulted = ss.faulted
		snap.UnconfirmedFinalization = ss.unconfirmed
		snap.UnconfirmedEndEvent = ss.unconfirmedEv
		if snap.State == PlaybackClosed {
			if ss.shutdownErr != nil {
				if snap.LastErr == nil || errors.Is(snap.LastErr, ErrSchedulerTimeout) || errors.Is(snap.LastErr, ErrControllerClosed) {
					snap.LastErr = ss.shutdownErr
				} else if snap.LastErr.Error() != ss.shutdownErr.Error() {
					snap.LastErr = errors.Join(snap.LastErr, ss.shutdownErr)
				}
			} else if snap.LastErr == nil && ss.finalizationErr != nil {
				snap.LastErr = ss.finalizationErr
			}
		}
	}
	if c.observer != nil {
		os := c.observer.Snapshot()
		snap.ObserverPanics = os.PanicCount
		snap.LastObserverErr = os.LastErr
	}

	snap.Metrics = c.metrics.Snapshot()
	return snap
}

// Done returns a channel closed once Close(ctx) completes controller teardown.
func (c *PlaybackController) Done() <-chan struct{} {
	return c.done
}

// Close rejects new commands, cancels normal operations, detaches active playback
// using a live cleanup context bounded by ctx, closes AudioSender prior to
// StreamRetirer.WaitAll, and finishes bounded by ctx. Observer delivery of final
// shutdown events is best-effort if an earlier shutdown stage has already exhausted
// ctx. Safe to call repeatedly.
func (c *PlaybackController) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		select {
		case <-c.done:
			c.mu.Lock()
			err := c.closeErr
			c.mu.Unlock()
			return err
		default:
		}
		select {
		case <-c.done:
			c.mu.Lock()
			err := c.closeErr
			c.mu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if c.sched != nil {
		c.sched.markShuttingDown()
	}
	c.closing = true
	close(c.closingCh)
	c.mu.Unlock()

	cleanupCtx, cleanupCancel := context.WithTimeout(ctx, c.opts.CommandTimeout)
	defer cleanupCancel()

	// Cancel in-flight normal opens and command waits independently of cleanupCtx.
	c.workCancel()
	c.shutdownCh <- cleanupCtx

	select {
	case <-c.loopDone:
	case <-ctx.Done():
		cleanupCancel()
		<-c.loopDone
	}

	if !c.opts.SharedRetirer {
		c.retirer.Close()
	}

	senderClosed := make(chan error, 1)
	go func() {
		senderClosed <- c.sender.Close()
	}()

	var senderErr error
	select {
	case senderErr = <-senderClosed:
	case <-ctx.Done():
		c.drainSenderCompletion(false)
		senderErr = fmt.Errorf("%w: %w", ErrSenderShutdownTimeout, ctx.Err())
	}

	var waitErr error
	if !c.opts.SharedRetirer {
		waitErr = c.retirer.WaitAll(ctx)
	}

	openWaitErr := c.waitOpenWorkers(ctx)

	var schedErr error
	if c.sched != nil {
		schedErr = c.sched.Close(ctx)
	}

	c.reconcileShutdownCommitObserverPlan()

	var obsErr error
	if c.observer != nil {
		obsErr = c.observer.Close(ctx)
	}

	joinedErr := errors.Join(senderErr, waitErr, openWaitErr, schedErr, obsErr)

	c.mu.Lock()
	c.closeErr = joinedErr
	c.mu.Unlock()
	close(c.done)
	return joinedErr
}

func (c *PlaybackController) sendCommand(cmd ctrlCommand) error {
	ctx := cmd.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	cmd.ctx = ctx

	select {
	case <-c.closingCh:
		return ErrControllerClosed
	case <-c.done:
		return ErrControllerClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	cmd.reply = make(chan error, 1)
	select {
	case c.cmdCh <- cmd:
	case <-c.closingCh:
		return ErrControllerClosed
	case <-c.done:
		return ErrControllerClosed
	case <-ctx.Done():
		return ctx.Err()
	}

	// Once accepted by the event loop, await the loop's reply so Play/Stop
	// cancellation and ownership cleanup complete deterministically.
	select {
	case err := <-cmd.reply:
		return err
	case <-c.loopDone:
		select {
		case err := <-cmd.reply:
			return err
		default:
			return ErrControllerClosed
		}
	}
}

func (c *PlaybackController) run() {
	defer close(c.loopDone)

	senderDone := c.sender.Done()
	var schedReconcileCh <-chan *schedOp
	if c.sched != nil {
		schedReconcileCh = c.sched.reconcileCh
	}

	for {
		// Prioritize shutdown before servicing any other select branch.
		select {
		case cleanupCtx := <-c.shutdownCh:
			c.runShutdownCleanup(cleanupCtx)
			return
		default:
		}

		completionCh := c.sender.CompletionReady()
		if c.hooks != nil && c.hooks.beforeCompletionSelect != nil && c.hooks.beforeCompletionSelect() {
			completionCh = nil
		}

		senderDoneCh := senderDone
		if senderDoneCh != nil && c.hooks != nil && c.hooks.beforeSenderDoneSelect != nil && c.hooks.beforeSenderDoneSelect() {
			senderDoneCh = nil
		}

		reconcileCh := schedReconcileCh
		if reconcileCh != nil && c.hooks != nil && c.hooks.beforeReconcileSelect != nil && c.hooks.beforeReconcileSelect() {
			reconcileCh = nil
		}

		var resultCh <-chan struct{}
		var timerCh <-chan time.Time
		var callerDone <-chan struct{}
		if c.inFlightOpen != nil {
			resultCh = c.inFlightOpen.handle.resultCh
			timerCh = c.inFlightOpen.timer.C()
			callerDone = c.inFlightOpen.callerDone
			if c.hooks != nil && c.hooks.beforeOpenSelect != nil && c.hooks.beforeOpenSelect(c.inFlightOpen.handle) {
				resultCh = nil
			}
			if c.hooks != nil && c.hooks.beforeOpenCallerSelect != nil && c.hooks.beforeOpenCallerSelect(c.inFlightOpen.handle) {
				callerDone = nil
			}
		}

		select {
		case cleanupCtx := <-c.shutdownCh:
			c.runShutdownCleanup(cleanupCtx)
			return

		case cmd := <-c.cmdCh:
			if c.isClosing() {
				sendReply(cmd.reply, ErrControllerClosed)
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			switch cmd.kind {
			case ctrlCmdPlay:
				c.handlePlay(cmd)
			case ctrlCmdStop:
				c.handleStop(cmd)
			case ctrlCmdSkip:
				c.handleSkip(cmd)
			case ctrlCmdPause:
				c.handlePause(cmd)
			case ctrlCmdResume:
				c.handleResume(cmd)
			}

		case op := <-reconcileCh:
			if c.isClosing() {
				if op != nil {
					if op.panicked {
						c.schedFaulted = true
						c.schedFaultErr = op.err
						c.emitSchedulerFaultIfNeeded(op.err)
					}
					if c.schedUnresolved == op {
						c.schedUnresolved = nil
					}
				}
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			c.handleSchedulerReconcile(op)
			if c.hooks != nil && c.hooks.afterReconcileHandled != nil {
				c.hooks.afterReconcileHandled()
			}

		case <-completionCh:
			if c.isClosing() {
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			c.drainSenderCompletion(true)
			c.publishSnapshot()
			if c.hooks != nil && c.hooks.afterCompletionHandled != nil {
				c.hooks.afterCompletionHandled()
			}

		case <-senderDoneCh:
			if c.isClosing() {
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			senderDone = nil
			c.handleSenderDone()
			if c.hooks != nil && c.hooks.afterSenderDone != nil {
				c.hooks.afterSenderDone()
			}

		case <-resultCh:
			if c.isClosing() {
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			c.handleOpenResultReady()

		case <-timerCh:
			if c.isClosing() {
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			c.handleOpenTimeout()

		case <-callerDone:
			if c.isClosing() {
				c.runShutdownCleanup(<-c.shutdownCh)
				return
			}
			if c.inFlightOpen != nil {
				c.abandonInFlightOpen(c.inFlightOpen.callerCtx.Err())
				c.publishSnapshot()
			}
		}
	}
}

func (c *PlaybackController) runShutdownCleanup(cleanupCtx context.Context) {
	c.inShutdownCleanup = true
	defer func() {
		c.inShutdownCleanup = false
	}()

	if len(c.pendingAbortResIDs) > 0 {
		for _, resID := range c.pendingAbortResIDs {
			c.abortReservation(cleanupCtx, resID)
		}
		c.pendingAbortResIDs = nil
	}

	if c.inFlightOpen != nil {
		c.abandonInFlightOpenWithCtx(cleanupCtx, ErrControllerClosed)
	}

	preFlushed := false
	if c.sched != nil && c.pendingCommit == nil && !c.schedFaulted && c.schedUnresolved == nil && c.sched.hasUnconfirmed() {
		preFlushed = true
		_ = c.flushPendingFinalizationsWithCtx(cleanupCtx)
	}

	var endedRef activeTrackRef
	var endedActive bool

	if !c.senderFailed {
		detached, err := c.sender.DetachStream(cleanupCtx)
		if err == nil && detached.Lease != nil {
			_ = detached.Lease.Consume(detached.Stream)
			if ref, ok := c.takeActiveTrack(); ok {
				endedRef = ref
				endedActive = true
				if ref.committed {
					c.metrics.RecordTrackDetached()
				}
			}
		}
	}

	_ = c.drainSenderCompletionWithCtx(cleanupCtx, false)

	if !endedActive && c.activeTrack != nil {
		if ref, ok := c.takeActiveTrack(); ok {
			endedRef = ref
			endedActive = true
			if ref.committed {
				c.metrics.RecordTrackDetached()
			}
		}
	}

	if c.sched != nil {
		if c.pendingCommit != nil {
			pending := c.pendingCommit
			var commitEndEv TrackEndEvent
			hasCommitEv := false
			var otherEndedRef activeTrackRef
			hasOtherEnded := false

			if pending.endedWhileOpen != nil {
				commitEndEv = *pending.endedWhileOpen
				hasCommitEv = true
				if endedActive && endedRef.streamID != pending.streamID {
					otherEndedRef = endedRef
					hasOtherEnded = true
				}
			} else if endedActive && endedRef.streamID == pending.streamID {
				commitEndEv = c.newTrackEndEvent(endedRef, TrackEndDetached, ErrControllerClosed)
				hasCommitEv = true
			} else if endedActive {
				otherEndedRef = endedRef
				hasOtherEnded = true
			}

			if hasCommitEv {
				alreadyDone, commitErr, panicked := c.sched.attachShutdownFinalizer(pending.op, commitEndEv)
				if alreadyDone {
					c.pendingCommit = nil
					if c.schedUnresolved == pending.op {
						c.schedUnresolved = nil
					}
					c.reconcileShutdownCompletedCommit(cleanupCtx, pending, commitEndEv, commitErr, panicked)
					if hasOtherEnded {
						otherEv, deferred, _ := c.finalizeActiveTrackInOrder(cleanupCtx, otherEndedRef, TrackEndDetached, ErrControllerClosed)
						if !deferred && otherEndedRef.committed {
							c.emitTrackEnded(otherEv)
						}
					}
				} else {
					var otherEvPtr *TrackEndEvent
					if hasOtherEnded {
						otherEv := c.newTrackEndEvent(otherEndedRef, TrackEndDetached, ErrControllerClosed)
						c.sched.enqueueUnconfirmedFinalization(otherEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
						if otherEndedRef.committed {
							evCopy := otherEv
							otherEvPtr = &evCopy
						}
					}
					c.shutdownCommitPlan = &shutdownCommitObserverPlan{
						op:          pending.op,
						commitEndEv: commitEndEv,
						otherEndEv:  otherEvPtr,
						prevState:   c.lastEmittedState,
						opGen:       c.opGen,
					}
					c.lastEmittedState = PlaybackClosed
					c.pendingCommit = nil
					c.schedUnresolved = nil
				}
			} else {
				c.pendingCommit = nil
				c.schedUnresolved = nil
				if hasOtherEnded {
					otherEv, deferred, _ := c.finalizeActiveTrackInOrder(cleanupCtx, otherEndedRef, TrackEndDetached, ErrControllerClosed)
					if !deferred && otherEndedRef.committed {
						c.emitTrackEnded(otherEv)
					}
				}
			}
		} else {
			if !preFlushed && !c.schedFaulted && c.schedUnresolved == nil && c.sched.hasUnconfirmed() {
				_ = c.flushPendingFinalizationsWithCtx(cleanupCtx)
			}
			if endedActive {
				endedEv, deferred, _ := c.finalizeActiveTrackInOrder(cleanupCtx, endedRef, TrackEndDetached, ErrControllerClosed)
				if !deferred && endedRef.committed {
					c.emitTrackEnded(endedEv)
				}
			}
		}
	} else if endedActive && endedRef.committed {
		endedEv := c.buildTrackEndEvent(endedRef, TrackEndDetached, ErrControllerClosed)
		c.emitTrackEnded(endedEv)
	}

	c.activeTrack = nil
	c.activeStreamID = 0
	c.activeResID = 0
	c.activeTrackCommitted = false
	c.state = PlaybackClosed
	c.updateSnapshot()
	if c.shutdownCommitPlan == nil {
		c.emitStateChangeIfNeeded()
	}
}

func (c *PlaybackController) handleSenderDone() {
	c.handleSenderTerminalFailure()
}

func (c *PlaybackController) handleSenderTerminalFailure() {
	c.senderFailed = true
	if c.inFlightOpen != nil {
		c.abandonInFlightOpen(ErrSenderClosed)
	}
	c.drainSenderCompletion(false)
	var endedEv TrackEndEvent
	var hasEndedEv bool
	if ref, ok := c.takeActiveTrack(); ok {
		if ref.committed {
			c.metrics.RecordTrackDetached()
		}
		cause := c.sender.Err()
		if cause == nil {
			cause = ErrSenderClosed
		}
		ev, deferred, _ := c.finalizeEndedTrack(ref, TrackEndDetached, cause)
		if !deferred && ref.committed {
			endedEv = ev
			hasEndedEv = true
		}
	}
	if senderErr := c.sender.Err(); senderErr != nil {
		c.lastErr = senderErr
	} else {
		c.lastErr = ErrSenderClosed
	}
	if !c.isClosing() {
		c.state = PlaybackIdle
	}
	if hasEndedEv {
		c.emitTrackEnded(endedEv)
	}
	c.publishSnapshot()
	if !c.senderFailEmitted {
		c.senderFailEmitted = true
		c.emitObserver(PlaybackEvent{
			Type: PlaybackEventSenderFailed,
			Err:  c.lastErr,
		})
	}
}

func (c *PlaybackController) handlePlay(cmd ctrlCommand) {
	if c.senderFailed {
		cmd.reply <- ErrSenderClosed
		return
	}
	if err := cmd.ctx.Err(); err != nil {
		cmd.reply <- err
		return
	}

	c.consecutiveFailures = 0
	c.failureCutoffReached = false

	if c.inFlightOpen != nil {
		c.abandonInFlightOpen(ErrCommandSuperseded)
	}

	c.startOpenAttempt(openOriginDirectPlay, QueueReservation{}, cmd.track, cmd.ctx, cmd.reply)
}

func (c *PlaybackController) handleStop(cmd ctrlCommand) {
	if c.senderFailed {
		c.handleSenderTerminalFailure()
		cmd.reply <- ErrSenderClosed
		return
	}

	c.consecutiveFailures = 0
	c.failureCutoffReached = false

	if c.inFlightOpen != nil {
		c.abandonInFlightOpen(ErrCommandSuperseded)
	}

	cmdCtx, cmdCancel := c.newSenderCmdCtx(cmd.ctx)
	detached, err := c.sender.DetachStream(cmdCtx)
	cmdCancel()

	var finalErr error
	var stopEv TrackEndEvent
	var emitStopEv bool
	finalizedDuringStop := false
	if err == nil && detached.Lease != nil {
		_ = detached.Lease.Consume(detached.Stream)
		if ref, ok := c.takeActiveTrack(); ok {
			if ref.committed {
				c.metrics.RecordTrackStopped()
			}
			if c.hooks != nil && c.hooks.beforeStopSkipFinalize != nil {
				c.hooks.beforeStopSkipFinalize()
			}
			if c.sched != nil {
				finalizedDuringStop = true
				var deferred bool
				stopEv, deferred, finalErr = c.finalizeActiveTrackInOrder(cmd.ctx, ref, TrackEndStopped, nil)
				emitStopEv = !deferred && ref.committed
			} else if ref.committed {
				stopEv = c.buildTrackEndEvent(ref, TrackEndStopped, nil)
				emitStopEv = true
			}
		}
		c.state = PlaybackIdle
	}

	// Unconditionally drain any natural completion published before DetachStream
	// ran on the sender pacing loop (exact-once across all Stop/EOF orderings).
	if drainErr := c.drainSenderCompletionWithCtx(cmd.ctx, false); drainErr != nil {
		finalizedDuringStop = true
		if finalErr == nil {
			finalErr = drainErr
		}
	}

	if err != nil {
		if errors.Is(err, ErrSenderClosed) {
			c.handleSenderTerminalFailure()
			cmd.reply <- ErrSenderClosed
			return
		}
		c.lastErr = err
		c.publishSnapshot()
		cmd.reply <- err
		return
	}

	if c.sched != nil && finalErr == nil && !finalizedDuringStop && !c.schedFaulted && c.schedUnresolved == nil && c.sched.hasUnconfirmed() {
		schedCtx, schedCancel := c.newSenderCmdCtx(cmd.ctx)
		finalErr = c.flushPendingFinalizationsWithCtx(schedCtx)
		schedCancel()
	}

	c.activeTrack = nil
	c.activeStreamID = 0
	c.activeResID = 0
	c.activeTrackCommitted = false
	c.state = PlaybackIdle
	if finalErr != nil {
		c.lastErr = finalErr
	} else if c.schedFaulted {
		if c.schedFaultErr != nil {
			c.lastErr = c.schedFaultErr
		} else {
			c.lastErr = ErrSchedulerPanic
		}
	} else {
		c.lastErr = nil
	}
	if emitStopEv {
		c.emitTrackEnded(stopEv)
	}
	c.publishSnapshot()
	cmd.reply <- finalErr
}

func (c *PlaybackController) handleSkip(cmd ctrlCommand) {
	if c.senderFailed {
		c.handleSenderTerminalFailure()
		cmd.reply <- ErrSenderClosed
		return
	}
	if err := cmd.ctx.Err(); err != nil {
		cmd.reply <- err
		return
	}
	if c.schedFaulted || c.schedUnresolved != nil {
		c.lastErr = ErrSchedulerBlocked
		c.publishSnapshot()
		cmd.reply <- ErrSchedulerBlocked
		return
	}

	hadActivity := c.activeTrack != nil || c.inFlightOpen != nil
	c.consecutiveFailures = 0
	c.failureCutoffReached = false

	if c.inFlightOpen != nil {
		c.abandonInFlightOpen(ErrCommandSuperseded)
	}

	cmdCtx, cmdCancel := c.newSenderCmdCtx(cmd.ctx)
	detached, err := c.sender.DetachStream(cmdCtx)
	cmdCancel()

	var finalErr error
	var skipEv TrackEndEvent
	var emitSkipEv bool
	if err == nil && detached.Lease != nil {
		_ = detached.Lease.Consume(detached.Stream)
		hadActivity = true
		if ref, ok := c.takeActiveTrack(); ok {
			if ref.committed {
				c.metrics.RecordTrackSkipped()
			}
			if c.hooks != nil && c.hooks.beforeStopSkipFinalize != nil {
				c.hooks.beforeStopSkipFinalize()
			}
			if c.sched != nil {
				var deferred bool
				skipEv, deferred, finalErr = c.finalizeActiveTrackInOrder(cmd.ctx, ref, TrackEndSkipped, nil)
				emitSkipEv = !deferred && ref.committed
			} else if ref.committed {
				skipEv = c.buildTrackEndEvent(ref, TrackEndSkipped, nil)
				emitSkipEv = true
			}
		}
		c.state = PlaybackIdle
	}

	if drainErr := c.drainSenderCompletionWithCtx(cmd.ctx, false); drainErr != nil && finalErr == nil {
		finalErr = drainErr
	}

	if err != nil {
		if errors.Is(err, ErrSenderClosed) {
			c.handleSenderTerminalFailure()
			cmd.reply <- ErrSenderClosed
			return
		}
		c.lastErr = err
		c.publishSnapshot()
		cmd.reply <- err
		return
	}

	c.activeTrack = nil
	c.activeStreamID = 0
	c.activeResID = 0
	c.activeTrackCommitted = false
	c.state = PlaybackIdle
	if emitSkipEv {
		c.emitTrackEnded(skipEv)
	}

	if c.sched == nil {
		if !hadActivity {
			c.publishSnapshot()
			cmd.reply <- ErrNothingPlaying
			return
		}
		c.lastErr = nil
		c.publishSnapshot()
		cmd.reply <- nil
		return
	}

	if finalErr != nil {
		c.lastErr = finalErr
		c.publishSnapshot()
		cmd.reply <- finalErr
		return
	}

	if !c.reconcileUnconfirmedBeforeAdvance(cmd.ctx) {
		c.publishSnapshot()
		cmd.reply <- c.lastErr
		return
	}

	if c.schedFaulted {
		c.lastErr = ErrSchedulerBlocked
		c.publishSnapshot()
		cmd.reply <- ErrSchedulerBlocked
		return
	}
	if c.schedUnresolved != nil {
		c.lastErr = ErrSchedulerBlocked
		c.publishSnapshot()
		cmd.reply <- ErrSchedulerBlocked
		return
	}

	c.startQueuedOpen(openOriginSkip, cmd.ctx, hadActivity, nil, cmd.reply)
}

func (c *PlaybackController) handlePause(cmd ctrlCommand) {
	if c.senderFailed {
		cmd.reply <- ErrSenderClosed
		return
	}
	if c.activeTrack == nil {
		cmd.reply <- ErrNothingPlaying
		return
	}
	if c.state == PlaybackPaused {
		cmd.reply <- nil
		return
	}

	cmdCtx, cmdCancel := c.newSenderCmdCtx(cmd.ctx)
	err := c.sender.Pause(cmdCtx)
	cmdCancel()
	if err != nil {
		if errors.Is(err, ErrSenderClosed) {
			c.handleSenderTerminalFailure()
			cmd.reply <- ErrSenderClosed
			return
		}
		c.lastErr = err
		c.publishSnapshot()
		cmd.reply <- err
		return
	}

	c.state = PlaybackPaused
	c.publishSnapshot()
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventTrackPaused,
		StreamID:      c.activeStreamID,
		ReservationID: c.activeResID,
		Track:         c.activeTrack,
	})
	cmd.reply <- nil
}

func (c *PlaybackController) handleResume(cmd ctrlCommand) {
	if c.senderFailed {
		cmd.reply <- ErrSenderClosed
		return
	}
	if c.activeTrack == nil {
		cmd.reply <- ErrNothingPlaying
		return
	}
	if c.state == PlaybackPlaying {
		cmd.reply <- nil
		return
	}

	cmdCtx, cmdCancel := c.newSenderCmdCtx(cmd.ctx)
	err := c.sender.Resume(cmdCtx)
	cmdCancel()
	if err != nil {
		if errors.Is(err, ErrSenderClosed) {
			c.handleSenderTerminalFailure()
			cmd.reply <- ErrSenderClosed
			return
		}
		c.lastErr = err
		c.publishSnapshot()
		cmd.reply <- err
		return
	}

	c.state = PlaybackPlaying
	c.publishSnapshot()
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventTrackResumed,
		StreamID:      c.activeStreamID,
		ReservationID: c.activeResID,
		Track:         c.activeTrack,
	})
	cmd.reply <- nil
}

func (c *PlaybackController) handleOpenResultReady() {
	inFlight := c.inFlightOpen
	if inFlight == nil {
		return
	}
	h := inFlight.handle

	c.openMu.Lock()
	src, err := h.src, h.err
	c.openMu.Unlock()

	c.completeInFlightOpen(inFlight, src, err)
}

func (c *PlaybackController) handleOpenTimeout() {
	inFlight := c.inFlightOpen
	if inFlight == nil {
		return
	}
	h := inFlight.handle

	c.openMu.Lock()
	if h.completed {
		src, err := h.src, h.err
		c.openMu.Unlock()
		c.completeInFlightOpen(inFlight, src, err)
		return
	}
	shouldRecord := false
	if h.state == openWorkerRunning {
		h.state = openWorkerStuck
		c.stuckProviderCalls++
		shouldRecord = true
	}
	c.openMu.Unlock()

	if shouldRecord {
		c.metrics.RecordStuckProviderCall()
	}
	c.metrics.RecordProviderError()

	inFlight.cancelAll()
	inFlight.lease.Release()
	c.inFlightOpen = nil
	c.opGen++
	c.handleQueuedOrDirectOpenFailure(inFlight, ErrProviderOpenTimeout)
}

func (c *PlaybackController) completeInFlightOpen(inFlight *openAttempt, src audio.TrackSource, err error) {
	inFlight.cancelAll()
	c.inFlightOpen = nil

	select {
	case <-c.closingCh:
		c.rejectWorkerSource(inFlight.handle)
		inFlight.lease.Release()
		c.abortReservation(c.workCtx, inFlight.reservation.ID)
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, ErrControllerClosed)
		return
	default:
	}

	if inFlight.gen != c.opGen || c.senderFailed {
		c.rejectWorkerSource(inFlight.handle)
		inFlight.lease.Release()
		c.abortReservation(c.workCtx, inFlight.reservation.ID)
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		if c.senderFailed {
			sendReply(inFlight.reply, ErrSenderClosed)
		} else {
			sendReply(inFlight.reply, ErrCommandSuperseded)
		}
		return
	}

	if callerErr := inFlight.callerCtx.Err(); callerErr != nil {
		if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			c.rejectWorkerSource(inFlight.handle)
			inFlight.lease.Release()
			c.abortReservation(c.workCtx, inFlight.reservation.ID)
			c.restoreStateAfterOpenAbort()
			c.publishSnapshot()
			sendReply(inFlight.reply, callerErr)
			return
		}
	}

	if err != nil || src == nil {
		if err == nil {
			err = ErrNilTrackSource
		}
		inFlight.lease.Release()
		c.metrics.RecordProviderError()
		c.handleQueuedOrDirectOpenFailure(inFlight, err)
		return
	}

	if c.sched != nil && inFlight.origin != openOriginDirectPlay && inFlight.reservation.ID != 0 &&
		(c.schedFaulted || c.schedUnresolved != nil) {
		c.rejectWorkerSource(inFlight.handle)
		inFlight.lease.Release()
		c.lastErr = ErrSchedulerBlocked
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, ErrSchedulerBlocked)
		return
	}

	c.nextStreamID++
	ts, tsErr := StartTrackStream(context.Background(), src, TrackStreamOptions{
		StreamID:     c.nextStreamID,
		TrackID:      inFlight.track.TrackID,
		BufferFrames: c.opts.TrackBufferFrames,
	})
	if tsErr != nil {
		c.rejectWorkerSource(inFlight.handle)
		inFlight.lease.Release()
		c.metrics.RecordProviderError()
		c.handleQueuedOrDirectOpenFailure(inFlight, tsErr)
		return
	}
	c.acceptWorkerSource(inFlight.handle)

	cmdCtx, cmdCancel := c.newSenderCmdCtx(inFlight.callerCtx)
	detached, setErr := c.sender.SetStream(cmdCtx, ts, inFlight.lease)
	if errors.Is(setErr, ErrCompletionPending) {
		c.drainSenderCompletion(false)
		detached, setErr = c.sender.SetStream(cmdCtx, ts, inFlight.lease)
	}
	cmdCancel()

	if setErr != nil {
		ts.Cancel()
		_ = inFlight.lease.Consume(ts)
		if errors.Is(setErr, ErrSenderClosed) {
			c.abortReservation(c.workCtx, inFlight.reservation.ID)
			c.handleSenderTerminalFailure()
			sendReply(inFlight.reply, ErrSenderClosed)
			return
		}
		c.abortReservation(c.workCtx, inFlight.reservation.ID)
		c.lastErr = setErr
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, setErr)
		return
	}

	if detached.Lease != nil {
		_ = detached.Lease.Consume(detached.Stream)
		if prev, ok := c.takeActiveTrack(); ok {
			if prev.committed {
				c.metrics.RecordTrackDetached()
			}
			if c.sched != nil {
				prevEv, deferred, _ := c.finalizeActiveTrackInOrder(c.workCtx, prev, TrackEndReplaced, nil)
				if !deferred && prev.committed {
					c.emitTrackEnded(prevEv)
				}
			} else if prev.committed {
				prevEv := c.buildTrackEndEvent(prev, TrackEndReplaced, nil)
				c.emitTrackEnded(prevEv)
			}
		}
	}

	trackCopy := inFlight.track
	c.activeTrack = &trackCopy
	c.activeStreamID = ts.StreamID()
	c.activeResID = inFlight.reservation.ID
	c.state = PlaybackPlaying

	if inFlight.origin == openOriginDirectPlay || inFlight.reservation.ID == 0 || c.sched == nil {
		c.activeTrackCommitted = true
		if !c.schedFaulted {
			c.lastErr = nil
		} else if c.schedFaultErr != nil {
			c.lastErr = c.schedFaultErr
		}
		c.metrics.RecordTrackStarted()
		c.publishSnapshot()
		c.emitTrackStarted(trackCopy, ts.StreamID(), inFlight.reservation.ID)
		sendReply(inFlight.reply, nil)
		return
	}

	if c.schedFaulted || c.schedUnresolved != nil {
		// Defensive guard: rollback uncommitted stream cleanly if faulted after SetStream.
		c.rollbackUncommittedStream(inFlight.reservation.ID, ErrSchedulerBlocked)
		sendReply(inFlight.reply, ErrSchedulerBlocked)
		return
	}

	// Update snapshot before CommitStart so concurrent Snapshot() readers see active playback.
	c.activeTrackCommitted = false
	c.publishSnapshot()

	commitCtx, commitCancel := c.newFreshCmdCtx()
	commitRes := c.sched.exec(commitCtx, commitCtx, schedOpCommitStart, inFlight.reservation.ID, nil, TrackEndEvent{})
	commitCancel()

	if commitRes.panicked {
		// Panic after possible queue mutation: treat as unknown outcome; do NOT roll back.
		c.schedFaulted = true
		c.schedFaultErr = commitRes.err
		c.lastErr = commitRes.err
		c.publishSnapshot()
		c.emitSchedulerFaultIfNeeded(commitRes.err)
		sendReply(inFlight.reply, commitRes.err)
		return
	}

	if commitRes.unknown {
		// Commit outcome unresolved due to timeout: keep stream playing and reconcile when runner completes.
		c.schedUnresolved = commitRes.op
		c.pendingCommit = &commitReconcileState{
			op:       commitRes.op,
			streamID: ts.StreamID(),
			res:      inFlight.reservation,
		}
		c.lastErr = commitRes.err
		c.publishSnapshot()
		sendReply(inFlight.reply, commitRes.err)
		return
	}

	if commitRes.err != nil {
		// Definite non-mutation error: roll back attached stream immediately and retire its lease.
		c.rollbackUncommittedStream(inFlight.reservation.ID, commitRes.err)
		sendReply(inFlight.reply, commitRes.err)
		return
	}

	c.activeTrackCommitted = true
	c.lastErr = nil
	c.metrics.RecordTrackStarted()
	c.publishSnapshot()
	c.emitTrackStarted(trackCopy, ts.StreamID(), inFlight.reservation.ID)
	sendReply(inFlight.reply, nil)
}

func (c *PlaybackController) handleQueuedOrDirectOpenFailure(inFlight *openAttempt, openErr error) {
	if inFlight.origin == openOriginDirectPlay || inFlight.reservation.ID == 0 || c.sched == nil {
		c.lastErr = openErr
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitTrackOpenFailed(inFlight, openErr)
		sendReply(inFlight.reply, openErr)
		return
	}

	if c.schedFaulted || c.schedUnresolved != nil {
		c.lastErr = ErrSchedulerBlocked
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitTrackOpenFailed(inFlight, openErr)
		sendReply(inFlight.reply, ErrSchedulerBlocked)
		return
	}

	if c.isClosing() {
		c.enqueuePendingAbort(inFlight.reservation.ID)
		c.lastErr = ErrControllerClosed
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, ErrControllerClosed)
		return
	}

	failCtx, failCancel := c.newFreshCmdCtx()
	failRes := c.sched.exec(failCtx, failCtx, schedOpFailStart, inFlight.reservation.ID, openErr, TrackEndEvent{})
	failCancel()

	if failRes.panicked {
		c.schedFaulted = true
		c.schedFaultErr = failRes.err
		c.lastErr = failRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitSchedulerFaultIfNeeded(failRes.err)
		c.emitTrackOpenFailed(inFlight, openErr)
		sendReply(inFlight.reply, failRes.err)
		return
	}
	if failRes.unknown {
		c.schedUnresolved = failRes.op
		c.lastErr = failRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitTrackOpenFailed(inFlight, openErr)
		if c.isClosing() {
			sendReply(inFlight.reply, ErrControllerClosed)
		} else {
			sendReply(inFlight.reply, failRes.err)
		}
		return
	}
	if failRes.err != nil {
		if c.isClosing() && (errors.Is(failRes.err, context.Canceled) || errors.Is(failRes.err, ErrControllerClosed)) {
			c.enqueuePendingAbort(inFlight.reservation.ID)
			c.lastErr = ErrControllerClosed
			c.restoreStateAfterOpenAbort()
			c.publishSnapshot()
			sendReply(inFlight.reply, ErrControllerClosed)
			return
		}
		// FailStart did not apply policy; halt advancement rather than looping on the broken head.
		c.lastErr = failRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitTrackOpenFailed(inFlight, openErr)
		sendReply(inFlight.reply, failRes.err)
		return
	}

	c.emitTrackOpenFailed(inFlight, openErr)
	c.consecutiveFailures++
	if c.consecutiveFailures >= c.opts.MaxConsecutiveFailures {
		c.failureCutoffReached = true
		cutErr := fmt.Errorf("%w: %w", ErrConsecutiveFailureLimit, openErr)
		c.lastErr = cutErr
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, cutErr)
		return
	}

	if callerErr := inFlight.callerCtx.Err(); callerErr != nil {
		c.lastErr = callerErr
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(inFlight.reply, callerErr)
		return
	}

	c.startQueuedOpen(inFlight.origin, inFlight.callerCtx, true, openErr, inFlight.reply)
}

func (c *PlaybackController) startQueuedOpen(origin openOrigin, callerCtx context.Context, hadPriorActivity bool, priorErr error, reply chan error) {
	if callerCtx == nil {
		callerCtx = context.Background()
	}
	if c.sched == nil || c.isClosing() || c.senderFailed {
		if c.senderFailed {
			sendReply(reply, ErrSenderClosed)
		} else {
			sendReply(reply, ErrControllerClosed)
		}
		return
	}
	if c.schedFaulted || c.schedUnresolved != nil {
		c.lastErr = ErrSchedulerBlocked
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, ErrSchedulerBlocked)
		return
	}

	peekCtx, peekCancel := c.newSenderCmdCtx(callerCtx)
	peekRes := c.sched.exec(peekCtx, peekCtx, schedOpPeekNext, 0, nil, TrackEndEvent{})
	peekCancel()

	if peekRes.panicked {
		c.schedFaulted = true
		c.schedFaultErr = peekRes.err
		c.lastErr = peekRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		c.emitSchedulerFaultIfNeeded(peekRes.err)
		sendReply(reply, peekRes.err)
		return
	}
	if peekRes.unknown {
		c.schedUnresolved = peekRes.op
		c.lastErr = peekRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, peekRes.err)
		return
	}
	if peekRes.err != nil {
		c.lastErr = peekRes.err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, peekRes.err)
		return
	}
	if !peekRes.ok {
		c.restoreStateAfterOpenAbort()
		if origin == openOriginSkip {
			if priorErr != nil {
				c.lastErr = priorErr
				c.publishSnapshot()
				sendReply(reply, priorErr)
				return
			}
			if !hadPriorActivity {
				c.publishSnapshot()
				sendReply(reply, ErrNothingPlaying)
				return
			}
			c.lastErr = nil
			c.publishSnapshot()
			sendReply(reply, nil)
			return
		}
		c.publishSnapshot()
		return
	}

	res := peekRes.res
	if res.ID == 0 || res.Track.TrackID == "" {
		if res.ID != 0 {
			c.abortReservation(c.workCtx, res.ID)
		}
		c.lastErr = ErrInvalidReservation
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, ErrInvalidReservation)
		return
	}

	if callerErr := callerCtx.Err(); callerErr != nil {
		c.abortReservation(c.workCtx, res.ID)
		c.lastErr = callerErr
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, callerErr)
		return
	}

	c.startOpenAttempt(origin, res, res.Track, callerCtx, reply)
}

func (c *PlaybackController) startAutoAdvance(priorErr error) {
	if c.sched == nil || c.isClosing() || c.senderFailed || c.inFlightOpen != nil ||
		c.activeTrack != nil || c.schedFaulted || c.schedUnresolved != nil || c.sched.hasUnconfirmed() {
		return
	}
	c.startQueuedOpen(openOriginAutoAdvance, c.workCtx, true, priorErr, nil)
}

func (c *PlaybackController) startOpenAttempt(origin openOrigin, res QueueReservation, track TrackDescriptor, callerCtx context.Context, reply chan error) {
	lease, err := c.retirer.Reserve()
	if err != nil {
		c.abortReservation(c.workCtx, res.ID)
		c.lastErr = err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, err)
		return
	}

	nextGen := c.opGen + 1
	handle, err := c.spawnOpenWorker(nextGen)
	if err != nil {
		lease.Release()
		c.abortReservation(c.workCtx, res.ID)
		c.lastErr = err
		c.restoreStateAfterOpenAbort()
		c.publishSnapshot()
		sendReply(reply, err)
		return
	}
	c.opGen = nextGen

	var openCtx context.Context
	var openCancel context.CancelFunc
	if deadline, ok := callerCtx.Deadline(); ok {
		openCtx, openCancel = context.WithDeadline(c.workCtx, deadline)
	} else {
		openCtx, openCancel = context.WithCancel(c.workCtx)
	}
	stopCaller := context.AfterFunc(callerCtx, openCancel)
	timer := c.clock.NewTimer(c.opts.OpenTimeout)

	c.inFlightOpen = &openAttempt{
		gen:              nextGen,
		origin:           origin,
		reservation:      res,
		handle:           handle,
		track:            track,
		lease:            lease,
		openCancel:       openCancel,
		timer:            timer,
		callerCtx:        callerCtx,
		callerDone:       callerCtx.Done(),
		stopCallerCancel: stopCaller,
		reply:            reply,
	}
	if c.activeTrack == nil {
		c.state = PlaybackOpening
	}
	c.publishSnapshot()

	go c.runOpenWorker(handle, openCtx, track)
}

func (c *PlaybackController) rollbackUncommittedStream(resID ReservationID, commitErr error) {
	// Clear uncommitted active-track ownership BEFORE DetachStream/drainSenderCompletion
	// so any raced TrackCompletion retires silently without emitting OnTrackEnded or metrics.
	c.activeTrack = nil
	c.activeStreamID = 0
	c.activeResID = 0
	c.activeTrackCommitted = false
	c.state = PlaybackIdle

	rbCtx, rbCancel := c.newFreshCmdCtx()
	rbDetached, rbErr := c.sender.DetachStream(rbCtx)
	rbCancel()
	if rbErr == nil && rbDetached.Lease != nil {
		_ = rbDetached.Lease.Consume(rbDetached.Stream)
	}
	c.drainSenderCompletion(false)

	if errors.Is(rbErr, ErrSenderClosed) {
		c.handleSenderTerminalFailure()
		return
	}
	if !errors.Is(commitErr, ErrStaleReservation) && !errors.Is(commitErr, ErrControllerClosed) && !c.schedFaulted {
		c.abortReservation(c.workCtx, resID)
	}
	if c.schedFaulted && c.schedFaultErr != nil {
		c.lastErr = c.schedFaultErr
	} else {
		c.lastErr = commitErr
	}
	c.publishSnapshot()
}

func (c *PlaybackController) handleSchedulerReconcile(op *schedOp) {
	if op == nil {
		return
	}
	if op.panicked {
		c.schedFaulted = true
		c.schedFaultErr = op.err
	}
	if c.schedUnresolved == op {
		c.schedUnresolved = nil
	}

	if c.pendingCommit != nil && c.pendingCommit.op == op {
		pending := c.pendingCommit
		c.pendingCommit = nil

		if op.panicked {
			c.schedFaulted = true
			c.schedFaultErr = op.err
			c.lastErr = op.err
			if pending.endedWhileOpen != nil {
				c.sched.enqueueUnconfirmedFinalization(*pending.endedWhileOpen, fmt.Errorf("%w: %w", ErrFinalizationFailed, op.err))
			}
			c.publishSnapshot()
			c.emitSchedulerFaultIfNeeded(op.err)
			return
		}

		if op.err != nil {
			if pending.endedWhileOpen != nil {
				// Track already finished/stopped before CommitStart resolved as non-mutation:
				// discard endedWhileOpen rather than calling OnTrackEnded for an uncommitted track.
				if !errors.Is(op.err, ErrStaleReservation) && !errors.Is(op.err, ErrControllerClosed) {
					c.abortReservation(c.workCtx, pending.res.ID)
				}
				c.sched.removeUnconfirmedFinalization(pending.endedWhileOpen.EventID)
				if c.schedFaulted && c.schedFaultErr != nil {
					c.lastErr = c.schedFaultErr
				} else {
					c.lastErr = op.err
				}
				c.publishSnapshot()
				return
			}
			if c.activeTrack != nil && c.activeStreamID == pending.streamID {
				c.rollbackUncommittedStream(pending.res.ID, op.err)
			} else if c.schedFaulted && c.schedFaultErr != nil {
				c.lastErr = c.schedFaultErr
				c.publishSnapshot()
			}
			return
		}

		// Late CommitStart succeeded.
		c.metrics.RecordTrackStarted()
		if pending.endedWhileOpen != nil {
			ev := *pending.endedWhileOpen
			c.emitTrackStarted(ev.Track, ev.StreamID, ev.ReservationID)
			recordTrackEndMetric(c.metrics, ev.Reason)
			switch ev.Reason {
			case TrackEndFinished:
				c.consecutiveFailures = 0
				c.failureCutoffReached = false
			case TrackEndFailed:
				c.consecutiveFailures++
			}
			// Preserve ev at its original FIFO position in pendingEnds; never remove before OnTrackEnded confirms.
			if !c.sched.hasEventInPending(ev.EventID) {
				c.sched.enqueueUnconfirmedFinalization(ev, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
			}
			finalErr := c.flushPendingFinalizationsWithCtx(c.workCtx)
			c.emitTrackEnded(ev)
			if finalErr == nil && c.lastErr != nil && !c.schedFaulted &&
				(errors.Is(c.lastErr, ErrSchedulerTimeout) || errors.Is(c.lastErr, ErrFinalizationFailed)) {
				c.lastErr = nil
			}
			if finalErr == nil && (ev.Reason == TrackEndFinished || ev.Reason == TrackEndFailed) &&
				!c.isClosing() && !c.senderFailed && c.inFlightOpen == nil && c.activeTrack == nil &&
				!c.schedFaulted && c.schedUnresolved == nil && !c.sched.hasUnconfirmed() {
				if c.consecutiveFailures >= c.opts.MaxConsecutiveFailures {
					c.failureCutoffReached = true
					if ev.Cause != nil {
						c.lastErr = fmt.Errorf("%w: %w", ErrConsecutiveFailureLimit, ev.Cause)
					} else {
						c.lastErr = ErrConsecutiveFailureLimit
					}
				} else {
					c.startAutoAdvance(ev.Cause)
				}
			}
		} else {
			if c.activeTrack != nil && c.activeStreamID == pending.streamID {
				c.activeTrackCommitted = true
			}
			if c.lastErr != nil && !c.schedFaulted && errors.Is(c.lastErr, ErrSchedulerTimeout) {
				c.lastErr = nil
			}
			c.emitTrackStarted(pending.res.Track, pending.streamID, pending.res.ID)
		}
		c.publishSnapshot()
		return
	}

	if op.kind == schedOpOnTrackEnded && !op.panicked && op.err == nil && c.sched != nil {
		c.sched.removeUnconfirmedFinalization(op.endEvent.EventID)
		if c.lastErr != nil && !c.schedFaulted && (errors.Is(c.lastErr, ErrSchedulerTimeout) || errors.Is(c.lastErr, ErrFinalizationFailed)) {
			c.lastErr = nil
		}
	}

	if op.panicked {
		c.lastErr = op.err
	} else if op.err != nil && !c.schedFaulted {
		c.lastErr = op.err
	} else if c.lastErr != nil && !c.schedFaulted && errors.Is(c.lastErr, ErrSchedulerTimeout) {
		c.lastErr = nil
	}
	c.publishSnapshot()
	if op.panicked {
		c.emitSchedulerFaultIfNeeded(op.err)
	}
}

func (c *PlaybackController) reconcileShutdownCompletedCommit(
	cleanupCtx context.Context,
	pending *commitReconcileState,
	endEv TrackEndEvent,
	commitErr error,
	panicked bool,
) {
	if panicked {
		c.schedFaulted = true
		c.schedFaultErr = commitErr
		c.sched.enqueueUnconfirmedFinalization(endEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, commitErr))
		c.emitSchedulerFaultIfNeeded(commitErr)
		return
	}
	if commitErr != nil {
		c.sched.removeUnconfirmedFinalization(endEv.EventID)
		if !errors.Is(commitErr, ErrStaleReservation) {
			c.abortReservation(cleanupCtx, pending.res.ID)
		}
		if !c.schedFaulted && c.schedUnresolved == nil && c.sched.hasUnconfirmed() {
			_ = c.flushPendingFinalizationsWithCtx(cleanupCtx)
		}
		return
	}
	c.metrics.RecordTrackStarted()
	c.emitTrackStarted(endEv.Track, endEv.StreamID, endEv.ReservationID)
	recordTrackEndMetric(c.metrics, endEv.Reason)
	if !c.sched.hasEventInPending(endEv.EventID) {
		c.sched.enqueueUnconfirmedFinalization(endEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
	}
	_ = c.flushPendingFinalizationsWithCtx(cleanupCtx)
	c.emitTrackEnded(endEv)
}

func (c *PlaybackController) reconcileUnconfirmedBeforeAdvance(callerCtx context.Context) bool {
	if c.sched == nil {
		return true
	}
	if !c.sched.hasUnconfirmed() {
		return true
	}
	if c.schedFaulted {
		if c.schedFaultErr != nil {
			c.lastErr = c.schedFaultErr
		} else {
			c.lastErr = ErrSchedulerBlocked
		}
		return false
	}
	if c.schedUnresolved != nil {
		c.lastErr = ErrSchedulerBlocked
		return false
	}
	cmdCtx, cancel := c.newSenderCmdCtx(callerCtx)
	defer cancel()
	err := c.flushPendingFinalizationsWithCtx(cmdCtx)
	return err == nil
}

func (c *PlaybackController) enqueuePendingAbort(id ReservationID) {
	if id == 0 {
		return
	}
	for _, existing := range c.pendingAbortResIDs {
		if existing == id {
			return
		}
	}
	c.pendingAbortResIDs = append(c.pendingAbortResIDs, id)
}

func (c *PlaybackController) abortReservation(parentCtx context.Context, id ReservationID) {
	if c.sched == nil || id == 0 {
		return
	}
	if !c.inShutdownCleanup && c.isClosing() {
		c.enqueuePendingAbort(id)
		return
	}
	if c.schedFaulted || c.schedUnresolved != nil {
		return
	}
	if parentCtx == nil {
		parentCtx = c.workCtx
	}
	abortCtx, abortCancel := context.WithTimeout(parentCtx, c.opts.CommandTimeout)
	res := c.sched.exec(abortCtx, abortCtx, schedOpAbortStart, id, nil, TrackEndEvent{})
	abortCancel()
	if res.panicked {
		c.schedFaulted = true
		c.schedFaultErr = res.err
		c.lastErr = res.err
		if c.isClosing() {
			c.sched.recordShutdownErr(res.err)
		}
		c.emitSchedulerFaultIfNeeded(res.err)
	} else if res.unknown {
		c.schedUnresolved = res.op
		c.lastErr = res.err
	} else if res.err != nil {
		if !c.schedFaulted {
			c.lastErr = res.err
		}
		if c.isClosing() {
			c.sched.recordShutdownErr(res.err)
		}
	}
}

func (c *PlaybackController) takeActiveTrack() (activeTrackRef, bool) {
	if c.activeTrack == nil {
		return activeTrackRef{}, false
	}
	ref := activeTrackRef{
		track:     *c.activeTrack,
		streamID:  c.activeStreamID,
		resID:     c.activeResID,
		committed: c.activeTrackCommitted,
	}
	c.activeTrack = nil
	c.activeStreamID = 0
	c.activeResID = 0
	c.activeTrackCommitted = false
	return ref, true
}

func (c *PlaybackController) newTrackEndEvent(ref activeTrackRef, reason TrackEndReason, cause error) TrackEndEvent {
	c.nextEndEventSeq++
	return TrackEndEvent{
		EventID: EndEventID{
			ControllerID: c.controllerID,
			Seq:          c.nextEndEventSeq,
		},
		StreamID:      ref.streamID,
		ReservationID: ref.resID,
		Track:         ref.track,
		Reason:        reason,
		Cause:         cause,
	}
}

func (c *PlaybackController) buildTrackEndEvent(ref activeTrackRef, reason TrackEndReason, cause error) TrackEndEvent {
	var evID EndEventID
	if c.sched != nil {
		c.nextEndEventSeq++
		evID = EndEventID{
			ControllerID: c.controllerID,
			Seq:          c.nextEndEventSeq,
		}
	}
	return TrackEndEvent{
		EventID:       evID,
		StreamID:      ref.streamID,
		ReservationID: ref.resID,
		Track:         ref.track,
		Reason:        reason,
		Cause:         cause,
	}
}

func (c *PlaybackController) finalizeActiveTrackInOrder(parentCtx context.Context, ref activeTrackRef, reason TrackEndReason, cause error) (TrackEndEvent, bool, error) {
	if c.sched == nil {
		return c.buildTrackEndEvent(ref, reason, cause), false, nil
	}
	if c.pendingCommit != nil && c.pendingCommit.streamID == ref.streamID {
		return c.finalizeEndedTrackWithCtx(parentCtx, ref, reason, cause)
	}
	if c.sched.hasUnconfirmed() {
		if c.schedFaulted || c.schedUnresolved != nil {
			baseErr := ErrSchedulerBlocked
			if c.schedFaulted {
				baseErr = ErrSchedulerPanic
			}
			wrapped := fmt.Errorf("%w: %w", ErrFinalizationFailed, baseErr)
			ev := c.newTrackEndEvent(ref, reason, cause)
			c.sched.enqueueUnconfirmedFinalization(ev, wrapped)
			c.lastErr = wrapped
			return ev, false, wrapped
		}
		flushCtx, flushCancel := c.newSchedulerCmdCtx(parentCtx)
		flushErr := c.flushPendingFinalizationsWithCtx(flushCtx)
		flushCancel()
		if flushErr != nil {
			ev := c.newTrackEndEvent(ref, reason, cause)
			c.sched.enqueueUnconfirmedFinalization(ev, flushErr)
			c.lastErr = flushErr
			return ev, false, flushErr
		}
	}
	return c.finalizeEndedTrackWithCtx(parentCtx, ref, reason, cause)
}

func (c *PlaybackController) flushPendingFinalizationsWithCtx(parentCtx context.Context) error {
	if c.sched == nil {
		return nil
	}
	pending := c.sched.pendingFinalizations()
	for _, ev := range pending {
		if c.schedFaulted || c.schedUnresolved != nil {
			baseErr := ErrSchedulerBlocked
			if c.schedFaulted {
				baseErr = ErrSchedulerPanic
			}
			wrapped := fmt.Errorf("%w: %w", ErrFinalizationFailed, baseErr)
			c.lastErr = wrapped
			return wrapped
		}
		cmdCtx, cancel := c.newSchedulerCmdCtx(parentCtx)
		err := c.dispatchTrackEndEventWithCtx(cmdCtx, ev)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *PlaybackController) finalizeEndedTrack(ref activeTrackRef, reason TrackEndReason, cause error) (TrackEndEvent, bool, error) {
	return c.finalizeEndedTrackWithCtx(c.workCtx, ref, reason, cause)
}

func (c *PlaybackController) finalizeEndedTrackWithCtx(parentCtx context.Context, ref activeTrackRef, reason TrackEndReason, cause error) (TrackEndEvent, bool, error) {
	if c.sched == nil {
		return c.buildTrackEndEvent(ref, reason, cause), false, nil
	}
	endEv := c.newTrackEndEvent(ref, reason, cause)
	if c.pendingCommit != nil && c.pendingCommit.streamID == ref.streamID {
		evCopy := endEv
		c.pendingCommit.endedWhileOpen = &evCopy
		c.sched.enqueueUnconfirmedFinalization(evCopy, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
		return endEv, true, nil
	}
	cmdCtx, cancel := c.newSchedulerCmdCtx(parentCtx)
	defer cancel()
	return endEv, false, c.dispatchTrackEndEventWithCtx(cmdCtx, endEv)
}

func (c *PlaybackController) dispatchTrackEndEvent(endEv TrackEndEvent) error {
	cmdCtx, cancel := c.newFreshCmdCtx()
	defer cancel()
	return c.dispatchTrackEndEventWithCtx(cmdCtx, endEv)
}

func (c *PlaybackController) dispatchTrackEndEventWithCtx(cmdCtx context.Context, endEv TrackEndEvent) error {
	if c.sched == nil {
		return nil
	}
	if c.schedFaulted || c.schedUnresolved != nil {
		baseErr := ErrSchedulerBlocked
		if c.schedFaulted {
			baseErr = ErrSchedulerPanic
		}
		wrapped := fmt.Errorf("%w: %w", ErrFinalizationFailed, baseErr)
		c.sched.enqueueUnconfirmedFinalization(endEv, wrapped)
		c.lastErr = wrapped
		return wrapped
	}

	res := c.sched.exec(cmdCtx, cmdCtx, schedOpOnTrackEnded, 0, nil, endEv)
	if res.err != nil && !res.unknown && !res.panicked && cmdCtx.Err() == nil {
		res = c.sched.exec(cmdCtx, cmdCtx, schedOpOnTrackEnded, 0, nil, endEv)
	}
	if res.err == nil && !res.unknown && !res.panicked {
		c.sched.removeUnconfirmedFinalization(endEv.EventID)
		return nil
	}
	if res.panicked {
		c.schedFaulted = true
		c.schedFaultErr = res.err
	}
	if res.unknown {
		c.schedUnresolved = res.op
	}
	wrapped := fmt.Errorf("%w: %w", ErrFinalizationFailed, res.err)
	c.sched.enqueueUnconfirmedFinalization(endEv, wrapped)
	c.lastErr = wrapped
	if res.panicked {
		c.emitSchedulerFaultIfNeeded(res.err)
	}
	return wrapped
}

func (c *PlaybackController) newFreshCmdCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.workCtx, c.opts.CommandTimeout)
}

func sendReply(reply chan error, err error) {
	if reply != nil {
		reply <- err
	}
}

func (c *PlaybackController) abandonInFlightOpen(replyErr error) {
	c.abandonInFlightOpenWithCtx(c.workCtx, replyErr)
}

func (c *PlaybackController) abandonInFlightOpenWithCtx(schedCtx context.Context, replyErr error) {
	inFlight := c.inFlightOpen
	if inFlight == nil {
		return
	}
	c.rejectWorkerSource(inFlight.handle)
	inFlight.cancelAll()
	inFlight.lease.Release()
	c.inFlightOpen = nil
	c.opGen++
	c.abortReservation(schedCtx, inFlight.reservation.ID)
	c.restoreStateAfterOpenAbort()
	sendReply(inFlight.reply, replyErr)
}

func (c *PlaybackController) isClosing() bool {
	select {
	case <-c.closingCh:
		return true
	default:
		return false
	}
}

func (c *PlaybackController) restoreStateAfterOpenAbort() {
	if c.activeTrack == nil && !c.isClosing() {
		c.state = PlaybackIdle
	}
}

func (c *PlaybackController) drainSenderCompletion(allowAutoAdvance bool) error {
	return c.drainSenderCompletionWithCtx(c.workCtx, allowAutoAdvance)
}

func (c *PlaybackController) drainSenderCompletionWithCtx(parentCtx context.Context, allowAutoAdvance bool) error {
	comp, ok := c.sender.AckCompletion()
	if !ok {
		return nil
	}
	if comp.Lease != nil {
		_ = comp.Lease.Consume(comp.Stream)
	}

	var finalErr error
	if c.activeTrack != nil && comp.Stream != nil && comp.Stream.StreamID() == c.activeStreamID {
		ref, _ := c.takeActiveTrack()
		var reason TrackEndReason
		if comp.Err == nil {
			reason = TrackEndFinished
			if ref.committed {
				c.metrics.RecordTrackFinished()
				c.consecutiveFailures = 0
				c.failureCutoffReached = false
			}
		} else {
			reason = TrackEndFailed
			if !errors.Is(comp.Err, context.Canceled) && !errors.Is(comp.Err, context.DeadlineExceeded) {
				c.metrics.RecordProviderError()
			}
			if ref.committed {
				c.metrics.RecordTrackFailed()
				c.consecutiveFailures++
			}
		}
		if !c.senderFailed && (!c.schedFaulted || comp.Err != nil) {
			c.lastErr = comp.Err
		}

		endEv, deferred, err := c.finalizeActiveTrackInOrder(parentCtx, ref, reason, comp.Err)
		finalErr = err
		if !deferred && ref.committed {
			c.emitTrackEnded(endEv)
		}
		if !c.isClosing() {
			if c.inFlightOpen != nil {
				c.state = PlaybackOpening
			} else {
				c.state = PlaybackIdle
			}
			c.publishSnapshot()
		}

		if allowAutoAdvance && c.sched != nil && !c.isClosing() && !c.senderFailed &&
			c.inFlightOpen == nil && !c.schedFaulted && c.schedUnresolved == nil &&
			finalErr == nil && c.pendingCommit == nil && !c.sched.hasUnconfirmed() {
			if c.consecutiveFailures >= c.opts.MaxConsecutiveFailures {
				c.failureCutoffReached = true
				if comp.Err != nil {
					c.lastErr = fmt.Errorf("%w: %w", ErrConsecutiveFailureLimit, comp.Err)
				} else {
					c.lastErr = ErrConsecutiveFailureLimit
				}
				c.publishSnapshot()
			} else {
				c.startAutoAdvance(comp.Err)
			}
		}
	}
	return finalErr
}

func (c *PlaybackController) newSchedulerCmdCtx(parentCtx context.Context) (context.Context, context.CancelFunc) {
	if c.inShutdownCleanup {
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		return context.WithTimeout(parentCtx, c.opts.CommandTimeout)
	}
	return c.newSenderCmdCtx(parentCtx)
}

func (c *PlaybackController) newSenderCmdCtx(callerCtx context.Context) (context.Context, context.CancelFunc) {
	if callerCtx == nil {
		callerCtx = context.Background()
	}
	cmdCtx, cancel := context.WithTimeout(callerCtx, c.opts.CommandTimeout)
	stopWork := context.AfterFunc(c.workCtx, cancel)
	return cmdCtx, func() {
		stopWork()
		cancel()
	}
}

func (c *PlaybackController) spawnOpenWorker(gen uint64) (*openWorkerHandle, error) {
	c.openMu.Lock()
	defer c.openMu.Unlock()

	if c.activeProviderCalls >= c.opts.MaxStuckProviderCalls {
		return nil, ErrTooManyStuckProviderCalls
	}

	h := &openWorkerHandle{
		gen:      gen,
		state:    openWorkerRunning,
		resultCh: make(chan struct{}),
		decision: make(chan bool, 1),
	}
	c.activeProviderCalls++
	c.liveWorkers[h] = struct{}{}
	return h, nil
}

func (c *PlaybackController) runOpenWorker(h *openWorkerHandle, openCtx context.Context, track TrackDescriptor) {
	defer c.finishOpenWorker(h)

	src, err := c.provider.Open(openCtx, track)

	c.openMu.Lock()
	if h.state != openWorkerRunning {
		c.openMu.Unlock()
		if src != nil {
			_ = src.Close()
		}
		return
	}

	h.completed = true
	if err != nil {
		// Partially opened source returned alongside an error must never be attached;
		// preserve err for the controller and close src off-loop while retaining the slot.
		h.src = nil
		h.err = err
		h.decided = true
		h.state = openWorkerAbandoned
		close(h.resultCh)
		c.openMu.Unlock()
		if src != nil {
			_ = src.Close()
		}
		return
	}

	if src == nil {
		h.src = nil
		h.err = ErrNilTrackSource
		h.decided = true
		h.state = openWorkerReady
		close(h.resultCh)
		c.openMu.Unlock()
		return
	}

	h.src = src
	h.err = nil
	h.state = openWorkerReady
	close(h.resultCh)
	c.openMu.Unlock()

	var accepted bool
	select {
	case accepted = <-h.decision:
	case <-c.loopDone:
		select {
		case accepted = <-h.decision:
		default:
			accepted = false
		}
	}
	if !accepted {
		_ = src.Close()
	}
}

func (c *PlaybackController) acceptWorkerSource(h *openWorkerHandle) {
	c.openMu.Lock()
	if h.state == openWorkerReady && !h.decided && h.src != nil && h.err == nil {
		h.decided = true
		h.decision <- true
	}
	c.openMu.Unlock()
}

func (c *PlaybackController) rejectWorkerSource(h *openWorkerHandle) {
	c.openMu.Lock()
	switch h.state {
	case openWorkerRunning:
		h.state = openWorkerAbandoned
	case openWorkerReady:
		if !h.decided && h.src != nil && h.err == nil {
			h.decided = true
			h.state = openWorkerAbandoned
			h.decision <- false
		}
	}
	c.openMu.Unlock()
}

func (c *PlaybackController) finishOpenWorker(h *openWorkerHandle) {
	c.openMu.Lock()
	prev := h.state
	h.state = openWorkerExited
	delete(c.liveWorkers, h)
	c.activeProviderCalls--
	if prev == openWorkerStuck {
		c.stuckProviderCalls--
	}
	if c.activeProviderCalls == 0 && c.openDrainCh != nil {
		close(c.openDrainCh)
		c.openDrainCh = make(chan struct{})
	}
	c.openMu.Unlock()

	if c.hooks != nil && c.hooks.afterWorkerExit != nil {
		c.hooks.afterWorkerExit(h)
	}
}

func (c *PlaybackController) markLiveWorkersStuck() {
	c.openMu.Lock()
	newlyStuck := 0
	for h := range c.liveWorkers {
		if h.state == openWorkerRunning || h.state == openWorkerAbandoned {
			h.state = openWorkerStuck
			c.stuckProviderCalls++
			newlyStuck++
		}
	}
	c.openMu.Unlock()

	for range newlyStuck {
		c.metrics.RecordStuckProviderCall()
	}
}

func (c *PlaybackController) waitOpenWorkers(ctx context.Context) error {
	for {
		c.openMu.Lock()
		if c.activeProviderCalls == 0 {
			c.openMu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			c.openMu.Unlock()
			c.markLiveWorkersStuck()
			return fmt.Errorf("%w: %w", ErrProviderOpenTimeout, err)
		}
		ch := c.openDrainCh
		c.openMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
		}
	}
}

func (c *PlaybackController) reconcileShutdownCommitObserverPlan() {
	plan := c.shutdownCommitPlan
	if plan == nil {
		return
	}
	c.shutdownCommitPlan = nil
	if c.observer == nil || c.sched == nil {
		return
	}

	// Gate reporting strictly on <-c.sched.done (NEVER plan.op.completed alone),
	// proving runShutdownFinalizer and all conditional scheduler mutations finished.
	schedDone := false
	select {
	case <-c.sched.done:
		schedDone = true
	default:
	}

	if schedDone {
		c.sched.mu.Lock()
		opCompleted := plan.op.completed
		opErr := plan.op.err
		opPanicked := plan.op.panicked
		schedFaulted := c.sched.faulted
		var faultErr error
		if opCompleted && opPanicked && opErr != nil {
			faultErr = opErr
		} else if schedFaulted {
			var faultErrs []error
			for _, err := range c.sched.shutdownErrs {
				if errors.Is(err, ErrSchedulerPanic) {
					faultErrs = append(faultErrs, err)
				}
			}
			for _, p := range c.sched.pendingEnds {
				if errors.Is(p.err, ErrSchedulerPanic) {
					faultErrs = append(faultErrs, p.err)
				}
			}
			if len(faultErrs) > 0 {
				faultErr = errors.Join(faultErrs...)
			} else {
				faultErr = ErrSchedulerPanic
			}
		}
		c.sched.mu.Unlock()

		if opCompleted && !opPanicked && opErr == nil {
			startCopy := plan.commitEndEv.Track
			c.emitObserver(PlaybackEvent{
				Type:          PlaybackEventTrackStarted,
				State:         PlaybackClosed,
				Generation:    plan.opGen,
				StreamID:      plan.commitEndEv.StreamID,
				ReservationID: plan.commitEndEv.ReservationID,
				Track:         &startCopy,
			})
			endCopy := plan.commitEndEv.Track
			c.emitObserver(PlaybackEvent{
				Type:          PlaybackEventTrackEnded,
				State:         PlaybackClosed,
				Generation:    plan.opGen,
				StreamID:      plan.commitEndEv.StreamID,
				ReservationID: plan.commitEndEv.ReservationID,
				EndEventID:    plan.commitEndEv.EventID,
				Track:         &endCopy,
				EndReason:     plan.commitEndEv.Reason,
				Err:           plan.commitEndEv.Cause,
			})
			if schedFaulted && !c.schedFaultEmitted {
				c.schedFaultEmitted = true
				c.emitObserver(PlaybackEvent{
					Type:       PlaybackEventSchedulerFaulted,
					State:      PlaybackClosed,
					Generation: plan.opGen,
					Err:        faultErr,
				})
			}
		} else if opCompleted && opPanicked {
			if !c.schedFaultEmitted {
				c.schedFaultEmitted = true
				c.emitObserver(PlaybackEvent{
					Type:       PlaybackEventSchedulerFaulted,
					State:      PlaybackClosed,
					Generation: plan.opGen,
					Err:        faultErr,
				})
			}
		} else if opCompleted && opErr != nil {
			if schedFaulted && !c.schedFaultEmitted {
				c.schedFaultEmitted = true
				c.emitObserver(PlaybackEvent{
					Type:       PlaybackEventSchedulerFaulted,
					State:      PlaybackClosed,
					Generation: plan.opGen,
					Err:        faultErr,
				})
			}
		}
	}

	if plan.otherEndEv != nil {
		otherCopy := plan.otherEndEv.Track
		c.emitObserver(PlaybackEvent{
			Type:          PlaybackEventTrackEnded,
			State:         PlaybackClosed,
			Generation:    plan.opGen,
			StreamID:      plan.otherEndEv.StreamID,
			ReservationID: plan.otherEndEv.ReservationID,
			EndEventID:    plan.otherEndEv.EventID,
			Track:         &otherCopy,
			EndReason:     plan.otherEndEv.Reason,
			Err:           plan.otherEndEv.Cause,
		})
	}

	if plan.prevState != PlaybackClosed {
		c.emitObserver(PlaybackEvent{
			Type:          PlaybackEventStateChanged,
			PreviousState: plan.prevState,
			State:         PlaybackClosed,
			Generation:    plan.opGen,
		})
	}
}

func (c *PlaybackController) emitObserver(ev PlaybackEvent) {
	if c.observer == nil {
		return
	}
	if ev.Generation == 0 {
		ev.Generation = c.opGen
	}
	if ev.State == "" {
		ev.State = c.state
	}
	_ = c.observer.Submit(ev)
}

func (c *PlaybackController) emitStateChangeIfNeeded() {
	if c.state == c.lastEmittedState {
		return
	}
	prev := c.lastEmittedState
	c.lastEmittedState = c.state
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventStateChanged,
		PreviousState: prev,
		State:         c.state,
		Generation:    c.opGen,
		StreamID:      c.activeStreamID,
		ReservationID: c.activeResID,
		Track:         c.activeTrack,
	})
}

func (c *PlaybackController) publishSnapshot() {
	c.updateSnapshot()
	c.emitStateChangeIfNeeded()
}

func (c *PlaybackController) emitTrackStarted(track TrackDescriptor, streamID uint64, resID ReservationID) {
	trackCopy := track
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventTrackStarted,
		StreamID:      streamID,
		ReservationID: resID,
		Track:         &trackCopy,
	})
}

func (c *PlaybackController) emitTrackEnded(ev TrackEndEvent) {
	trackCopy := ev.Track
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventTrackEnded,
		StreamID:      ev.StreamID,
		ReservationID: ev.ReservationID,
		EndEventID:    ev.EventID,
		Track:         &trackCopy,
		EndReason:     ev.Reason,
		Err:           ev.Cause,
	})
}

func (c *PlaybackController) emitTrackOpenFailed(inFlight *openAttempt, err error) {
	if inFlight == nil {
		return
	}
	trackCopy := inFlight.track
	c.emitObserver(PlaybackEvent{
		Type:          PlaybackEventTrackOpenFailed,
		Generation:    inFlight.gen,
		ReservationID: inFlight.reservation.ID,
		Track:         &trackCopy,
		Err:           err,
	})
}

func (c *PlaybackController) emitSchedulerFaultIfNeeded(err error) {
	if !c.schedFaulted || c.schedFaultEmitted {
		return
	}
	c.schedFaultEmitted = true
	c.emitObserver(PlaybackEvent{
		Type: PlaybackEventSchedulerFaulted,
		Err:  err,
	})
}

func (c *PlaybackController) updateSnapshot() {
	snap := PlaybackSnapshot{
		State:                c.state,
		Generation:           c.opGen,
		ActiveStreamID:       c.activeStreamID,
		ActiveTrack:          cloneTrackDescriptor(c.activeTrack),
		HasPendingOpen:       c.inFlightOpen != nil,
		SenderFailed:         c.senderFailed,
		LastErr:              c.lastErr,
		ConsecutiveFailures:  c.consecutiveFailures,
		FailureCutoffReached: c.failureCutoffReached,
	}

	c.snapMu.Lock()
	c.snapshot = snap
	c.snapMu.Unlock()
}

func cloneTrackDescriptor(t *TrackDescriptor) *TrackDescriptor {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func normalizeControllerOptions(opts ControllerOptions) (ControllerOptions, error) {
	if opts.TrackBufferFrames < 0 {
		return ControllerOptions{}, fmt.Errorf("track buffer frames must be non-negative, got %d", opts.TrackBufferFrames)
	}
	if opts.OpenTimeout < 0 {
		return ControllerOptions{}, fmt.Errorf("open timeout must be non-negative, got %s", opts.OpenTimeout)
	}
	if opts.OpenTimeout == 0 {
		opts.OpenTimeout = DefaultOpenTimeout
	}
	if opts.CommandTimeout < 0 {
		return ControllerOptions{}, fmt.Errorf("command timeout must be non-negative, got %s", opts.CommandTimeout)
	}
	if opts.CommandTimeout == 0 {
		opts.CommandTimeout = DefaultControllerCmdTimeout
	}
	if opts.MaxStuckProviderCalls < 0 {
		return ControllerOptions{}, fmt.Errorf("max stuck provider calls must be non-negative, got %d", opts.MaxStuckProviderCalls)
	}
	if opts.MaxStuckProviderCalls == 0 {
		opts.MaxStuckProviderCalls = DefaultMaxStuckProviderCalls
	}
	if opts.MaxConsecutiveFailures < 0 {
		return ControllerOptions{}, fmt.Errorf("max consecutive failures must be non-negative, got %d", opts.MaxConsecutiveFailures)
	}
	if opts.MaxConsecutiveFailures == 0 {
		opts.MaxConsecutiveFailures = DefaultMaxConsecutiveFailures
	}
	if opts.ObserverQueueCapacity < 0 {
		return ControllerOptions{}, fmt.Errorf("observer queue capacity must be non-negative, got %d", opts.ObserverQueueCapacity)
	}
	if opts.ObserverQueueCapacity == 0 {
		opts.ObserverQueueCapacity = DefaultObserverQueueCapacity
	}
	if opts.Observer != nil && isNilPlaybackObserver(opts.Observer) {
		return ControllerOptions{}, ErrNilPlaybackObserver
	}
	if opts.Metrics == nil {
		opts.Metrics = observe.NewPlaybackMetrics()
	}
	if opts.clock == nil {
		opts.clock = realClock{}
	}
	if opts.randReader == nil {
		opts.randReader = rand.Reader
	}
	return opts, nil
}
