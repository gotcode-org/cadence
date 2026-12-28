package voice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

// DefaultMaxConsecutiveFailures is the default number of consecutive provider
// or mid-track failures permitted before automatic queue advancement halts.
const DefaultMaxConsecutiveFailures = 3

var (
	// ErrStaleReservation indicates CommitStart was called with an expired, aborted, or unknown ReservationID.
	ErrStaleReservation = errors.New("stale queue reservation")
	// ErrInvalidReservation indicates TrackScheduler.PeekNext returned ok=true with zero ID or empty TrackID.
	ErrInvalidReservation = errors.New("invalid queue reservation")
	// ErrInvalidEndEvent indicates TrackScheduler.OnTrackEnded received an invalid EndEventID.
	ErrInvalidEndEvent = errors.New("invalid track end event")
	// ErrSchedulerPanic indicates a TrackScheduler method panicked (recovered off-loop).
	ErrSchedulerPanic = errors.New("track scheduler panicked")
	// ErrSchedulerTimeout indicates a TrackScheduler operation exceeded wait bounds.
	ErrSchedulerTimeout = errors.New("timed out waiting for track scheduler")
	// ErrSchedulerBlocked indicates queue advancement is blocked by an unresolved or faulted scheduler.
	ErrSchedulerBlocked = errors.New("track scheduler blocked by unresolved operation")
	// ErrSchedulerShutdownTimeout indicates schedulerRunner did not finish draining before Close(ctx) expired.
	ErrSchedulerShutdownTimeout = errors.New("timed out waiting for track scheduler close")
	// ErrFinalizationFailed indicates TrackScheduler.OnTrackEnded could not be confirmed.
	ErrFinalizationFailed = errors.New("track end finalization failed")
	// ErrConsecutiveFailureLimit indicates queue advancement halted after MaxConsecutiveFailures consecutive failures.
	ErrConsecutiveFailureLimit = errors.New("consecutive track failure limit reached")
	// ErrControllerIDGeneration indicates NewPlaybackController could not generate a non-zero cryptographic ControllerID.
	ErrControllerIDGeneration = errors.New("failed to generate playback controller ID")
)

// ReservationID uniquely identifies a two-phase queue reservation returned by PeekNext.
// Implementations MUST assign strictly non-zero IDs and MUST NOT reuse IDs.
type ReservationID uint64

// EndEventID uniquely identifies a single track-ending lifecycle event emitted by
// a PlaybackController across controllers, reconnects, and process restarts.
type EndEventID struct {
	ControllerID [16]byte
	Seq          uint64
}

// IsValid reports whether id carries both a non-zero ControllerID and a non-zero Seq.
func (id EndEventID) IsValid() bool {
	return id.ControllerID != ([16]byte{}) && id.Seq != 0
}

// String formats id as "<32-hex-controller-id>:<seq>" for diagnostics.
func (id EndEventID) String() string {
	return fmt.Sprintf("%x:%d", id.ControllerID, id.Seq)
}

// QueueReservation represents an uncommitted candidate reserved in place by PeekNext.
type QueueReservation struct {
	ID    ReservationID
	Track TrackDescriptor
}

// TrackEndEvent describes a single authoritative, idempotent track finalization.
type TrackEndEvent struct {
	EventID       EndEventID
	StreamID      uint64
	ReservationID ReservationID
	Track         TrackDescriptor
	Reason        TrackEndReason
	Cause         error
}

// TrackScheduler coordinates two-phase queue playback for PlaybackController.
//
// Implementation Contract:
//   - Methods MUST be fast, in-memory queue operations (no network/disk I/O).
//   - Implementations MUST NOT re-entrantly invoke mutating PlaybackController commands
//     (Play, Skip, Stop, Pause, Resume, Close); read-only Snapshot() is safe.
//   - Reservations MUST NOT expire via wall-clock TTL while in flight.
//   - CommitStart returning nil means the reservation atomically committed; an explicit
//     non-nil error means no commit mutation occurred; a panic or timeout while running
//     leaves the outcome unknown.
//   - AbortStart and FailStart MUST be idempotent and safe no-ops on stale/unknown IDs.
//   - CommitStart MUST return ErrStaleReservation on stale, aborted, failed, or unknown IDs.
//   - OnTrackEnded MUST be idempotent on event.EventID.
type TrackScheduler interface {
	PeekNext(ctx context.Context) (QueueReservation, bool, error)
	CommitStart(ctx context.Context, id ReservationID) error
	AbortStart(ctx context.Context, id ReservationID) error
	FailStart(ctx context.Context, id ReservationID, cause error) error
	OnTrackEnded(ctx context.Context, event TrackEndEvent) error
}

type schedOpKind uint8

const (
	schedOpPeekNext schedOpKind = iota + 1
	schedOpCommitStart
	schedOpAbortStart
	schedOpFailStart
	schedOpOnTrackEnded
)

type schedOpState uint8

const (
	schedOpQueued schedOpState = iota + 1
	schedOpRunning
	schedOpSucceeded
	schedOpFailed
	schedOpUnknown
	schedOpPanicked
)

type schedOp struct {
	id       uint64
	kind     schedOpKind
	ctx      context.Context
	resID    ReservationID
	cause    error
	endEvent TrackEndEvent
	doneCh   chan struct{}

	// Guarded by schedulerRunner.mu.
	state         schedOpState
	canceled      bool
	abandoned     bool
	completed     bool
	panicked      bool
	res           QueueReservation
	ok            bool
	err           error
	shutdownFinal *TrackEndEvent
}

type schedExecResult struct {
	op       *schedOp
	res      QueueReservation
	ok       bool
	err      error
	unknown  bool
	panicked bool
}

type schedulerSnapshot struct {
	unresolved      bool
	faulted         bool
	unconfirmed     bool
	unconfirmedEv   *TrackEndEvent
	finalizationErr error
	shutdownErr     error
}

type pendingFinalization struct {
	event TrackEndEvent
	err   error
}

type schedTestHooks struct {
	afterPeekCall        func(op *schedOp)
	afterQueueEnqueue    func(op *schedOp)
	beforeExecWaitSelect func(op *schedOp) (maskDone bool)
	afterOpComplete      func(op *schedOp)
}

func recordTrackEndMetric(m *observe.PlaybackMetrics, reason TrackEndReason) {
	if m == nil {
		return
	}
	switch reason {
	case TrackEndFinished:
		m.RecordTrackFinished()
	case TrackEndSkipped:
		m.RecordTrackSkipped()
	case TrackEndStopped:
		m.RecordTrackStopped()
	case TrackEndFailed:
		m.RecordTrackFailed()
	case TrackEndDetached, TrackEndReplaced:
		m.RecordTrackDetached()
	}
}

// schedulerRunner executes all TrackScheduler calls on a single serialized
// goroutine with panic recovery, synchronized timeout/completion arbitration,
// late PeekNext auto-abort, and bounded late-CommitStart shutdown finalization.
type schedulerRunner struct {
	scheduler      TrackScheduler
	commandTimeout time.Duration
	metrics        *observe.PlaybackMetrics
	hooks          *schedTestHooks

	queueCh     chan *schedOp
	reconcileCh chan *schedOp
	stopCh      chan struct{}
	done        chan struct{}

	mu           sync.Mutex
	nextOpID     uint64
	shuttingDown bool
	closing      bool
	unresolved   bool
	faulted      bool
	pendingEnds  []pendingFinalization
	shutdownErrs []error
}

func (r *schedulerRunner) markShuttingDown() {
	r.mu.Lock()
	r.shuttingDown = true
	r.mu.Unlock()
}

func (r *schedulerRunner) isShuttingDownLocked() bool {
	return r.shuttingDown || r.closing
}

func newSchedulerRunner(s TrackScheduler, commandTimeout time.Duration, metrics *observe.PlaybackMetrics) *schedulerRunner {
	r := &schedulerRunner{
		scheduler:      s,
		commandTimeout: commandTimeout,
		metrics:        metrics,
		queueCh:        make(chan *schedOp, 32),
		reconcileCh:    make(chan *schedOp, 16),
		stopCh:         make(chan struct{}),
		done:           make(chan struct{}),
	}
	go r.loop()
	return r
}

func (r *schedulerRunner) loop() {
	defer close(r.done)

	for op := range r.queueCh {
		r.mu.Lock()
		if op.canceled {
			r.mu.Unlock()
			continue
		}
		if r.faulted {
			op.state = schedOpFailed
			op.err = ErrSchedulerBlocked
			op.completed = true
			close(op.doneCh)
			r.mu.Unlock()
			continue
		}
		op.state = schedOpRunning
		r.mu.Unlock()

		res, ok, err, panicked := r.callSafe(op)
		if op.kind == schedOpPeekNext && r.hooks != nil && r.hooks.afterPeekCall != nil {
			r.hooks.afterPeekCall(op)
		}

		// Acquire r.mu once to atomically arbitrate abandonment/timeout vs completion.
		r.mu.Lock()
		needLatePeekAbort := op.kind == schedOpPeekNext && !panicked && err == nil && ok && res.ID != 0 && op.abandoned
		needLateFailAbort := op.kind == schedOpFailStart && !panicked && err != nil && op.resID != 0 &&
			op.state == schedOpUnknown && (r.isShuttingDownLocked() || op.ctx.Err() != nil)
		if needLatePeekAbort || needLateFailAbort {
			abortResID := res.ID
			if needLateFailAbort {
				abortResID = op.resID
			}
			r.mu.Unlock()

			abortCtx, abortCancel := context.WithTimeout(context.Background(), r.commandTimeout)
			_, _, lateAbortErr, lateAbortPanicked := r.callSafe(&schedOp{
				kind:  schedOpAbortStart,
				ctx:   abortCtx,
				resID: abortResID,
			})
			abortCancel()

			r.mu.Lock()
			wasUnknown := op.state == schedOpUnknown
			op.res = QueueReservation{}
			op.ok = false
			op.completed = true
			if lateAbortPanicked {
				op.state = schedOpPanicked
				op.panicked = true
				op.err = lateAbortErr
				r.faulted = true
				if r.isShuttingDownLocked() {
					r.recordShutdownErrLocked(lateAbortErr)
				}
			} else if lateAbortErr != nil {
				op.state = schedOpFailed
				op.err = lateAbortErr
				if r.isShuttingDownLocked() {
					r.recordShutdownErrLocked(lateAbortErr)
				}
			} else if needLateFailAbort {
				op.state = schedOpFailed
				op.err = err
			} else {
				op.state = schedOpSucceeded
				op.err = nil
			}
			if wasUnknown {
				r.unresolved = false
			}
			close(op.doneCh)
			hooks := r.hooks
			r.mu.Unlock()

			if hooks != nil && hooks.afterOpComplete != nil {
				hooks.afterOpComplete(op)
			}

			if wasUnknown {
				select {
				case r.reconcileCh <- op:
				case <-r.stopCh:
				}
			}
			continue
		}

		wasUnknown := op.state == schedOpUnknown
		finalizer := op.shutdownFinal
		op.res = res
		op.ok = ok
		op.err = err
		op.panicked = panicked
		op.completed = true
		if panicked {
			op.state = schedOpPanicked
			r.faulted = true
		} else if err != nil {
			op.state = schedOpFailed
		} else {
			op.state = schedOpSucceeded
		}
		if op.kind == schedOpOnTrackEnded {
			if !panicked && err == nil {
				r.removeUnconfirmedLocked(op.endEvent.EventID)
			} else if wasUnknown {
				r.enqueueUnconfirmedLocked(op.endEvent, fmt.Errorf("%w: %w", ErrFinalizationFailed, op.err))
			}
		} else if op.kind == schedOpAbortStart && wasUnknown && (panicked || err != nil) && r.isShuttingDownLocked() {
			r.recordShutdownErrLocked(op.err)
		}
		if wasUnknown && finalizer == nil {
			r.unresolved = false
		}
		close(op.doneCh)
		hooks := r.hooks
		r.mu.Unlock()

		if finalizer != nil {
			r.runShutdownFinalizer(op, *finalizer)
			if hooks != nil && hooks.afterOpComplete != nil {
				hooks.afterOpComplete(op)
			}
			continue
		}

		if hooks != nil && hooks.afterOpComplete != nil {
			hooks.afterOpComplete(op)
		}

		if wasUnknown {
			select {
			case r.reconcileCh <- op:
			case <-r.stopCh:
			}
		}
	}
}

func (r *schedulerRunner) isFaulted() bool {
	r.mu.Lock()
	f := r.faulted
	r.mu.Unlock()
	return f
}

func (r *schedulerRunner) runShutdownFinalizer(commitOp *schedOp, endEv TrackEndEvent) {
	if commitOp.panicked {
		r.mu.Lock()
		r.unresolved = false
		r.faulted = true
		r.enqueueUnconfirmedLocked(endEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, commitOp.err))
		r.mu.Unlock()
		return
	}

	if commitOp.err != nil {
		r.mu.Lock()
		r.removeUnconfirmedLocked(endEv.EventID)
		r.mu.Unlock()

		if !errors.Is(commitOp.err, ErrStaleReservation) {
			abortCtx, abortCancel := context.WithTimeout(context.Background(), r.commandTimeout)
			_, _, abortErr, abortPanicked := r.callSafe(&schedOp{
				kind:  schedOpAbortStart,
				ctx:   abortCtx,
				resID: commitOp.resID,
			})
			abortCancel()
			if abortPanicked {
				r.mu.Lock()
				r.faulted = true
				r.unresolved = false
				r.recordShutdownErrLocked(abortErr)
				r.mu.Unlock()
				return
			}
			if abortErr != nil {
				r.mu.Lock()
				r.recordShutdownErrLocked(abortErr)
				r.mu.Unlock()
			}
		}

		r.drainPendingEndsOnShutdown()
		r.mu.Lock()
		r.unresolved = false
		r.mu.Unlock()
		return
	}

	// Late CommitStart succeeded: record start+end metrics cleanly and finalize reliably in FIFO order.
	if r.metrics != nil {
		r.metrics.RecordTrackStarted()
		recordTrackEndMetric(r.metrics, endEv.Reason)
	}
	if !r.hasEventInPending(endEv.EventID) {
		r.mu.Lock()
		r.enqueueUnconfirmedLocked(endEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
		r.mu.Unlock()
	}
	r.drainPendingEndsOnShutdown()

	r.mu.Lock()
	r.unresolved = false
	r.mu.Unlock()
}

func (r *schedulerRunner) hasEventInPending(eventID EndEventID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.pendingEnds {
		if p.event.EventID == eventID {
			return true
		}
	}
	return false
}

func (r *schedulerRunner) finalizeEventOnShutdown(endEv TrackEndEvent) bool {
	finalizeCtx, finalizeCancel := context.WithTimeout(context.Background(), r.commandTimeout)
	defer finalizeCancel()

	_, _, endErr, endPanicked := r.callSafe(&schedOp{
		kind:     schedOpOnTrackEnded,
		ctx:      finalizeCtx,
		endEvent: endEv,
	})
	if !endPanicked && endErr != nil && finalizeCtx.Err() == nil {
		_, _, endErr, endPanicked = r.callSafe(&schedOp{
			kind:     schedOpOnTrackEnded,
			ctx:      finalizeCtx,
			endEvent: endEv,
		})
	}

	r.mu.Lock()
	if !endPanicked && endErr == nil {
		r.removeUnconfirmedLocked(endEv.EventID)
		r.mu.Unlock()
		return true
	}
	if endPanicked {
		r.faulted = true
	}
	r.enqueueUnconfirmedLocked(endEv, fmt.Errorf("%w: %w", ErrFinalizationFailed, endErr))
	r.mu.Unlock()
	return false
}

func (r *schedulerRunner) drainPendingEndsOnShutdown() {
	pending := r.pendingFinalizations()
	for _, ev := range pending {
		if r.isFaulted() {
			return
		}
		if !r.finalizeEventOnShutdown(ev) {
			return
		}
	}
}

func (r *schedulerRunner) callSafe(op *schedOp) (res QueueReservation, ok bool, err error, panicked bool) {
	defer func() {
		if rec := recover(); rec != nil {
			panicked = true
			err = fmt.Errorf("%w: %v", ErrSchedulerPanic, rec)
			res = QueueReservation{}
			ok = false
		}
	}()

	switch op.kind {
	case schedOpPeekNext:
		res, ok, err = r.scheduler.PeekNext(op.ctx)
		return res, ok, err, false
	case schedOpCommitStart:
		err = r.scheduler.CommitStart(op.ctx, op.resID)
		return QueueReservation{}, false, err, false
	case schedOpAbortStart:
		err = r.scheduler.AbortStart(op.ctx, op.resID)
		return QueueReservation{}, false, err, false
	case schedOpFailStart:
		err = r.scheduler.FailStart(op.ctx, op.resID, op.cause)
		return QueueReservation{}, false, err, false
	case schedOpOnTrackEnded:
		err = r.scheduler.OnTrackEnded(op.ctx, cloneTrackEndEventValue(op.endEvent))
		return QueueReservation{}, false, err, false
	default:
		return QueueReservation{}, false, nil, false
	}
}

func (r *schedulerRunner) exec(waitCtx, callCtx context.Context, kind schedOpKind, resID ReservationID, cause error, endEv TrackEndEvent) schedExecResult {
	if waitCtx == nil {
		waitCtx = context.Background()
	}
	if callCtx == nil {
		callCtx = context.Background()
	}

	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		return schedExecResult{err: ErrControllerClosed}
	}
	if r.faulted {
		r.mu.Unlock()
		return schedExecResult{err: ErrSchedulerBlocked}
	}
	r.nextOpID++
	op := &schedOp{
		id:       r.nextOpID,
		kind:     kind,
		ctx:      callCtx,
		resID:    resID,
		cause:    cause,
		endEvent: cloneTrackEndEventValue(endEv),
		doneCh:   make(chan struct{}),
		state:    schedOpQueued,
	}
	r.mu.Unlock()

	if err := waitCtx.Err(); err != nil {
		return schedExecResult{err: err}
	}

	select {
	case r.queueCh <- op:
		if r.hooks != nil && r.hooks.afterQueueEnqueue != nil {
			r.hooks.afterQueueEnqueue(op)
		}
	case <-waitCtx.Done():
		return schedExecResult{err: waitCtx.Err()}
	case <-r.stopCh:
		return schedExecResult{err: ErrControllerClosed}
	}

	doneCh := op.doneCh
	if r.hooks != nil && r.hooks.beforeExecWaitSelect != nil && r.hooks.beforeExecWaitSelect(op) {
		doneCh = nil
	}

	select {
	case <-doneCh:
		r.mu.Lock()
		res := schedExecResult{
			op:       op,
			res:      op.res,
			ok:       op.ok,
			err:      op.err,
			panicked: op.panicked,
		}
		r.mu.Unlock()
		return res
	case <-waitCtx.Done():
		r.mu.Lock()
		if op.completed {
			res := schedExecResult{
				op:       op,
				res:      op.res,
				ok:       op.ok,
				err:      op.err,
				panicked: op.panicked,
			}
			r.mu.Unlock()
			return res
		}
		if op.state == schedOpQueued {
			op.canceled = true
			op.state = schedOpFailed
			op.err = waitCtx.Err()
			op.completed = true
			close(op.doneCh)
			r.mu.Unlock()
			return schedExecResult{op: op, err: waitCtx.Err()}
		}
		op.state = schedOpUnknown
		r.unresolved = true
		if op.kind == schedOpPeekNext {
			op.abandoned = true
		}
		r.mu.Unlock()
		return schedExecResult{
			op:      op,
			unknown: true,
			err:     fmt.Errorf("%w: %w", ErrSchedulerTimeout, waitCtx.Err()),
		}
	}
}

// attachShutdownFinalizer binds endEv to an unresolved CommitStart operation on
// shutdown. Returns alreadyCompleted=true when the commit finished before attachment.
func (r *schedulerRunner) attachShutdownFinalizer(op *schedOp, endEv TrackEndEvent) (alreadyCompleted bool, commitErr error, panicked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if op.completed {
		return true, op.err, op.panicked
	}
	evCopy := cloneTrackEndEventValue(endEv)
	op.shutdownFinal = &evCopy
	r.unresolved = true
	r.enqueueUnconfirmedLocked(evCopy, fmt.Errorf("%w: %w", ErrFinalizationFailed, ErrSchedulerTimeout))
	return false, nil, false
}

func (r *schedulerRunner) enqueueUnconfirmedLocked(ev TrackEndEvent, err error) {
	for i := range r.pendingEnds {
		if r.pendingEnds[i].event.EventID == ev.EventID {
			r.pendingEnds[i].err = err
			return
		}
	}
	r.pendingEnds = append(r.pendingEnds, pendingFinalization{
		event: cloneTrackEndEventValue(ev),
		err:   err,
	})
}

func (r *schedulerRunner) removeUnconfirmedLocked(eventID EndEventID) {
	for i := range r.pendingEnds {
		if r.pendingEnds[i].event.EventID == eventID {
			copy(r.pendingEnds[i:], r.pendingEnds[i+1:])
			r.pendingEnds[len(r.pendingEnds)-1] = pendingFinalization{}
			r.pendingEnds = r.pendingEnds[:len(r.pendingEnds)-1]
			return
		}
	}
}

func (r *schedulerRunner) enqueueUnconfirmedFinalization(ev TrackEndEvent, err error) {
	r.mu.Lock()
	r.enqueueUnconfirmedLocked(ev, err)
	r.mu.Unlock()
}

func (r *schedulerRunner) removeUnconfirmedFinalization(eventID EndEventID) {
	r.mu.Lock()
	r.removeUnconfirmedLocked(eventID)
	r.mu.Unlock()
}

func (r *schedulerRunner) hasUnconfirmed() bool {
	r.mu.Lock()
	has := len(r.pendingEnds) > 0
	r.mu.Unlock()
	return has
}

func (r *schedulerRunner) pendingFinalizations() []TrackEndEvent {
	r.mu.Lock()
	out := make([]TrackEndEvent, len(r.pendingEnds))
	for i, p := range r.pendingEnds {
		out[i] = cloneTrackEndEventValue(p.event)
	}
	r.mu.Unlock()
	return out
}

func (r *schedulerRunner) recordShutdownErrLocked(err error) {
	if err == nil {
		return
	}
	r.shutdownErrs = append(r.shutdownErrs, err)
}

func (r *schedulerRunner) recordShutdownErr(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	r.recordShutdownErrLocked(err)
	r.mu.Unlock()
}

func (r *schedulerRunner) snapshot() schedulerSnapshot {
	r.mu.Lock()
	snap := schedulerSnapshot{
		unresolved: r.unresolved,
		faulted:    r.faulted,
	}
	if len(r.pendingEnds) > 0 {
		snap.unconfirmed = true
		snap.unconfirmedEv = cloneTrackEndEvent(&r.pendingEnds[0].event)
		snap.finalizationErr = r.pendingEnds[0].err
	}
	if len(r.shutdownErrs) > 0 {
		snap.shutdownErr = errors.Join(r.shutdownErrs...)
		if snap.finalizationErr == nil {
			snap.finalizationErr = snap.shutdownErr
		}
	}
	r.mu.Unlock()
	return snap
}

// Close marks the runner closing, stops accepting operations, and waits up to ctx
// for the serialized scheduler goroutine to finish draining. MUST be called only
// after PlaybackController.loopDone closes so no concurrent exec sends occur.
func (r *schedulerRunner) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	if !r.closing {
		r.shuttingDown = true
		r.closing = true
		close(r.stopCh)
		close(r.queueCh)
	}
	r.mu.Unlock()

	var shutdownErr error
	select {
	case <-r.done:
	default:
		select {
		case <-r.done:
		case <-ctx.Done():
			shutdownErr = fmt.Errorf("%w: %w", ErrSchedulerShutdownTimeout, ctx.Err())
		}
	}

	r.mu.Lock()
	var errs []error
	if shutdownErr != nil {
		errs = append(errs, shutdownErr)
	}
	for _, p := range r.pendingEnds {
		if p.err != nil {
			errs = append(errs, p.err)
		} else {
			errs = append(errs, ErrFinalizationFailed)
		}
	}
	errs = append(errs, r.shutdownErrs...)
	r.mu.Unlock()

	return errors.Join(errs...)
}

func cloneTrackEndEvent(ev *TrackEndEvent) *TrackEndEvent {
	if ev == nil {
		return nil
	}
	cp := *ev
	return &cp
}

func cloneTrackEndEventValue(ev TrackEndEvent) TrackEndEvent {
	return ev
}
