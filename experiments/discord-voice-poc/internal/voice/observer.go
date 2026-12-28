package voice

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const (
	// DefaultObserverQueueCapacity is the bounded ring-buffer capacity per ObserverDispatcher.
	DefaultObserverQueueCapacity = 64
)

var (
	// ErrNilPlaybackObserver indicates a nil or typed-nil PlaybackObserver was supplied.
	ErrNilPlaybackObserver = errors.New("playback observer is nil")
	// ErrObserverPanic indicates a PlaybackObserver callback panicked (recovered on worker goroutine).
	ErrObserverPanic = errors.New("playback observer panicked")
	// ErrObserverShutdownTimeout indicates ObserverDispatcher.Close expired before the worker exited.
	ErrObserverShutdownTimeout = errors.New("timed out waiting for observer dispatcher close")
)

// PlaybackEventType identifies the kind of asynchronous playback lifecycle notification.
type PlaybackEventType string

const (
	PlaybackEventStateChanged     PlaybackEventType = "state_changed"
	PlaybackEventTrackStarted     PlaybackEventType = "track_started"
	PlaybackEventTrackPaused      PlaybackEventType = "track_paused"
	PlaybackEventTrackResumed     PlaybackEventType = "track_resumed"
	PlaybackEventTrackEnded       PlaybackEventType = "track_ended"
	PlaybackEventTrackOpenFailed  PlaybackEventType = "track_open_failed"
	PlaybackEventSenderFailed     PlaybackEventType = "sender_failed"
	PlaybackEventSchedulerFaulted PlaybackEventType = "scheduler_faulted"
)

// PlaybackEvent represents an immutable, best-effort playback lifecycle notification.
// Seq is assigned monotonically per dispatcher at Submit time and defines delivery order.
type PlaybackEvent struct {
	Seq           uint64
	Timestamp     time.Time
	Type          PlaybackEventType
	State         PlaybackState
	PreviousState PlaybackState
	Generation    uint64
	StreamID      uint64
	ReservationID ReservationID
	EndEventID    EndEventID
	Track         *TrackDescriptor
	EndReason     TrackEndReason
	Err           error
}

// PlaybackObserver receives best-effort, sequential, asynchronous playback lifecycle notifications.
//
// Contract:
//   - OnPlaybackEvent runs exclusively on the dispatcher's single worker goroutine,
//     strictly outside PlaybackController, TrackScheduler, and ObserverDispatcher locks.
//   - Implementations SHOULD honor ctx cancellation during shutdown.
//   - Panics are recovered; subsequent events continue to be delivered.
type PlaybackObserver interface {
	OnPlaybackEvent(ctx context.Context, event PlaybackEvent)
}

// PlaybackObserverFunc adapts a function to PlaybackObserver.
type PlaybackObserverFunc func(ctx context.Context, event PlaybackEvent)

// OnPlaybackEvent invokes f(ctx, event) if non-nil.
func (f PlaybackObserverFunc) OnPlaybackEvent(ctx context.Context, event PlaybackEvent) {
	if f != nil {
		f(ctx, event)
	}
}

func isNilPlaybackObserver(obs PlaybackObserver) bool {
	if obs == nil {
		return true
	}
	rv := reflect.ValueOf(obs)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

type observerTestHooks struct {
	afterCloseMarked   func()
	beforeTimeoutCheck func()
}

// ObserverDispatcherOptions configures a bounded asynchronous ObserverDispatcher.
type ObserverDispatcherOptions struct {
	QueueCapacity int
	Metrics       *observe.PlaybackMetrics
	clock         senderClock
	hooks         *observerTestHooks
}

// ObserverSnapshot captures an immutable point-in-time diagnostic view of ObserverDispatcher.
type ObserverSnapshot struct {
	QueueCapacity int
	QueueLen      int
	LastSeq       uint64
	DroppedEvents uint64
	PanicCount    uint64
	LastErr       error
	InCallback    bool
	Closing       bool
	Closed        bool
}

// ObserverDispatcher isolates best-effort PlaybackObserver notifications behind
// a single worker goroutine and a fixed-capacity drop-newest ring buffer.
type ObserverDispatcher struct {
	observer  PlaybackObserver
	metrics   *observe.PlaybackMetrics
	clock     senderClock
	hooks     *observerTestHooks
	obsCtx    context.Context
	obsCancel context.CancelFunc

	notifyCh    chan struct{}
	done        chan struct{}
	closeDoneCh chan struct{}

	mu            sync.Mutex
	ring          []PlaybackEvent
	head          int
	count         int
	nextSeq       uint64
	closing       bool
	drainAborted  bool
	inCallback    bool
	stuckRecorded bool
	droppedCount  uint64
	panicCount    uint64
	lastErr       error
	closeErr      error
	closeFinished bool
}

// NewObserverDispatcher validates observer/options, allocates the bounded ring buffer,
// and starts exactly one asynchronous observer worker goroutine.
func NewObserverDispatcher(observer PlaybackObserver, opts ObserverDispatcherOptions) (*ObserverDispatcher, error) {
	if isNilPlaybackObserver(observer) {
		return nil, ErrNilPlaybackObserver
	}
	if opts.QueueCapacity < 0 {
		return nil, fmt.Errorf("observer queue capacity must be non-negative, got %d", opts.QueueCapacity)
	}
	capacity := opts.QueueCapacity
	if capacity == 0 {
		capacity = DefaultObserverQueueCapacity
	}
	metrics := opts.Metrics
	if metrics == nil {
		metrics = observe.NewPlaybackMetrics()
	}
	clk := opts.clock
	if clk == nil {
		clk = realClock{}
	}

	obsCtx, obsCancel := context.WithCancel(context.Background())
	d := &ObserverDispatcher{
		observer:    observer,
		metrics:     metrics,
		clock:       clk,
		hooks:       opts.hooks,
		obsCtx:      obsCtx,
		obsCancel:   obsCancel,
		notifyCh:    make(chan struct{}, 1),
		done:        make(chan struct{}),
		closeDoneCh: make(chan struct{}),
		ring:        make([]PlaybackEvent, capacity),
	}
	go d.worker()
	return d, nil
}

// Submit enqueues event non-blockingly using a drop-newest overflow policy.
// Returns true if admitted; false if dropped due to full queue or rejected during/after Close.
func (d *ObserverDispatcher) Submit(event PlaybackEvent) bool {
	d.mu.Lock()
	if d.closing {
		d.mu.Unlock()
		return false
	}
	d.nextSeq++
	if d.count == len(d.ring) {
		d.droppedCount++
		d.mu.Unlock()
		d.metrics.RecordDroppedObserverEvent()
		return false
	}

	ev := clonePlaybackEvent(event)
	ev.Seq = d.nextSeq
	if ev.Timestamp.IsZero() {
		ev.Timestamp = d.clock.Now().UTC()
	} else {
		ev.Timestamp = ev.Timestamp.UTC()
	}
	tail := (d.head + d.count) % len(d.ring)
	d.ring[tail] = ev
	d.count++
	d.signalWorkerLocked()
	d.mu.Unlock()
	return true
}

// Close stops event admission, waits up to ctx for queued events and any active callback
// to drain, caches the resulting error, and returns consistently across concurrent/repeated calls.
func (d *ObserverDispatcher) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	d.mu.Lock()
	if d.closing {
		d.mu.Unlock()
		return d.waitCloseResult(ctx)
	}
	d.closing = true
	d.signalWorkerLocked()
	d.mu.Unlock()

	if d.hooks != nil && d.hooks.afterCloseMarked != nil {
		d.hooks.afterCloseMarked()
	}

	var err error
	select {
	case <-d.done:
	default:
		select {
		case <-d.done:
		case <-ctx.Done():
			err = d.abortDrainOnTimeout(ctx.Err())
		}
	}

	if err == nil {
		d.obsCancel()
	}

	d.mu.Lock()
	d.closeErr = err
	d.closeFinished = true
	d.mu.Unlock()
	close(d.closeDoneCh)
	return err
}

// Done returns a channel closed once the dispatcher worker goroutine exits.
func (d *ObserverDispatcher) Done() <-chan struct{} {
	return d.done
}

// Snapshot returns an immutable point-in-time diagnostic view of the dispatcher.
func (d *ObserverDispatcher) Snapshot() ObserverSnapshot {
	d.mu.Lock()
	closed := false
	select {
	case <-d.done:
		closed = true
	default:
	}
	snap := ObserverSnapshot{
		QueueCapacity: len(d.ring),
		QueueLen:      d.count,
		LastSeq:       d.nextSeq,
		DroppedEvents: d.droppedCount,
		PanicCount:    d.panicCount,
		LastErr:       d.lastErr,
		InCallback:    d.inCallback,
		Closing:       d.closing,
		Closed:        closed,
	}
	d.mu.Unlock()
	return snap
}

func (d *ObserverDispatcher) waitCloseResult(ctx context.Context) error {
	select {
	case <-d.closeDoneCh:
		d.mu.Lock()
		err := d.closeErr
		d.mu.Unlock()
		return err
	default:
	}
	select {
	case <-d.closeDoneCh:
		d.mu.Lock()
		err := d.closeErr
		d.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *ObserverDispatcher) abortDrainOnTimeout(ctxErr error) error {
	if d.hooks != nil && d.hooks.beforeTimeoutCheck != nil {
		d.hooks.beforeTimeoutCheck()
	}

	select {
	case <-d.done:
		return nil
	default:
	}

	d.mu.Lock()
	select {
	case <-d.done:
		d.mu.Unlock()
		return nil
	default:
	}
	if !d.inCallback && d.count == 0 {
		// Closing is already true and the worker finished its final event; wait briefly for exit.
		d.mu.Unlock()
		<-d.done
		return nil
	}

	d.drainAborted = true
	undrained := d.count
	if undrained > 0 {
		clear(d.ring)
		d.head = 0
		d.count = 0
		d.droppedCount += uint64(undrained)
	}
	recordStuck := d.inCallback && !d.stuckRecorded
	if recordStuck {
		d.stuckRecorded = true
	}
	err := fmt.Errorf("%w: %w", ErrObserverShutdownTimeout, ctxErr)
	d.lastErr = err
	d.signalWorkerLocked()
	d.mu.Unlock()

	d.obsCancel()
	for range undrained {
		d.metrics.RecordDroppedObserverEvent()
	}
	if recordStuck {
		d.metrics.RecordStuckObserverCallback()
	}
	return err
}

func (d *ObserverDispatcher) signalWorkerLocked() {
	select {
	case d.notifyCh <- struct{}{}:
	default:
	}
}

func (d *ObserverDispatcher) worker() {
	defer close(d.done)

	for {
		d.mu.Lock()
		if d.drainAborted {
			d.mu.Unlock()
			return
		}
		if d.count == 0 {
			if d.closing {
				d.mu.Unlock()
				return
			}
			d.mu.Unlock()
			<-d.notifyCh
			continue
		}

		ev := d.ring[d.head]
		d.ring[d.head] = PlaybackEvent{}
		d.head = (d.head + 1) % len(d.ring)
		d.count--
		d.inCallback = true
		d.mu.Unlock()

		panicErr := d.invokeSafe(ev)

		d.mu.Lock()
		d.inCallback = false
		if panicErr != nil {
			d.panicCount++
			if !d.drainAborted {
				d.lastErr = panicErr
			}
		}
		shouldExit := d.drainAborted
		d.mu.Unlock()
		if shouldExit {
			return
		}
	}
}

func (d *ObserverDispatcher) invokeSafe(ev PlaybackEvent) (panicErr error) {
	defer func() {
		if rec := recover(); rec != nil {
			panicErr = fmt.Errorf("%w: %v", ErrObserverPanic, rec)
		}
	}()
	d.observer.OnPlaybackEvent(d.obsCtx, ev)
	return nil
}

func clonePlaybackEvent(ev PlaybackEvent) PlaybackEvent {
	ev.Track = cloneTrackDescriptor(ev.Track)
	return ev
}
