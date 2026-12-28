package voice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const (
	// DefaultTrackBufferFrames is the default bounded frame buffer capacity (~500 ms at 20 ms/frame).
	DefaultTrackBufferFrames = 25
	// DefaultMaxRetiringStreams is the default per-retirer limit on concurrent retiring/reserved streams.
	DefaultMaxRetiringStreams = 4
)

var (
	// ErrNilTrackSource indicates a nil audio.TrackSource was passed to StartTrackStream.
	ErrNilTrackSource = errors.New("track source is nil")
	// ErrInvalidStreamID indicates a non-positive StreamID was passed to StartTrackStream.
	ErrInvalidStreamID = errors.New("track stream ID must be positive")
	// ErrEmptyTrackFrame indicates a TrackSource violated its contract by returning an empty frame without error.
	ErrEmptyTrackFrame = errors.New("track source returned empty frame without error")
	// ErrOversizedOpusFrame indicates an Opus packet exceeded MaxOpusFrameBytes.
	ErrOversizedOpusFrame = errors.New("opus frame exceeds maximum RFC 6716 size")
	// ErrTooManyRetiringStreams indicates the StreamRetirer has reached its bounded retirement capacity.
	ErrTooManyRetiringStreams = errors.New("retirement capacity limit reached")
	// ErrRetirerClosed indicates Reserve was called after StreamRetirer.Close.
	ErrRetirerClosed = errors.New("stream retirer closed")
	// ErrLeaseClosed indicates Consume was called on a RetirementLease that was already released or consumed.
	ErrLeaseClosed = errors.New("retirement lease already released or consumed")
	// ErrStreamRetirementTimeout indicates WaitAll expired before all reservations and retiring streams completed.
	ErrStreamRetirementTimeout = errors.New("timed out waiting for retiring track streams")
)

// TrackStreamOptions configures a single isolated TrackStream instance.
type TrackStreamOptions struct {
	StreamID     uint64
	TrackID      string
	BufferFrames int
}

// TrackStream isolates an individual audio.TrackSource behind a single pump
// goroutine and a bounded channel of TrackStream-owned Opus frame copies.
//
// Ownership and Lifecycle:
//   - TrackStream assumes slices returned by TrackSource.NextFrame may be borrowed
//     and immediately clones every valid Opus packet into private TrackStream-owned
//     memory before enqueueing. Consumers receive exclusive ownership of each frame
//     read from Frames().
//   - On completion, error, or cancellation, the pump publishes Err() strictly
//     before closing Frames(), closes Frames() strictly before canceling its
//     derived context, cancels its derived context before invoking CloseSource(),
//     and closes Done() only after CloseSource() returns.
type TrackStream struct {
	streamID uint64
	trackID  string
	source   audio.TrackSource
	frames   chan []byte
	cancel   context.CancelFunc
	done     chan struct{}

	errMu   sync.Mutex
	termErr error

	closeOnce sync.Once
	closeErr  error

	retireClaimed atomic.Bool
}

// StartTrackStream validates source and opts, derives a child context from
// parentCtx, and starts the track's single pump goroutine.
func StartTrackStream(parentCtx context.Context, source audio.TrackSource, opts TrackStreamOptions) (*TrackStream, error) {
	if source == nil {
		return nil, ErrNilTrackSource
	}
	if opts.StreamID == 0 {
		return nil, ErrInvalidStreamID
	}
	if opts.BufferFrames < 0 {
		return nil, fmt.Errorf("buffer frames must be non-negative, got %d", opts.BufferFrames)
	}
	bufCap := opts.BufferFrames
	if bufCap == 0 {
		bufCap = DefaultTrackBufferFrames
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	trackCtx, cancel := context.WithCancel(parentCtx)
	ts := &TrackStream{
		streamID: opts.StreamID,
		trackID:  opts.TrackID,
		source:   source,
		frames:   make(chan []byte, bufCap),
		cancel:   cancel,
		done:     make(chan struct{}),
	}

	go ts.pump(trackCtx)
	return ts, nil
}

// StreamID returns the caller-assigned stream identifier.
func (ts *TrackStream) StreamID() uint64 {
	return ts.streamID
}

// TrackID returns the diagnostic track identifier supplied at construction.
func (ts *TrackStream) TrackID() string {
	return ts.trackID
}

// BufferCapacity returns the capacity of the bounded Opus frame buffer.
func (ts *TrackStream) BufferCapacity() int {
	return cap(ts.frames)
}

// Frames returns the bounded channel yielding exclusive-ownership Opus frame copies.
// The channel is closed strictly before CloseSource runs on pump exit.
func (ts *TrackStream) Frames() <-chan []byte {
	return ts.frames
}

// Done returns a channel closed after Frames() is closed and CloseSource() returns.
func (ts *TrackStream) Done() <-chan struct{} {
	return ts.done
}

// Err returns the terminal error that ended the pump (nil on clean io.EOF).
// Authoritative once Frames() is closed.
func (ts *TrackStream) Err() error {
	ts.errMu.Lock()
	err := ts.termErr
	ts.errMu.Unlock()
	return err
}

// Cancel requests cooperative cancellation of the pump's derived context.
// Cancel is non-blocking and idempotent.
func (ts *TrackStream) Cancel() {
	ts.cancel()
}

// CloseSource idempotently closes the underlying audio.TrackSource and returns
// its cached error. Safe to call concurrently with pump execution or retirement.
func (ts *TrackStream) CloseSource() error {
	ts.closeOnce.Do(func() {
		ts.closeErr = ts.source.Close()
	})
	return ts.closeErr
}

func (ts *TrackStream) setTermErr(err error) {
	ts.errMu.Lock()
	ts.termErr = err
	ts.errMu.Unlock()
}

func (ts *TrackStream) pump(trackCtx context.Context) {
	defer close(ts.done)
	defer func() {
		// Lifecycle ordering:
		// 1. Terminal error was recorded before pump returned.
		// 2. Close frames before CloseSource so stream completion is visible
		//    even if source.Close blocks.
		// 3. Cancel derived trackCtx so long-lived parent contexts do not retain
		//    completed child contexts (safe because terminal error is already set).
		// 4. Close the underlying source idempotently.
		// 5. Outer defer closes done after CloseSource returns.
		close(ts.frames)
		ts.cancel()
		_ = ts.CloseSource()
	}()

	for {
		if ctxErr := trackCtx.Err(); ctxErr != nil {
			ts.setTermErr(ctxErr)
			return
		}

		frame, err := ts.source.NextFrame(trackCtx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				// Clean EOF yields nil; EOF observed after trackCtx cancellation
				// preserves the context error so callers do not misclassify cancel as EOF.
				ts.setTermErr(trackCtx.Err())
			} else {
				ts.setTermErr(err)
			}
			return
		}
		if ctxErr := trackCtx.Err(); ctxErr != nil {
			ts.setTermErr(ctxErr)
			return
		}
		if len(frame) == 0 {
			ts.setTermErr(ErrEmptyTrackFrame)
			return
		}
		if len(frame) > audio.MaxOpusFrameBytes {
			ts.setTermErr(fmt.Errorf("%w: got %d bytes (max %d)", ErrOversizedOpusFrame, len(frame), audio.MaxOpusFrameBytes))
			return
		}

		owned := bytes.Clone(frame)
		select {
		case ts.frames <- owned:
		case <-trackCtx.Done():
			ts.setTermErr(trackCtx.Err())
			return
		}
	}
}

// RetirerOptions configures a bounded StreamRetirer.
type RetirerOptions struct {
	MaxRetiring int
	Metrics     *observe.PlaybackMetrics
}

type retiringEntry struct {
	stuckRecorded bool
}

// StreamRetirer bounds concurrent track retirement workers and outstanding
// retirement reservations per guild, ensuring slow or unresponsive sources cannot
// cause unbounded goroutine accumulation.
type StreamRetirer struct {
	maxRetiring int
	metrics     *observe.PlaybackMetrics

	mu       sync.Mutex
	closing  bool
	reserved int
	retiring map[*TrackStream]*retiringEntry
	drainCh  chan struct{}
}

type leaseState uint8

const (
	leaseReserved leaseState = iota + 1
	leaseReleased
	leaseConsumed
)

// RetirementLease represents a single atomically reserved retirement slot.
// Callers should defer Release() immediately after Reserve(); Release becomes
// a safe no-op once Consume succeeds.
type RetirementLease struct {
	retirer *StreamRetirer
	state   leaseState
}

// NewStreamRetirer validates opts and constructs a bounded StreamRetirer.
func NewStreamRetirer(opts RetirerOptions) (*StreamRetirer, error) {
	if opts.MaxRetiring < 0 {
		return nil, fmt.Errorf("max retiring streams must be non-negative, got %d", opts.MaxRetiring)
	}
	maxRet := opts.MaxRetiring
	if maxRet == 0 {
		maxRet = DefaultMaxRetiringStreams
	}
	return &StreamRetirer{
		maxRetiring: maxRet,
		metrics:     opts.Metrics,
		retiring:    make(map[*TrackStream]*retiringEntry),
		drainCh:     make(chan struct{}),
	}, nil
}

// Reserve atomically secures one bounded retirement slot under the retirer mutex.
// Returns ErrRetirerClosed after Close, or ErrTooManyRetiringStreams when at capacity.
func (r *StreamRetirer) Reserve() (*RetirementLease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closing {
		return nil, ErrRetirerClosed
	}
	if r.reserved+len(r.retiring) >= r.maxRetiring {
		return nil, ErrTooManyRetiringStreams
	}
	r.reserved++
	return &RetirementLease{
		retirer: r,
		state:   leaseReserved,
	}, nil
}

// CanAdmit is an informational point-in-time query reporting whether capacity is
// currently below MaxRetiring. Callers must use Reserve rather than CanAdmit as
// a safety gate.
func (r *StreamRetirer) CanAdmit() bool {
	r.mu.Lock()
	ok := !r.closing && (r.reserved+len(r.retiring) < r.maxRetiring)
	r.mu.Unlock()
	return ok
}

// ReservedCount returns the number of currently unconsumed retirement reservations.
func (r *StreamRetirer) ReservedCount() int {
	r.mu.Lock()
	n := r.reserved
	r.mu.Unlock()
	return n
}

// RetiringCount returns the number of TrackStreams currently undergoing retirement.
func (r *StreamRetirer) RetiringCount() int {
	r.mu.Lock()
	n := len(r.retiring)
	r.mu.Unlock()
	return n
}

// Close prevents new Reserve calls while permitting already-issued leases to be
// consumed or released.
func (r *StreamRetirer) Close() {
	r.mu.Lock()
	if !r.closing {
		r.closing = true
		r.notifyDrainLocked()
	}
	r.mu.Unlock()
}

// WaitAll blocks until all outstanding reservations and active retirements finish,
// or ctx expires. On expiration, StuckSourceCloses is recorded at most once per
// still-retiring stream and ErrStreamRetirementTimeout is returned.
func (r *StreamRetirer) WaitAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		r.mu.Lock()
		if r.reserved == 0 && len(r.retiring) == 0 {
			r.mu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			for _, entry := range r.retiring {
				if !entry.stuckRecorded {
					entry.stuckRecorded = true
					if r.metrics != nil {
						r.metrics.RecordStuckSourceClose()
					}
				}
			}
			r.mu.Unlock()
			return fmt.Errorf("%w: %w", ErrStreamRetirementTimeout, err)
		}
		ch := r.drainCh
		r.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
		}
	}
}

func (r *StreamRetirer) notifyDrainLocked() {
	if r.drainCh != nil {
		close(r.drainCh)
		r.drainCh = make(chan struct{})
	}
}

// Release frees an unconsumed reservation slot. Idempotent; no-op after Consume or
// a prior Release.
func (l *RetirementLease) Release() {
	if l == nil || l.retirer == nil {
		return
	}
	r := l.retirer
	r.mu.Lock()
	if l.state == leaseReserved {
		l.state = leaseReleased
		r.reserved--
		r.notifyDrainLocked()
	}
	r.mu.Unlock()
}

// Consume atomically transfers the reserved slot to retire ts, ensuring at most
// one retirement worker is ever spawned for ts. If ts is nil, duplicate, or
// already completed, Consume releases the reserved slot without spawning a worker.
func (l *RetirementLease) Consume(ts *TrackStream) error {
	if l == nil || l.retirer == nil {
		return ErrLeaseClosed
	}
	r := l.retirer

	r.mu.Lock()
	if l.state != leaseReserved {
		r.mu.Unlock()
		return ErrLeaseClosed
	}
	l.state = leaseConsumed
	r.reserved--

	if ts == nil {
		r.notifyDrainLocked()
		r.mu.Unlock()
		return nil
	}
	if !ts.retireClaimed.CompareAndSwap(false, true) {
		r.notifyDrainLocked()
		r.mu.Unlock()
		return nil
	}
	select {
	case <-ts.Done():
		r.notifyDrainLocked()
		r.mu.Unlock()
		ts.Cancel()
		return nil
	default:
	}

	r.retiring[ts] = &retiringEntry{}
	if r.metrics != nil {
		r.metrics.SetRetiringStreams(len(r.retiring))
	}
	r.mu.Unlock()

	ts.Cancel()
	go func() {
		_ = ts.CloseSource()
		<-ts.Done()

		r.mu.Lock()
		delete(r.retiring, ts)
		if r.metrics != nil {
			r.metrics.SetRetiringStreams(len(r.retiring))
		}
		r.notifyDrainLocked()
		r.mu.Unlock()
	}()
	return nil
}
