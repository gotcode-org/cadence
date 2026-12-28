package voice

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"

	disgovoice "github.com/disgoorg/disgo/voice"
)

var (
	// ErrTransportDetached indicates no active underlying transport is currently
	// attached (non-terminal for AudioSender; occurs before initial Attach or during handoffs).
	ErrTransportDetached = errors.New("voice transport detached")
	// ErrTransportEpochMismatch indicates the active attachment epoch changed before an
	// epoch-bound transport call entered the underlying transport (strictly pre-call, non-terminal).
	ErrTransportEpochMismatch = errors.New("voice transport epoch changed")
	// ErrTransportAlreadyAttached indicates Attach was called while another transport is still attached.
	ErrTransportAlreadyAttached = errors.New("voice transport already attached")
	// ErrTransportDetaching indicates Attach was called while a previously detached transport
	// still has an in-flight operation draining.
	ErrTransportDetaching = errors.New("previous voice transport still draining")
	// ErrTransportDetachTimeout indicates Detach or Close expired before in-flight
	// transport operations finished draining.
	ErrTransportDetachTimeout = errors.New("timed out waiting for in-flight transport operations to drain")
	// ErrSelfTransportAttach indicates an attempt to attach a SwitchableTransport to itself.
	ErrSelfTransportAttach = errors.New("cannot attach switchable transport to itself")
	// ErrTransportClosed indicates the SwitchableTransport has been permanently closed.
	// Wraps net.ErrClosed so AudioSender treats it as terminal transport closure.
	ErrTransportClosed = fmt.Errorf("voice transport closed: %w", net.ErrClosed)

	// Unexported marker distinguishing an in-flight WriteOpus interrupted by Detach
	// (underlying write may already have transmitted) from pre-call rejections.
	errTransportDetachInterrupted = fmt.Errorf("in-flight transport operation interrupted by detach: %w", ErrTransportDetached)
)

// epochTransport is an internal extension implemented by SwitchableTransport so
// persistent AudioSender can bind DAVEReady, SetSpeaking, and WriteOpus atomically
// to a specific attachment epoch without altering the exported Transport interface.
type epochTransport interface {
	Transport
	DAVEReadyEpoch() (epoch uint64, ready bool, err error)
	SetSpeakingEpoch(ctx context.Context, expectedEpoch uint64, flags disgovoice.SpeakingFlags) error
	WriteOpusEpoch(ctx context.Context, expectedEpoch uint64, frame []byte) error
}

type transportSlot struct {
	conn           Transport
	epoch          uint64
	ctx            context.Context
	cancel         context.CancelFunc
	inFlight       int
	detached       bool
	closed         atomic.Bool
	drainCh        chan struct{}
	closeDrainOnce sync.Once
}

// SwitchableTransport adapts an explicit attachment lifecycle around a narrow
// Transport so a single persistent AudioSender can survive underlying VoiceConn
// replacements (for example during MoveStrategyRejoin channel moves).
//
// Lifecycle and Teardown Guarantees:
//   - SwitchableTransport does not own VoiceConn closure; its caller (GuildSession)
//     retains exclusive ownership of closing underlying connections.
//   - Graceful Detach (Detach(ctx) returning (oldConn, nil)) stops new admissions,
//     cancels in-flight operation contexts, and waits until all in-flight calls return,
//     providing a strict happens-before guarantee of zero concurrent or post-close
//     calls on oldConn.
//   - Forced Teardown (Detach(ctx) returning (oldConn, ErrTransportDetachTimeout))
//     indicates an in-flight call did not finish within ctx. New attachments remain
//     rejected with ErrTransportDetaching while slot.inFlight > 0. If the owner
//     chooses to force-close oldConn to unblock a stuck write/speak, that single
//     in-flight call executes concurrently with oldConn.Close until it unwinds.
type SwitchableTransport struct {
	mu        sync.Mutex
	active    *transportSlot
	draining  *transportSlot
	nextEpoch uint64
	closed    bool

	// onDrainWait, when non-nil in package-internal tests, is invoked outside t.mu
	// immediately before detachOrClose blocks on slot.drainCh.
	onDrainWait func()
}

var (
	_ Transport      = (*SwitchableTransport)(nil)
	_ epochTransport = (*SwitchableTransport)(nil)
)

// NewSwitchableTransport constructs an initially detached SwitchableTransport.
func NewSwitchableTransport() *SwitchableTransport {
	return &SwitchableTransport{}
}

// Attach installs transport as the active underlying transport with a fresh
// monotonic epoch. Rejects nil/typed-nil transports, self-attachment, attached state
// (ErrTransportAlreadyAttached), draining state (ErrTransportDetaching), and closed
// state (ErrTransportClosed).
func (t *SwitchableTransport) Attach(transport Transport) error {
	if isNilTransport(transport) {
		return ErrNilTransport
	}
	if st, ok := transport.(*SwitchableTransport); ok && st == t {
		return ErrSelfTransportAttach
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrTransportClosed
	}
	if t.active != nil {
		return ErrTransportAlreadyAttached
	}
	if t.draining != nil {
		return ErrTransportDetaching
	}

	t.nextEpoch++
	ctx, cancel := context.WithCancel(context.Background())
	t.active = &transportSlot{
		conn:    transport,
		epoch:   t.nextEpoch,
		ctx:     ctx,
		cancel:  cancel,
		drainCh: make(chan struct{}),
	}
	return nil
}

// Detach stops admitting operations on the active transport, cooperatively cancels
// any in-flight operations, and waits up to ctx for in-flight operations to return.
//
// Graceful detach returns (oldConn, nil) when zero operations remain in flight, or
// (nil, nil) if already detached and drained. Forced-teardown trigger: if ctx expires
// while an operation remains in flight, Detach leaves the slot tracked as draining
// and returns (oldConn, ErrTransportDetachTimeout); repeated Detach calls retry the
// drain wait idempotently. Concurrent or retry Detach/Close callers observing the
// same draining slot each receive oldConn, so callers must treat underlying
// connection closure as idempotent.
func (t *SwitchableTransport) Detach(ctx context.Context) (Transport, error) {
	return t.detachOrClose(ctx, false)
}

// Close permanently closes the SwitchableTransport, detaches any active transport,
// and waits up to ctx for any in-flight operation to finish draining.
// Subsequent Attach, DAVEReadyEpoch, SetSpeakingEpoch, and WriteOpusEpoch calls
// fail immediately with ErrTransportClosed (wrapping net.ErrClosed). Concurrent or
// retry Close/Detach callers observing the same draining slot each receive oldConn,
// so callers must treat underlying connection closure as idempotent. Safe to call
// repeatedly.
func (t *SwitchableTransport) Close(ctx context.Context) (Transport, error) {
	return t.detachOrClose(ctx, true)
}

func (t *SwitchableTransport) detachOrClose(ctx context.Context, markClosed bool) (Transport, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	t.mu.Lock()
	if markClosed {
		t.closed = true
	}
	var slot *transportSlot
	switch {
	case t.active != nil:
		slot = t.active
		t.active = nil
		slot.detached = true
		if markClosed {
			slot.closed.Store(true)
		}
		if slot.inFlight == 0 {
			slot.closeDrainOnce.Do(func() {
				close(slot.drainCh)
			})
		} else {
			t.draining = slot
		}
	case t.draining != nil:
		slot = t.draining
		if markClosed {
			slot.closed.Store(true)
		}
	}
	onDrainWait := t.onDrainWait
	t.mu.Unlock()

	if slot == nil {
		return nil, nil
	}

	slot.cancel()

	select {
	case <-slot.drainCh:
		return slot.conn, nil
	default:
	}

	if onDrainWait != nil {
		onDrainWait()
	}

	select {
	case <-slot.drainCh:
		return slot.conn, nil
	case <-ctx.Done():
		return slot.conn, fmt.Errorf("%w: %w", ErrTransportDetachTimeout, ctx.Err())
	}
}

// Attached reports whether an underlying transport is currently attached.
func (t *SwitchableTransport) Attached() bool {
	t.mu.Lock()
	ok := !t.closed && t.active != nil
	t.mu.Unlock()
	return ok
}

// Draining reports whether a previously detached transport still has in-flight
// operations executing. Attach rejects new connections until Draining becomes false.
func (t *SwitchableTransport) Draining() bool {
	t.mu.Lock()
	draining := t.draining != nil
	t.mu.Unlock()
	return draining
}

// TransportEpoch returns the current active attachment epoch, or 0 when detached or closed.
func (t *SwitchableTransport) TransportEpoch() uint64 {
	t.mu.Lock()
	var ep uint64
	if !t.closed && t.active != nil {
		ep = t.active.epoch
	}
	t.mu.Unlock()
	return ep
}

// DAVEReady reports whether an underlying transport is attached and reports DAVEReady() == true.
func (t *SwitchableTransport) DAVEReady() bool {
	_, ready, _ := t.DAVEReadyEpoch()
	return ready
}

// DAVEReadyEpoch atomically reads the current attachment epoch and queries DAVEReady()
// on the attached transport outside the SwitchableTransport mutex.
// Returns (0, false, ErrTransportClosed) when permanently closed, and (0, false, nil)
// when detached.
func (t *SwitchableTransport) DAVEReadyEpoch() (uint64, bool, error) {
	slot, err := t.acquireEpoch(0)
	if err != nil {
		if errors.Is(err, ErrTransportClosed) {
			return 0, false, ErrTransportClosed
		}
		return 0, false, nil
	}
	defer t.release(slot)

	if slot.closed.Load() {
		return 0, false, ErrTransportClosed
	}
	if slot.ctx.Err() != nil {
		return 0, false, nil
	}
	ready := slot.conn.DAVEReady()
	if slot.closed.Load() {
		return 0, false, ErrTransportClosed
	}
	return slot.epoch, ready, nil
}

// SetSpeaking forwards a speaking-state update to the currently attached transport.
func (t *SwitchableTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	return t.SetSpeakingEpoch(ctx, 0, flags)
}

// SetSpeakingEpoch atomically validates expectedEpoch (if non-zero) and forwards
// SetSpeaking to the active transport without holding SwitchableTransport's mutex.
func (t *SwitchableTransport) SetSpeakingEpoch(ctx context.Context, expectedEpoch uint64, flags disgovoice.SpeakingFlags) error {
	slot, err := t.acquireEpoch(expectedEpoch)
	if err != nil {
		return err
	}
	defer t.release(slot)

	if ctx == nil {
		ctx = context.Background()
	}
	if slot.closed.Load() {
		return ErrTransportClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if slot.ctx.Err() != nil {
		return ErrTransportDetached
	}

	opCtx, opCancel := context.WithCancel(ctx)
	stop := context.AfterFunc(slot.ctx, opCancel)
	defer func() {
		stop()
		opCancel()
	}()

	if slot.closed.Load() {
		return ErrTransportClosed
	}
	if slot.ctx.Err() != nil {
		return ErrTransportDetached
	}

	err = slot.conn.SetSpeaking(opCtx, flags)
	return translateSlotCallErr(slot, ctx, err, ErrTransportDetached)
}

// WriteOpus forwards an encoded Opus packet to the currently attached transport.
func (t *SwitchableTransport) WriteOpus(ctx context.Context, frame []byte) error {
	return t.WriteOpusEpoch(ctx, 0, frame)
}

// WriteOpusEpoch atomically validates expectedEpoch (if non-zero) and forwards
// WriteOpus to the active transport without holding SwitchableTransport's mutex.
func (t *SwitchableTransport) WriteOpusEpoch(ctx context.Context, expectedEpoch uint64, frame []byte) error {
	slot, err := t.acquireEpoch(expectedEpoch)
	if err != nil {
		return err
	}
	defer t.release(slot)

	if ctx == nil {
		ctx = context.Background()
	}
	if slot.closed.Load() {
		return ErrTransportClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if slot.ctx.Err() != nil {
		return ErrTransportDetached
	}

	opCtx, opCancel := context.WithCancel(ctx)
	stop := context.AfterFunc(slot.ctx, opCancel)
	defer func() {
		stop()
		opCancel()
	}()

	if slot.closed.Load() {
		return ErrTransportClosed
	}
	if slot.ctx.Err() != nil {
		return ErrTransportDetached
	}

	err = slot.conn.WriteOpus(opCtx, frame)
	return translateSlotCallErr(slot, ctx, err, errTransportDetachInterrupted)
}

func translateSlotCallErr(slot *transportSlot, callerCtx context.Context, err error, detachErr error) error {
	if err == nil {
		return nil
	}
	if slot.closed.Load() {
		return ErrTransportClosed
	}
	if slot.ctx.Err() != nil {
		if callerCtx.Err() != nil && errors.Is(err, callerCtx.Err()) && !isTerminalTransportErr(err) {
			return err
		}
		return detachErr
	}
	return err
}

func (t *SwitchableTransport) acquireEpoch(expectedEpoch uint64) (*transportSlot, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrTransportClosed
	}
	slot := t.active
	if slot == nil {
		t.mu.Unlock()
		return nil, ErrTransportDetached
	}
	if expectedEpoch != 0 && slot.epoch != expectedEpoch {
		t.mu.Unlock()
		return nil, ErrTransportEpochMismatch
	}
	slot.inFlight++
	t.mu.Unlock()
	return slot, nil
}

func (t *SwitchableTransport) release(slot *transportSlot) {
	t.mu.Lock()
	slot.inFlight--
	if slot.detached && slot.inFlight == 0 {
		if t.draining == slot {
			t.draining = nil
		}
		t.mu.Unlock()
		slot.cancel()
		slot.closeDrainOnce.Do(func() {
			close(slot.drainCh)
		})
		return
	}
	t.mu.Unlock()
}

func isNilTransport(tr Transport) bool {
	if tr == nil {
		return true
	}
	rv := reflect.ValueOf(tr)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}
