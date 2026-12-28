package voice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
)

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	timerCh chan struct{}
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{
		now:     start,
		timerCh: make(chan struct{}, 64),
	}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	t := c.now
	c.mu.Unlock()
	return t
}

func (c *fakeClock) NewTimer(d time.Duration) senderTimer {
	c.mu.Lock()
	ft := &fakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		duration: d,
		ch:       make(chan time.Time, 1),
	}
	if d <= 0 {
		ft.fired = true
		ft.ch <- c.now
	} else {
		c.timers = append(c.timers, ft)
	}
	c.mu.Unlock()

	select {
	case c.timerCh <- struct{}{}:
	default:
	}
	return ft
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var remaining []*fakeTimer
	for _, ft := range c.timers {
		if ft.stopped || ft.fired {
			continue
		}
		if !ft.deadline.After(now) {
			ft.fired = true
			ft.ch <- now
		} else {
			remaining = append(remaining, ft)
		}
	}
	c.timers = remaining
	c.mu.Unlock()
}

func (c *fakeClock) pendingDuration() (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ft := range c.timers {
		if !ft.stopped && !ft.fired {
			return ft.duration, true
		}
	}
	return 0, false
}

func (c *fakeClock) waitParkedOrDone(t *testing.T, done <-chan struct{}, timeout time.Duration) (dur time.Duration, exited bool) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		if d, ok := c.pendingDuration(); ok {
			return d, false
		}
		select {
		case <-done:
			return 0, true
		case <-c.timerCh:
		case <-deadline.C:
			t.Fatalf("timed out waiting for sender to park on timer or exit")
		}
	}
}

type fakeTimer struct {
	clock    *fakeClock
	deadline time.Time
	duration time.Duration
	ch       chan time.Time
	fired    bool
	stopped  bool
}

func (ft *fakeTimer) C() <-chan time.Time { return ft.ch }

func (ft *fakeTimer) Stop() bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()
	wasActive := !ft.stopped && !ft.fired
	ft.stopped = true
	return wasActive
}

type transportEvent struct {
	kind  string
	at    time.Time
	flags disgovoice.SpeakingFlags
	frame []byte
}

type fakeTransport struct {
	daveReady atomic.Bool
	clock     senderClock

	mu          sync.Mutex
	events      []transportEvent
	writeHooks  []error
	speakHooks  []error
	onWrite     func(ctx context.Context, frame []byte) error
	onSpeak     func(ctx context.Context, flags disgovoice.SpeakingFlags) error
	writeNotify chan struct{}
}

func newFakeTransport(clk senderClock) *fakeTransport {
	if clk == nil {
		clk = realClock{}
	}
	ft := &fakeTransport{
		clock:       clk,
		writeNotify: make(chan struct{}, 256),
	}
	ft.daveReady.Store(true)
	return ft
}

func (t *fakeTransport) SetDAVEReady(ready bool) {
	t.daveReady.Store(ready)
}

func (t *fakeTransport) DAVEReady() bool {
	return t.daveReady.Load()
}

func (t *fakeTransport) QueueWriteErrors(errs ...error) {
	t.mu.Lock()
	t.writeHooks = append(t.writeHooks, errs...)
	t.mu.Unlock()
}

func (t *fakeTransport) QueueSpeakErrors(errs ...error) {
	t.mu.Lock()
	t.speakHooks = append(t.speakHooks, errs...)
	t.mu.Unlock()
}

func (t *fakeTransport) SetWriteHandler(fn func(ctx context.Context, frame []byte) error) {
	t.mu.Lock()
	t.onWrite = fn
	t.mu.Unlock()
}

func (t *fakeTransport) SetSpeakHandler(fn func(ctx context.Context, flags disgovoice.SpeakingFlags) error) {
	t.mu.Lock()
	t.onSpeak = fn
	t.mu.Unlock()
}

func (t *fakeTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	t.mu.Lock()
	var queuedErr error
	if len(t.speakHooks) > 0 {
		queuedErr = t.speakHooks[0]
		t.speakHooks = t.speakHooks[1:]
	}
	handler := t.onSpeak
	t.mu.Unlock()

	if handler != nil {
		if err := handler(ctx, flags); err != nil {
			return err
		}
	}
	if queuedErr != nil {
		return queuedErr
	}

	t.mu.Lock()
	t.events = append(t.events, transportEvent{
		kind:  "speak",
		at:    t.clock.Now(),
		flags: flags,
	})
	t.mu.Unlock()
	return nil
}

func (t *fakeTransport) WriteOpus(ctx context.Context, frame []byte) error {
	t.mu.Lock()
	var queuedErr error
	if len(t.writeHooks) > 0 {
		queuedErr = t.writeHooks[0]
		t.writeHooks = t.writeHooks[1:]
	}
	handler := t.onWrite
	t.mu.Unlock()

	if handler != nil {
		if err := handler(ctx, frame); err != nil {
			return err
		}
	}
	if queuedErr != nil {
		return queuedErr
	}

	t.mu.Lock()
	t.events = append(t.events, transportEvent{
		kind:  "opus",
		at:    t.clock.Now(),
		frame: bytes.Clone(frame),
	})
	t.mu.Unlock()

	select {
	case t.writeNotify <- struct{}{}:
	default:
	}
	return nil
}

func (t *fakeTransport) Events() []transportEvent {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]transportEvent, len(t.events))
	for i, ev := range t.events {
		ev.frame = bytes.Clone(ev.frame)
		out[i] = ev
	}
	return out
}

func (t *fakeTransport) OpusFrames() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out [][]byte
	for _, ev := range t.events {
		if ev.kind == "opus" {
			out = append(out, bytes.Clone(ev.frame))
		}
	}
	return out
}

func (t *fakeTransport) SpeakingHistory() []disgovoice.SpeakingFlags {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []disgovoice.SpeakingFlags
	for _, ev := range t.events {
		if ev.kind == "speak" {
			out = append(out, ev.flags)
		}
	}
	return out
}

func (t *fakeTransport) WaitWrites(tTest *testing.T, count int, timeout time.Duration) {
	tTest.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if len(t.OpusFrames()) >= count {
			return
		}
		select {
		case <-t.writeNotify:
		case <-deadline.C:
			tTest.Fatalf("timed out waiting for %d opus writes (got %d)", count, len(t.OpusFrames()))
		}
	}
}

type sourceStep struct {
	frame []byte
	err   error
}

type fakeFrameSource struct {
	mu     sync.Mutex
	steps  []sourceStep
	pulls  int
	closed int
}

func newFakeFrameSource(steps ...sourceStep) *fakeFrameSource {
	return &fakeFrameSource{steps: append([]sourceStep(nil), steps...)}
}

func (s *fakeFrameSource) NextFrame() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pulls++
	if s.closed > 0 {
		return nil, io.EOF
	}
	if len(s.steps) == 0 {
		return nil, io.EOF
	}
	step := s.steps[0]
	s.steps = s.steps[1:]
	if step.err != nil {
		return nil, step.err
	}
	if step.frame == nil {
		return nil, nil
	}
	return bytes.Clone(step.frame), nil
}

func (s *fakeFrameSource) Close() error {
	s.mu.Lock()
	s.closed++
	s.mu.Unlock()
	return nil
}

func (s *fakeFrameSource) PullCount() int {
	s.mu.Lock()
	n := s.pulls
	s.mu.Unlock()
	return n
}

func (s *fakeFrameSource) CloseCount() int {
	s.mu.Lock()
	n := s.closed
	s.mu.Unlock()
	return n
}

func mustWaitDone(t *testing.T, done <-chan struct{}, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		t.Fatalf("timed out waiting for sender Done()")
	}
}

type fakeTrackSource struct {
	mu       sync.Mutex
	steps    []sourceStep
	reuseBuf []byte

	onNext  func(ctx context.Context) ([]byte, error)
	onClose func() error

	nextCount  atomic.Int32
	closeCount atomic.Int32
	closed     atomic.Bool
	closeOnce  sync.Once
	closeCh    chan struct{}
}

func newFakeTrackSource(steps ...sourceStep) *fakeTrackSource {
	return &fakeTrackSource{
		steps:   append([]sourceStep(nil), steps...),
		closeCh: make(chan struct{}),
	}
}

func (s *fakeTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.onNext != nil {
		s.nextCount.Add(1)
		return s.onNext(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.nextCount.Add(1)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return nil, io.EOF
	}
	if len(s.steps) == 0 {
		return nil, io.EOF
	}
	step := s.steps[0]
	s.steps = s.steps[1:]
	if step.err != nil {
		return nil, step.err
	}
	if step.frame == nil {
		return nil, nil
	}
	if s.reuseBuf != nil {
		if cap(s.reuseBuf) < len(step.frame) {
			s.reuseBuf = make([]byte, len(step.frame))
		}
		s.reuseBuf = s.reuseBuf[:len(step.frame)]
		copy(s.reuseBuf, step.frame)
		return s.reuseBuf, nil
	}
	return bytes.Clone(step.frame), nil
}

func (s *fakeTrackSource) Close() error {
	s.closed.Store(true)
	s.closeCount.Add(1)
	s.closeOnce.Do(func() {
		close(s.closeCh)
	})
	if s.onClose != nil {
		return s.onClose()
	}
	return nil
}

func (s *fakeTrackSource) NextCount() int32 {
	return s.nextCount.Load()
}

func (s *fakeTrackSource) CloseCount() int32 {
	return s.closeCount.Load()
}

var _ error = errors.New("compile check")
