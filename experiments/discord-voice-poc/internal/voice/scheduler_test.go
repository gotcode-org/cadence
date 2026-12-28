package voice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

type schedCallRecord struct {
	method string
	resID  ReservationID
	event  TrackEndEvent
	ctxErr error
}

func driveClockUntilSignal(t *testing.T, s *AudioSender, clk *fakeClock, sig <-chan struct{}, label string) {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-sig:
			return
		default:
		}
		if _, ok := clk.pendingDuration(); ok {
			clk.Advance(DefaultFrameInterval)
			continue
		}
		select {
		case <-sig:
			return
		case <-s.Done():
			select {
			case <-sig:
				return
			case <-deadline.C:
				t.Fatalf("sender exited before %s", label)
			}
		case <-clk.timerCh:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", label)
		}
	}
}

type fakeTrackScheduler struct {
	mu          sync.Mutex
	queue       []TrackDescriptor
	reserved    map[ReservationID]TrackDescriptor
	committed   map[ReservationID]TrackDescriptor
	nextResID   ReservationID
	seenEvents  map[EndEventID]struct{}
	history     []TrackEndEvent
	failed      []QueueReservation
	calls       []schedCallRecord
	activeCalls atomic.Int32
	maxActive   atomic.Int32

	onPeekNext     func(ctx context.Context) (QueueReservation, bool, error, bool)
	onCommitStart  func(ctx context.Context, id ReservationID) (error, bool)
	onAbortStart   func(ctx context.Context, id ReservationID) (error, bool)
	onFailStart    func(ctx context.Context, id ReservationID, cause error) (error, bool)
	onOnTrackEnded func(ctx context.Context, event TrackEndEvent) (error, bool)
}

func newFakeTrackScheduler(tracks ...TrackDescriptor) *fakeTrackScheduler {
	return &fakeTrackScheduler{
		queue:      append([]TrackDescriptor(nil), tracks...),
		reserved:   make(map[ReservationID]TrackDescriptor),
		committed:  make(map[ReservationID]TrackDescriptor),
		seenEvents: make(map[EndEventID]struct{}),
	}
}

func (s *fakeTrackScheduler) trackConcurrency() func() {
	cur := s.activeCalls.Add(1)
	for {
		prev := s.maxActive.Load()
		if cur <= prev || s.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() {
		s.activeCalls.Add(-1)
	}
}

func (s *fakeTrackScheduler) PeekNext(ctx context.Context) (QueueReservation, bool, error) {
	done := s.trackConcurrency()
	defer done()

	s.mu.Lock()
	hook := s.onPeekNext
	s.mu.Unlock()

	if hook != nil {
		res, ok, err, handled := hook(ctx)
		if handled {
			s.mu.Lock()
			s.calls = append(s.calls, schedCallRecord{method: "PeekNext", resID: res.ID, ctxErr: ctx.Err()})
			s.mu.Unlock()
			return res, ok, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queue) == 0 {
		s.calls = append(s.calls, schedCallRecord{method: "PeekNext", ctxErr: ctx.Err()})
		return QueueReservation{}, false, nil
	}
	// Reserve head in place: do not return another item until committed, aborted, or failed.
	for _, r := range s.reserved {
		_ = r
		// Single active reservation invariant check: head already reserved.
		return QueueReservation{}, false, errors.New("concurrent reservation already active")
	}
	s.nextResID++
	id := s.nextResID
	tr := s.queue[0]
	s.reserved[id] = tr
	res := QueueReservation{ID: id, Track: tr}
	s.calls = append(s.calls, schedCallRecord{method: "PeekNext", resID: id, ctxErr: ctx.Err()})
	return res, true, nil
}

func (s *fakeTrackScheduler) CommitStart(ctx context.Context, id ReservationID) error {
	done := s.trackConcurrency()
	defer done()

	s.mu.Lock()
	hook := s.onCommitStart
	s.mu.Unlock()

	if hook != nil {
		err, handled := hook(ctx, id)
		if handled {
			s.mu.Lock()
			s.calls = append(s.calls, schedCallRecord{method: "CommitStart", resID: id, ctxErr: ctx.Err()})
			s.mu.Unlock()
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, schedCallRecord{method: "CommitStart", resID: id, ctxErr: ctx.Err()})
	tr, ok := s.reserved[id]
	if !ok {
		return ErrStaleReservation
	}
	delete(s.reserved, id)
	if len(s.queue) > 0 && s.queue[0].TrackID == tr.TrackID {
		s.queue = s.queue[1:]
	}
	s.committed[id] = tr
	return nil
}

func (s *fakeTrackScheduler) AbortStart(ctx context.Context, id ReservationID) error {
	done := s.trackConcurrency()
	defer done()

	s.mu.Lock()
	hook := s.onAbortStart
	s.mu.Unlock()

	if hook != nil {
		err, handled := hook(ctx, id)
		if handled {
			s.mu.Lock()
			s.calls = append(s.calls, schedCallRecord{method: "AbortStart", resID: id, ctxErr: ctx.Err()})
			s.mu.Unlock()
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, schedCallRecord{method: "AbortStart", resID: id, ctxErr: ctx.Err()})
	delete(s.reserved, id)
	return nil
}

func (s *fakeTrackScheduler) FailStart(ctx context.Context, id ReservationID, cause error) error {
	done := s.trackConcurrency()
	defer done()

	s.mu.Lock()
	hook := s.onFailStart
	s.mu.Unlock()

	if hook != nil {
		err, handled := hook(ctx, id, cause)
		if handled {
			s.mu.Lock()
			s.calls = append(s.calls, schedCallRecord{method: "FailStart", resID: id, ctxErr: ctx.Err()})
			s.mu.Unlock()
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, schedCallRecord{method: "FailStart", resID: id, ctxErr: ctx.Err()})
	tr, ok := s.reserved[id]
	if !ok {
		return nil
	}
	delete(s.reserved, id)
	if len(s.queue) > 0 && s.queue[0].TrackID == tr.TrackID {
		s.queue = s.queue[1:]
	}
	s.failed = append(s.failed, QueueReservation{ID: id, Track: tr})
	return nil
}

func (s *fakeTrackScheduler) OnTrackEnded(ctx context.Context, event TrackEndEvent) error {
	done := s.trackConcurrency()
	defer done()

	s.mu.Lock()
	hook := s.onOnTrackEnded
	s.mu.Unlock()

	if hook != nil {
		err, handled := hook(ctx, event)
		if handled {
			s.mu.Lock()
			s.calls = append(s.calls, schedCallRecord{method: "OnTrackEnded", resID: event.ReservationID, event: event, ctxErr: ctx.Err()})
			s.mu.Unlock()
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, schedCallRecord{method: "OnTrackEnded", resID: event.ReservationID, event: event, ctxErr: ctx.Err()})
	if !event.EventID.IsValid() {
		return ErrInvalidEndEvent
	}
	if _, dup := s.seenEvents[event.EventID]; dup {
		return nil
	}
	s.seenEvents[event.EventID] = struct{}{}
	s.history = append(s.history, event)
	return nil
}

func (s *fakeTrackScheduler) QueueSnapshot() []TrackDescriptor {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]TrackDescriptor(nil), s.queue...)
}

func (s *fakeTrackScheduler) HistorySnapshot() []TrackEndEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]TrackEndEvent(nil), s.history...)
}

func (s *fakeTrackScheduler) CallsSnapshot() []schedCallRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]schedCallRecord(nil), s.calls...)
}

func (s *fakeTrackScheduler) FailedSnapshot() []QueueReservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]QueueReservation(nil), s.failed...)
}

func (s *fakeTrackScheduler) ReservedLen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reserved)
}

func (s *fakeTrackScheduler) MaxConcurrency() int32 {
	return s.maxActive.Load()
}

func (s *fakeTrackScheduler) SetOnOnTrackEnded(fn func(ctx context.Context, event TrackEndEvent) (error, bool)) {
	s.mu.Lock()
	s.onOnTrackEnded = fn
	s.mu.Unlock()
}

type errReader struct{ err error }

func (e errReader) Read(_ []byte) (int, error) { return 0, e.err }

func TestControllerIDGenerationFailureAndIdentityUniqueness(t *testing.T) {
	tr := newFakeTransport(nil)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	prov := newFakeTrackProvider(nil)
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{})
	_ = sender.Start(context.Background())
	defer sender.Close()

	// Negative MaxConsecutiveFailures rejected.
	if _, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{MaxConsecutiveFailures: -1}); err == nil {
		t.Fatal("expected negative MaxConsecutiveFailures validation error")
	}

	// Failing crypto/rand reader fails constructor cleanly.
	boom := errors.New("entropy offline")
	if _, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		randReader: errReader{err: boom},
	}); !errors.Is(err, ErrControllerIDGeneration) || !errors.Is(err, boom) {
		t.Fatalf("errReader err = %v, want ErrControllerIDGeneration wrapping %v", err, boom)
	}

	// All-zero random bytes must fail instead of falling back.
	if _, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		randReader: bytes.NewReader(make([]byte, 16)),
	}); !errors.Is(err, ErrControllerIDGeneration) {
		t.Fatalf("zero bytes err = %v, want ErrControllerIDGeneration", err)
	}

	// Separate controllers and sequential reconnects against a persistent scheduler
	// never collide on Seq == 1.
	sharedSched := newFakeTrackScheduler()
	ids := make(map[[16]byte]struct{})
	for i := range 3 {
		cclk := newFakeClock(time.Unix(1700000000, 0))
		ctr := newFakeTransport(cclk)
		cret, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		csend, _ := NewPersistentAudioSender(ctr, SenderOptions{clock: cclk})
		_ = csend.Start(context.Background())

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{byte(0x10 + i)}})
		cprov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		completionHandled := make(chan struct{}, 1)
		ctrl, err := NewPlaybackController(csend, cret, cprov, ControllerOptions{
			Scheduler: sharedSched,
			clock:     cclk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackController[%d] error: %v", i, err)
		}
		if _, exists := ids[ctrl.controllerID]; exists {
			t.Fatalf("duplicate ControllerID generated across controllers: %x", ctrl.controllerID)
		}
		ids[ctrl.controllerID] = struct{}{}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: fmt.Sprintf("same-id-%d", i)}); err != nil {
			t.Fatalf("Play[%d] error: %v", i, err)
		}
		mustWaitDone(t, ready, 2*time.Second)
		waitControllerTrackIdle(t, csend, ctr, cclk, 6)
		waitForSignal(t, completionHandled, "completion handled")
		mustCloseController(t, ctrl)
	}

	hist := sharedSched.HistorySnapshot()
	if len(hist) != 3 {
		t.Fatalf("history len = %d, want 3 (Seq=1 across reconnects must not collide)", len(hist))
	}
	for i, ev := range hist {
		if !ev.EventID.IsValid() || ev.EventID.Seq != 1 || ev.Reason != TrackEndFinished {
			t.Fatalf("unexpected history[%d]: %+v", i, ev)
		}
		if ev.EventID.String() == "" {
			t.Fatal("expected non-empty EndEventID.String()")
		}
	}
}

func TestSchedulerFIFOAutoAdvanceAndSerialization(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	openClk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	sched := newFakeTrackScheduler(
		TrackDescriptor{TrackID: "q1", Title: "One"},
		TrackDescriptor{TrackID: "q2", Title: "Two"},
		TrackDescriptor{TrackID: "q3", Title: "Three"},
	)

	s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}})
	s2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
	s3, r3 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x33}})
	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		switch track.TrackID {
		case "q1":
			return s1, nil
		case "q2":
			return s2, nil
		case "q3":
			return s3, nil
		default:
			return nil, errors.New("unexpected track")
		}
	})

	completionHandled := make(chan struct{}, 4)
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:   metrics,
		Scheduler: sched,
		clock:     openClk,
		hooks: &controllerTestHooks{
			afterCompletionHandled: func() { completionHandled <- struct{}{} },
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}
	defer mustCloseController(t, ctrl)

	// Idle Skip starts q1, then q2 and q3 auto-advance across the single persistent sender.
	if err := ctrl.Skip(context.Background()); err != nil {
		t.Fatalf("initial Skip error: %v", err)
	}
	mustWaitDone(t, r1, 2*time.Second)
	driveClockUntilSignal(t, sender, clk, completionHandled, "q1 finished")

	mustWaitDone(t, r2, 2*time.Second)
	driveClockUntilSignal(t, sender, clk, completionHandled, "q2 finished")

	mustWaitDone(t, r3, 2*time.Second)
	driveClockUntilSignal(t, sender, clk, completionHandled, "q3 finished")

	snap := ctrl.Snapshot()
	if snap.State != PlaybackIdle || snap.Metrics.TracksStarted != 3 || snap.Metrics.TracksFinished != 3 {
		t.Fatalf("unexpected post-queue snapshot: %+v", snap)
	}
	if len(sched.QueueSnapshot()) != 0 || sched.ReservedLen() != 0 || sched.MaxConcurrency() != 1 {
		t.Fatalf("queue/concurrency mismatch: q=%d res=%d maxConc=%d",
			len(sched.QueueSnapshot()), sched.ReservedLen(), sched.MaxConcurrency())
	}

	hist := sched.HistorySnapshot()
	if len(hist) != 3 {
		t.Fatalf("history len = %d, want 3", len(hist))
	}
	for i, ev := range hist {
		if ev.EventID.Seq != uint64(i+1) || ev.Reason != TrackEndFinished || ev.ReservationID == 0 {
			t.Fatalf("hist[%d] mismatch: %+v", i, ev)
		}
	}

	var active [][]byte
	for _, f := range tr.OpusFrames() {
		if !bytes.Equal(f, discordSilenceFrame()) {
			active = append(active, f)
		}
	}
	want := [][]byte{{0x11}, {0x22}, {0x33}}
	if len(active) != 3 || !bytes.Equal(active[0], want[0]) || !bytes.Equal(active[1], want[1]) || !bytes.Equal(active[2], want[2]) {
		t.Fatalf("active frames = %x, want %x", active, want)
	}
}

func TestSchedulerSkipSemanticsRepeatedSkipAndBrokenCandidates(t *testing.T) {
	t.Run("SkipIdleEmptyAndNoScheduler", func(t *testing.T) {
		clk1 := newFakeClock(time.Unix(1700000000, 0))
		tr1 := newFakeTransport(clk1)
		retirer1, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender1, _ := NewPersistentAudioSender(tr1, SenderOptions{clock: clk1})
		_ = sender1.Start(context.Background())

		ctrlNoSched, _ := NewPlaybackController(sender1, retirer1, newFakeTrackProvider(nil), ControllerOptions{clock: clk1})
		defer mustCloseController(t, ctrlNoSched)
		if err := ctrlNoSched.Skip(context.Background()); !errors.Is(err, ErrNothingPlaying) {
			t.Fatalf("Skip(no scheduler, idle) = %v, want ErrNothingPlaying", err)
		}

		clk2 := newFakeClock(time.Unix(1700000000, 0))
		tr2 := newFakeTransport(clk2)
		retirer2, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender2, _ := NewPersistentAudioSender(tr2, SenderOptions{clock: clk2})
		_ = sender2.Start(context.Background())

		schedEmpty := newFakeTrackScheduler()
		ctrlEmpty, _ := NewPlaybackController(sender2, retirer2, newFakeTrackProvider(nil), ControllerOptions{
			Scheduler: schedEmpty,
			clock:     clk2,
		})
		defer mustCloseController(t, ctrlEmpty)
		if err := ctrlEmpty.Skip(context.Background()); !errors.Is(err, ErrNothingPlaying) {
			t.Fatalf("Skip(empty queue, idle) = %v, want ErrNothingPlaying", err)
		}
	})

	t.Run("RepeatedSkipDuringOpenAbortsFirstReservationDecision1", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})

		entered1 := make(chan struct{})
		gate1, release1 := newReleaseGate(t)
		defer release1()
		var openCount atomic.Int32
		lateSrc := newFakeTrackSource()
		winSrc, readyWin := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0xAA}})

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			if openCount.Add(1) == 1 {
				close(entered1)
				<-gate1
				return lateSrc, nil
			}
			return winSrc, nil
		})

		workerExited := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		skip1ErrCh := make(chan error, 1)
		go func() {
			skip1ErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, entered1, "Skip #1 Open entered")

		// Skip #2 supersedes Skip #1, aborts q1's reservation back to head, and starts q1 cleanly.
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip #2 error: %v", err)
		}
		if err1 := <-skip1ErrCh; !errors.Is(err1, ErrCommandSuperseded) {
			t.Fatalf("Skip #1 = %v, want ErrCommandSuperseded", err1)
		}
		mustWaitDone(t, readyWin, 2*time.Second)

		release1()
		waitForSignal(t, workerExited, "worker 1 exit")
		waitForSignal(t, workerExited, "worker 2 exit")
		if lateSrc.CloseCount() != 1 {
			t.Fatalf("lateSrc CloseCount = %d, want 1", lateSrc.CloseCount())
		}

		snap := ctrl.Snapshot()
		if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "q1" {
			t.Fatalf("expected q1 active after repeated Skip (must not be silently discarded): %+v", snap)
		}
		if len(sched.QueueSnapshot()) != 0 || sched.ReservedLen() != 0 {
			t.Fatalf("unexpected scheduler state: q=%d res=%d", len(sched.QueueSnapshot()), sched.ReservedLen())
		}
	})

	t.Run("SkipThroughBrokenEntriesDecision2AndPausedSkip", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "active"},
			TrackDescriptor{TrackID: "broken-err"},
			TrackDescriptor{TrackID: "broken-nil"},
			TrackDescriptor{TrackID: "good-next"},
		)
		srcActive, readyActive, relActive := newGatedFakeTrackSource(t, []byte{1}, []byte{2})
		defer relActive()
		srcGood, readyGood := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x99}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			switch track.TrackID {
			case "active":
				return srcActive, nil
			case "broken-err":
				return nil, errors.New("404 gone")
			case "broken-nil":
				return nil, nil // normalized to ErrNilTrackSource
			case "good-next":
				return srcGood, nil
			default:
				return nil, errors.New("unexpected")
			}
		})

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     clk,
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("initial Skip error: %v", err)
		}
		waitForSignal(t, readyActive, "active buffered")
		if err := ctrl.Pause(context.Background()); err != nil {
			t.Fatalf("Pause error: %v", err)
		}

		// Skip from Paused advances past two broken tracks (calling FailStart twice) and starts good-next!
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip through broken entries = %v, want nil", err)
		}
		mustWaitDone(t, readyGood, 2*time.Second)

		snap := ctrl.Snapshot()
		if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "good-next" {
			t.Fatalf("expected good-next playing: %+v", snap)
		}
		failed := sched.FailedSnapshot()
		if snap.Metrics.TracksSkipped != 1 || snap.Metrics.ProviderErrors != 2 || len(failed) != 2 {
			t.Fatalf("unexpected metrics/failed: snap=%+v failed=%+v", snap.Metrics, failed)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 1 || hist[0].Track.TrackID != "active" || hist[0].Reason != TrackEndSkipped {
			t.Fatalf("unexpected history: %+v", hist)
		}
	})
}

func TestSchedulerConsecutiveFailureCutoffDoesNotResetOnSetStream(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	openClk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	// All 4 tracks open and attach via SetStream cleanly, then fail on Frame 1!
	// consecutiveFailures must NOT reset on SetStream and must halt at MaxConsecutiveFailures == 3.
	sched := newFakeTrackScheduler(
		TrackDescriptor{TrackID: "bad-1"},
		TrackDescriptor{TrackID: "bad-2"},
		TrackDescriptor{TrackID: "bad-3"},
		TrackDescriptor{TrackID: "never-opened"},
	)

	decodeErr := errors.New("corrupt opus stream")
	src1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}}, sourceStep{err: decodeErr})
	src2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x02}}, sourceStep{err: decodeErr})
	src3, r3 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x03}}, sourceStep{err: decodeErr})
	src4, r4 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x44}})

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		switch track.TrackID {
		case "bad-1":
			return src1, nil
		case "bad-2":
			return src2, nil
		case "bad-3":
			return src3, nil
		case "never-opened":
			return src4, nil
		default:
			return nil, errors.New("unexpected")
		}
	})

	completionHandled := make(chan struct{}, 6)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:                metrics,
		Scheduler:              sched,
		MaxConsecutiveFailures: 3,
		clock:                  openClk,
		hooks: &controllerTestHooks{
			afterCompletionHandled: func() { completionHandled <- struct{}{} },
		},
	})
	defer mustCloseController(t, ctrl)

	if err := ctrl.Skip(context.Background()); err != nil {
		t.Fatalf("Skip(bad-1) error: %v", err)
	}
	for i, ch := range []<-chan struct{}{r1, r2, r3} {
		mustWaitDone(t, ch, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, fmt.Sprintf("bad-%d failure completion", i+1))
	}

	snap := ctrl.Snapshot()
	if snap.State != PlaybackIdle || !snap.FailureCutoffReached || snap.ConsecutiveFailures != 3 ||
		!errors.Is(snap.LastErr, ErrConsecutiveFailureLimit) || snap.Metrics.TracksFailed != 3 {
		t.Fatalf("expected failure cutoff at 3: %+v", snap)
	}
	if prov.CallCount() != 3 || len(sched.QueueSnapshot()) != 1 {
		t.Fatalf("never-opened must remain queued unattempted: calls=%d queue=%+v",
			prov.CallCount(), sched.QueueSnapshot())
	}

	// Explicit Skip resets cutoff and plays the 4th track cleanly.
	if err := ctrl.Skip(context.Background()); err != nil {
		t.Fatalf("recovery Skip error: %v", err)
	}
	mustWaitDone(t, r4, 2*time.Second)
	driveClockUntilSignal(t, sender, clk, completionHandled, "track 4 completion")

	snap = ctrl.Snapshot()
	if snap.FailureCutoffReached || snap.ConsecutiveFailures != 0 || snap.Metrics.TracksFinished != 1 {
		t.Fatalf("expected failure counter reset after recovery: %+v", snap)
	}
}

func TestSchedulerDirectPlayReplacementStopAndEOFRaces(t *testing.T) {
	t.Run("DirectPlayReplacementDecision3AndStopPreservesQueue", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "q1"},
			TrackDescriptor{TrackID: "q2"},
		)
		srcQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11}, []byte{0x12})
		defer relQ1()
		srcDirect, readyDirect, relDirect := newGatedFakeTrackSource(t, []byte{0xD1}, []byte{0xD2})
		defer relDirect()
		srcQ2, readyQ2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			switch track.TrackID {
			case "q1":
				return srcQ1, nil
			case "direct":
				return srcDirect, nil
			case "q2":
				return srcQ2, nil
			default:
				return nil, errors.New("unexpected")
			}
		})

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     clk,
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(q1) error: %v", err)
		}
		waitForSignal(t, readyQ1, "q1 buffered")

		// Direct Play replaces q1 -> TrackEndReplaced in scheduler + RecordTrackDetached() in PlaybackMetrics.
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "direct"}); err != nil {
			t.Fatalf("Play(direct) error: %v", err)
		}
		waitForSignal(t, readyDirect, "direct buffered")

		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop error: %v", err)
		}

		// Stop must preserve remaining queue item q2; Skip starts q2 cleanly.
		if q := sched.QueueSnapshot(); len(q) != 1 || q[0].TrackID != "q2" {
			t.Fatalf("Stop did not preserve queue: %+v", q)
		}
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(q2) after Stop error: %v", err)
		}
		mustWaitDone(t, readyQ2, 2*time.Second)

		hist := sched.HistorySnapshot()
		if len(hist) != 2 ||
			hist[0].Track.TrackID != "q1" || hist[0].Reason != TrackEndReplaced || hist[0].ReservationID == 0 ||
			hist[1].Track.TrackID != "direct" || hist[1].Reason != TrackEndStopped || hist[1].ReservationID != 0 {
			t.Fatalf("unexpected end history: %+v", hist)
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.TracksDetached != 1 || snap.Metrics.TracksStopped != 1 {
			t.Fatalf("Decision 3 metrics mismatch (expected Detached=1, Stopped=1): %+v", snap.Metrics)
		}
	})

	t.Run("NaturalEOFRacingSkipAndStopExactOnce", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "eof1"},
			TrackDescriptor{TrackID: "next2"},
			TrackDescriptor{TrackID: "next3"},
		)
		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		s2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x02}})
		s3, _ := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x03}})
		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			switch track.TrackID {
			case "eof1":
				return s1, nil
			case "next2":
				return s2, nil
			case "next3":
				return s3, nil
			default:
				return nil, errors.New("unexpected")
			}
		})

		var maskCompletion atomic.Bool
		maskCompletion.Store(true)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(eof1) error: %v", err)
		}
		mustWaitDone(t, r1, 2*time.Second)
		stepUntilWrites(t, sender, tr, clk, 2) // 0x01 + Silence 1 (PendingCompletion published)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		// Skip races pending EOF: eof1 finalized once as Finished (not Skipped), single advance to next2.
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip racing EOF error: %v", err)
		}
		mustWaitDone(t, r2, 2*time.Second)
		if snap := ctrl.Snapshot(); snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "next2" {
			t.Fatalf("expected single advance to next2, got %+v", snap)
		}

		// Now Stop races pending EOF on next2: next2 finalized once as Finished, zero advance, next3 stays queued.
		stepUntilWrites(t, sender, tr, clk, 4) // 0x02 + Silence 1
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop racing EOF error: %v", err)
		}

		if q := sched.QueueSnapshot(); len(q) != 1 || q[0].TrackID != "next3" {
			t.Fatalf("expected next3 preserved in queue, got %+v", q)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Reason != TrackEndFinished || hist[1].Reason != TrackEndFinished {
			t.Fatalf("expected exact-once Finished history: %+v", hist)
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.TracksFinished != 2 || snap.Metrics.TracksSkipped != 0 || snap.Metrics.TracksStopped != 0 {
			t.Fatalf("unexpected metrics: %+v", snap.Metrics)
		}
	})
}

func TestSchedulerCommitStartOutcomesTimeoutReconcileAndPanic(t *testing.T) {
	t.Run("DefiniteStaleReservationRollsBackImmediately", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "stale-trk"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			return ErrStaleReservation, true
		}
		src, _, _ := newGatedFakeTrackSource(t, []byte{0x11}, []byte{0x12})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     clk,
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrStaleReservation) {
			t.Fatalf("Skip = %v, want ErrStaleReservation", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.ActiveTrack != nil || snap.Metrics.TracksStarted != 0 || snap.ConsecutiveFailures != 0 {
			t.Fatalf("unexpected post-rollback snapshot: %+v", snap)
		}
		if len(sched.HistorySnapshot()) != 0 || src.CloseCount() != 1 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("rollback leak or unexpected finalization: hist=%d close=%d res=%d ret=%d",
				len(sched.HistorySnapshot()), src.CloseCount(), retirer.ReservedCount(), retirer.RetiringCount())
		}
		for _, c := range sched.CallsSnapshot() {
			if c.method == "AbortStart" {
				t.Fatalf("AbortStart must not be called on explicit ErrStaleReservation: %+v", sched.CallsSnapshot())
			}
		}
	})

	t.Run("TimeoutLateSuccessNeverRollsBackAndFlushesHeldEnd", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "slow-commit"})
		var commitOnce sync.Once
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			triggered := false
			commitOnce.Do(func() {
				triggered = true
				close(commitEntered)
				<-commitGate
			})
			if triggered {
				return nil, false
			}
			return nil, false
		}

		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x51}, []byte{0x52}, []byte{0x53})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		completionHandled := make(chan struct{}, 1)
		reconcileHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
				afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)
		defer releaseCommit()

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart entered")
		waitForSignal(t, ready, "slow-commit buffered")

		// Track must keep playing while CommitStart outcome is unknown!
		stepUntilWrites(t, sender, tr, clk, 1)
		snap := ctrl.Snapshot()
		if snap.State != PlaybackPlaying || !snap.SchedulerUnresolved || snap.Metrics.TracksStarted != 0 {
			t.Fatalf("expected active playback with SchedulerUnresolved=true: %+v", snap)
		}
		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerBlocked) {
			t.Fatalf("conflicting Skip while unresolved = %v, want ErrSchedulerBlocked", err)
		}

		// Now finish track while CommitStart is STILL unresolved -> held in UnconfirmedEndEvent until CommitStart resolves.
		rel()
		mustWaitDone(t, src.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 8) // 3 active + 5 silence = 8 writes
		waitForSignal(t, completionHandled, "controller completion handled")
		if snap = ctrl.Snapshot(); !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || len(sched.HistorySnapshot()) != 0 {
			t.Fatalf("expected held OnTrackEnded while CommitStart unresolved: snap=%+v hist=%d",
				snap, len(sched.HistorySnapshot()))
		}

		// Release CommitStart returning nil -> reconciles TrackStarted and flushes held OnTrackEnded strictly after CommitStart!
		releaseCommit()
		waitForSignal(t, reconcileHandled, "controller reconcile handled")
		snap = ctrl.Snapshot()
		if snap.SchedulerUnresolved || snap.UnconfirmedFinalization || snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 || len(sched.HistorySnapshot()) != 1 {
			t.Fatalf("unexpected reconciled snapshot: snap=%+v hist=%d", snap, len(sched.HistorySnapshot()))
		}
	})

	t.Run("TimeoutLateStaleTriggersLateRollback", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "late-stale"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return ErrStaleReservation, true
		}
		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x61}, []byte{0x62})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		reconcileHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				afterReconcileHandled: func() { reconcileHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)
		defer releaseCommit()

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart entered")
		waitForSignal(t, ready, "late-stale buffered")

		releaseCommit()
		waitForSignal(t, reconcileHandled, "late rollback reconciled")
		snap := ctrl.Snapshot()
		if snap.SchedulerUnresolved || snap.State != PlaybackIdle || snap.ActiveTrack != nil || !errors.Is(snap.LastErr, ErrStaleReservation) {
			t.Fatalf("unexpected late rollback snapshot: %+v", snap)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if len(sched.HistorySnapshot()) != 0 || ctrl.Snapshot().Metrics.TracksStarted != 0 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected late-stale state: hist=%d snap=%+v", len(sched.HistorySnapshot()), ctrl.Snapshot())
		}
	})

	t.Run("CommitPanicAfterMutationDoesNotRollbackAndSurfacesUnconfirmedEnd", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "panic-trk"})
		sched.onCommitStart = func(_ context.Context, id ReservationID) (error, bool) {
			sched.mu.Lock()
			tr := sched.reserved[id]
			delete(sched.reserved, id)
			if len(sched.queue) > 0 && sched.queue[0].TrackID == tr.TrackID {
				sched.queue = sched.queue[1:]
			}
			sched.committed[id] = tr
			sched.mu.Unlock()
			panic("boom after queue mutation")
		}

		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x71}, []byte{0x72})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		completionHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerPanic) {
			t.Fatalf("Skip = %v, want ErrSchedulerPanic", err)
		}
		waitForSignal(t, ready, "panic-trk buffered")

		// Stream must NOT be rolled back; continues sending audio frames!
		stepUntilWrites(t, sender, tr, clk, 2)
		if snap := ctrl.Snapshot(); snap.State != PlaybackPlaying || !snap.SchedulerUnresolved || !errors.Is(snap.LastErr, ErrSchedulerPanic) {
			t.Fatalf("expected active playback with faulted scheduler: %+v", snap)
		}
		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerBlocked) {
			t.Fatalf("Skip after panic = %v, want ErrSchedulerBlocked", err)
		}

		// Finish track -> retires cleanly and surfaces UnconfirmedEndEvent without calling poisoned scheduler.
		rel()
		mustWaitDone(t, src.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 7)
		waitForSignal(t, completionHandled, "panic-trk EOF handled")

		snap := ctrl.Snapshot()
		if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || !snap.UnconfirmedEndEvent.EventID.IsValid() ||
			snap.UnconfirmedEndEvent.Track.TrackID != "panic-trk" || snap.UnconfirmedEndEvent.Reason != TrackEndFinished {
			t.Fatalf("expected valid UnconfirmedEndEvent surfaced: %+v", snap)
		}
		if len(sched.HistorySnapshot()) != 0 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected history or retirer leak: hist=%d res=%d ret=%d",
				len(sched.HistorySnapshot()), retirer.ReservedCount(), retirer.RetiringCount())
		}
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); !errors.Is(err, ErrFinalizationFailed) || !errors.Is(err, ErrSchedulerPanic) {
			t.Fatalf("Close with faulted unconfirmed end = %v, want ErrFinalizationFailed + ErrSchedulerPanic", err)
		}
	})
}

func TestSchedulerPeekTimeoutAbortOnTrackEndedRetryAndCloseLateCommit(t *testing.T) {
	t.Run("PeekTimeoutAutoAbortsAndCanceledQueuedOpNeverRuns", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		peekEntered := make(chan struct{})
		peekGate, releasePeek := newReleaseGate(t)
		abortedCh := make(chan ReservationID, 1)
		var peekCount atomic.Int32
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q-head"})
		sched.onPeekNext = func(_ context.Context) (QueueReservation, bool, error, bool) {
			if peekCount.Add(1) == 1 {
				close(peekEntered)
				<-peekGate
			}
			return QueueReservation{}, false, nil, false
		}
		sched.onAbortStart = func(_ context.Context, id ReservationID) (error, bool) {
			abortedCh <- id
			return nil, false
		}

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x31}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		enqueuedCh := make(chan struct{}, 4)
		reconcileHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				afterReconcileHandled: func() { reconcileHandled <- struct{}{} },
			},
		})
		ctrl.sched.hooks = &schedTestHooks{
			afterQueueEnqueue: func(op *schedOp) {
				if op.kind == schedOpOnTrackEnded {
					enqueuedCh <- struct{}{}
				}
			},
		}
		defer mustCloseController(t, ctrl)
		defer releasePeek()

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, peekEntered, "PeekNext entered")

		// Queue an op behind blocked PeekNext while its state is schedOpQueued, then cancel waitCtx.
		liveWait, cancelWait := context.WithCancel(context.Background())
		qResCh := make(chan schedExecResult, 1)
		go func() {
			qResCh <- ctrl.sched.exec(liveWait, context.Background(), schedOpOnTrackEnded, 0, nil, TrackEndEvent{
				EventID: EndEventID{ControllerID: ctrl.controllerID, Seq: 99},
			})
		}()
		waitForSignal(t, enqueuedCh, "second op queued in schedulerRunner")
		cancelWait()
		qRes := <-qResCh
		if !errors.Is(qRes.err, context.Canceled) {
			t.Fatalf("canceled queued exec = %v, want context.Canceled", qRes.err)
		}

		releasePeek()
		select {
		case abortedID := <-abortedCh:
			if abortedID == 0 {
				t.Fatal("expected non-zero aborted ReservationID")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for late PeekNext auto-abort")
		}
		for _, c := range sched.CallsSnapshot() {
			if c.method == "OnTrackEnded" {
				t.Fatalf("canceled queued op must not invoke callback: %+v", c)
			}
		}

		waitForSignal(t, reconcileHandled, "PeekNext auto-abort reconciled")
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip after auto-abort = %v, want nil", err)
		}
		mustWaitDone(t, ready, 2*time.Second)
	})

	t.Run("OnTrackEndedTransientRetryAndPersistentFailureRecovery", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "t1"},
			TrackDescriptor{TrackID: "t2"},
			TrackDescriptor{TrackID: "t3"},
		)
		var endCalls atomic.Int32
		var allowFinalize atomic.Bool
		sched.onOnTrackEnded = func(_ context.Context, _ TrackEndEvent) (error, bool) {
			n := endCalls.Add(1)
			if n == 1 {
				// Transient error on attempt 1; retry (n==2) uses exact same EventID and succeeds!
				return errors.New("transient store glitch"), true
			}
			if !allowFinalize.Load() && n >= 3 {
				// Persistent failure for t2 (attempts 3 & 4) -> halts auto-advance of t3.
				return errors.New("persistent store down"), true
			}
			return nil, false
		}

		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		s2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x02}})
		s3, r3 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x03}})
		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			switch track.TrackID {
			case "t1":
				return s1, nil
			case "t2":
				return s2, nil
			case "t3":
				return s3, nil
			default:
				return nil, errors.New("unexpected")
			}
		})

		completionHandled := make(chan struct{}, 4)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(t1) error: %v", err)
		}
		mustWaitDone(t, r1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "t1 finished (transient retry succeeded & auto-advanced)")

		// t2 should have auto-advanced cleanly; let t2 finish into persistent OnTrackEnded failure.
		mustWaitDone(t, r2, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "t2 finished (persistent OnTrackEnded failure)")

		snap := ctrl.Snapshot()
		if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil ||
			snap.UnconfirmedEndEvent.Track.TrackID != "t2" || !errors.Is(snap.LastErr, ErrFinalizationFailed) {
			t.Fatalf("expected unconfirmed t2 finalization halting t3: %+v", snap)
		}
		if len(sched.QueueSnapshot()) != 1 || sched.QueueSnapshot()[0].TrackID != "t3" {
			t.Fatalf("t3 must remain queued while finalization unconfirmed: %+v", sched.QueueSnapshot())
		}

		// Reconcile on subsequent Skip once store recovers -> same EventID sent, then t3 starts!
		allowFinalize.Store(true)
		failedID := snap.UnconfirmedEndEvent.EventID
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("recovery Skip error: %v", err)
		}
		mustWaitDone(t, r3, 2*time.Second)
		if snap = ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "t3" {
			t.Fatalf("expected t2 reconciled with t3 playing: %+v", snap)
		}

		var t2Calls []EndEventID
		for _, c := range sched.CallsSnapshot() {
			if c.method == "OnTrackEnded" && c.event.Track.TrackID == "t2" {
				t2Calls = append(t2Calls, c.event.EventID)
			}
		}
		if len(t2Calls) != 3 || t2Calls[0] != failedID || t2Calls[1] != failedID || t2Calls[2] != failedID {
			t.Fatalf("expected identical EventID across retries & reconciliation: %+v", t2Calls)
		}
	})

	t.Run("CloseWithLateCommitStartAfterCleanupExpiry", func(t *testing.T) {
		for _, failLateEnd := range []bool{false, true} {
			name := "LateEndSucceeds"
			if failLateEnd {
				name = "LateEndFailsPreservedInSnapshot"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				commitEntered := make(chan struct{})
				commitGate, releaseCommit := newReleaseGate(t)
				defer releaseCommit()
				lateEndCalled := make(chan TrackEndEvent, 4)

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "late-close"})
				sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
					close(commitEntered)
					<-commitGate
					return nil, false
				}
				if failLateEnd {
					var failCalls atomic.Int32
					sched.onOnTrackEnded = func(ctx context.Context, ev TrackEndEvent) (error, bool) {
						lateEndCalled <- ev
						if failCalls.Add(1) <= 2 {
							return errors.New("late end failed"), true
						}
						return nil, false
					}
				} else {
					sched.onOnTrackEnded = func(ctx context.Context, ev TrackEndEvent) (error, bool) {
						if ctx.Err() != nil {
							return ctx.Err(), true
						}
						lateEndCalled <- ev
						return nil, false
					}
				}

				src, ready, rel := newGatedFakeTrackSource(t, []byte{0x81}, []byte{0x82})
				defer rel()
				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					return src, nil
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 80 * time.Millisecond,
					clock:          clk,
				})

				if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
					t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
				}
				waitForSignal(t, commitEntered, "CommitStart entered")
				waitForSignal(t, ready, "late-close buffered")

				closeCtx, cancelClose := context.WithTimeout(context.Background(), 30*time.Millisecond)
				defer cancelClose()
				closeErr := ctrl.Close(closeCtx)
				if !errors.Is(closeErr, ErrSchedulerShutdownTimeout) || !errors.Is(closeErr, ErrFinalizationFailed) {
					t.Fatalf("Close(shortCtx) = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", closeErr)
				}
				snap := ctrl.Snapshot()
				if !snap.SchedulerUnresolved || !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil {
					t.Fatalf("expected unresolved + unconfirmed snapshot after short Close: %+v", snap)
				}
				wantEventID := snap.UnconfirmedEndEvent.EventID

				releaseCommit()
				mustWaitDone(t, ctrl.sched.done, 2*time.Second)

				select {
				case ev := <-lateEndCalled:
					if ev.EventID != wantEventID || ev.Reason != TrackEndDetached {
						t.Fatalf("late OnTrackEnded = %+v, want EventID=%s Detached", ev, wantEventID)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for late OnTrackEnded after CommitStart")
				}

				snap = ctrl.Snapshot()
				if failLateEnd {
					if snap.SchedulerUnresolved || !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.EventID != wantEventID {
						t.Fatalf("expected UnconfirmedEndEvent preserved when late finalization failed: %+v", snap)
					}
					// Caller/operator replay with UnconfirmedEndEvent succeeds idempotently.
					if err := sched.OnTrackEnded(context.Background(), *snap.UnconfirmedEndEvent); err != nil {
						t.Fatalf("manual replay error: %v", err)
					}
				} else {
					if snap.SchedulerUnresolved || snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil {
						t.Fatalf("expected cleared finalization state after late success: %+v", snap)
					}
				}
			})
		}
	})
}

func TestSchedulerSenderTerminalFailureDuringReservationAndRaceStorm(t *testing.T) {
	t.Run("SenderTerminalFailureAbortsReservation", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "active"},
			TrackDescriptor{TrackID: "queued-next"},
		)
		srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{1}, []byte{2})
		defer relA()
		qEntered := make(chan struct{})
		qGate, releaseQ := newReleaseGate(t)
		defer releaseQ()

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "active" {
				return srcA, nil
			}
			close(qEntered)
			<-qGate
			return newFakeTrackSource(), nil
		})
		senderDoneHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				afterSenderDone: func() { senderDoneHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(active) error: %v", err)
		}
		waitForSignal(t, readyA, "active buffered")
		stepUntilWrites(t, sender, tr, clk, 1)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		// Direct Play B opens, then Skip supersedes/or Skip opens queued-next in background before transport dies.
		skipErrCh := make(chan error, 1)
		go func() {
			skipErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, qEntered, "queued-next Open entered")

		// Terminate sender cleanly while Skip is opening queued-next.
		sender.Stop()
		waitForSignal(t, senderDoneHandled, "senderDone handled")

		if err := <-skipErrCh; !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Skip during sender crash = %v, want ErrSenderClosed", err)
		}
		releaseQ()
		if q := sched.QueueSnapshot(); len(q) != 1 || q[0].TrackID != "queued-next" || sched.ReservedLen() != 0 {
			t.Fatalf("expected queued-next preserved and reservation aborted: q=%+v res=%d", q, sched.ReservedLen())
		}
	})

	t.Run("ConcurrentSchedulerCommandStormUnderRace", func(t *testing.T) {
		tr := newFakeTransport(nil)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 16, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{})
		_ = sender.Start(context.Background())

		var queue []TrackDescriptor
		for i := range 24 {
			queue = append(queue, TrackDescriptor{TrackID: fmt.Sprintf("q-%d", i)})
		}
		sched := newFakeTrackScheduler(queue...)
		prov := newFakeTrackProvider(func(ctx context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return newFakeTrackSource(sourceStep{frame: []byte{0x01}}, sourceStep{frame: []byte{0x02}}), nil
		})

		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:               metrics,
			Scheduler:             sched,
			MaxStuckProviderCalls: 16,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for worker := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for step := range 15 {
					switch step % 5 {
					case 0:
						_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: fmt.Sprintf("d-%d-%d", id, step)})
					case 1:
						_ = ctrl.Skip(context.Background())
					case 2:
						_ = ctrl.Pause(context.Background())
					case 3:
						_ = ctrl.Resume(context.Background())
					case 4:
						_ = ctrl.Stop(context.Background())
					}
					_ = ctrl.Snapshot()
				}
			}(worker)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = ctrl.Close(context.Background())
			_ = ctrl.Close(context.Background())
		}()

		close(start)
		wg.Wait()
		mustWaitDone(t, ctrl.Done(), 2*time.Second)

		snap := ctrl.Snapshot()
		if snap.State != PlaybackClosed || snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 ||
			snap.SchedulerUnresolved || snap.UnconfirmedFinalization {
			t.Fatalf("unexpected post-storm snapshot: %+v", snap)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || metrics.Snapshot().RetiringStreams != 0 {
			t.Fatalf("leaked capacity: res=%d ret=%d metrics=%d",
				retirer.ReservedCount(), retirer.RetiringCount(), metrics.Snapshot().RetiringStreams)
		}
		hist := sched.HistorySnapshot()
		if int(snap.Metrics.TracksStarted) != len(hist) {
			t.Fatalf("TracksStarted (%d) != finalized OnTrackEnded count (%d)", snap.Metrics.TracksStarted, len(hist))
		}
		if sched.MaxConcurrency() > 1 || sched.ReservedLen() != 0 {
			t.Fatalf("scheduler concurrency/reservation leak: maxConc=%d res=%d", sched.MaxConcurrency(), sched.ReservedLen())
		}
	})
}

func TestSchedulerCommitStartCompletedBeforeReconcileDrained(t *testing.T) {
	t.Run("LateSuccessWithEOFBeforeReconcile", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "q1"},
			TrackDescriptor{TrackID: "q2"},
		)
		var commitOnce sync.Once
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			triggered := false
			commitOnce.Do(func() {
				triggered = true
				close(commitEntered)
				<-commitGate
			})
			if triggered {
				return nil, false
			}
			return nil, false
		}

		s1, _, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		s2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "q1" {
				return s1, nil
			}
			return s2, nil
		})

		var maskReconcile atomic.Bool
		maskReconcile.Store(true)
		completionHandled := make(chan struct{}, 4)
		reconcileHandled := make(chan struct{}, 4)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          openClk,
			hooks: &controllerTestHooks{
				beforeReconcileSelect:  func() bool { return maskReconcile.Load() },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
				afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart entered")

		// Capture op before releasing CommitStart while reconcileCh is masked so op.completed == true before EOF is processed.
		op := ctrl.pendingCommitOpForTest(t)
		releaseCommit()
		mustWaitDone(t, op.doneCh, 2*time.Second)

		// Now finish q1 while reconcileCh is still masked -> must attach to pendingCommit.endedWhileOpen without data race.
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)
		waitForSignal(t, completionHandled, "q1 completion handled before reconcile")

		// Now unmask reconcileCh -> reconciles q1 commit + end event once and auto-advances to q2!
		maskReconcile.Store(false)
		_ = ctrl.Pause(context.Background()) // wake run() select
		waitForSignal(t, reconcileHandled, "reconcile handled")
		mustWaitDone(t, r2, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "q2 completion handled")

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.Metrics.TracksStarted != 2 || snap.Metrics.TracksFinished != 2 || snap.UnconfirmedFinalization {
			t.Fatalf("unexpected state after reconcile: %+v", snap)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Track.TrackID != "q1" || hist[0].Reason != TrackEndFinished ||
			hist[1].Track.TrackID != "q2" || hist[1].Reason != TrackEndFinished {
			t.Fatalf("expected [q1 Finished, q2 Finished], got %+v", hist)
		}
	})

	t.Run("LateStaleWithEOFBeforeReconcile", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return ErrStaleReservation, true
		}

		s1, _, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})

		var maskReconcile atomic.Bool
		maskReconcile.Store(true)
		completionHandled := make(chan struct{}, 2)
		reconcileHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				beforeReconcileSelect:  func() bool { return maskReconcile.Load() },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
				afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart entered")

		op := ctrl.pendingCommitOpForTest(t)
		releaseCommit()
		mustWaitDone(t, op.doneCh, 2*time.Second)

		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)
		waitForSignal(t, completionHandled, "q1 completion handled before stale reconcile")

		maskReconcile.Store(false)
		_ = ctrl.Pause(context.Background()) // wake select
		waitForSignal(t, reconcileHandled, "stale reconcile handled")

		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.TracksStarted != 0 || snap.Metrics.TracksFinished != 0 || snap.UnconfirmedFinalization ||
			snap.UnconfirmedEndEvent != nil || len(sched.HistorySnapshot()) != 0 ||
			retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("uncommitted stale track must emit no end/metrics/leak: snap=%+v hist=%+v", snap, sched.HistorySnapshot())
		}
	})

	t.Run("ConcurrentCommitCompletionAndEOFUnderRace", func(t *testing.T) {
		for range 5 {
			clk := newFakeClock(time.Unix(1700000000, 0))
			tr := newFakeTransport(clk)
			metrics := observe.NewPlaybackMetrics()
			retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
			sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
			_ = sender.Start(context.Background())

			commitEntered := make(chan struct{})
			commitGate, releaseCommit := newReleaseGate(t)
			sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
			sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
				close(commitEntered)
				<-commitGate
				return nil, false
			}
			s1, _, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
			prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
				return s1, nil
			})
			completionHandled := make(chan struct{}, 2)
			reconcileHandled := make(chan struct{}, 2)
			ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
				Metrics:        metrics,
				Scheduler:      sched,
				CommandTimeout: 80 * time.Millisecond,
				clock:          clk,
				hooks: &controllerTestHooks{
					afterCompletionHandled: func() { completionHandled <- struct{}{} },
					afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
				},
			})

			_ = ctrl.Skip(context.Background())
			waitForSignal(t, commitEntered, "commit entered")

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				releaseCommit()
			}()
			go func() {
				defer wg.Done()
				rel1()
			}()
			wg.Wait()
			mustWaitDone(t, s1.closeCh, 2*time.Second)
			driveClockUntilSignal(t, sender, clk, completionHandled, "concurrent EOF handled")
			waitForSignal(t, reconcileHandled, "concurrent reconcile handled")

			snap := ctrl.Snapshot()
			if snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 || len(sched.HistorySnapshot()) != 1 {
				t.Fatalf("concurrent commit/EOF mismatch: snap=%+v hist=%+v", snap, sched.HistorySnapshot())
			}
			mustCloseController(t, ctrl)
		}
	})
}

func (c *PlaybackController) pendingCommitOpForTest(t *testing.T) *schedOp {
	t.Helper()
	// Resume is a no-op barrier while PlaybackPlaying that serializes with run().
	_ = c.Resume(context.Background())
	return c.schedUnresolved
}

func TestSchedulerLatePeekNextAtomicOwnershipAndAbortErrors(t *testing.T) {
	t.Run("TimeoutBeforeRunnerLocksAbortsExactlyOnce", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
		peekFinished := make(chan struct{})
		gate, release := newReleaseGate(t)
		defer release()

		var abortCount atomic.Int32
		sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
			abortCount.Add(1)
			return nil, false
		}

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x41}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		reconcileHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          openClk,
			hooks: &controllerTestHooks{
				afterReconcileHandled: func() { reconcileHandled <- struct{}{} },
			},
		})
		var hookOnce sync.Once
		ctrl.sched.hooks = &schedTestHooks{
			afterPeekCall: func(_ *schedOp) {
				hookOnce.Do(func() {
					close(peekFinished)
					<-gate
				})
			},
		}
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, peekFinished, "PeekNext returned before runner lock")
		release()
		waitForSignal(t, reconcileHandled, "late PeekNext reconciled")

		if abortCount.Load() != 1 || sched.ReservedLen() != 0 {
			t.Fatalf("expected exactly 1 AbortStart and 0 reserved, got abort=%d res=%d", abortCount.Load(), sched.ReservedLen())
		}
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("subsequent Skip = %v, want nil", err)
		}
		mustWaitDone(t, ready, 2*time.Second)
	})

	t.Run("RunnerLocksBeforeCallerTimeoutDeliversReservation", func(t *testing.T) {
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "fast-peek"})
		runner := newSchedulerRunner(sched, time.Second, nil)

		waitCtx, cancelWait := context.WithCancel(context.Background())
		defer cancelWait()

		var hookOnce sync.Once
		runner.hooks = &schedTestHooks{
			beforeExecWaitSelect: func(op *schedOp) bool {
				if op.kind == schedOpPeekNext {
					matched := false
					hookOnce.Do(func() {
						matched = true
						<-op.doneCh
						cancelWait()
					})
					return matched
				}
				return false
			},
		}
		defer func() {
			_ = runner.Close(context.Background())
		}()

		// PeekNext finishes before waitCtx cancels, yet exec enters case <-waitCtx.Done():
		// op.completed must win arbitration and transfer reservation ownership to caller cleanly.
		res := runner.exec(waitCtx, context.Background(), schedOpPeekNext, 0, nil, TrackEndEvent{})
		if res.err != nil || res.unknown || res.panicked || !res.ok || res.res.ID == 0 || res.res.Track.TrackID != "fast-peek" {
			t.Fatalf("expected delivered reservation on completed-vs-timeout arbitration, got %+v", res)
		}
		if sched.ReservedLen() != 1 {
			t.Fatalf("expected exactly 1 active reservation transferred to caller, got %d", sched.ReservedLen())
		}
		for _, c := range sched.CallsSnapshot() {
			if c.method == "AbortStart" {
				t.Fatalf("unexpected AbortStart when completed PeekNext won arbitration: %+v", c)
			}
		}

		commitRes := runner.exec(context.Background(), context.Background(), schedOpCommitStart, res.res.ID, nil, TrackEndEvent{})
		if commitRes.err != nil || commitRes.unknown || commitRes.panicked {
			t.Fatalf("CommitStart on delivered reservation failed: %+v", commitRes)
		}
		if sched.ReservedLen() != 0 {
			t.Fatalf("reservation leaked after CommitStart: %d", sched.ReservedLen())
		}
	})

	t.Run("LateAbortStartErrorAndPanicSurfaced", func(t *testing.T) {
		t.Run("LateAbortError", func(t *testing.T) {
			clk := newFakeClock(time.Unix(1700000000, 0))
			tr := newFakeTransport(clk)
			retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
			sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
			_ = sender.Start(context.Background())

			sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
			abortBoom := errors.New("abort store failure")
			sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
				return abortBoom, true
			}
			gate, release := newReleaseGate(t)
			defer release()
			peekFinished := make(chan struct{})
			reconcileHandled := make(chan struct{}, 2)

			ctrl, _ := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
				Scheduler:      sched,
				CommandTimeout: 80 * time.Millisecond,
				clock:          clk,
				hooks: &controllerTestHooks{
					afterReconcileHandled: func() { reconcileHandled <- struct{}{} },
				},
			})
			var hookOnce sync.Once
			ctrl.sched.hooks = &schedTestHooks{
				afterPeekCall: func(_ *schedOp) {
					hookOnce.Do(func() {
						close(peekFinished)
						<-gate
					})
				},
			}
			defer mustCloseController(t, ctrl)

			if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
				t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
			}
			waitForSignal(t, peekFinished, "PeekNext finished")
			release()
			waitForSignal(t, reconcileHandled, "late AbortStart error reconciled")

			snap := ctrl.Snapshot()
			if !errors.Is(snap.LastErr, abortBoom) || snap.SchedulerFaulted {
				t.Fatalf("expected late AbortStart error preserved without fault latch: %+v", snap)
			}
		})

		t.Run("LateAbortPanic", func(t *testing.T) {
			clk := newFakeClock(time.Unix(1700000000, 0))
			tr := newFakeTransport(clk)
			retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
			sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
			_ = sender.Start(context.Background())

			sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
			sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
				panic("late abort exploded")
			}
			gate, release := newReleaseGate(t)
			defer release()
			peekFinished := make(chan struct{})
			reconcileHandled := make(chan struct{}, 2)

			ctrl, _ := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
				Scheduler:      sched,
				CommandTimeout: 80 * time.Millisecond,
				clock:          clk,
				hooks: &controllerTestHooks{
					afterReconcileHandled: func() { reconcileHandled <- struct{}{} },
				},
			})
			var hookOnce sync.Once
			ctrl.sched.hooks = &schedTestHooks{
				afterPeekCall: func(_ *schedOp) {
					hookOnce.Do(func() {
						close(peekFinished)
						<-gate
					})
				},
			}
			defer mustCloseController(t, ctrl)

			if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
				t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
			}
			waitForSignal(t, peekFinished, "PeekNext finished")
			release()
			waitForSignal(t, reconcileHandled, "late AbortStart panic reconciled")

			snap := ctrl.Snapshot()
			if !snap.SchedulerFaulted || !snap.SchedulerUnresolved || !errors.Is(snap.LastErr, ErrSchedulerPanic) {
				t.Fatalf("expected late AbortStart panic surfaced: %+v", snap)
			}
		})
	})
}

func TestSchedulerCloseInterruptingInFlightOpensAbortsWithLiveCleanupCtx(t *testing.T) {
	t.Run("CloseInterruptsAutoAdvanceOpen", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "q1"},
			TrackDescriptor{TrackID: "q2"},
		)
		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}})
		q2Entered := make(chan struct{})
		q2Gate, releaseQ2 := newReleaseGate(t)
		defer releaseQ2()
		prov := newFakeTrackProvider(func(ctx context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "q1" {
				return s1, nil
			}
			close(q2Entered)
			select {
			case <-q2Gate:
				return newFakeTrackSource(), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})

		completionHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     openClk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip(q1) error: %v", err)
		}
		mustWaitDone(t, r1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "q1 completion auto-advanced q2")
		waitForSignal(t, q2Entered, "auto-advance q2 Open entered")

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); err != nil {
			t.Fatalf("Close error: %v", err)
		}

		if q := sched.QueueSnapshot(); len(q) != 1 || q[0].TrackID != "q2" || sched.ReservedLen() != 0 {
			t.Fatalf("q2 reservation leaked or lost: q=%+v res=%d", q, sched.ReservedLen())
		}
		abortedWithLiveCtx := false
		for _, c := range sched.CallsSnapshot() {
			if c.method == "AbortStart" && c.ctxErr == nil {
				abortedWithLiveCtx = true
			}
		}
		if !abortedWithLiveCtx {
			t.Fatalf("expected AbortStart invoked with live cleanupCtx, calls=%+v", sched.CallsSnapshot())
		}
	})

	t.Run("CloseInterruptsSkipOpenWithResultReady", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
		src := newFakeTrackSource(sourceStep{frame: []byte{0x91}})
		entered := make(chan struct{})
		gate, release := newReleaseGate(t)
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			close(entered)
			<-gate
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
		})

		skipErrCh := make(chan error, 1)
		go func() {
			skipErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, entered, "Skip Open entered")

		// Make resultCh ready right as Close starts.
		release()
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); err != nil {
			t.Fatalf("Close error: %v", err)
		}
		if err := <-skipErrCh; !errors.Is(err, ErrControllerClosed) {
			t.Fatalf("Skip during Close = %v, want ErrControllerClosed", err)
		}
		if sched.ReservedLen() != 0 || len(sched.QueueSnapshot()) != 1 || src.CloseCount() != 1 {
			t.Fatalf("reservation or source leaked: res=%d q=%+v close=%d",
				sched.ReservedLen(), sched.QueueSnapshot(), src.CloseCount())
		}
		abortedWithLiveCtx := false
		for _, c := range sched.CallsSnapshot() {
			if c.method == "AbortStart" && c.ctxErr == nil {
				abortedWithLiveCtx = true
			}
		}
		if !abortedWithLiveCtx {
			t.Fatalf("expected AbortStart with live cleanupCtx, calls=%+v", sched.CallsSnapshot())
		}
	})
}

func TestSchedulerRollbackWhenShortTrackEndsDuringCommitStart(t *testing.T) {
	t.Run("ShortTrackEOFDuringDefiniteStaleCommit", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "short-eof"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return ErrStaleReservation, true
		}

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: time.Second,
			clock:          clk,
		})
		defer mustCloseController(t, ctrl)

		skipErrCh := make(chan error, 1)
		go func() {
			skipErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, commitEntered, "CommitStart entered")
		mustWaitDone(t, ready, 2*time.Second)

		// Finish the 1-frame track on AudioSender into PendingCompletion BEFORE CommitStart returns!
		waitControllerTrackIdle(t, sender, tr, clk, 6)
		if _, ok := sender.PendingCompletion(); !ok {
			t.Fatal("expected PendingCompletion recorded while CommitStart was in flight")
		}

		releaseCommit()
		if err := <-skipErrCh; !errors.Is(err, ErrStaleReservation) {
			t.Fatalf("Skip = %v, want ErrStaleReservation", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.Metrics.TracksStarted != 0 || snap.Metrics.TracksFinished != 0 ||
			len(sched.HistorySnapshot()) != 0 || src.CloseCount() != 1 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("uncommitted rollback emitted end/metrics or leaked lease: snap=%+v hist=%+v close=%d",
				snap, sched.HistorySnapshot(), src.CloseCount())
		}
	})

	t.Run("ShortTrackErrorDuringDefiniteStaleCommit", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "short-err"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return ErrStaleReservation, true
		}

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}}, sourceStep{err: errors.New("decode fail")})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: time.Second,
			clock:          clk,
		})
		defer mustCloseController(t, ctrl)

		skipErrCh := make(chan error, 1)
		go func() {
			skipErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, commitEntered, "CommitStart entered")
		mustWaitDone(t, ready, 2*time.Second)

		waitControllerTrackIdle(t, sender, tr, clk, 6)
		releaseCommit()
		if err := <-skipErrCh; !errors.Is(err, ErrStaleReservation) {
			t.Fatalf("Skip = %v, want ErrStaleReservation", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		snap := ctrl.Snapshot()
		if snap.Metrics.TracksStarted != 0 || snap.Metrics.TracksFailed != 0 || snap.ConsecutiveFailures != 0 ||
			len(sched.HistorySnapshot()) != 0 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("uncommitted rollback emitted failure metrics/event: snap=%+v hist=%+v", snap, sched.HistorySnapshot())
		}
	})
}

func TestSchedulerOrderedLosslessUnconfirmedFinalizations(t *testing.T) {
	t.Run("UnconfirmedFollowedBySuccessfulUnrelatedEvent", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		var t2Success atomic.Bool
		sched.SetOnOnTrackEnded(func(_ context.Context, ev TrackEndEvent) (error, bool) {
			if ev.Track.TrackID == "t1" {
				return errors.New("t1 store outage"), true
			}
			t2Success.Store(true)
			return nil, false
		})

		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})
		completionHandled := make(chan struct{}, 4)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		defer func() {
			sched.SetOnOnTrackEnded(nil)
			mustCloseController(t, ctrl)
		}()

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"})
		mustWaitDone(t, r1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "t1 failed OnTrackEnded")

		snap1 := ctrl.Snapshot()
		if !snap1.UnconfirmedFinalization || snap1.UnconfirmedEndEvent == nil || snap1.UnconfirmedEndEvent.Track.TrackID != "t1" {
			t.Fatalf("expected t1 unconfirmed: %+v", snap1)
		}
		t1ID := snap1.UnconfirmedEndEvent.EventID

		// Execute a genuinely successful unrelated OnTrackEnded event for t2 while t1 remains pending.
		unrelatedEv := TrackEndEvent{
			EventID: EndEventID{ControllerID: ctrl.controllerID, Seq: 999},
			Track:   TrackDescriptor{TrackID: "t2-unrelated"},
			Reason:  TrackEndStopped,
		}
		res := ctrl.sched.exec(context.Background(), context.Background(), schedOpOnTrackEnded, 0, nil, unrelatedEv)
		if res.err != nil || res.panicked || res.unknown {
			t.Fatalf("unrelated OnTrackEnded exec failed: %+v", res)
		}
		if !t2Success.Load() {
			t.Fatal("expected unrelated t2 OnTrackEnded callback to execute")
		}

		// t2 succeeded and was recorded, yet t1 must remain pending in snapshot.
		snap2 := ctrl.Snapshot()
		if !snap2.UnconfirmedFinalization || snap2.UnconfirmedEndEvent == nil || snap2.UnconfirmedEndEvent.EventID != t1ID {
			t.Fatalf("unrelated t2 finalization cleared/overwrote t1: %+v", snap2)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 1 || hist[0].Track.TrackID != "t2-unrelated" {
			t.Fatalf("expected only t2-unrelated in history so far, got %+v", hist)
		}

		// Allow t1 recovery via Stop -> only matching t1 is delivered and cleared.
		sched.SetOnOnTrackEnded(nil)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("recovery Stop = %v, want nil", err)
		}
		snap3 := ctrl.Snapshot()
		if snap3.UnconfirmedFinalization || snap3.UnconfirmedEndEvent != nil {
			t.Fatalf("expected t1 cleared after own successful delivery: %+v", snap3)
		}
		hist = sched.HistorySnapshot()
		if len(hist) != 2 || hist[1].EventID != t1ID {
			t.Fatalf("expected [t2-unrelated, t1] history, got %+v", hist)
		}
	})

	t.Run("UnconfirmedFollowedBySecondFailureAndFIFORecovery", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		var failEnd atomic.Bool
		failEnd.Store(true)
		sched.onOnTrackEnded = func(_ context.Context, _ TrackEndEvent) (error, bool) {
			if failEnd.Load() {
				return errors.New("store down"), true
			}
			return nil, false
		}

		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		s2, r2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x02}})
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "t1" {
				return s1, nil
			}
			return s2, nil
		})
		completionHandled := make(chan struct{}, 4)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"})
		mustWaitDone(t, r1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "t1 unconfirmed")
		t1ID := ctrl.Snapshot().UnconfirmedEndEvent.EventID

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t2"})
		mustWaitDone(t, r2, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "t2 unconfirmed")

		// Both t1 and t2 pending; oldest (t1) exposed in snapshot!
		snap := ctrl.Snapshot()
		if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.EventID != t1ID {
			t.Fatalf("expected oldest t1 preserved at head: %+v", snap)
		}

		// Recover and Stop -> must flush [t1, t2] in strict FIFO order with original EventIDs!
		failEnd.Store(false)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop recovery error: %v", err)
		}

		snap = ctrl.Snapshot()
		if snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil {
			t.Fatalf("expected all unconfirmed events cleared after recovery: %+v", snap)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Track.TrackID != "t1" || hist[1].Track.TrackID != "t2" || hist[0].EventID != t1ID {
			t.Fatalf("expected FIFO [t1, t2], got %+v", hist)
		}
	})

	t.Run("CloseDuringUnresolvedCommitAfterDirectPlayReplacement", func(t *testing.T) {
		for _, commitErr := range []error{nil, ErrStaleReservation} {
			name := "CommitSucceeds"
			if commitErr != nil {
				name = "CommitStale"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				metrics := observe.NewPlaybackMetrics()
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				commitEntered := make(chan struct{})
				commitGate, releaseCommit := newReleaseGate(t)
				defer releaseCommit()
				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
				sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
					close(commitEntered)
					<-commitGate
					if commitErr != nil {
						return commitErr, true
					}
					return nil, false
				}

				sQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
				defer relQ1()
				sD1, readyD1, relD1 := newGatedFakeTrackSource(t, []byte{0x22})
				defer relD1()
				prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
					if trDesc.TrackID == "q1" {
						return sQ1, nil
					}
					return sD1, nil
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Metrics:        metrics,
					Scheduler:      sched,
					CommandTimeout: 80 * time.Millisecond,
					clock:          clk,
				})

				if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
					t.Fatalf("Skip(q1) = %v, want ErrSchedulerTimeout", err)
				}
				waitForSignal(t, commitEntered, "CommitStart(q1) entered")
				waitForSignal(t, readyQ1, "q1 buffered")

				// Direct Play D1 replaces Q1 while Q1 CommitStart is still unresolved.
				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "d1"}); err != nil {
					t.Fatalf("Play(d1) error: %v", err)
				}
				waitForSignal(t, readyD1, "d1 buffered")

				// Start Close in background while CommitStart(q1) blocks; release CommitStart shortly after Close attaches finalizer.
				closeErrCh := make(chan error, 1)
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					closeErrCh <- ctrl.Close(closeCtx)
				}()

				// Wait deterministically for controller run loop to exit (proving runShutdownCleanup
				// and attachShutdownFinalizer have completed) before releasing CommitStart.
				mustWaitDone(t, ctrl.loopDone, 2*time.Second)
				releaseCommit()

				if err := <-closeErrCh; err != nil {
					t.Fatalf("Close error = %v, want nil", err)
				}

				hist := sched.HistorySnapshot()
				snap := ctrl.Snapshot()
				if commitErr == nil {
					if len(hist) != 2 || hist[0].Track.TrackID != "q1" || hist[0].Reason != TrackEndReplaced ||
						hist[1].Track.TrackID != "d1" || hist[1].Reason != TrackEndDetached ||
						snap.Metrics.TracksStarted != 2 || snap.Metrics.TracksDetached != 2 {
						t.Fatalf("expected [q1 Replaced, d1 Detached] and 2/2 metrics, got hist=%+v metrics=%+v", hist, snap.Metrics)
					}
				} else {
					if len(hist) != 1 || hist[0].Track.TrackID != "d1" || hist[0].Reason != TrackEndDetached ||
						snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksDetached != 1 {
						t.Fatalf("expected only [d1 Detached] and 1/1 metrics, got hist=%+v metrics=%+v", hist, snap.Metrics)
					}
				}
			})
		}
	})

	t.Run("DeduplicationOfRepeatedFinalizationAttempts", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		var allow atomic.Bool
		sched.onOnTrackEnded = func(_ context.Context, _ TrackEndEvent) (error, bool) {
			if !allow.Load() {
				return errors.New("fail"), true
			}
			return nil, false
		}
		s1, r1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})
		completionHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "dup-1"})
		mustWaitDone(t, r1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "dup-1 failed end")

		evID := ctrl.Snapshot().UnconfirmedEndEvent.EventID
		_ = ctrl.Stop(context.Background()) // fails again -> must deduplicate same EventID in pendingEnds
		_ = ctrl.Stop(context.Background())
		if pending := ctrl.sched.pendingFinalizations(); len(pending) != 1 || pending[0].EventID != evID {
			t.Fatalf("expected deduplicated single pending event %s, got %+v", evID, pending)
		}

		allow.Store(true)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("recovery Stop = %v, want nil", err)
		}
		if len(sched.HistorySnapshot()) != 1 || sched.HistorySnapshot()[0].EventID != evID {
			t.Fatalf("expected single history entry with %s, got %+v", evID, sched.HistorySnapshot())
		}
	})
}

func TestSchedulerLateCommitReconcileDoesNotClobberDirectPlay(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	openClk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	commitEntered := make(chan struct{})
	commitGate, releaseCommit := newReleaseGate(t)
	defer releaseCommit()
	sched := newFakeTrackScheduler(
		TrackDescriptor{TrackID: "Q1"},
		TrackDescriptor{TrackID: "Q2"},
	)
	sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
		close(commitEntered)
		<-commitGate
		return nil, false
	}

	sQ1, _, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer relQ1()
	sD1, rD1, relD1 := newGatedFakeTrackSource(t, []byte{0xD1}, []byte{0xD2})
	defer relD1()
	prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
		switch trDesc.TrackID {
		case "Q1":
			return sQ1, nil
		case "D1":
			return sD1, nil
		default:
			t.Fatalf("unexpected open of %s (auto-advance clobbered D1)", trDesc.TrackID)
			return nil, errors.New("unexpected")
		}
	})

	completionHandled := make(chan struct{}, 2)
	reconcileHandled := make(chan struct{}, 2)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:        metrics,
		Scheduler:      sched,
		CommandTimeout: 80 * time.Millisecond,
		clock:          openClk,
		hooks: &controllerTestHooks{
			afterCompletionHandled: func() { completionHandled <- struct{}{} },
			afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
		},
	})
	defer mustCloseController(t, ctrl)

	if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
		t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
	}
	waitForSignal(t, commitEntered, "CommitStart(Q1) entered")

	// Q1 ends before CommitStart(Q1) resolves -> idle with pendingCommit.endedWhileOpen.
	relQ1()
	mustWaitDone(t, sQ1.closeCh, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 6)
	waitForSignal(t, completionHandled, "Q1 EOF handled")

	// Direct Play starts D1.
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
		t.Fatalf("Play(D1) error: %v", err)
	}
	waitForSignal(t, rD1, "D1 buffered")

	// Release CommitStart(Q1) -> must finalize Q1 without launching auto-advance for Q2 over active D1!
	releaseCommit()
	waitForSignal(t, reconcileHandled, "Q1 late commit reconciled")

	snap := ctrl.Snapshot()
	if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "D1" ||
		snap.Metrics.TracksStarted != 2 || snap.Metrics.TracksFinished != 1 {
		t.Fatalf("D1 was clobbered or metrics wrong: %+v", snap)
	}
	if q := sched.QueueSnapshot(); len(q) != 1 || q[0].TrackID != "Q2" {
		t.Fatalf("Q2 must remain untouched in queue, got %+v", q)
	}
}

func TestSchedulerShutdownLateOnTrackEndedAndAbortPanic(t *testing.T) {
	t.Run("LateOnTrackEndedSucceedsDuringClose", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		endEntered := make(chan struct{})
		endGate, releaseEnd := newReleaseGate(t)
		defer releaseEnd()
		sched := newFakeTrackScheduler()
		sched.onOnTrackEnded = func(_ context.Context, _ TrackEndEvent) (error, bool) {
			close(endEntered)
			<-endGate
			return nil, false
		}

		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "late-end"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready, "track buffered")

		// Close with generous caller budget while OnTrackEnded outlives CommandTimeout (cleanupCtx).
		closeErrCh := make(chan error, 1)
		go func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(closeCtx)
		}()
		waitForSignal(t, endEntered, "OnTrackEnded entered during Close")
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseEnd()

		if err := <-closeErrCh; err != nil {
			t.Fatalf("Close = %v, want nil when late OnTrackEnded succeeds before Close deadline", err)
		}
		snap := ctrl.Snapshot()
		if snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil {
			t.Fatalf("expected late OnTrackEnded success to clear unconfirmed state: %+v", snap)
		}
	})

	t.Run("AbortStartPanicInShutdownFinalizerSurfacedByClose", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "abort-panic"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return errors.New("non-stale commit err"), true
		}
		sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
			panic("abort panic during shutdown finalizer")
		}

		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart entered")
		waitForSignal(t, ready, "track buffered")

		closeErrCh := make(chan error, 1)
		go func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(closeCtx)
		}()
		// Wait deterministically for controller run loop exit (attachShutdownFinalizer complete).
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseCommit()

		err := <-closeErrCh
		if !errors.Is(err, ErrSchedulerPanic) {
			t.Fatalf("Close = %v, want ErrSchedulerPanic", err)
		}
		if snap := ctrl.Snapshot(); !snap.SchedulerFaulted {
			t.Fatalf("expected SchedulerFaulted=true, got %+v", snap)
		}
	})

	t.Run("RepeatedCloseReturnsConsistentErrors", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "hang-close"})
		var commitOnce sync.Once
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			triggered := false
			commitOnce.Do(func() {
				triggered = true
				close(commitEntered)
				<-commitGate
			})
			if triggered {
				return nil, false
			}
			return nil, false
		}
		src, ready, rel := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
		})

		_ = ctrl.Skip(context.Background())
		waitForSignal(t, commitEntered, "CommitStart entered")
		waitForSignal(t, ready, "track buffered")

		shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err1 := ctrl.Close(shortCtx)
		err2 := ctrl.Close(context.Background())
		if !errors.Is(err1, ErrSchedulerShutdownTimeout) || !errors.Is(err1, ErrFinalizationFailed) {
			t.Fatalf("first Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", err1)
		}
		if err2 == nil || err1.Error() != err2.Error() {
			t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
		}
	})
}

func TestSchedulerFaultedRejectsQueuedOperations(t *testing.T) {
	sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "a"}, TrackDescriptor{TrackID: "b"})
	entered1 := make(chan struct{})
	gate1, release1 := newReleaseGate(t)
	defer release1()

	sched.onPeekNext = func(_ context.Context) (QueueReservation, bool, error, bool) {
		close(entered1)
		<-gate1
		panic("op 1 panic")
	}
	var op2Calls atomic.Int32
	sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
		op2Calls.Add(1)
		return nil, false
	}
	sched.onOnTrackEnded = func(_ context.Context, _ TrackEndEvent) (error, bool) {
		op2Calls.Add(1)
		return nil, false
	}

	runner := newSchedulerRunner(sched, time.Second, nil)
	enqueued := make(chan struct{}, 3)
	runner.hooks = &schedTestHooks{
		afterQueueEnqueue: func(_ *schedOp) { enqueued <- struct{}{} },
	}
	defer func() {
		_ = runner.Close(context.Background())
	}()

	res1Ch := make(chan schedExecResult, 1)
	go func() {
		res1Ch <- runner.exec(context.Background(), context.Background(), schedOpPeekNext, 0, nil, TrackEndEvent{})
	}()
	waitForSignal(t, enqueued, "op 1 enqueued")
	waitForSignal(t, entered1, "op 1 running")

	res2Ch := make(chan schedExecResult, 1)
	res3Ch := make(chan schedExecResult, 1)
	go func() {
		res2Ch <- runner.exec(context.Background(), context.Background(), schedOpCommitStart, 1, nil, TrackEndEvent{})
	}()
	go func() {
		res3Ch <- runner.exec(context.Background(), context.Background(), schedOpOnTrackEnded, 0, nil, TrackEndEvent{})
	}()
	waitForSignal(t, enqueued, "op 2 enqueued")
	waitForSignal(t, enqueued, "op 3 enqueued")

	release1()
	r1 := <-res1Ch
	r2 := <-res2Ch
	r3 := <-res3Ch
	if !r1.panicked || !errors.Is(r1.err, ErrSchedulerPanic) {
		t.Fatalf("op 1 = %+v, want panic", r1)
	}
	if !errors.Is(r2.err, ErrSchedulerBlocked) || !errors.Is(r3.err, ErrSchedulerBlocked) {
		t.Fatalf("queued ops after panic must return ErrSchedulerBlocked: r2=%v r3=%v", r2.err, r3.err)
	}
	if op2Calls.Load() != 0 {
		t.Fatalf("poisoned scheduler invoked %d queued callbacks, want 0", op2Calls.Load())
	}
}

func TestSchedulerFaultObservabilitySurvivesDirectPlay(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "panic-q1"})
	sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
		panic("commit panic")
	}

	sQ1, _, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer relQ1()
	sD1, readyD1, relD1 := newGatedFakeTrackSource(t, []byte{0x22})
	defer relD1()
	prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
		if trDesc.TrackID == "panic-q1" {
			return sQ1, nil
		}
		return sD1, nil
	})
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Scheduler: sched,
		clock:     clk,
	})
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ctrl.Close(closeCtx)
	}()

	if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerPanic) {
		t.Fatalf("Skip = %v, want ErrSchedulerPanic", err)
	}

	// Direct Play still succeeds, and permanent SchedulerFaulted / LastErr diagnostic survives!
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "direct"}); err != nil {
		t.Fatalf("direct Play after fault = %v, want nil", err)
	}
	waitForSignal(t, readyD1, "direct buffered")

	snap := ctrl.Snapshot()
	if snap.State != PlaybackPlaying || !snap.SchedulerFaulted || !snap.SchedulerUnresolved ||
		!errors.Is(snap.LastErr, ErrSchedulerPanic) {
		t.Fatalf("expected permanent fault diagnostics preserved after direct Play: %+v", snap)
	}
}

func TestSchedulerEdgeCasesInvalidResFailStartAndSkipCancel(t *testing.T) {
	t.Run("InvalidReservationZeroIDAndEmptyTrackID", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		var abortIDs []ReservationID
		sched.onAbortStart = func(_ context.Context, id ReservationID) (error, bool) {
			abortIDs = append(abortIDs, id)
			return nil, false
		}
		var mode atomic.Int32
		sched.onPeekNext = func(_ context.Context) (QueueReservation, bool, error, bool) {
			if mode.Load() == 0 {
				return QueueReservation{ID: 0, Track: TrackDescriptor{TrackID: "x"}}, true, nil, true
			}
			return QueueReservation{ID: 77, Track: TrackDescriptor{TrackID: ""}}, true, nil, true
		}

		ctrl, _ := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
			Scheduler: sched,
			clock:     clk,
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrInvalidReservation) {
			t.Fatalf("zero ID Skip = %v, want ErrInvalidReservation", err)
		}
		if len(abortIDs) != 0 {
			t.Fatalf("AbortStart must not be called for zero ReservationID: %+v", abortIDs)
		}

		mode.Store(1)
		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrInvalidReservation) {
			t.Fatalf("empty TrackID Skip = %v, want ErrInvalidReservation", err)
		}
		if len(abortIDs) != 1 || abortIDs[0] != 77 {
			t.Fatalf("expected AbortStart(77), got %+v", abortIDs)
		}
	})

	t.Run("FailStartErrorPanicAndTimeout", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			wantErr error
			mode    string
		}{
			{name: "Error", wantErr: errors.New("failstore"), mode: "err"},
			{name: "Panic", wantErr: ErrSchedulerPanic, mode: "panic"},
			{name: "Timeout", wantErr: ErrSchedulerTimeout, mode: "timeout"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				gate, release := newReleaseGate(t)
				sched := newFakeTrackScheduler(
					TrackDescriptor{TrackID: "bad"},
					TrackDescriptor{TrackID: "second"},
				)
				sched.onFailStart = func(_ context.Context, _ ReservationID, _ error) (error, bool) {
					switch tc.mode {
					case "err":
						return tc.wantErr, true
					case "panic":
						panic("failstart boom")
					case "timeout":
						<-gate
						return nil, false
					}
					return nil, false
				}
				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					return nil, errors.New("open failed")
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 80 * time.Millisecond,
					clock:          clk,
				})
				defer mustCloseController(t, ctrl)
				defer release()

				err := ctrl.Skip(context.Background())
				if tc.mode == "err" && err != tc.wantErr {
					t.Fatalf("Skip = %v, want %v", err, tc.wantErr)
				}
				if tc.mode != "err" && !errors.Is(err, tc.wantErr) {
					t.Fatalf("Skip = %v, want %v", err, tc.wantErr)
				}
				if prov.CallCount() != 1 {
					t.Fatalf("advancement must halt instead of opening second entry, calls=%d", prov.CallCount())
				}
			})
		}
	})

	t.Run("SkipCallerCanceledMidBrokenAdvancement", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "bad-1"},
			TrackDescriptor{TrackID: "never-2"},
		)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sched.onFailStart = func(_ context.Context, _ ReservationID, _ error) (error, bool) {
			cancel()
			return nil, false
		}
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return nil, errors.New("open failed")
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Skip(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Skip = %v, want context.Canceled", err)
		}
		if prov.CallCount() != 1 || len(sched.QueueSnapshot()) != 1 || sched.QueueSnapshot()[0].TrackID != "never-2" {
			t.Fatalf("canceled Skip continued advancing: calls=%d queue=%+v", prov.CallCount(), sched.QueueSnapshot())
		}
	})
}

func TestSchedulerCommitStartReconcilePreservesFIFOOrder(t *testing.T) {
	t.Run("NormalReconcileQ1BeforeD1AndFailurePreservesOrder", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		var commitOnce sync.Once
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			commitOnce.Do(func() {
				close(commitEntered)
				<-commitGate
			})
			return nil, false
		}

		var failEnd atomic.Bool
		failEnd.Store(true)
		sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
			if failEnd.Load() {
				return errors.New("q1 finalization temporarily blocked"), true
			}
			return nil, false
		})

		sQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		sD1, readyD1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "Q1" {
				return sQ1, nil
			}
			return sD1, nil
		})

		completionHandled := make(chan struct{}, 2)
		reconcileHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          openClk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
				afterReconcileHandled:  func() { reconcileHandled <- struct{}{} },
			},
		})
		defer func() {
			sched.SetOnOnTrackEnded(nil)
			mustCloseController(t, ctrl)
		}()

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, readyQ1, "Q1 buffered")

		// Direct Play D1 replaces Q1 -> pendingEnds = [Q1(Replaced)].
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
			t.Fatalf("Play(D1) error: %v", err)
		}
		mustWaitDone(t, readyD1, 2*time.Second)

		// D1 finishes EOF while CommitStart(Q1) is still unresolved -> pendingEnds = [Q1(Replaced), D1(Finished)].
		driveClockUntilSignal(t, sender, clk, completionHandled, "D1 EOF while Q1 unresolved")
		if pending := ctrl.sched.pendingFinalizations(); len(pending) != 2 ||
			pending[0].Track.TrackID != "Q1" || pending[1].Track.TrackID != "D1" {
			t.Fatalf("expected [Q1, D1] pending before reconcile, got %+v", pending)
		}

		// CommitStart(Q1) now succeeds while OnTrackEnded(Q1) fails -> MUST NOT deliver D1 ahead of Q1!
		releaseCommit()
		waitForSignal(t, reconcileHandled, "Q1 commit reconciled")

		if hist := sched.HistorySnapshot(); len(hist) != 0 {
			t.Fatalf("D1 must not be delivered ahead of failed Q1: hist=%+v", hist)
		}
		pending := ctrl.sched.pendingFinalizations()
		if len(pending) != 2 || pending[0].Track.TrackID != "Q1" || pending[1].Track.TrackID != "D1" {
			t.Fatalf("expected [Q1, D1] preserved in FIFO order after Q1 failure, got %+v", pending)
		}
		snap := ctrl.Snapshot()
		if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.Track.TrackID != "Q1" {
			t.Fatalf("expected UnconfirmedEndEvent=Q1 without premature clear: %+v", snap)
		}

		// Recover OnTrackEnded and flush via Stop -> strict FIFO [Q1(Replaced), D1(Finished)].
		failEnd.Store(false)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("recovery Stop = %v, want nil", err)
		}
		snap = ctrl.Snapshot()
		if snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil || snap.Metrics.TracksStarted != 2 {
			t.Fatalf("expected clean reconciled snapshot with TracksStarted=2: %+v", snap)
		}
		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Track.TrackID != "Q1" || hist[0].Reason != TrackEndReplaced ||
			hist[1].Track.TrackID != "D1" || hist[1].Reason != TrackEndFinished {
			t.Fatalf("expected strict FIFO [Q1 Replaced, D1 Finished], got %+v", hist)
		}
	})

	t.Run("ShutdownCompletedCommitReconcilePreservesFIFOOrder", func(t *testing.T) {
		for _, failQ1 := range []bool{false, true} {
			name := "Succeeds"
			if failQ1 {
				name = "FailsPreservesFIFO"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				metrics := observe.NewPlaybackMetrics()
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				commitEntered := make(chan struct{})
				commitGate, releaseCommit := newReleaseGate(t)
				defer releaseCommit()

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
				var commitOnce sync.Once
				sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
					commitOnce.Do(func() {
						close(commitEntered)
						<-commitGate
					})
					return nil, false
				}
				var failEnd atomic.Bool
				failEnd.Store(failQ1)
				sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
					if failEnd.Load() {
						return errors.New("shutdown q1 end failure"), true
					}
					return nil, false
				})

				sQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
				defer relQ1()
				sD1, readyD1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
				prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
					if trDesc.TrackID == "Q1" {
						return sQ1, nil
					}
					return sD1, nil
				})

				var maskReconcile atomic.Bool
				maskReconcile.Store(true)
				completionHandled := make(chan struct{}, 2)
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Metrics:        metrics,
					Scheduler:      sched,
					CommandTimeout: 80 * time.Millisecond,
					clock:          clk,
					hooks: &controllerTestHooks{
						beforeReconcileSelect:  func() bool { return maskReconcile.Load() },
						afterCompletionHandled: func() { completionHandled <- struct{}{} },
					},
				})

				if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
					t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
				}
				waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
				waitForSignal(t, readyQ1, "Q1 buffered")

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
					t.Fatalf("Play(D1) error: %v", err)
				}
				mustWaitDone(t, readyD1, 2*time.Second)
				driveClockUntilSignal(t, sender, clk, completionHandled, "D1 EOF while Q1 unresolved")

				// Complete CommitStart(Q1) while reconcileCh is masked so Close enters reconcileShutdownCompletedCommit (alreadyDone=true).
				op := ctrl.pendingCommitOpForTest(t)
				releaseCommit()
				mustWaitDone(t, op.doneCh, 2*time.Second)

				closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancelClose()
				closeErr := ctrl.Close(closeCtx)

				if !failQ1 {
					if closeErr != nil {
						t.Fatalf("Close = %v, want nil", closeErr)
					}
					hist := sched.HistorySnapshot()
					if len(hist) != 2 || hist[0].Track.TrackID != "Q1" || hist[1].Track.TrackID != "D1" {
						t.Fatalf("expected strict FIFO [Q1, D1] on shutdown reconcile, got %+v", hist)
					}
					if snap := ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.Metrics.TracksStarted != 2 {
						t.Fatalf("unexpected post-close snapshot: %+v", snap)
					}
				} else {
					if !errors.Is(closeErr, ErrFinalizationFailed) {
						t.Fatalf("Close = %v, want ErrFinalizationFailed", closeErr)
					}
					if hist := sched.HistorySnapshot(); len(hist) != 0 {
						t.Fatalf("D1 must not flush ahead of failed Q1 during shutdown: %+v", hist)
					}
					pending := ctrl.sched.pendingFinalizations()
					if len(pending) != 2 || pending[0].Track.TrackID != "Q1" || pending[1].Track.TrackID != "D1" {
						t.Fatalf("expected [Q1, D1] preserved in FIFO order, got %+v", pending)
					}
					snap := ctrl.Snapshot()
					if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.Track.TrackID != "Q1" {
						t.Fatalf("expected UnconfirmedEndEvent=Q1 after failed shutdown reconcile: %+v", snap)
					}
				}
			})
		}
	})
}

func TestSchedulerShutdownDrainUsesLiveCleanupCtx(t *testing.T) {
	t.Run("DrainAndFinalizeUseLiveCleanupCtxAndFIFO", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		var callNum atomic.Int32
		var failPreFlush atomic.Bool
		var ctxErrs []error
		var ctxMu sync.Mutex

		sched.SetOnOnTrackEnded(func(ctx context.Context, ev TrackEndEvent) (error, bool) {
			n := callNum.Add(1)
			ctxMu.Lock()
			ctxErrs = append(ctxErrs, ctx.Err())
			ctxMu.Unlock()
			if ev.Track.TrackID == "T0" && (n <= 2 || failPreFlush.Load()) {
				return errors.New("transient T0 end fail"), true
			}
			return nil, false
		})

		s0, r0 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		s1, ready1, rel1 := newGatedFakeTrackSource(t, []byte{0x02})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "T0" {
				return s0, nil
			}
			return s1, nil
		})

		var maskCompletion atomic.Bool
		completionHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 200 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})

		// T0 fails OnTrackEnded and stays in pendingEnds = [T0].
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "T0"}); err != nil {
			t.Fatalf("Play(T0) error: %v", err)
		}
		mustWaitDone(t, r0, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)
		waitForSignal(t, completionHandled, "T0 failed OnTrackEnded")

		// Start T1, mask completionSelect (and force run() select to re-evaluate via Resume), then finish T1 into pendingCompletion.
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "T1"}); err != nil {
			t.Fatalf("Play(T1) error: %v", err)
		}
		waitForSignal(t, ready1, "T1 buffered")
		maskCompletion.Store(true)
		_ = ctrl.Resume(context.Background())
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 12) // T0 (1+5) + T1 (1+5) = 12 writes

		// Keep pre-flush inside runShutdownCleanup failing once so finalizeActiveTrackInOrder
		// inside drainSenderCompletionWithCtx(cleanupCtx, false) runs with workCtx already canceled!
		var preFlushCount atomic.Int32
		sched.SetOnOnTrackEnded(func(ctx context.Context, ev TrackEndEvent) (error, bool) {
			ctxMu.Lock()
			ctxErrs = append(ctxErrs, ctx.Err())
			ctxMu.Unlock()
			if ev.Track.TrackID == "T0" && preFlushCount.Add(1) <= 2 {
				return errors.New("fail pre-flush so drain flush exercises live cleanupCtx"), true
			}
			return nil, false
		})
		ctxMu.Lock()
		ctxErrs = nil
		ctxMu.Unlock()

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); err != nil {
			t.Fatalf("Close = %v, want nil (cleanupCtx must stay live after workCancel)", err)
		}

		ctxMu.Lock()
		recordedCtxErrs := append([]error(nil), ctxErrs...)
		ctxMu.Unlock()
		if len(recordedCtxErrs) < 3 {
			t.Fatalf("expected at least 3 shutdown OnTrackEnded calls, got %d", len(recordedCtxErrs))
		}
		for i, cerr := range recordedCtxErrs {
			if cerr != nil {
				t.Fatalf("shutdown OnTrackEnded call[%d] received canceled ctx: %v", i, cerr)
			}
		}

		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Track.TrackID != "T0" || hist[1].Track.TrackID != "T1" {
			t.Fatalf("expected strict FIFO [T0, T1], got %+v", hist)
		}
		if snap := ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil {
			t.Fatalf("expected clean snapshot after shutdown drain, got %+v", snap)
		}
	})

	t.Run("ShutdownCleanupExpiryPreservesFIFOOrder", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
			return errors.New("persistent error"), true
		})

		s0, r0 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x01}})
		s1, ready1, rel1 := newGatedFakeTrackSource(t, []byte{0x02})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "T0" {
				return s0, nil
			}
			return s1, nil
		})

		var maskCompletion atomic.Bool
		completionHandled := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "T0"})
		mustWaitDone(t, r0, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)
		waitForSignal(t, completionHandled, "T0 unconfirmed")

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "T1"})
		waitForSignal(t, ready1, "T1 buffered")
		maskCompletion.Store(true)
		_ = ctrl.Resume(context.Background())
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 12)

		endGate, releaseEnd := newReleaseGate(t)
		defer releaseEnd()
		sched.SetOnOnTrackEnded(func(ctx context.Context, _ TrackEndEvent) (error, bool) {
			select {
			case <-endGate:
			case <-ctx.Done():
			}
			return errors.New("blocked or expired"), true
		})

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancelClose()
		closeErr := ctrl.Close(closeCtx)
		if !errors.Is(closeErr, ErrFinalizationFailed) {
			t.Fatalf("Close = %v, want ErrFinalizationFailed", closeErr)
		}
		releaseEnd()
		mustWaitDone(t, ctrl.sched.done, 2*time.Second)

		pending := ctrl.sched.pendingFinalizations()
		if len(pending) != 2 || pending[0].Track.TrackID != "T0" || pending[1].Track.TrackID != "T1" {
			t.Fatalf("expected [T0, T1] preserved in FIFO order on cleanup expiry, got %+v", pending)
		}
	})
}

func TestSchedulerFailStartRacesClosePreservesReservation(t *testing.T) {
	t.Run("FailStartCanceledByWorkCtxTransfersToCleanup", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
		failEntered := make(chan struct{})
		sched.onFailStart = func(ctx context.Context, _ ReservationID, _ error) (error, bool) {
			close(failEntered)
			<-ctx.Done()
			return ctx.Err(), true
		}

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return nil, errors.New("open boom")
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Scheduler: sched,
			clock:     clk,
		})

		skipErrCh := make(chan error, 1)
		go func() {
			skipErrCh <- ctrl.Skip(context.Background())
		}()
		waitForSignal(t, failEntered, "FailStart entered")

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
		if err := <-skipErrCh; !errors.Is(err, ErrControllerClosed) {
			t.Fatalf("Skip = %v, want ErrControllerClosed", err)
		}

		if sched.ReservedLen() != 0 || len(sched.QueueSnapshot()) != 1 || sched.QueueSnapshot()[0].TrackID != "q1" {
			t.Fatalf("reservation leaked or queue lost: res=%d q=%+v", sched.ReservedLen(), sched.QueueSnapshot())
		}
		var abortLiveCount int
		for _, c := range sched.CallsSnapshot() {
			if c.method == "AbortStart" && c.ctxErr == nil {
				abortLiveCount++
			}
		}
		if abortLiveCount != 1 {
			t.Fatalf("expected exactly 1 AbortStart with live cleanupCtx, got %d (calls=%+v)", abortLiveCount, sched.CallsSnapshot())
		}
	})

	t.Run("OpenFailureAndTimeoutRaceCloseBeforeFailStart", func(t *testing.T) {
		for _, useTimeout := range []bool{false, true} {
			name := "OpenFailure"
			if useTimeout {
				name = "OpenTimeout"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
				openEntered := make(chan struct{})
				openGate, releaseOpen := newReleaseGate(t)
				defer releaseOpen()

				prov := newFakeTrackProvider(func(ctx context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					close(openEntered)
					if useTimeout {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					<-openGate
					return nil, errors.New("provider failure")
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:   sched,
					OpenTimeout: 50 * time.Millisecond,
					clock:       clk,
				})

				skipErrCh := make(chan error, 1)
				go func() {
					skipErrCh <- ctrl.Skip(context.Background())
				}()
				waitForSignal(t, openEntered, "provider Open entered")

				if useTimeout {
					clk.waitParkedOrDone(t, ctrl.Done(), 2*time.Second)
					clk.Advance(50 * time.Millisecond)
				} else {
					releaseOpen()
				}

				closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancelClose()
				if err := ctrl.Close(closeCtx); err != nil {
					t.Fatalf("Close = %v, want nil", err)
				}
				<-skipErrCh

				if sched.ReservedLen() != 0 || len(sched.QueueSnapshot()) != 1 {
					t.Fatalf("reservation leaked or queue corrupted: res=%d q=%+v", sched.ReservedLen(), sched.QueueSnapshot())
				}
				for _, c := range sched.CallsSnapshot() {
					if c.method == "AbortStart" && c.ctxErr != nil {
						t.Fatalf("AbortStart used canceled context: %+v", c)
					}
				}
			})
		}
	})
}

func TestSchedulerStopAndSkipPropagateDrainFinalizationErrors(t *testing.T) {
	t.Run("StopRacingEOFOnTrackEndedPanic", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler()
		sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
			panic("stop drain end panic")
		})
		s1, ready1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})

		var maskCompletion atomic.Bool
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
			},
		})
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = ctrl.Close(closeCtx)
		}()

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-panic"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready1, "track buffered")
		maskCompletion.Store(true)
		_ = ctrl.Resume(context.Background())
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)

		err := ctrl.Stop(context.Background())
		if !errors.Is(err, ErrFinalizationFailed) || !errors.Is(err, ErrSchedulerPanic) {
			t.Fatalf("Stop racing EOF with panic = %v, want ErrFinalizationFailed + ErrSchedulerPanic", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		snap := ctrl.Snapshot()
		if !snap.SchedulerFaulted || !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil ||
			snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 ||
			retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected post-Stop panic snapshot: %+v", snap)
		}
	})

	t.Run("StopRacingEOFOnTrackEndedTimeout", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		endGate, releaseEnd := newReleaseGate(t)
		sched := newFakeTrackScheduler()
		sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
			<-endGate
			return nil, false
		})
		s1, ready1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})

		var maskCompletion atomic.Bool
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
			},
		})
		defer mustCloseController(t, ctrl)
		defer releaseEnd()

		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-timeout"})
		waitForSignal(t, ready1, "track buffered")
		maskCompletion.Store(true)
		_ = ctrl.Resume(context.Background())
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)

		err := ctrl.Stop(context.Background())
		if !errors.Is(err, ErrFinalizationFailed) || !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Stop racing EOF with timeout = %v, want ErrFinalizationFailed + ErrSchedulerTimeout", err)
		}
		if snap := ctrl.Snapshot(); !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil ||
			snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksStopped != 0 {
			t.Fatalf("unexpected post-Stop timeout snapshot: %+v", snap)
		}
	})

	t.Run("StopAndSkipTransientFailureNoRedundantRetryAndRecovery", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q-next"})
		var endCalls atomic.Int32
		var failEnd atomic.Bool
		failEnd.Store(true)
		sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
			endCalls.Add(1)
			if failEnd.Load() {
				return errors.New("transient store failure"), true
			}
			return nil, false
		})

		s1, ready1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		s2, ready2, rel2 := newGatedFakeTrackSource(t, []byte{0x22})
		defer rel2()
		sNext, readyNext := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x33}})
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			switch trDesc.TrackID {
			case "t1":
				return s1, nil
			case "t2":
				return s2, nil
			default:
				return sNext, nil
			}
		})

		var maskCompletion atomic.Bool
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:   metrics,
			Scheduler: sched,
			clock:     clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
			},
		})
		defer mustCloseController(t, ctrl)

		// Stop racing EOF: 2 attempts (1 + 1 transient retry), never 4!
		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"})
		waitForSignal(t, ready1, "t1 buffered")
		maskCompletion.Store(true)
		_ = ctrl.Resume(context.Background())
		rel1()
		mustWaitDone(t, s1.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 6)

		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrFinalizationFailed) {
			t.Fatalf("Stop = %v, want ErrFinalizationFailed", err)
		}
		if got := endCalls.Load(); got != 2 {
			t.Fatalf("Stop performed %d OnTrackEnded calls, want 2 (no redundant flush retry)", got)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll after Stop error: %v", err)
		}

		// Recovery Stop delivers t1 cleanly without double-counting TracksFinished.
		failEnd.Store(false)
		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("recovery Stop = %v, want nil", err)
		}
		if snap := ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.Metrics.TracksFinished != 1 {
			t.Fatalf("unexpected recovery Stop snapshot: %+v", snap)
		}

		// Skip racing EOF: fails with ErrFinalizationFailed and does not advance q-next, then Skip recovers.
		endCalls.Store(0)
		failEnd.Store(true)
		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t2"})
		waitForSignal(t, ready2, "t2 buffered")
		rel2()
		mustWaitDone(t, s2.closeCh, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 12)

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrFinalizationFailed) {
			t.Fatalf("Skip = %v, want ErrFinalizationFailed", err)
		}
		if got := endCalls.Load(); got != 2 || len(sched.QueueSnapshot()) != 1 {
			t.Fatalf("expected 2 OnTrackEnded calls and q-next still queued: calls=%d q=%+v", got, sched.QueueSnapshot())
		}

		failEnd.Store(false)
		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("recovery Skip = %v, want nil", err)
		}
		mustWaitDone(t, readyNext, 2*time.Second)
		if snap := ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.ActiveTrack == nil ||
			snap.ActiveTrack.TrackID != "q-next" || snap.Metrics.TracksFinished != 2 {
			t.Fatalf("expected q-next playing with exact-once metrics: %+v", snap)
		}
	})
}

func TestSchedulerShutdownAbortStartPanicOutsideFinalizerSurfacedByClose(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
	sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
		panic("abort start panic in runShutdownCleanup")
	}

	entered := make(chan struct{})
	gate, release := newReleaseGate(t)
	defer release()
	prov := newFakeTrackProvider(func(ctx context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		close(entered)
		select {
		case <-gate:
			return nil, errors.New("canceled")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Scheduler: sched,
		clock:     clk,
	})

	skipErrCh := make(chan error, 1)
	go func() {
		skipErrCh <- ctrl.Skip(context.Background())
	}()
	waitForSignal(t, entered, "Skip Open entered")

	// Close runs runShutdownCleanup -> abandonInFlightOpenWithCtx -> abortReservation -> AbortStart panics
	// with zero pendingEnds and outside runShutdownFinalizer.
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelClose()
	err1 := ctrl.Close(closeCtx)
	err2 := ctrl.Close(context.Background())

	if !errors.Is(err1, ErrSchedulerPanic) {
		t.Fatalf("Close = %v, want ErrSchedulerPanic", err1)
	}
	if err2 == nil || err1.Error() != err2.Error() {
		t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
	}
	<-skipErrCh

	snap := ctrl.Snapshot()
	if !snap.SchedulerFaulted || !snap.SchedulerUnresolved {
		t.Fatalf("expected SchedulerFaulted=true after shutdown AbortStart panic, got %+v", snap)
	}
}

func TestSchedulerLateShutdownAbortStartBeforeRunnerClose(t *testing.T) {
	t.Run("LateAbortStartBeforeRunnerClose", func(t *testing.T) {
		for _, usePanic := range []bool{true, false} {
			name := "Error"
			if usePanic {
				name = "Panic"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				abortBoom := errors.New("late shutdown abort failure")
				var abortCount atomic.Int32
				abortEntered := make(chan struct{})
				abortGate, releaseAbort := newReleaseGate(t)
				defer releaseAbort()

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
				sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
					abortCount.Add(1)
					close(abortEntered)
					<-abortGate
					if usePanic {
						panic("late shutdown abort panic")
					}
					return abortBoom, true
				}

				openEntered := make(chan struct{})
				openGate, releaseOpen := newReleaseGate(t)
				defer releaseOpen()
				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					close(openEntered)
					<-openGate
					return nil, errors.New("abandoned open")
				})

				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 60 * time.Millisecond,
					clock:          clk,
				})

				abortOpDone := make(chan struct{})
				var abortOpOnce sync.Once
				ctrl.sched.hooks = &schedTestHooks{
					afterOpComplete: func(op *schedOp) {
						if op.kind == schedOpAbortStart {
							abortOpOnce.Do(func() { close(abortOpDone) })
						}
					},
				}

				skipErrCh := make(chan error, 1)
				go func() {
					skipErrCh <- ctrl.Skip(context.Background())
				}()
				waitForSignal(t, openEntered, "Skip Open entered")

				closeErrCh := make(chan error, 1)
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					closeErrCh <- ctrl.Close(closeCtx)
				}()

				waitForSignal(t, abortEntered, "shutdown AbortStart entered")
				mustWaitDone(t, ctrl.loopDone, 2*time.Second)

				// Close is parked in waitOpenWorkers; schedulerRunner.Close has NOT run yet.
				ctrl.sched.mu.Lock()
				closingBeforeRelease := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingBeforeRelease {
					t.Fatal("expected schedulerRunner.closing=false while waitOpenWorkers blocks Close")
				}

				// Complete late AbortStart strictly before schedulerRunner.Close transitions r.closing.
				releaseAbort()
				waitForSignal(t, abortOpDone, "late AbortStart finished on runner")

				ctrl.sched.mu.Lock()
				closingAfterOp := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingAfterOp {
					t.Fatal("expected schedulerRunner.closing=false when late AbortStart completed")
				}

				// Now unblock open worker so Close proceeds through schedulerRunner.Close.
				releaseOpen()
				err1 := <-closeErrCh
				<-skipErrCh
				err2 := ctrl.Close(context.Background())

				if usePanic {
					if !errors.Is(err1, ErrSchedulerPanic) {
						t.Fatalf("Close = %v, want ErrSchedulerPanic", err1)
					}
				} else {
					if !errors.Is(err1, abortBoom) {
						t.Fatalf("Close = %v, want %v", err1, abortBoom)
					}
				}
				if err2 == nil || err1.Error() != err2.Error() {
					t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
				}
				if abortCount.Load() != 1 {
					t.Fatalf("AbortStart called %d times, want 1", abortCount.Load())
				}

				snap := ctrl.Snapshot()
				if usePanic {
					if !snap.SchedulerFaulted || !errors.Is(snap.LastErr, ErrSchedulerPanic) {
						t.Fatalf("snapshot mismatch for panic: %+v", snap)
					}
				} else {
					if snap.SchedulerFaulted || !errors.Is(snap.LastErr, abortBoom) {
						t.Fatalf("snapshot mismatch for non-panic error: %+v", snap)
					}
				}
			})
		}
	})

	t.Run("LateFailStartAbortDuringShutdownBeforeRunnerClose", func(t *testing.T) {
		for _, usePanic := range []bool{true, false} {
			name := "Error"
			if usePanic {
				name = "Panic"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				retireEntered := make(chan struct{})
				retireGate, releaseRetire := newReleaseGate(t)
				defer releaseRetire()

				heldReady := make(chan struct{})
				var heldOnce sync.Once
				heldSrc := newFakeTrackSource()
				heldSrc.onNext = func(ctx context.Context) ([]byte, error) {
					heldOnce.Do(func() { close(heldReady) })
					<-ctx.Done()
					return nil, ctx.Err()
				}
				heldSrc.onClose = func() error {
					close(retireEntered)
					<-retireGate
					return nil
				}

				abortBoom := errors.New("late failstart abort boom")
				var abortCount atomic.Int32
				failEntered := make(chan struct{})
				failGate, releaseFail := newReleaseGate(t)
				defer releaseFail()

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "q1"})
				sched.onFailStart = func(ctx context.Context, _ ReservationID, _ error) (error, bool) {
					close(failEntered)
					<-failGate
					return ctx.Err(), true
				}
				sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
					abortCount.Add(1)
					if usePanic {
						panic("late failstart abort panic")
					}
					return abortBoom, true
				}

				prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
					if trDesc.TrackID == "held" {
						return heldSrc, nil
					}
					return nil, errors.New("q1 open failure")
				})

				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 60 * time.Millisecond,
					clock:          clk,
				})

				failOpDone := make(chan struct{})
				var failOpOnce sync.Once
				ctrl.sched.hooks = &schedTestHooks{
					afterOpComplete: func(op *schedOp) {
						if op.kind == schedOpFailStart {
							failOpOnce.Do(func() { close(failOpDone) })
						}
					},
				}

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "held"}); err != nil {
					t.Fatalf("Play(held) error: %v", err)
				}
				waitForSignal(t, heldReady, "held buffered")

				skipErrCh := make(chan error, 1)
				go func() {
					skipErrCh <- ctrl.Skip(context.Background())
				}()
				waitForSignal(t, retireEntered, "held retirement entered")
				waitForSignal(t, failEntered, "FailStart entered")

				closeErrCh := make(chan error, 1)
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					closeErrCh <- ctrl.Close(closeCtx)
				}()

				mustWaitDone(t, ctrl.loopDone, 2*time.Second)

				// Close is parked in retirer.WaitAll; schedulerRunner.Close has NOT run yet.
				ctrl.sched.mu.Lock()
				closingBeforeRelease := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingBeforeRelease {
					t.Fatal("expected schedulerRunner.closing=false while retirer.WaitAll blocks Close")
				}

				releaseFail()
				waitForSignal(t, failOpDone, "late FailStart + AbortStart finished")

				ctrl.sched.mu.Lock()
				closingAfterOp := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingAfterOp {
					t.Fatal("expected schedulerRunner.closing=false when late FailStart abort completed")
				}

				releaseRetire()
				err1 := <-closeErrCh
				<-skipErrCh
				err2 := ctrl.Close(context.Background())

				if usePanic {
					if !errors.Is(err1, ErrSchedulerPanic) {
						t.Fatalf("Close = %v, want ErrSchedulerPanic", err1)
					}
				} else {
					if !errors.Is(err1, abortBoom) {
						t.Fatalf("Close = %v, want %v", err1, abortBoom)
					}
				}
				if err2 == nil || err1.Error() != err2.Error() {
					t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
				}
				if abortCount.Load() != 1 {
					t.Fatalf("AbortStart called %d times, want 1", abortCount.Load())
				}

				snap := ctrl.Snapshot()
				if usePanic {
					if !snap.SchedulerFaulted || !errors.Is(snap.LastErr, ErrSchedulerPanic) {
						t.Fatalf("snapshot mismatch for panic: %+v", snap)
					}
				} else {
					if snap.SchedulerFaulted || !errors.Is(snap.LastErr, abortBoom) {
						t.Fatalf("snapshot mismatch for non-panic error: %+v", snap)
					}
				}
			})
		}
	})

	t.Run("LatePeekNextAbortDuringShutdownBeforeRunnerClose", func(t *testing.T) {
		for _, usePanic := range []bool{true, false} {
			name := "Error"
			if usePanic {
				name = "Panic"
			}
			t.Run(name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				retireEntered := make(chan struct{})
				retireGate, releaseRetire := newReleaseGate(t)
				defer releaseRetire()

				heldReady := make(chan struct{})
				var heldOnce sync.Once
				heldSrc := newFakeTrackSource()
				heldSrc.onNext = func(ctx context.Context) ([]byte, error) {
					heldOnce.Do(func() { close(heldReady) })
					<-ctx.Done()
					return nil, ctx.Err()
				}
				heldSrc.onClose = func() error {
					close(retireEntered)
					<-retireGate
					return nil
				}

				abortBoom := errors.New("late peek abort boom")
				var abortCount atomic.Int32
				peekEntered := make(chan struct{})
				peekGate, releasePeek := newReleaseGate(t)
				defer releasePeek()

				sched := newFakeTrackScheduler()
				sched.onPeekNext = func(_ context.Context) (QueueReservation, bool, error, bool) {
					close(peekEntered)
					<-peekGate
					return QueueReservation{ID: 42, Track: TrackDescriptor{TrackID: "q1"}}, true, nil, true
				}
				sched.onAbortStart = func(_ context.Context, id ReservationID) (error, bool) {
					abortCount.Add(1)
					if id != 42 {
						return fmt.Errorf("unexpected resID %d", id), true
					}
					if usePanic {
						panic("late peek abort panic")
					}
					return abortBoom, true
				}

				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					return heldSrc, nil
				})

				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 60 * time.Millisecond,
					clock:          clk,
				})

				peekOpDone := make(chan struct{})
				var peekOpOnce sync.Once
				ctrl.sched.hooks = &schedTestHooks{
					afterOpComplete: func(op *schedOp) {
						if op.kind == schedOpPeekNext {
							peekOpOnce.Do(func() { close(peekOpDone) })
						}
					},
				}

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "held"}); err != nil {
					t.Fatalf("Play(held) error: %v", err)
				}
				waitForSignal(t, heldReady, "held buffered")

				skipErrCh := make(chan error, 1)
				go func() {
					skipErrCh <- ctrl.Skip(context.Background())
				}()
				waitForSignal(t, retireEntered, "held retirement entered")
				waitForSignal(t, peekEntered, "PeekNext entered")

				closeErrCh := make(chan error, 1)
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					closeErrCh <- ctrl.Close(closeCtx)
				}()

				mustWaitDone(t, ctrl.loopDone, 2*time.Second)

				// Close is parked in retirer.WaitAll; schedulerRunner.Close has NOT run yet.
				ctrl.sched.mu.Lock()
				closingBeforeRelease := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingBeforeRelease {
					t.Fatal("expected schedulerRunner.closing=false while retirer.WaitAll blocks Close")
				}

				releasePeek()
				waitForSignal(t, peekOpDone, "late PeekNext + AbortStart finished")

				ctrl.sched.mu.Lock()
				closingAfterOp := ctrl.sched.closing
				ctrl.sched.mu.Unlock()
				if closingAfterOp {
					t.Fatal("expected schedulerRunner.closing=false when late PeekNext abort completed")
				}

				releaseRetire()
				err1 := <-closeErrCh
				<-skipErrCh
				err2 := ctrl.Close(context.Background())

				if usePanic {
					if !errors.Is(err1, ErrSchedulerPanic) {
						t.Fatalf("Close = %v, want ErrSchedulerPanic", err1)
					}
				} else {
					if !errors.Is(err1, abortBoom) {
						t.Fatalf("Close = %v, want %v", err1, abortBoom)
					}
				}
				if err2 == nil || err1.Error() != err2.Error() {
					t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
				}
				if abortCount.Load() != 1 {
					t.Fatalf("AbortStart called %d times, want 1", abortCount.Load())
				}

				snap := ctrl.Snapshot()
				if usePanic {
					if !snap.SchedulerFaulted || !errors.Is(snap.LastErr, ErrSchedulerPanic) {
						t.Fatalf("snapshot mismatch for panic: %+v", snap)
					}
				} else {
					if snap.SchedulerFaulted || !errors.Is(snap.LastErr, abortBoom) {
						t.Fatalf("snapshot mismatch for non-panic error: %+v", snap)
					}
				}
			})
		}
	})
}

func TestSchedulerStopAndSkipRacingCloseRespectsBoundedShutdown(t *testing.T) {
	for _, isSkip := range []bool{false, true} {
		opName := "Stop"
		if isSkip {
			opName = "Skip"
		}
		t.Run(opName, func(t *testing.T) {
			t.Run("BlockedOnTrackEndedCanceledByClose", func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				endEntered := make(chan struct{})
				ctxCanceled := make(chan struct{})
				endGate, releaseEnd := newReleaseGate(t)
				var enterOnce sync.Once
				var cancelOnce sync.Once

				sched := newFakeTrackScheduler()
				sched.SetOnOnTrackEnded(func(ctx context.Context, _ TrackEndEvent) (error, bool) {
					enterOnce.Do(func() { close(endEntered) })
					select {
					case <-ctx.Done():
						cancelOnce.Do(func() { close(ctxCanceled) })
					case <-endGate:
						return nil, false
					}
					<-endGate
					return ctx.Err(), true
				})

				src, ready, rel := newGatedFakeTrackSource(t, []byte{0x11})
				defer rel()
				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					return src, nil
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 3 * time.Second,
					clock:          clk,
				})

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "active-t1"}); err != nil {
					t.Fatalf("Play error: %v", err)
				}
				waitForSignal(t, ready, "active track buffered")

				cmdErrCh := make(chan error, 1)
				go func() {
					if isSkip {
						cmdErrCh <- ctrl.Skip(context.Background())
					} else {
						cmdErrCh <- ctrl.Stop(context.Background())
					}
				}()
				waitForSignal(t, endEntered, opName+" reached OnTrackEnded")

				start := time.Now()
				shortCtx, cancelShort := context.WithTimeout(context.Background(), 60*time.Millisecond)
				defer cancelShort()
				err1 := ctrl.Close(shortCtx)
				elapsed := time.Since(start)

				waitForSignal(t, ctxCanceled, "workCtx cancellation reached blocked OnTrackEnded")
				if elapsed >= time.Second {
					t.Fatalf("Close took %s (CommandTimeout=3s), expected bounded by 60ms caller deadline", elapsed)
				}
				if !errors.Is(err1, ErrSchedulerShutdownTimeout) || !errors.Is(err1, ErrFinalizationFailed) {
					t.Fatalf("Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", err1)
				}
				err2 := ctrl.Close(context.Background())
				if err2 == nil || err1.Error() != err2.Error() {
					t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
				}

				snap := ctrl.Snapshot()
				if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.Track.TrackID != "active-t1" {
					t.Fatalf("expected active-t1 unconfirmed finalization preserved: %+v", snap)
				}

				<-cmdErrCh
				releaseEnd()
				mustWaitDone(t, ctrl.sched.done, 2*time.Second)
			})

			t.Run("CloseBeginsBeforeFinalizeStillLinksWorkCtx", func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				endGate, releaseEnd := newReleaseGate(t)
				sched := newFakeTrackScheduler()
				sched.SetOnOnTrackEnded(func(_ context.Context, _ TrackEndEvent) (error, bool) {
					<-endGate
					return nil, false
				})

				src, ready, rel := newGatedFakeTrackSource(t, []byte{0x11})
				defer rel()
				prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
					return src, nil
				})

				beforeFinalize := make(chan struct{})
				allowFinalize := make(chan struct{})
				var hookOnce sync.Once
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Scheduler:      sched,
					CommandTimeout: 3 * time.Second,
					clock:          clk,
					hooks: &controllerTestHooks{
						beforeStopSkipFinalize: func() {
							hookOnce.Do(func() {
								close(beforeFinalize)
								<-allowFinalize
							})
						},
					},
				})

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "race-t1"}); err != nil {
					t.Fatalf("Play error: %v", err)
				}
				waitForSignal(t, ready, "active track buffered")

				cmdErrCh := make(chan error, 1)
				go func() {
					if isSkip {
						cmdErrCh <- ctrl.Skip(context.Background())
					} else {
						cmdErrCh <- ctrl.Stop(context.Background())
					}
				}()
				waitForSignal(t, beforeFinalize, opName+" detached track before finalize")

				// Start Close before finalizeActiveTrackInOrder runs, so c.isClosing()=true and c.workCtx is canceled.
				closeErrCh := make(chan error, 1)
				start := time.Now()
				go func() {
					shortCtx, cancelShort := context.WithTimeout(context.Background(), 60*time.Millisecond)
					defer cancelShort()
					closeErrCh <- ctrl.Close(shortCtx)
				}()
				waitForSignal(t, ctrl.closingCh, "Close marked controller closing")
				waitForSignal(t, ctrl.workCtx.Done(), "Close canceled workCtx")

				close(allowFinalize)
				err1 := <-closeErrCh
				elapsed := time.Since(start)
				if elapsed >= time.Second {
					t.Fatalf("Close took %s (CommandTimeout=3s), %s failed to cancel with workCtx", elapsed, opName)
				}
				if !errors.Is(err1, ErrSchedulerShutdownTimeout) || !errors.Is(err1, ErrFinalizationFailed) {
					t.Fatalf("Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", err1)
				}
				err2 := ctrl.Close(context.Background())
				if err2 == nil || err1.Error() != err2.Error() {
					t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
				}

				snap := ctrl.Snapshot()
				if !snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent == nil || snap.UnconfirmedEndEvent.Track.TrackID != "race-t1" {
					t.Fatalf("expected race-t1 unconfirmed finalization preserved: %+v", snap)
				}

				<-cmdErrCh
				releaseEnd()
				mustWaitDone(t, ctrl.sched.done, 2*time.Second)
			})
		})
	}
}

func TestSchedulerShutdownCompletedCommitErrorFlushesRemainingPendingEnds(t *testing.T) {
	cases := []struct {
		name      string
		commitErr error
		wantAbort bool
	}{
		{name: "StaleReservation", commitErr: ErrStaleReservation, wantAbort: false},
		{name: "NonStaleError", commitErr: errors.New("commit rejected"), wantAbort: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock(time.Unix(1700000000, 0))
			tr := newFakeTransport(clk)
			metrics := observe.NewPlaybackMetrics()
			retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
			sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
			_ = sender.Start(context.Background())

			commitEntered := make(chan struct{})
			commitGate, releaseCommit := newReleaseGate(t)
			defer releaseCommit()

			sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
			var commitOnce sync.Once
			sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
				commitOnce.Do(func() {
					close(commitEntered)
					<-commitGate
				})
				return tc.commitErr, true
			}

			sQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
			defer relQ1()
			sD1, readyD1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
			prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
				if trDesc.TrackID == "Q1" {
					return sQ1, nil
				}
				return sD1, nil
			})

			var maskReconcile atomic.Bool
			maskReconcile.Store(true)
			completionHandled := make(chan struct{}, 2)
			ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
				Metrics:        metrics,
				Scheduler:      sched,
				CommandTimeout: 80 * time.Millisecond,
				clock:          clk,
				hooks: &controllerTestHooks{
					beforeReconcileSelect:  func() bool { return maskReconcile.Load() },
					afterCompletionHandled: func() { completionHandled <- struct{}{} },
				},
			})

			if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
				t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
			}
			waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
			waitForSignal(t, readyQ1, "Q1 buffered")

			if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
				t.Fatalf("Play(D1) error: %v", err)
			}
			mustWaitDone(t, readyD1, 2*time.Second)
			driveClockUntilSignal(t, sender, clk, completionHandled, "D1 EOF while Q1 unresolved")

			// Complete CommitStart(Q1) with a definite error while reconcileCh is masked so Close enters
			// reconcileShutdownCompletedCommit (alreadyDone=true, commitErr!=nil, hasOtherEnded=false).
			op := ctrl.pendingCommitOpForTest(t)
			releaseCommit()
			mustWaitDone(t, op.doneCh, 2*time.Second)

			closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelClose()
			if err := ctrl.Close(closeCtx); err != nil {
				t.Fatalf("Close = %v, want nil (healthy D1 should flush)", err)
			}

			hist := sched.HistorySnapshot()
			if len(hist) != 1 || hist[0].Track.TrackID != "D1" || hist[0].Reason != TrackEndFinished {
				t.Fatalf("expected only [D1 Finished] delivered exact-once, got %+v", hist)
			}

			var abortLiveCount int
			for _, c := range sched.CallsSnapshot() {
				if c.method == "AbortStart" && c.ctxErr == nil {
					abortLiveCount++
				}
			}
			if tc.wantAbort && abortLiveCount != 1 {
				t.Fatalf("expected 1 AbortStart with live cleanupCtx, got %d (calls=%+v)", abortLiveCount, sched.CallsSnapshot())
			}
			if !tc.wantAbort && abortLiveCount != 0 {
				t.Fatalf("expected 0 AbortStart for ErrStaleReservation, got %d", abortLiveCount)
			}

			snap := ctrl.Snapshot()
			if snap.UnconfirmedFinalization || snap.UnconfirmedEndEvent != nil ||
				snap.SchedulerFaulted || snap.SchedulerUnresolved ||
				snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 {
				t.Fatalf("unexpected post-close snapshot: %+v", snap)
			}
		})
	}

	t.Run("PreservesStrictFIFOAcrossMultiplePendingTracks", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()

		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		var commitOnce sync.Once
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			commitOnce.Do(func() {
				close(commitEntered)
				<-commitGate
			})
			return ErrStaleReservation, true
		}

		sQ1, readyQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		sD1, readyD1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})
		sD2, readyD2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x33}})
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			switch trDesc.TrackID {
			case "Q1":
				return sQ1, nil
			case "D1":
				return sD1, nil
			default:
				return sD2, nil
			}
		})

		var maskReconcile atomic.Bool
		maskReconcile.Store(true)
		completionHandled := make(chan struct{}, 4)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			Scheduler:      sched,
			CommandTimeout: 80 * time.Millisecond,
			clock:          clk,
			hooks: &controllerTestHooks{
				beforeReconcileSelect:  func() bool { return maskReconcile.Load() },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, readyQ1, "Q1 buffered")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
			t.Fatalf("Play(D1) error: %v", err)
		}
		mustWaitDone(t, readyD1, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "D1 EOF while Q1 unresolved")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
			t.Fatalf("Play(D2) error: %v", err)
		}
		mustWaitDone(t, readyD2, 2*time.Second)
		driveClockUntilSignal(t, sender, clk, completionHandled, "D2 EOF while Q1 unresolved")

		op := ctrl.pendingCommitOpForTest(t)
		releaseCommit()
		mustWaitDone(t, op.doneCh, 2*time.Second)

		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		if err := ctrl.Close(closeCtx); err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}

		hist := sched.HistorySnapshot()
		if len(hist) != 2 || hist[0].Track.TrackID != "D1" || hist[1].Track.TrackID != "D2" {
			t.Fatalf("expected strict FIFO [D1, D2], got %+v", hist)
		}
		if snap := ctrl.Snapshot(); snap.UnconfirmedFinalization || snap.SchedulerFaulted || snap.SchedulerUnresolved {
			t.Fatalf("unexpected post-close snapshot: %+v", snap)
		}
	})
}
