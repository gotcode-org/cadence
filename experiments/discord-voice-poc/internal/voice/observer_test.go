package voice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

type recordingObserver struct {
	mu     sync.Mutex
	events []PlaybackEvent
	fn     func(ctx context.Context, ev PlaybackEvent)
}

func newRecordingObserver(fn func(ctx context.Context, ev PlaybackEvent)) *recordingObserver {
	return &recordingObserver{fn: fn}
}

func (o *recordingObserver) OnPlaybackEvent(ctx context.Context, ev PlaybackEvent) {
	if o.fn != nil {
		o.fn(ctx, ev)
	}
	o.mu.Lock()
	o.events = append(o.events, clonePlaybackEvent(ev))
	o.mu.Unlock()
}

func (o *recordingObserver) Events() []PlaybackEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]PlaybackEvent, len(o.events))
	for i, ev := range o.events {
		out[i] = clonePlaybackEvent(ev)
	}
	return out
}

func waitControllerClose(t *testing.T, ctrl *PlaybackController) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ctrl.Close(ctx); err != nil {
		t.Fatalf("ctrl.Close error: %v", err)
	}
}

func TestObserverTypedNilValidation(t *testing.T) {
	var typedNilPtr *recordingObserver
	var typedNilFunc PlaybackObserverFunc

	for _, tc := range []struct {
		name string
		obs  PlaybackObserver
	}{
		{name: "UntypedNil", obs: nil},
		{name: "TypedNilPointer", obs: typedNilPtr},
		{name: "TypedNilFunc", obs: typedNilFunc},
	} {
		t.Run("NewObserverDispatcher/"+tc.name, func(t *testing.T) {
			d, err := NewObserverDispatcher(tc.obs, ObserverDispatcherOptions{})
			if !errors.Is(err, ErrNilPlaybackObserver) || d != nil {
				t.Fatalf("NewObserverDispatcher = (%v, %v), want (nil, ErrNilPlaybackObserver)", d, err)
			}
		})
	}

	if d, err := NewObserverDispatcher(newRecordingObserver(nil), ObserverDispatcherOptions{QueueCapacity: -1}); err == nil || d != nil {
		t.Fatalf("expected negative QueueCapacity error, got (%v, %v)", d, err)
	}

	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())
	defer sender.Close()

	// Controller accepts untyped nil (observer disabled, zero observer goroutines).
	ctrl, err := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
		clock:    clk,
		Observer: nil,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController(nil observer) = %v, want nil", err)
	}
	if ctrl.observer != nil {
		t.Fatal("expected nil ObserverDispatcher when Observer is untyped nil")
	}
	waitControllerClose(t, ctrl)

	// Controller rejects typed-nil observers and negative queue capacity cleanly.
	for _, tc := range []struct {
		name string
		obs  PlaybackObserver
	}{
		{name: "TypedNilPointer", obs: typedNilPtr},
		{name: "TypedNilFunc", obs: typedNilFunc},
	} {
		t.Run("NewPlaybackController/"+tc.name, func(t *testing.T) {
			c, err := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
				clock:    clk,
				Observer: tc.obs,
			})
			if !errors.Is(err, ErrNilPlaybackObserver) || c != nil {
				t.Fatalf("NewPlaybackController = (%v, %v), want (nil, ErrNilPlaybackObserver)", c, err)
			}
		})
	}

	if c, err := NewPlaybackController(sender, retirer, newFakeTrackProvider(nil), ControllerOptions{
		clock:                 clk,
		Observer:              newRecordingObserver(nil),
		ObserverQueueCapacity: -1,
	}); err == nil || c != nil {
		t.Fatalf("expected negative ObserverQueueCapacity error, got (%v, %v)", c, err)
	}
}

func TestObserverDispatcherNormalAndFIFODelivery(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	firstEntered := make(chan struct{})
	firstGate, releaseFirst := newReleaseGate(t)
	defer releaseFirst()

	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Seq == 1 {
			close(firstEntered)
			<-firstGate
		}
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	trDesc := TrackDescriptor{TrackID: "trk-1", Title: "Initial"}
	if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackStarted, Track: &trDesc}) {
		t.Fatal("Submit(1) = false, want true")
	}
	// Mutating caller descriptor must not affect enqueued/delivered event.
	trDesc.TrackID = "mutated-caller-copy"
	trDesc.Title = "Mutated"

	waitForSignal(t, firstEntered, "first event entered callback")

	for i := 2; i <= 10; i++ {
		tr := TrackDescriptor{TrackID: "trk-n", Duration: time.Duration(i) * time.Second}
		if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(i), Track: &tr}) {
			t.Fatalf("Submit(%d) = false, want true", i)
		}
	}

	releaseFirst()
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	mustWaitDone(t, d.Done(), 2*time.Second)

	events := obs.Events()
	if len(events) != 10 {
		t.Fatalf("delivered %d events, want 10", len(events))
	}
	if events[0].Track == nil || events[0].Track.TrackID != "trk-1" || events[0].Track.Title != "Initial" {
		t.Fatalf("defensive Track clone failed: %+v", events[0].Track)
	}
	for i, ev := range events {
		wantSeq := uint64(i + 1)
		if ev.Seq != wantSeq {
			t.Fatalf("event[%d].Seq = %d, want %d", i, ev.Seq, wantSeq)
		}
		if ev.Timestamp.Location() != time.UTC {
			t.Fatalf("event[%d].Timestamp location = %v, want UTC", i, ev.Timestamp.Location())
		}
		if i > 0 && ev.Generation != uint64(i+1) {
			t.Fatalf("FIFO violated at index %d: gen=%d", i, ev.Generation)
		}
	}
}

func TestObserverDispatcherTimestampNormalizationAndSeqOrdering(t *testing.T) {
	baseTime := time.Unix(1700001000, 0).UTC()
	clk := newFakeClock(baseTime)
	obs := newRecordingObserver(nil)
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	// Event 1: zero timestamp assigned from clock.
	if !d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged}) {
		t.Fatal("Submit(1) failed")
	}

	// Event 2: non-zero non-UTC caller timestamp normalized to UTC preserving exact instant.
	est := time.FixedZone("EST", -5*3600)
	customInstant := time.Date(2026, 12, 19, 10, 30, 0, 123, est)
	if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackStarted, Timestamp: customInstant}) {
		t.Fatal("Submit(2) failed")
	}

	// Event 3: simulate backward clock step; Seq must remain strictly monotonic.
	clk.mu.Lock()
	clk.now = baseTime.Add(-30 * time.Second)
	clk.mu.Unlock()
	if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackEnded}) {
		t.Fatal("Submit(3) failed")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	events := obs.Events()
	if len(events) != 3 {
		t.Fatalf("delivered %d events, want 3", len(events))
	}
	if !events[0].Timestamp.Equal(baseTime) || events[0].Timestamp.Location() != time.UTC {
		t.Fatalf("event[0].Timestamp = %v, want %v UTC", events[0].Timestamp, baseTime)
	}
	if !events[1].Timestamp.Equal(customInstant) || events[1].Timestamp.Location() != time.UTC {
		t.Fatalf("event[1].Timestamp = %v (%v), want instant %v in UTC", events[1].Timestamp, events[1].Timestamp.Location(), customInstant)
	}
	if !events[2].Timestamp.Equal(baseTime.Add(-30 * time.Second)) {
		t.Fatalf("event[2].Timestamp = %v, want retreated clock instant", events[2].Timestamp)
	}
	if events[0].Seq != 1 || events[1].Seq != 2 || events[2].Seq != 3 {
		t.Fatalf("expected Seq [1, 2, 3] across non-monotonic clock, got [%d, %d, %d]", events[0].Seq, events[1].Seq, events[2].Seq)
	}
}

func TestObserverDispatcherOverflowDropNewestAndMonotonicSeq(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	firstEntered := make(chan struct{})
	firstGate, releaseFirst := newReleaseGate(t)
	defer releaseFirst()

	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Generation == 1 {
			close(firstEntered)
			<-firstGate
		}
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}
	if snap := d.Snapshot(); snap.QueueCapacity != DefaultObserverQueueCapacity || DefaultObserverQueueCapacity != 64 {
		t.Fatalf("QueueCapacity = %d, want 64", snap.QueueCapacity)
	}

	// Event 1 blocks worker.
	if !d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged, Generation: 1}) {
		t.Fatal("Submit(1) failed")
	}
	waitForSignal(t, firstEntered, "worker blocked on seq 1")

	// Events 2..65 fill bounded capacity 64 completely.
	for g := 2; g <= 65; g++ {
		if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(g)}) {
			t.Fatalf("Submit(%d) failed before capacity reached", g)
		}
	}
	// Events 66..75 overflow and must be drop-newest.
	for g := 66; g <= 75; g++ {
		if d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(g)}) {
			t.Fatalf("Submit(%d) succeeded despite full queue", g)
		}
	}

	snapMid := d.Snapshot()
	if snapMid.QueueLen != 64 || snapMid.LastSeq != 75 || snapMid.DroppedEvents != 10 {
		t.Fatalf("mid-overflow snapshot = %+v", snapMid)
	}
	if mSnap := metrics.Snapshot(); mSnap.DroppedObserverEvents != 10 {
		t.Fatalf("DroppedObserverEvents = %d, want 10", mSnap.DroppedObserverEvents)
	}

	// Unblock worker, drain, and check that all 65 oldest events were delivered.
	releaseFirst()
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	events := obs.Events()
	if len(events) != 65 {
		t.Fatalf("delivered %d events, want 65 (oldest kept)", len(events))
	}
	for i, ev := range events {
		if ev.Seq != uint64(i+1) || ev.Generation != uint64(i+1) {
			t.Fatalf("unexpected delivered[%d] = (seq=%d, gen=%d)", i, ev.Seq, ev.Generation)
		}
	}
	mSnap := metrics.Snapshot()
	if mSnap.DroppedObserverEvents != 10 || mSnap.StuckObserverCallbacks != 0 {
		t.Fatalf("metrics = %+v, want Dropped=10 Stuck=0", mSnap)
	}

	// Also verify seq advances across drop-newest followed by post-drain admission on a fresh dispatcher.
	gen65Done := make(chan struct{})
	e1Entered := make(chan struct{})
	e1Gate, relE1 := newReleaseGate(t)
	defer relE1()
	obs2 := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		switch ev.Generation {
		case 1:
			close(e1Entered)
			<-e1Gate
		case 65:
			close(gen65Done)
		}
	})
	d2, _ := NewObserverDispatcher(obs2, ObserverDispatcherOptions{})
	d2.Submit(PlaybackEvent{Type: PlaybackEventStateChanged, Generation: 1})
	waitForSignal(t, e1Entered, "d2 blocked on gen 1")
	for g := 2; g <= 75; g++ {
		d2.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(g)})
	}
	relE1()
	waitForSignal(t, gen65Done, "d2 drained up to gen 65")
	if !d2.Submit(PlaybackEvent{Type: PlaybackEventTrackResumed, Generation: 76}) {
		t.Fatal("post-drain Submit(76) = false, want true")
	}
	closeCtx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if err := d2.Close(closeCtx2); err != nil {
		t.Fatalf("d2.Close error: %v", err)
	}
	ev2 := obs2.Events()
	if len(ev2) != 66 || ev2[65].Seq != 76 || ev2[65].Generation != 76 {
		t.Fatalf("expected post-drop seq=76, got len=%d last=%+v", len(ev2), ev2[len(ev2)-1])
	}
}

func TestObserverDispatcherNonBlockingSubmitWhileBlocked(t *testing.T) {
	firstEntered := make(chan struct{})
	firstGate, releaseFirst := newReleaseGate(t)
	defer releaseFirst()

	obs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
		select {
		case <-firstEntered:
		default:
			close(firstEntered)
		}
		<-firstGate
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	if !d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged}) {
		t.Fatal("Submit(1) failed")
	}
	waitForSignal(t, firstEntered, "worker blocked on first event")

	admitted := 0
	for i := range 200 {
		if d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(i + 2)}) {
			admitted++
		}
	}
	if admitted != 64 {
		t.Fatalf("admitted = %d, want 64", admitted)
	}
	releaseFirst()
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	// Controller operations must remain non-blocking while observer callback is blocked.
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	cbEntered := make(chan struct{})
	cbGate, releaseCB := newReleaseGate(t)
	defer releaseCB()
	var cbOnce sync.Once
	ctrlObs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
		cbOnce.Do(func() {
			close(cbEntered)
			<-cbGate
		})
	})

	s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer rel1()
	s2, r2, rel2 := newGatedFakeTrackSource(t, []byte{0x22})
	defer rel2()
	prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
		if trDesc.TrackID == "t1" {
			return s1, nil
		}
		return s2, nil
	})
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Observer: ctrlObs,
		clock:    clk,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"}); err != nil {
		t.Fatalf("Play(t1) error: %v", err)
	}
	waitForSignal(t, r1, "t1 buffered")
	waitForSignal(t, cbEntered, "controller observer blocked")

	if err := ctrl.Pause(context.Background()); err != nil {
		t.Fatalf("Pause while observer blocked = %v", err)
	}
	if err := ctrl.Resume(context.Background()); err != nil {
		t.Fatalf("Resume while observer blocked = %v", err)
	}
	if err := ctrl.Stop(context.Background()); err != nil {
		t.Fatalf("Stop while observer blocked = %v", err)
	}
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t2"}); err != nil {
		t.Fatalf("Play(t2) while observer blocked = %v", err)
	}
	waitForSignal(t, r2, "t2 buffered")

	releaseCB()
	waitControllerClose(t, ctrl)
}

func TestObserverDispatcherPanicRecoveryContinuesDelivery(t *testing.T) {
	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Seq == 2 || ev.Seq == 4 {
			panic("observer exploded")
		}
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	for range 5 {
		if !d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged}) {
			t.Fatal("Submit failed")
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close = %v, want nil (panics recovered)", err)
	}

	snap := d.Snapshot()
	if snap.PanicCount != 2 || !errors.Is(snap.LastErr, ErrObserverPanic) {
		t.Fatalf("snapshot = %+v, want PanicCount=2 LastErr=ErrObserverPanic", snap)
	}
	events := obs.Events()
	if len(events) != 3 || events[0].Seq != 1 || events[1].Seq != 3 || events[2].Seq != 5 {
		t.Fatalf("expected non-panicking events [1, 3, 5], got %+v", events)
	}

	// Controller integration: observer panic must never fault controller or scheduler.
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	ctrlObs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Type == PlaybackEventTrackStarted {
			panic("controller observer callback panic")
		}
	})
	s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer rel1()
	prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		return s1, nil
	})
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Observer:  ctrlObs,
		Scheduler: newFakeTrackScheduler(),
		clock:     clk,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "p1"}); err != nil {
		t.Fatalf("Play error: %v", err)
	}
	waitForSignal(t, r1, "p1 buffered")
	if err := ctrl.Pause(context.Background()); err != nil {
		t.Fatalf("Pause error: %v", err)
	}
	if err := ctrl.Stop(context.Background()); err != nil {
		t.Fatalf("Stop error: %v", err)
	}
	waitControllerClose(t, ctrl)

	cSnap := ctrl.Snapshot()
	if cSnap.ObserverPanics != 1 || !errors.Is(cSnap.LastObserverErr, ErrObserverPanic) ||
		cSnap.LastErr != nil || cSnap.SchedulerFaulted {
		t.Fatalf("controller snapshot polluted by observer panic: %+v", cSnap)
	}
	var sawPaused, sawEnded, sawClosed bool
	for _, ev := range ctrlObs.Events() {
		switch ev.Type {
		case PlaybackEventTrackPaused:
			sawPaused = true
		case PlaybackEventTrackEnded:
			sawEnded = true
		case PlaybackEventStateChanged:
			if ev.State == PlaybackClosed {
				sawClosed = true
			}
		}
	}
	if !sawPaused || !sawEnded || !sawClosed {
		t.Fatalf("delivery halted after panic: paused=%v ended=%v closed=%v", sawPaused, sawEnded, sawClosed)
	}
}

func TestObserverDispatcherConcurrentSubmissionsAndMetrics(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	obs := newRecordingObserver(nil)
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	const workers = 8
	const perWorker = 50
	var admitted atomic.Uint64
	var wg sync.WaitGroup
	startGate := make(chan struct{})

	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			for i := range perWorker {
				if d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged, Generation: uint64(id*100 + i)}) {
					admitted.Add(1)
				}
			}
		}(w)
	}
	close(startGate)
	wg.Wait()

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	events := obs.Events()
	if uint64(len(events)) != admitted.Load() {
		t.Fatalf("delivered=%d != admitted=%d", len(events), admitted.Load())
	}
	for i := 1; i < len(events); i++ {
		if events[i].Seq <= events[i-1].Seq {
			t.Fatalf("non-monotonic Seq at %d: %d <= %d", i, events[i].Seq, events[i-1].Seq)
		}
	}
	mSnap := metrics.Snapshot()
	dSnap := d.Snapshot()
	const total = workers * perWorker
	if admitted.Load()+mSnap.DroppedObserverEvents != total || dSnap.LastSeq != total || mSnap.DroppedObserverEvents != dSnap.DroppedEvents {
		t.Fatalf("conservation mismatch: admitted=%d mSnap=%+v dSnap=%+v", admitted.Load(), mSnap, dSnap)
	}
}

func TestObserverDispatcherCloseRacesAndConcurrentCallers(t *testing.T) {
	t.Run("CleanDrainAndConcurrentCallers", func(t *testing.T) {
		firstEntered := make(chan struct{})
		firstGate, releaseFirst := newReleaseGate(t)
		defer releaseFirst()
		closeMarked := make(chan struct{})

		obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
			if ev.Seq == 1 {
				close(firstEntered)
				<-firstGate
			}
		})
		d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{
			hooks: &observerTestHooks{
				afterCloseMarked: func() { close(closeMarked) },
			},
		})
		if err != nil {
			t.Fatalf("NewObserverDispatcher error: %v", err)
		}

		d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged})
		waitForSignal(t, firstEntered, "first event in callback")
		for range 4 {
			d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused})
		}

		const callers = 4
		errs := make(chan error, callers)
		// Launch first Close explicitly so afterCloseMarked fires, then launch concurrent callers.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			errs <- d.Close(ctx)
		}()
		waitForSignal(t, closeMarked, "Close owner marked closing")
		for range callers - 1 {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				errs <- d.Close(ctx)
			}()
		}

		releaseFirst()
		for i := range callers {
			if err := <-errs; err != nil {
				t.Fatalf("concurrent Close[%d] = %v, want nil", i, err)
			}
		}
		mustWaitDone(t, d.Done(), 2*time.Second)
		if len(obs.Events()) != 5 {
			t.Fatalf("expected 5 drained events, got %d", len(obs.Events()))
		}

		// Repeated Close with already-canceled context after completion returns cached nil.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := d.Close(canceledCtx); err != nil {
			t.Fatalf("repeated Close(canceled) = %v, want nil", err)
		}
	})

	t.Run("TimeoutRacingWorkerCompletionNoFalseStuck", func(t *testing.T) {
		firstEntered := make(chan struct{})
		firstGate, releaseFirst := newReleaseGate(t)
		defer releaseFirst()
		metrics := observe.NewPlaybackMetrics()
		var d *ObserverDispatcher
		obs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
			close(firstEntered)
			<-firstGate
		})
		var hookOnce sync.Once
		d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{
			Metrics: metrics,
			hooks: &observerTestHooks{
				beforeTimeoutCheck: func() {
					hookOnce.Do(func() {
						releaseFirst()
						<-d.Done()
					})
				},
			},
		})
		if err != nil {
			t.Fatalf("NewObserverDispatcher error: %v", err)
		}

		d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged})
		waitForSignal(t, firstEntered, "entered final callback")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := d.Close(canceledCtx); err != nil {
			t.Fatalf("Close racing worker completion = %v, want nil", err)
		}
		if snap := metrics.Snapshot(); snap.StuckObserverCallbacks != 0 || snap.DroppedObserverEvents != 0 {
			t.Fatalf("false stuck/drop recorded on clean finish race: %+v", snap)
		}
		if err := d.Close(context.Background()); err != nil {
			t.Fatalf("repeated Close = %v, want nil", err)
		}
	})

	t.Run("ConcurrentCallerShorterContextDoesNotAbortOwner", func(t *testing.T) {
		cbEntered := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()
		closeMarked := make(chan struct{})

		obs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
			close(cbEntered)
			<-cbGate
		})
		d, _ := NewObserverDispatcher(obs, ObserverDispatcherOptions{
			hooks: &observerTestHooks{
				afterCloseMarked: func() { close(closeMarked) },
			},
		})
		d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged})
		waitForSignal(t, cbEntered, "callback entered")

		ownerErrCh := make(chan error, 1)
		go func() {
			ownerCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ownerErrCh <- d.Close(ownerCtx)
		}()
		waitForSignal(t, closeMarked, "owner entered Close")

		// Second caller cancels immediately -> returns context.Canceled without aborting owner drain.
		shortCtx, cancelShort := context.WithCancel(context.Background())
		cancelShort()
		if err := d.Close(shortCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("short caller Close = %v, want context.Canceled", err)
		}
		if snap := d.Snapshot(); !snap.InCallback || snap.Closed {
			t.Fatalf("short caller aborted owner drain: %+v", snap)
		}

		releaseCB()
		if err := <-ownerErrCh; err != nil {
			t.Fatalf("owner Close = %v, want nil", err)
		}
		if err := d.Close(context.Background()); err != nil {
			t.Fatalf("post-owner repeated Close = %v, want nil", err)
		}
	})

	t.Run("ConcurrentCallerLongerContextWakesOnOwnerTimeout", func(t *testing.T) {
		cbEntered := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()
		closeMarked := make(chan struct{})
		allowOwnerTimeout := make(chan struct{})

		obs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
			close(cbEntered)
			<-cbGate
		})
		d, _ := NewObserverDispatcher(obs, ObserverDispatcherOptions{
			hooks: &observerTestHooks{
				afterCloseMarked:   func() { close(closeMarked) },
				beforeTimeoutCheck: func() { <-allowOwnerTimeout },
			},
		})
		d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged})
		waitForSignal(t, cbEntered, "callback entered")

		ownerCtx, cancelOwner := context.WithCancel(context.Background())
		ownerErrCh := make(chan error, 1)
		go func() {
			ownerErrCh <- d.Close(ownerCtx)
		}()
		waitForSignal(t, closeMarked, "owner entered Close")

		longBaseCtx, cancelLong := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancelLong()
		longCtx, longWaiting := newSignalDoneContext(longBaseCtx)
		longErrCh := make(chan error, 1)
		go func() {
			longErrCh <- d.Close(longCtx)
		}()
		waitForSignal(t, longWaiting, "longer concurrent Close entered waitCloseResult")

		cancelOwner()
		close(allowOwnerTimeout)

		err1 := <-ownerErrCh
		err2 := <-longErrCh
		if !errors.Is(err1, ErrObserverShutdownTimeout) {
			t.Fatalf("owner Close = %v, want ErrObserverShutdownTimeout", err1)
		}
		if err2 == nil || err1.Error() != err2.Error() {
			t.Fatalf("longer concurrent Close = %v, want %v", err2, err1)
		}
		releaseCB()
		mustWaitDone(t, d.Done(), 2*time.Second)
	})

	t.Run("CallbackPanicRacingCloseTimeout", func(t *testing.T) {
		metrics := observe.NewPlaybackMetrics()
		cbEntered := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()

		obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
			if ev.Generation == 1 {
				close(cbEntered)
				<-cbGate
				panic("late panic after Close timeout")
			}
		})
		d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics})
		if err != nil {
			t.Fatalf("NewObserverDispatcher error: %v", err)
		}

		if !d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged, Generation: 1}) {
			t.Fatal("Submit(1) failed")
		}
		waitForSignal(t, cbEntered, "worker entered callback before timeout")
		if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: 2}) {
			t.Fatal("Submit(2) failed")
		}

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		closeErr := d.Close(canceledCtx)
		if !errors.Is(closeErr, ErrObserverShutdownTimeout) {
			t.Fatalf("Close = %v, want ErrObserverShutdownTimeout", closeErr)
		}
		snapBefore := d.Snapshot()
		if !errors.Is(snapBefore.LastErr, ErrObserverShutdownTimeout) || snapBefore.DroppedEvents != 1 {
			t.Fatalf("unexpected snapshot on timeout: %+v", snapBefore)
		}

		releaseCB()
		mustWaitDone(t, d.Done(), 2*time.Second)

		snapAfter := d.Snapshot()
		if snapAfter.PanicCount != 1 {
			t.Fatalf("PanicCount = %d, want 1", snapAfter.PanicCount)
		}
		if !errors.Is(snapAfter.LastErr, ErrObserverShutdownTimeout) {
			t.Fatalf("LastErr = %v, want ErrObserverShutdownTimeout preserved after late panic", snapAfter.LastErr)
		}
		if mSnap := metrics.Snapshot(); mSnap.StuckObserverCallbacks != 1 || mSnap.DroppedObserverEvents != 1 {
			t.Fatalf("unexpected metrics after late panic: %+v", mSnap)
		}
		if len(obs.Events()) != 0 {
			t.Fatalf("expected neither panicking event 1 nor aborted event 2 recorded, got %+v", summarizeEvents(obs.Events()))
		}
		if repeatErr := d.Close(context.Background()); repeatErr == nil || repeatErr.Error() != closeErr.Error() {
			t.Fatalf("repeated Close = %v, want %v", repeatErr, closeErr)
		}
	})
}

type signalDoneContext struct {
	context.Context
	onDoneOnce sync.Once
	signaled   chan struct{}
}

func newSignalDoneContext(parent context.Context) (*signalDoneContext, <-chan struct{}) {
	ch := make(chan struct{})
	return &signalDoneContext{
		Context:  parent,
		signaled: ch,
	}, ch
}

func (c *signalDoneContext) Done() <-chan struct{} {
	c.onDoneOnce.Do(func() {
		close(c.signaled)
	})
	return c.Context.Done()
}

func TestObserverDispatcherShutdownDrainsQueuedEvents(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	firstEntered := make(chan struct{})
	firstGate, releaseFirst := newReleaseGate(t)
	defer releaseFirst()
	closeMarked := make(chan struct{})

	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Seq == 1 {
			close(firstEntered)
			<-firstGate
		}
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{
		Metrics: metrics,
		hooks: &observerTestHooks{
			afterCloseMarked: func() { close(closeMarked) },
		},
	})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged})
	waitForSignal(t, firstEntered, "first event in callback")
	for g := 2; g <= 10; g++ {
		if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(g)}) {
			t.Fatalf("Submit(%d) failed", g)
		}
	}

	closeErrCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		closeErrCh <- d.Close(ctx)
	}()
	waitForSignal(t, closeMarked, "Close closed admission")

	// Post-Close submissions must be rejected without advancing LastSeq or DroppedObserverEvents.
	if d.Submit(PlaybackEvent{Type: PlaybackEventTrackEnded}) {
		t.Fatal("Submit succeeded after Close started")
	}
	if snap := d.Snapshot(); snap.LastSeq != 10 || snap.DroppedEvents != 0 {
		t.Fatalf("post-Close Submit mutated LastSeq/DroppedEvents: %+v", snap)
	}

	releaseFirst()
	if err := <-closeErrCh; err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
	events := obs.Events()
	if len(events) != 10 {
		t.Fatalf("drained %d events, want 10", len(events))
	}
	if mSnap := metrics.Snapshot(); mSnap.DroppedObserverEvents != 0 || mSnap.StuckObserverCallbacks != 0 {
		t.Fatalf("metrics = %+v, want all zero", mSnap)
	}
}

func TestObserverDispatcherShutdownBlockedCallbackAndDeadline(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	cbEntered := make(chan struct{})
	ctxCanceled := make(chan struct{})
	cbGate, releaseCB := newReleaseGate(t)
	defer releaseCB()

	obs := newRecordingObserver(func(ctx context.Context, _ PlaybackEvent) {
		close(cbEntered)
		select {
		case <-ctx.Done():
			close(ctxCanceled)
		case <-cbGate:
			return
		}
		<-cbGate
	})
	d, err := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics})
	if err != nil {
		t.Fatalf("NewObserverDispatcher error: %v", err)
	}

	d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged, Generation: 1})
	waitForSignal(t, cbEntered, "worker entered non-cooperative callback")
	for g := 2; g <= 6; g++ {
		if !d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused, Generation: uint64(g)}) {
			t.Fatalf("Submit(%d) failed", g)
		}
	}

	closeCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- d.Close(closeCtx)
	}()
	cancel()

	err1 := <-errCh
	waitForSignal(t, ctxCanceled, "Close canceled observer context")
	if !errors.Is(err1, ErrObserverShutdownTimeout) {
		t.Fatalf("Close = %v, want ErrObserverShutdownTimeout", err1)
	}
	err2 := d.Close(context.Background())
	if err2 == nil || err1.Error() != err2.Error() {
		t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
	}

	mSnap := metrics.Snapshot()
	dSnap := d.Snapshot()
	if mSnap.StuckObserverCallbacks != 1 || mSnap.DroppedObserverEvents != 5 ||
		dSnap.DroppedEvents != 5 || dSnap.QueueLen != 0 {
		t.Fatalf("unexpected stuck/drop state: metrics=%+v snap=%+v", mSnap, dSnap)
	}

	releaseCB()
	mustWaitDone(t, d.Done(), 2*time.Second)

	events := obs.Events()
	if len(events) != 1 || events[0].Generation != 1 {
		t.Fatalf("expected aborted queued events never delivered; got %+v", events)
	}
}

func TestObserverDispatcherConcurrentSubmitAndShutdownExactMetrics(t *testing.T) {
	t.Run("DrainSuccess", func(t *testing.T) {
		metrics := observe.NewPlaybackMetrics()
		obs := newRecordingObserver(nil)
		d, _ := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics, QueueCapacity: 16})

		var admitted atomic.Uint64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 30 {
					if d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged}) {
						admitted.Add(1)
					}
				}
			}()
		}
		close(start)

		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := d.Close(closeCtx)
		wg.Wait()
		if err != nil {
			t.Fatalf("Close error: %v", err)
		}

		mSnap := metrics.Snapshot()
		dSnap := d.Snapshot()
		delivered := uint64(len(obs.Events()))
		if admitted.Load() != delivered || mSnap.DroppedObserverEvents != dSnap.DroppedEvents ||
			dSnap.LastSeq != admitted.Load()+dSnap.DroppedEvents || mSnap.StuckObserverCallbacks != 0 {
			t.Fatalf("conservation mismatch: admitted=%d delivered=%d mSnap=%+v dSnap=%+v",
				admitted.Load(), delivered, mSnap, dSnap)
		}
	})

	t.Run("StuckCallbackTimeout", func(t *testing.T) {
		metrics := observe.NewPlaybackMetrics()
		cbEntered := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()
		obs := newRecordingObserver(func(_ context.Context, _ PlaybackEvent) {
			close(cbEntered)
			<-cbGate
		})
		d, _ := NewObserverDispatcher(obs, ObserverDispatcherOptions{Metrics: metrics, QueueCapacity: 8})

		var admitted atomic.Uint64
		if d.Submit(PlaybackEvent{Type: PlaybackEventStateChanged}) {
			admitted.Add(1)
		}
		waitForSignal(t, cbEntered, "callback blocked")

		var wg sync.WaitGroup
		doneSub := make(chan struct{})
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if d.Submit(PlaybackEvent{Type: PlaybackEventTrackPaused}) {
						admitted.Add(1)
					}
				}
			}()
		}
		go func() {
			wg.Wait()
			close(doneSub)
		}()

		<-doneSub
		closeCtx, cancel := context.WithCancel(context.Background())
		cancel()
		err := d.Close(closeCtx)
		if !errors.Is(err, ErrObserverShutdownTimeout) {
			t.Fatalf("Close = %v, want ErrObserverShutdownTimeout", err)
		}
		releaseCB()
		mustWaitDone(t, d.Done(), 2*time.Second)

		mSnap := metrics.Snapshot()
		dSnap := d.Snapshot()
		delivered := uint64(len(obs.Events()))
		if delivered != 1 || mSnap.StuckObserverCallbacks != 1 || dSnap.LastSeq != 81 ||
			mSnap.DroppedObserverEvents != dSnap.DroppedEvents ||
			admitted.Load()+dSnap.LastSeq-admitted.Load() != 81 {
			t.Fatalf("mismatch: admitted=%d delivered=%d mSnap=%+v dSnap=%+v",
				admitted.Load(), delivered, mSnap, dSnap)
		}
		// Exact overflowDropped + undrainedOnTimeout conservation:
		// undrained = admitted - delivered, overflowDropped = LastSeq - admitted -> sum = LastSeq - delivered = 80.
		if mSnap.DroppedObserverEvents != dSnap.LastSeq-delivered {
			t.Fatalf("DroppedObserverEvents=%d, want LastSeq(%d)-delivered(%d)=%d",
				mSnap.DroppedObserverEvents, dSnap.LastSeq, delivered, dSnap.LastSeq-delivered)
		}
	})
}

func TestControllerObserverNotOnEventLoopAndNoLocksHeld(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	var ctrl *PlaybackController
	startedEntered := make(chan struct{})
	startedGate, releaseStarted := newReleaseGate(t)
	defer releaseStarted()
	var lockFailures atomic.Int32

	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Type == PlaybackEventTrackStarted {
			_ = ctrl.Snapshot()
			if !ctrl.mu.TryLock() {
				lockFailures.Add(1)
			} else {
				ctrl.mu.Unlock()
			}
			if !ctrl.snapMu.TryLock() {
				lockFailures.Add(1)
			} else {
				ctrl.snapMu.Unlock()
			}
			if !ctrl.openMu.TryLock() {
				lockFailures.Add(1)
			} else {
				ctrl.openMu.Unlock()
			}
			if !ctrl.sched.mu.TryLock() {
				lockFailures.Add(1)
			} else {
				ctrl.sched.mu.Unlock()
			}
			if !ctrl.observer.mu.TryLock() {
				lockFailures.Add(1)
			} else {
				ctrl.observer.mu.Unlock()
			}
			close(startedEntered)
			<-startedGate
		}
	})

	s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer rel1()
	prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		return s1, nil
	})
	var err error
	ctrl, err = NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Observer:  obs,
		Scheduler: newFakeTrackScheduler(),
		clock:     clk,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "lock-t1"}); err != nil {
		t.Fatalf("Play error: %v", err)
	}
	waitForSignal(t, r1, "track buffered")
	waitForSignal(t, startedEntered, "TrackStarted entered observer callback")

	// While observer callback stays blocked, controller event loop commands proceed freely.
	if err := ctrl.Pause(context.Background()); err != nil {
		t.Fatalf("Pause while observer blocked = %v", err)
	}
	if snap := ctrl.Snapshot(); snap.State != PlaybackPaused {
		t.Fatalf("State = %s, want paused", snap.State)
	}
	if err := ctrl.Resume(context.Background()); err != nil {
		t.Fatalf("Resume while observer blocked = %v", err)
	}

	releaseStarted()
	waitControllerClose(t, ctrl)

	if lockFailures.Load() != 0 {
		t.Fatalf("observer callback executed with %d lock(s) held", lockFailures.Load())
	}
}

func TestControllerObserverDropsDoNotAffectPlaybackOrScheduler(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	firstEntered := make(chan struct{})
	firstGate, releaseFirst := newReleaseGate(t)
	defer releaseFirst()

	var logMu sync.Mutex
	var trace []string
	var ctrl *PlaybackController

	sched := newFakeTrackScheduler(
		TrackDescriptor{TrackID: "q1"},
		TrackDescriptor{TrackID: "q2"},
	)
	sched.SetOnOnTrackEnded(func(_ context.Context, ev TrackEndEvent) (error, bool) {
		logMu.Lock()
		trace = append(trace, "sched:"+ev.Track.TrackID)
		logMu.Unlock()
		return nil, false
	})

	var firstOnce sync.Once
	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		firstOnce.Do(func() {
			close(firstEntered)
			<-firstGate
		})
		if ev.Type == PlaybackEventTrackEnded && ev.Track != nil {
			logMu.Lock()
			trace = append(trace, "obs:"+ev.Track.TrackID)
			logMu.Unlock()
		}
	})

	sHold, rHold, relHold := newGatedFakeTrackSource(t, []byte{0x99})
	defer relHold()
	sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer relQ1()
	sQ2, rQ2, relQ2 := newGatedFakeTrackSource(t, []byte{0x22})
	defer relQ2()

	prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
		switch trDesc.TrackID {
		case "hold":
			return sHold, nil
		case "q1":
			return sQ1, nil
		default:
			return sQ2, nil
		}
	})
	var err error
	ctrl, err = NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:   metrics,
		Observer:  obs,
		Scheduler: sched,
		clock:     clk,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "hold"}); err != nil {
		t.Fatalf("Play(hold) error: %v", err)
	}
	waitForSignal(t, rHold, "hold buffered")
	waitForSignal(t, firstEntered, "observer blocked on first event")

	// Generate >70 observer events while observer is blocked (capacity 64 overflows cleanly).
	for range 38 {
		if err := ctrl.Pause(context.Background()); err != nil {
			t.Fatalf("Pause error: %v", err)
		}
		if err := ctrl.Resume(context.Background()); err != nil {
			t.Fatalf("Resume error: %v", err)
		}
	}

	// Skip hold -> starts q1 -> skip q1 -> starts q2 -> stop q2.
	if err := ctrl.Skip(context.Background()); err != nil {
		t.Fatalf("Skip(->q1) error: %v", err)
	}
	waitForSignal(t, rQ1, "q1 buffered")
	if err := ctrl.Skip(context.Background()); err != nil {
		t.Fatalf("Skip(->q2) error: %v", err)
	}
	waitForSignal(t, rQ2, "q2 buffered")
	if err := ctrl.Stop(context.Background()); err != nil {
		t.Fatalf("Stop(q2) error: %v", err)
	}

	releaseFirst()
	waitControllerClose(t, ctrl)

	snap := ctrl.Snapshot()
	if snap.Metrics.DroppedObserverEvents == 0 {
		t.Fatalf("expected observer drops > 0, got %+v", snap.Metrics)
	}
	if snap.Metrics.TracksStarted != 3 || snap.Metrics.TracksSkipped != 2 || snap.Metrics.TracksStopped != 1 {
		t.Fatalf("unexpected playback metrics after observer overflow: %+v", snap.Metrics)
	}
	if sched.ReservedLen() != 0 || len(sched.QueueSnapshot()) != 0 {
		t.Fatalf("scheduler reservation/queue corrupted: res=%d q=%+v", sched.ReservedLen(), sched.QueueSnapshot())
	}
	hist := sched.HistorySnapshot()
	if len(hist) != 3 || hist[0].Track.TrackID != "hold" || hist[1].Track.TrackID != "q1" || hist[2].Track.TrackID != "q2" {
		t.Fatalf("unexpected scheduler history: %+v", hist)
	}
	// Verify OnTrackEnded("hold") executed before observer TrackEnded("hold") (when not dropped; check order in trace).
	logMu.Lock()
	trCopy := append([]string(nil), trace...)
	logMu.Unlock()
	if len(trCopy) < 3 || trCopy[0] != "sched:hold" {
		t.Fatalf("expected sched:hold first in trace, got %+v", trCopy)
	}
}

func TestControllerCloseOrderingWithBlockedObserver(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	cbEntered := make(chan struct{})
	ctxCanceled := make(chan struct{})
	cbGate, releaseCB := newReleaseGate(t)
	defer releaseCB()
	var cbOnce sync.Once

	obs := newRecordingObserver(func(ctx context.Context, _ PlaybackEvent) {
		cbOnce.Do(func() {
			close(cbEntered)
			select {
			case <-ctx.Done():
				close(ctxCanceled)
			case <-cbGate:
				return
			}
			<-cbGate
		})
	})

	sched := newFakeTrackScheduler()
	s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer rel1()
	prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		return s1, nil
	})
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:        metrics,
		Observer:       obs,
		Scheduler:      sched,
		CommandTimeout: 80 * time.Millisecond,
		clock:          clk,
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "active"}); err != nil {
		t.Fatalf("Play error: %v", err)
	}
	waitForSignal(t, r1, "active buffered")
	waitForSignal(t, cbEntered, "observer blocked")

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelClose()
	err1 := ctrl.Close(closeCtx)
	waitForSignal(t, ctxCanceled, "observer context canceled on Close timeout")

	if !errors.Is(err1, ErrObserverShutdownTimeout) {
		t.Fatalf("Close = %v, want ErrObserverShutdownTimeout", err1)
	}
	err2 := ctrl.Close(context.Background())
	if err2 == nil || err1.Error() != err2.Error() {
		t.Fatalf("repeated Close mismatch: err1=%v err2=%v", err1, err2)
	}

	// Sender, retirer, and scheduler must ALL be cleanly closed before observer timeout returned!
	select {
	case <-sender.Done():
	default:
		t.Fatal("expected AudioSender closed before observer timeout")
	}
	select {
	case <-ctrl.sched.done:
	default:
		t.Fatal("expected schedulerRunner closed before observer timeout")
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
		t.Fatalf("retirer not drained: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
	}
	if hist := sched.HistorySnapshot(); len(hist) != 1 || hist[0].Track.TrackID != "active" || hist[0].Reason != TrackEndDetached {
		t.Fatalf("expected active track finalized in scheduler despite blocked observer: %+v", hist)
	}
	if snap := ctrl.Snapshot(); snap.Metrics.StuckObserverCallbacks != 1 || !errors.Is(snap.LastObserverErr, ErrObserverShutdownTimeout) {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	releaseCB()
	mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)
}

func assertObserverEventSequence(t *testing.T, events []PlaybackEvent, want []struct {
	typ     PlaybackEventType
	trackID string
	reason  TrackEndReason
	state   PlaybackState
}) {
	t.Helper()
	if len(events) != len(want) {
		t.Fatalf("got %d events, want %d:\n got=%+v", len(events), len(want), summarizeEvents(events))
	}
	for i := range want {
		if i > 0 && events[i].Seq <= events[i-1].Seq {
			t.Fatalf("non-monotonic Seq at %d: %d <= %d", i, events[i].Seq, events[i-1].Seq)
		}
		if events[i].Type != want[i].typ {
			t.Fatalf("event[%d].Type = %s, want %s (all=%v)", i, events[i].Type, want[i].typ, summarizeEvents(events))
		}
		if want[i].trackID != "" {
			if events[i].Track == nil || events[i].Track.TrackID != want[i].trackID {
				t.Fatalf("event[%d].Track = %+v, want %q (all=%v)", i, events[i].Track, want[i].trackID, summarizeEvents(events))
			}
		}
		if want[i].reason != "" && events[i].EndReason != want[i].reason {
			t.Fatalf("event[%d].EndReason = %s, want %s (all=%v)", i, events[i].EndReason, want[i].reason, summarizeEvents(events))
		}
		if want[i].state != "" && events[i].State != want[i].state {
			t.Fatalf("event[%d].State = %s, want %s (all=%v)", i, events[i].State, want[i].state, summarizeEvents(events))
		}
	}
}

func summarizeEvents(events []PlaybackEvent) []string {
	out := make([]string, len(events))
	for i, ev := range events {
		tid := ""
		if ev.Track != nil {
			tid = ev.Track.TrackID
		}
		out[i] = string(ev.Type) + "(" + tid + ":" + string(ev.EndReason) + ":" + string(ev.State) + ")"
	}
	return out
}

type wantObserverEvent struct {
	typ     PlaybackEventType
	trackID string
	reason  TrackEndReason
	state   PlaybackState
}

func assertObserverEventPrefix(t *testing.T, events []PlaybackEvent, wantPrefix []wantObserverEvent, minLen int) {
	t.Helper()
	if len(events) < minLen || len(events) > len(wantPrefix) {
		t.Fatalf("got %d events, want between %d and %d:\n got=%+v", len(events), minLen, len(wantPrefix), summarizeEvents(events))
	}
	for i := range events {
		if i > 0 && events[i].Seq <= events[i-1].Seq {
			t.Fatalf("non-monotonic Seq at %d: %d <= %d", i, events[i].Seq, events[i-1].Seq)
		}
		w := wantPrefix[i]
		if events[i].Type != w.typ {
			t.Fatalf("event[%d].Type = %s, want %s (all=%v)", i, events[i].Type, w.typ, summarizeEvents(events))
		}
		if w.trackID != "" {
			if events[i].Track == nil || events[i].Track.TrackID != w.trackID {
				t.Fatalf("event[%d].Track = %+v, want %q (all=%v)", i, events[i].Track, w.trackID, summarizeEvents(events))
			}
		}
		if w.reason != "" && events[i].EndReason != w.reason {
			t.Fatalf("event[%d].EndReason = %s, want %s (all=%v)", i, events[i].EndReason, w.reason, summarizeEvents(events))
		}
		if w.state != "" && events[i].State != w.state {
			t.Fatalf("event[%d].State = %s, want %s (all=%v)", i, events[i].State, w.state, summarizeEvents(events))
		}
	}
}

func TestControllerLateShutdownCommitObserverVisibility(t *testing.T) {
	t.Run("DirectionA_PrecedingD1SkippedByQ1_CommitSucceeds", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return nil, false
		}

		sD1, rD1, relD1 := newGatedFakeTrackSource(t, []byte{0xD1})
		defer relD1()
		sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "D1" {
				return sD1, nil
			}
			return sQ1, nil
		})
		obs := newRecordingObserver(nil)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
			t.Fatalf("Play(D1) error: %v", err)
		}
		waitForSignal(t, rD1, "D1 buffered")

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(->Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, rQ1, "Q1 buffered")

		closeErrCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(ctx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseCommit()
		if err := <-closeErrCh; err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}

		assertObserverEventSequence(t, obs.Events(), []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "D1"},
			{typ: PlaybackEventTrackEnded, trackID: "D1", reason: TrackEndSkipped},
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "Q1"},
			{typ: PlaybackEventTrackEnded, trackID: "Q1", reason: TrackEndDetached},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
	})

	t.Run("DirectionB_OutcomesWithD2Replacement", func(t *testing.T) {
		for _, mode := range []string{"CommitSucceeds", "CommitStaleErr", "CommitNonStaleErr", "CommitPanic", "CommitUnresolvedTimeout"} {
			t.Run(mode, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				tr := newFakeTransport(clk)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())

				commitEntered := make(chan struct{})
				commitGate, releaseCommit := newReleaseGate(t)
				defer releaseCommit()
				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
				sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
					close(commitEntered)
					<-commitGate
					switch mode {
					case "CommitSucceeds":
						return nil, false
					case "CommitStaleErr":
						return ErrStaleReservation, true
					case "CommitNonStaleErr":
						return errors.New("commit failed"), true
					case "CommitPanic":
						panic("commit panic during shutdown")
					case "CommitUnresolvedTimeout":
						return nil, false
					}
					return nil, false
				}

				sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
				defer relQ1()
				sD2, rD2, relD2 := newGatedFakeTrackSource(t, []byte{0xD2})
				defer relD2()
				prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
					if trDesc.TrackID == "Q1" {
						return sQ1, nil
					}
					return sD2, nil
				})
				d2Started := make(chan struct{})
				var d2StartedOnce sync.Once
				playingSeen := make(chan struct{})
				var playingOnce sync.Once
				obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
					if ev.Type == PlaybackEventStateChanged && ev.State == PlaybackPlaying {
						playingOnce.Do(func() { close(playingSeen) })
					}
					if ev.Type == PlaybackEventTrackStarted && ev.Track != nil && ev.Track.TrackID == "D2" {
						d2StartedOnce.Do(func() { close(d2Started) })
					}
				})
				_ = playingSeen
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Observer:       obs,
					Scheduler:      sched,
					CommandTimeout: 60 * time.Millisecond,
					clock:          clk,
				})

				if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
					t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
				}
				waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
				waitForSignal(t, rQ1, "Q1 buffered")

				if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
					t.Fatalf("Play(D2) error: %v", err)
				}
				waitForSignal(t, rD2, "D2 buffered")
				waitForSignal(t, d2Started, "TrackStarted(D2) delivered before Close")

				if mode == "CommitUnresolvedTimeout" {
					closeCtx, cancelClose := context.WithTimeout(context.Background(), 40*time.Millisecond)
					defer cancelClose()
					closeErr := ctrl.Close(closeCtx)
					if !errors.Is(closeErr, ErrSchedulerShutdownTimeout) || !errors.Is(closeErr, ErrFinalizationFailed) {
						t.Fatalf("Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", closeErr)
					}
					mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)

					events := obs.Events()
					wantSeq := []wantObserverEvent{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventTrackStarted, trackID: "D2"},
						{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					}
					assertObserverEventPrefix(t, events, wantSeq, 3)
					snap := ctrl.Snapshot()
					if len(events) < len(wantSeq) {
						if !errors.Is(closeErr, ErrObserverShutdownTimeout) {
							t.Fatalf("truncated final events without ErrObserverShutdownTimeout: closeErr=%v events=%v", closeErr, summarizeEvents(events))
						}
						if snap.Metrics.DroppedObserverEvents != uint64(len(wantSeq)-len(events)) {
							t.Fatalf("DroppedObserverEvents = %d, want %d", snap.Metrics.DroppedObserverEvents, len(wantSeq)-len(events))
						}
					} else if errors.Is(closeErr, ErrObserverShutdownTimeout) || snap.Metrics.DroppedObserverEvents != 0 {
						t.Fatalf("unexpected observer timeout/drop despite full delivery: err=%v snap=%+v", closeErr, snap)
					}
					// Releasing commitGate later must not panic or emit late events.
					releaseCommit()
					mustWaitDone(t, ctrl.sched.done, 2*time.Second)
					if err := ctrl.Close(context.Background()); err == nil || err.Error() != closeErr.Error() {
						t.Fatalf("repeated Close mismatch: %v vs %v", err, closeErr)
					}
					if len(obs.Events()) != len(events) {
						t.Fatalf("late events submitted after Close: %+v", summarizeEvents(obs.Events()))
					}
					return
				}

				closeErrCh := make(chan error, 1)
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					closeErrCh <- ctrl.Close(closeCtx)
				}()
				mustWaitDone(t, ctrl.loopDone, 2*time.Second)
				releaseCommit()
				closeErr := <-closeErrCh

				switch mode {
				case "CommitSucceeds":
					if closeErr != nil {
						t.Fatalf("Close = %v, want nil", closeErr)
					}
					assertObserverEventSequence(t, obs.Events(), []struct {
						typ     PlaybackEventType
						trackID string
						reason  TrackEndReason
						state   PlaybackState
					}{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventTrackStarted, trackID: "D2"},
						{typ: PlaybackEventTrackStarted, trackID: "Q1"},
						{typ: PlaybackEventTrackEnded, trackID: "Q1", reason: TrackEndReplaced},
						{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					})
				case "CommitStaleErr", "CommitNonStaleErr":
					if closeErr != nil {
						t.Fatalf("Close = %v, want nil", closeErr)
					}
					assertObserverEventSequence(t, obs.Events(), []struct {
						typ     PlaybackEventType
						trackID string
						reason  TrackEndReason
						state   PlaybackState
					}{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventTrackStarted, trackID: "D2"},
						{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					})
				case "CommitPanic":
					if !errors.Is(closeErr, ErrSchedulerPanic) {
						t.Fatalf("Close = %v, want ErrSchedulerPanic", closeErr)
					}
					assertObserverEventSequence(t, obs.Events(), []struct {
						typ     PlaybackEventType
						trackID string
						reason  TrackEndReason
						state   PlaybackState
					}{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventTrackStarted, trackID: "D2"},
						{typ: PlaybackEventSchedulerFaulted},
						{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					})
				}
			})
		}
	})

	// MANDATORY REGRESSION TEST: CommitStart(Q1) returns nil (op.completed=true),
	// yet conditional OnTrackEnded(Q1) in runShutdownFinalizer blocks past Close(shortCtx)
	// while <-c.sched.done remains open. Neither TrackStarted(Q1) nor TrackEnded(Q1)
	// may be emitted prematurely; D2 (if present) and Closed must still be emitted;
	// releasing the blocked finalizer afterward must cause no panic, duplicate, or late submit.
	t.Run("CommitSucceededButShutdownFinalizerOnTrackEndedBlocked", func(t *testing.T) {
		for _, withD2 := range []bool{false, true} {
			name := "OnlyQ1"
			if withD2 {
				name = "WithCommittedD2"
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
				endEntered := make(chan struct{})
				endGate, releaseEnd := newReleaseGate(t)
				defer releaseEnd()

				sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
				sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
					close(commitEntered)
					<-commitGate
					return nil, false
				}
				var endOnce sync.Once
				sched.SetOnOnTrackEnded(func(_ context.Context, ev TrackEndEvent) (error, bool) {
					if ev.Track.TrackID == "Q1" {
						endOnce.Do(func() { close(endEntered) })
						<-endGate
					}
					return nil, false
				})

				sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
				defer relQ1()
				sD2, rD2, relD2 := newGatedFakeTrackSource(t, []byte{0xD2})
				defer relD2()
				prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
					if trDesc.TrackID == "Q1" {
						return sQ1, nil
					}
					return sD2, nil
				})
				playingSeen := make(chan struct{})
				var playingOnce sync.Once
				d2Started := make(chan struct{})
				var d2Once sync.Once
				obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
					if ev.Type == PlaybackEventStateChanged && ev.State == PlaybackPlaying {
						playingOnce.Do(func() { close(playingSeen) })
					}
					if ev.Type == PlaybackEventTrackStarted && ev.Track != nil && ev.Track.TrackID == "D2" {
						d2Once.Do(func() { close(d2Started) })
					}
				})
				ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
					Observer:       obs,
					Scheduler:      sched,
					CommandTimeout: 60 * time.Millisecond,
					clock:          clk,
				})

				if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
					t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
				}
				waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
				waitForSignal(t, rQ1, "Q1 buffered")
				waitForSignal(t, playingSeen, "StateChanged(Playing) delivered before Close")

				if withD2 {
					if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
						t.Fatalf("Play(D2) error: %v", err)
					}
					waitForSignal(t, rD2, "D2 buffered")
					waitForSignal(t, d2Started, "TrackStarted(D2) delivered before Close")
				}

				closeErrCh := make(chan error, 1)
				closeCtx, cancelClose := context.WithCancel(context.Background())
				go func() {
					closeErrCh <- ctrl.Close(closeCtx)
				}()
				mustWaitDone(t, ctrl.loopDone, 2*time.Second)

				// Let CommitStart(Q1) succeed (op.completed=true) and wait until runShutdownFinalizer blocks inside OnTrackEnded(Q1).
				releaseCommit()
				waitForSignal(t, endEntered, "runShutdownFinalizer entered OnTrackEnded(Q1)")

				// Verify op.completed == true while <-c.sched.done is still open!
				ctrl.sched.mu.Lock()
				opCompleted := ctrl.shutdownCommitPlan != nil && ctrl.shutdownCommitPlan.op.completed
				ctrl.sched.mu.Unlock()
				if !opCompleted {
					t.Fatal("expected CommitStart(Q1) op.completed == true before Close deadline")
				}
				select {
				case <-ctrl.sched.done:
					t.Fatal("expected ctrl.sched.done still open while finalizer OnTrackEnded blocks")
				default:
				}

				// Trigger Close deadline while finalizer OnTrackEnded(Q1) is still blocked.
				cancelClose()
				closeErr := <-closeErrCh
				if !errors.Is(closeErr, ErrSchedulerShutdownTimeout) || !errors.Is(closeErr, ErrFinalizationFailed) {
					t.Fatalf("Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed", closeErr)
				}
				mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)

				eventsBeforeRelease := obs.Events()
				var wantSeq []wantObserverEvent
				minLen := 2
				if withD2 {
					minLen = 3
					wantSeq = []wantObserverEvent{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventTrackStarted, trackID: "D2"},
						{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					}
				} else {
					wantSeq = []wantObserverEvent{
						{typ: PlaybackEventStateChanged, state: PlaybackOpening},
						{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
						{typ: PlaybackEventStateChanged, state: PlaybackClosed},
					}
				}
				assertObserverEventPrefix(t, eventsBeforeRelease, wantSeq, minLen)
				snap := ctrl.Snapshot()
				if len(eventsBeforeRelease) < len(wantSeq) {
					if !errors.Is(closeErr, ErrObserverShutdownTimeout) {
						t.Fatalf("truncated final events without ErrObserverShutdownTimeout: closeErr=%v events=%v", closeErr, summarizeEvents(eventsBeforeRelease))
					}
					if snap.Metrics.DroppedObserverEvents != uint64(len(wantSeq)-len(eventsBeforeRelease)) {
						t.Fatalf("DroppedObserverEvents = %d, want %d", snap.Metrics.DroppedObserverEvents, len(wantSeq)-len(eventsBeforeRelease))
					}
				} else if errors.Is(closeErr, ErrObserverShutdownTimeout) || snap.Metrics.DroppedObserverEvents != 0 {
					t.Fatalf("unexpected observer timeout/drop despite full delivery: err=%v snap=%+v", closeErr, snap)
				}

				// Releasing the blocked finalizer afterward must cause zero panic, duplicate, or late observer events.
				releaseEnd()
				mustWaitDone(t, ctrl.sched.done, 2*time.Second)
				err2 := ctrl.Close(context.Background())
				if err2 == nil || err2.Error() != closeErr.Error() {
					t.Fatalf("repeated Close mismatch: %v vs %v", err2, closeErr)
				}
				if len(obs.Events()) != len(eventsBeforeRelease) {
					t.Fatalf("unexpected late/duplicate observer events after finalizer unblocked: %+v", summarizeEvents(obs.Events()))
				}
			})
		}
	})
}

func TestControllerCloseStrictCallerDeadlineSemantics(t *testing.T) {
	t.Run("ExpiredCtxHonoredWithoutCommandTimeoutDelay", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		d1Started := make(chan struct{})
		var d1Once sync.Once
		endEntered := make(chan struct{})
		obsCtxCanceled := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()

		obs := newRecordingObserver(func(ctx context.Context, ev PlaybackEvent) {
			if ev.Type == PlaybackEventTrackStarted && ev.Track != nil && ev.Track.TrackID == "D1" {
				d1Once.Do(func() { close(d1Started) })
				return
			}
			if ev.Type == PlaybackEventTrackEnded && ev.Track != nil && ev.Track.TrackID == "D1" {
				close(endEntered)
				select {
				case <-ctx.Done():
					close(obsCtxCanceled)
				case <-cbGate:
					return
				}
				<-cbGate
			}
		})

		s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0xD1})
		defer rel1()
		openEntered := make(chan struct{})
		openGate, releaseOpen := newReleaseGate(t)
		defer releaseOpen()

		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "D1" {
				return s1, nil
			}
			close(openEntered)
			<-openGate
			return nil, context.Canceled
		})

		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			CommandTimeout: 5 * time.Second,
			OpenTimeout:    5 * time.Second,
			clock:          clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
			t.Fatalf("Play(D1) error: %v", err)
		}
		waitForSignal(t, r1, "D1 buffered")
		waitForSignal(t, d1Started, "TrackStarted(D1) delivered")

		playErrCh := make(chan error, 1)
		go func() {
			playErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2-stuck"})
		}()
		waitForSignal(t, openEntered, "D2 provider Open blocked")

		closeCtx, cancelClose := context.WithCancel(context.Background())
		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- ctrl.Close(closeCtx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		waitForSignal(t, endEntered, "observer blocked on TrackEnded(D1)")

		// Canceling caller context while waitOpenWorkers is blocked must NOT trigger a 5s CommandTimeout observer wait.
		cancelClose()
		waitForSignal(t, obsCtxCanceled, "observer ctx canceled immediately without CommandTimeout delay")
		closeErr := <-closeErrCh

		if !errors.Is(closeErr, ErrProviderOpenTimeout) || !errors.Is(closeErr, ErrObserverShutdownTimeout) {
			t.Fatalf("Close = %v, want ErrProviderOpenTimeout + ErrObserverShutdownTimeout", closeErr)
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.StuckObserverCallbacks != 1 || snap.Metrics.DroppedObserverEvents != 1 {
			t.Fatalf("metrics = %+v, want StuckObserverCallbacks=1 DroppedObserverEvents=1", snap.Metrics)
		}
		for _, ev := range obs.Events() {
			if ev.Type == PlaybackEventStateChanged && ev.State == PlaybackClosed {
				t.Fatalf("StateChanged(Closed) should have been dropped on expired ctx, got %+v", summarizeEvents(obs.Events()))
			}
		}

		releaseCB()
		releaseOpen()
		mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)
		if playErr := <-playErrCh; !errors.Is(playErr, ErrControllerClosed) {
			t.Fatalf("Play(D2-stuck) = %v, want ErrControllerClosed", playErr)
		}
		if repErr := ctrl.Close(context.Background()); repErr == nil || repErr.Error() != closeErr.Error() {
			t.Fatalf("repeated Close mismatch: %v vs %v", repErr, closeErr)
		}
	})

	t.Run("CallbackBlockingAfterReconcileCannotExtendExpiredCtx", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return nil, false
		}

		d2Started := make(chan struct{})
		var d2Once sync.Once
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()
		obs := newRecordingObserver(func(ctx context.Context, ev PlaybackEvent) {
			if ev.Type == PlaybackEventTrackStarted && ev.Track != nil && ev.Track.TrackID == "D2" {
				d2Once.Do(func() { close(d2Started) })
				return
			}
			if (ev.Type == PlaybackEventTrackEnded && ev.Track != nil && ev.Track.TrackID == "D2") ||
				(ev.Type == PlaybackEventStateChanged && ev.State == PlaybackClosed) {
				// Non-cooperative block until Close expires or cbGate opens.
				select {
				case <-ctx.Done():
					<-cbGate
				case <-cbGate:
				}
			}
		})

		sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		sD2, rD2, relD2 := newGatedFakeTrackSource(t, []byte{0xD2})
		defer relD2()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "Q1" {
				return sQ1, nil
			}
			return sD2, nil
		})

		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, rQ1, "Q1 buffered")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
			t.Fatalf("Play(D2) error: %v", err)
		}
		waitForSignal(t, rD2, "D2 buffered")
		waitForSignal(t, d2Started, "TrackStarted(D2) delivered (InCallback == false)")

		closeCtx, cancelClose := context.WithCancel(context.Background())
		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- ctrl.Close(closeCtx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)

		// Exhaust closeCtx inside sched.Close; reconcileShutdownCommitObserverPlan then submits final events.
		// Even with InCallback == false prior to reconcile, Close MUST return immediately without opening cbGate.
		cancelClose()
		closeErr := <-closeErrCh
		if !errors.Is(closeErr, ErrSchedulerShutdownTimeout) || !errors.Is(closeErr, ErrFinalizationFailed) || !errors.Is(closeErr, ErrObserverShutdownTimeout) {
			t.Fatalf("Close = %v, want ErrSchedulerShutdownTimeout + ErrFinalizationFailed + ErrObserverShutdownTimeout", closeErr)
		}
		for _, ev := range obs.Events() {
			if (ev.Type == PlaybackEventTrackStarted || ev.Type == PlaybackEventTrackEnded) &&
				ev.Track != nil && ev.Track.TrackID == "Q1" {
				t.Fatalf("unexpected Q1 %s event while sched.done open: %+v", ev.Type, ev)
			}
		}

		releaseCB()
		releaseCommit()
		mustWaitDone(t, ctrl.sched.done, 2*time.Second)
		mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)
	})

	t.Run("QueuedFinalEventsDroppedOnExpiredCtx", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		cbEntered := make(chan struct{})
		obsCtxCanceled := make(chan struct{})
		cbGate, releaseCB := newReleaseGate(t)
		defer releaseCB()
		var cbOnce sync.Once

		obs := newRecordingObserver(func(ctx context.Context, _ PlaybackEvent) {
			cbOnce.Do(func() {
				close(cbEntered)
				select {
				case <-ctx.Done():
					close(obsCtxCanceled)
				case <-cbGate:
					return
				}
				<-cbGate
			})
		})

		s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer: obs,
			clock:    clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D1"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, r1, "D1 buffered")
		waitForSignal(t, cbEntered, "observer blocked on initial event")
		if err := ctrl.Pause(context.Background()); err != nil {
			t.Fatalf("Pause error: %v", err)
		}

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		closeErr := ctrl.Close(canceledCtx)
		waitForSignal(t, obsCtxCanceled, "observer context canceled on expired Close")
		if !errors.Is(closeErr, ErrObserverShutdownTimeout) {
			t.Fatalf("Close = %v, want ErrObserverShutdownTimeout", closeErr)
		}

		releaseCB()
		mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)

		// Play submitted [Opening, Playing, TrackStarted(D1)], Pause [StateChanged(Paused), TrackPaused], Close [TrackEnded, StateChanged(Closed)] -> 7 total, only 1 delivered.
		events := obs.Events()
		if len(events) != 1 {
			t.Fatalf("expected only initial blocked event delivered, got %+v", summarizeEvents(events))
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.StuckObserverCallbacks != 1 || snap.Metrics.DroppedObserverEvents != 6 {
			t.Fatalf("metrics = %+v, want Stuck=1 Dropped=6", snap.Metrics)
		}
	})

	t.Run("HealthyObserverDrainsNormallyWithValidCtx", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		obs := newRecordingObserver(nil)
		s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer rel1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return s1, nil
		})
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer: obs,
			clock:    clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "healthy"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, r1, "healthy buffered")
		waitControllerClose(t, ctrl)
		mustWaitDone(t, ctrl.observer.Done(), 2*time.Second)

		snap := ctrl.Snapshot()
		if snap.Metrics.DroppedObserverEvents != 0 || snap.Metrics.StuckObserverCallbacks != 0 {
			t.Fatalf("metrics = %+v, want zero drops/stuck", snap.Metrics)
		}
		assertObserverEventSequence(t, obs.Events(), []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "healthy"},
			{typ: PlaybackEventTrackEnded, trackID: "healthy", reason: TrackEndDetached},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
	})
}

func TestControllerSenderFailureObserverEventDeduplicated(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	obs := newRecordingObserver(nil)
	s1, r1, rel1 := newGatedFakeTrackSource(t, []byte{0x11})
	defer rel1()
	prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		return s1, nil
	})
	senderDoneHandled := make(chan struct{})
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Observer: obs,
		clock:    clk,
		hooks: &controllerTestHooks{
			afterSenderDone: func() { close(senderDoneHandled) },
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"}); err != nil {
		t.Fatalf("Play error: %v", err)
	}
	waitForSignal(t, r1, "t1 buffered")

	if err := sender.Close(); err != nil {
		t.Fatalf("sender.Close error: %v", err)
	}
	waitForSignal(t, senderDoneHandled, "controller handled terminal sender failure")

	for i := range 2 {
		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Stop[%d] = %v, want ErrSenderClosed", i, err)
		}
		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Skip[%d] = %v, want ErrSenderClosed", i, err)
		}
	}
	if snap := ctrl.Snapshot(); !snap.SenderFailed || snap.State != PlaybackIdle {
		t.Fatalf("unexpected snapshot after sender failure: %+v", snap)
	}

	waitControllerClose(t, ctrl)

	events := obs.Events()
	senderFailedCount := 0
	t1EndedIdx := -1
	senderFailedIdx := -1
	for i, ev := range events {
		if ev.Type == PlaybackEventTrackEnded && ev.Track != nil && ev.Track.TrackID == "t1" && ev.EndReason == TrackEndDetached {
			t1EndedIdx = i
		}
		if ev.Type == PlaybackEventSenderFailed {
			senderFailedCount++
			senderFailedIdx = i
			if ev.Err == nil {
				t.Fatalf("PlaybackEventSenderFailed missing non-nil Err: %+v", ev)
			}
		}
	}
	if senderFailedCount != 1 {
		t.Fatalf("PlaybackEventSenderFailed emitted %d times, want exactly 1 (events=%v)", senderFailedCount, summarizeEvents(events))
	}
	if t1EndedIdx < 0 || senderFailedIdx <= t1EndedIdx {
		t.Fatalf("expected TrackEnded(t1, Detached) before SenderFailed, got t1Ended=%d senderFailed=%d (%v)", t1EndedIdx, senderFailedIdx, summarizeEvents(events))
	}
	if last := events[len(events)-1]; last.Type != PlaybackEventStateChanged || last.State != PlaybackClosed {
		t.Fatalf("expected StateChanged(Closed) last, got %+v", last)
	}
}

func TestControllerShutdownFinalizerSchedulerFaultReporting(t *testing.T) {
	t.Run("CommitSuccess_OnTrackEndedPanics", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return nil, false
		}
		sched.SetOnOnTrackEnded(func(_ context.Context, ev TrackEndEvent) (error, bool) {
			if ev.Track.TrackID == "Q1" {
				panic("OnTrackEnded panic during shutdown finalizer")
			}
			return nil, false
		})

		sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return sQ1, nil
		})
		obs := newRecordingObserver(nil)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, rQ1, "Q1 buffered")

		closeErrCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(ctx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseCommit()
		closeErr := <-closeErrCh
		if !errors.Is(closeErr, ErrFinalizationFailed) || !errors.Is(closeErr, ErrSchedulerPanic) {
			t.Fatalf("Close = %v, want ErrFinalizationFailed + ErrSchedulerPanic", closeErr)
		}

		events := obs.Events()
		assertObserverEventSequence(t, events, []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "Q1"},
			{typ: PlaybackEventTrackEnded, trackID: "Q1", reason: TrackEndDetached},
			{typ: PlaybackEventSchedulerFaulted},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
		if faultEv := events[4]; !errors.Is(faultEv.Err, ErrSchedulerPanic) || !errors.Is(faultEv.Err, ErrFinalizationFailed) {
			t.Fatalf("SchedulerFaulted.Err = %v, want ErrFinalizationFailed + ErrSchedulerPanic", faultEv.Err)
		}
	})

	t.Run("CommitError_AbortStartSucceeds_OnTrackEndedPanics", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return errors.New("non-stale commit failure"), true
		}
		sched.SetOnOnTrackEnded(func(_ context.Context, ev TrackEndEvent) (error, bool) {
			if ev.Track.TrackID == "D2" {
				panic("OnTrackEnded(D2) panic after AbortStart(Q1) succeeded")
			}
			return nil, false
		})

		sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		sD2, rD2, relD2 := newGatedFakeTrackSource(t, []byte{0xD2})
		defer relD2()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "Q1" {
				return sQ1, nil
			}
			return sD2, nil
		})
		obs := newRecordingObserver(nil)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, rQ1, "Q1 buffered")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
			t.Fatalf("Play(D2) error: %v", err)
		}
		waitForSignal(t, rD2, "D2 buffered")

		closeErrCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(ctx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseCommit()
		closeErr := <-closeErrCh
		if !errors.Is(closeErr, ErrFinalizationFailed) || !errors.Is(closeErr, ErrSchedulerPanic) {
			t.Fatalf("Close = %v, want ErrFinalizationFailed + ErrSchedulerPanic", closeErr)
		}

		events := obs.Events()
		assertObserverEventSequence(t, events, []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "D2"},
			{typ: PlaybackEventSchedulerFaulted},
			{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
		if faultEv := events[3]; !errors.Is(faultEv.Err, ErrSchedulerPanic) || !errors.Is(faultEv.Err, ErrFinalizationFailed) {
			t.Fatalf("SchedulerFaulted.Err = %v, want ErrFinalizationFailed + ErrSchedulerPanic", faultEv.Err)
		}
	})

	t.Run("CommitError_AbortStartNonPanicError_NoFalseFault", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		commitEntered := make(chan struct{})
		commitGate, releaseCommit := newReleaseGate(t)
		defer releaseCommit()
		abortErr := errors.New("abort non-panic failure")
		sched := newFakeTrackScheduler(TrackDescriptor{TrackID: "Q1"})
		sched.onCommitStart = func(_ context.Context, _ ReservationID) (error, bool) {
			close(commitEntered)
			<-commitGate
			return errors.New("commit non-stale error"), true
		}
		sched.onAbortStart = func(_ context.Context, _ ReservationID) (error, bool) {
			return abortErr, true
		}

		sQ1, rQ1, relQ1 := newGatedFakeTrackSource(t, []byte{0x11})
		defer relQ1()
		sD2, rD2, relD2 := newGatedFakeTrackSource(t, []byte{0xD2})
		defer relD2()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "Q1" {
				return sQ1, nil
			}
			return sD2, nil
		})
		obs := newRecordingObserver(nil)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:       obs,
			Scheduler:      sched,
			CommandTimeout: 60 * time.Millisecond,
			clock:          clk,
		})

		if err := ctrl.Skip(context.Background()); !errors.Is(err, ErrSchedulerTimeout) {
			t.Fatalf("Skip(Q1) = %v, want ErrSchedulerTimeout", err)
		}
		waitForSignal(t, commitEntered, "CommitStart(Q1) entered")
		waitForSignal(t, rQ1, "Q1 buffered")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D2"}); err != nil {
			t.Fatalf("Play(D2) error: %v", err)
		}
		waitForSignal(t, rD2, "D2 buffered")

		closeErrCh := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeErrCh <- ctrl.Close(ctx)
		}()
		mustWaitDone(t, ctrl.loopDone, 2*time.Second)
		releaseCommit()
		closeErr := <-closeErrCh
		if !errors.Is(closeErr, abortErr) {
			t.Fatalf("Close = %v, want abortErr", closeErr)
		}

		assertObserverEventSequence(t, obs.Events(), []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "D2"},
			{typ: PlaybackEventTrackEnded, trackID: "D2", reason: TrackEndDetached},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
	})
}

func TestControllerTrackOpenFailedObserverEvent(t *testing.T) {
	t.Run("DirectPlayOpenFailure", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		openErr := errors.New("boom open failed")
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return nil, openErr
		})
		obs := newRecordingObserver(nil)
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer: obs,
			clock:    clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "fail-direct"}); !errors.Is(err, openErr) {
			t.Fatalf("Play = %v, want %v", err, openErr)
		}
		waitControllerClose(t, ctrl)

		events := obs.Events()
		assertObserverEventSequence(t, events, []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackIdle},
			{typ: PlaybackEventTrackOpenFailed, trackID: "fail-direct", state: PlaybackIdle},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
		if ev := events[2]; ev.Generation == 0 || ev.ReservationID != 0 || !errors.Is(ev.Err, openErr) {
			t.Fatalf("unexpected TrackOpenFailed payload: %+v", ev)
		}
	})

	t.Run("QueuedSkipOpenFailureAndAdvance", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		openErr := errors.New("queued open failed")
		sGood, rGood, relGood := newGatedFakeTrackSource(t, []byte{0x22})
		defer relGood()
		prov := newFakeTrackProvider(func(_ context.Context, trDesc TrackDescriptor) (audio.TrackSource, error) {
			if trDesc.TrackID == "bad-q1" {
				return nil, openErr
			}
			return sGood, nil
		})
		sched := newFakeTrackScheduler(
			TrackDescriptor{TrackID: "bad-q1"},
			TrackDescriptor{TrackID: "good-q2"},
		)
		obs := newRecordingObserver(nil)
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Observer:  obs,
			Scheduler: sched,
			clock:     clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController error: %v", err)
		}

		if err := ctrl.Skip(context.Background()); err != nil {
			t.Fatalf("Skip error: %v", err)
		}
		waitForSignal(t, rGood, "good-q2 buffered")
		waitControllerClose(t, ctrl)

		events := obs.Events()
		assertObserverEventSequence(t, events, []struct {
			typ     PlaybackEventType
			trackID string
			reason  TrackEndReason
			state   PlaybackState
		}{
			{typ: PlaybackEventStateChanged, state: PlaybackOpening},
			{typ: PlaybackEventTrackOpenFailed, trackID: "bad-q1", state: PlaybackOpening},
			{typ: PlaybackEventStateChanged, state: PlaybackPlaying},
			{typ: PlaybackEventTrackStarted, trackID: "good-q2"},
			{typ: PlaybackEventTrackEnded, trackID: "good-q2", reason: TrackEndDetached},
			{typ: PlaybackEventStateChanged, state: PlaybackClosed},
		})
		if ev := events[1]; ev.Generation == 0 || ev.ReservationID == 0 || !errors.Is(ev.Err, openErr) {
			t.Fatalf("unexpected queued TrackOpenFailed payload: %+v", ev)
		}
	})
}
