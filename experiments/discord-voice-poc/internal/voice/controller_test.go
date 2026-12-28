package voice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

type fakeTrackProvider struct {
	mu     sync.Mutex
	onOpen func(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error)
	calls  atomic.Int32
}

func newFakeTrackProvider(fn func(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error)) *fakeTrackProvider {
	return &fakeTrackProvider{onOpen: fn}
}

func (p *fakeTrackProvider) Open(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error) {
	p.calls.Add(1)
	p.mu.Lock()
	fn := p.onOpen
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, track)
	}
	return newFakeTrackSource(), nil
}

func (p *fakeTrackProvider) CallCount() int32 {
	return p.calls.Load()
}

// newBufferedFiniteFakeSource returns a TrackSource emitting steps then io.EOF,
// and closes ready once all steps have been enqueued and EOF is closed.
func newBufferedFiniteFakeSource(t *testing.T, steps ...sourceStep) (*fakeTrackSource, <-chan struct{}) {
	t.Helper()
	src := newFakeTrackSource(steps...)
	return src, src.closeCh
}

// newGatedFakeTrackSource creates a cooperative TrackSource that buffers all frames,
// closes ready once every frame is queued into TrackStream, and holds on gate until release or cancel.
func newGatedFakeTrackSource(t *testing.T, frames ...[]byte) (*fakeTrackSource, <-chan struct{}, func()) {
	t.Helper()
	ready := make(chan struct{})
	gate, release := newReleaseGate(t)
	var readyOnce sync.Once
	var idx atomic.Int32
	src := newFakeTrackSource()
	src.onNext = func(ctx context.Context) ([]byte, error) {
		i := int(idx.Add(1)) - 1
		if i < len(frames) {
			return frames[i], nil
		}
		readyOnce.Do(func() { close(ready) })
		select {
		case <-gate:
			return nil, io.EOF
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return src, ready, release
}

func stepUntilWrites(t *testing.T, s *AudioSender, tr *fakeTransport, clk *fakeClock, wantWrites int) {
	t.Helper()
	// Wait until Tick 0 (if just started from idle) has completed and parked for the next tick.
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	maxSteps := wantWrites + 6
	for steps := 0; len(tr.OpusFrames()) < wantWrites; steps++ {
		if steps >= maxSteps {
			t.Fatalf("exceeded %d clock steps waiting for %d opus writes (got %d)", maxSteps, wantWrites, len(tr.OpusFrames()))
		}
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		before := len(tr.OpusFrames())
		clk.Advance(DefaultFrameInterval)
		// Synchronize on the exact write triggered by this tick so we never re-check
		// len(tr.OpusFrames()) and call waitParkedOrDone after the final tick goes idle.
		tr.WaitWrites(t, before+1, 2*time.Second)
	}
}

func waitControllerTrackIdle(t *testing.T, s *AudioSender, tr *fakeTransport, clk *fakeClock, wantWrites int) {
	t.Helper()
	stepUntilWrites(t, s, tr, clk, wantWrites)
	// Active stream is already detached/ended by Silence 5; Pause acts as a no-op
	// barrier ensuring SpeakingFlagNone finished before returning.
	if err := s.Pause(context.Background()); err != nil {
		t.Fatalf("sync Pause barrier error: %v", err)
	}
}

func mustCloseController(t *testing.T, c *PlaybackController) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Close(ctx); err != nil {
		t.Fatalf("Controller.Close error: %v", err)
	}
}

func waitForSignal(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", label)
	}
}

func TestControllerValidationAndLifecycle(t *testing.T) {
	tr := newFakeTransport(nil)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	prov := newFakeTrackProvider(nil)

	legacySender, err := NewAudioSender(newFakeFrameSource(), tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	defer legacySender.Stop()

	persistentSender, err := NewPersistentAudioSender(tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewPersistentAudioSender error: %v", err)
	}
	defer persistentSender.Close()

	if _, err := NewPlaybackController(nil, retirer, prov, ControllerOptions{}); !errors.Is(err, ErrNilAudioSender) {
		t.Fatalf("nil sender err = %v, want ErrNilAudioSender", err)
	}
	if _, err := NewPlaybackController(legacySender, retirer, prov, ControllerOptions{}); !errors.Is(err, ErrNotPersistentSender) {
		t.Fatalf("legacy sender err = %v, want ErrNotPersistentSender", err)
	}
	if _, err := NewPlaybackController(persistentSender, nil, prov, ControllerOptions{}); !errors.Is(err, ErrNilStreamRetirer) {
		t.Fatalf("nil retirer err = %v, want ErrNilStreamRetirer", err)
	}
	if _, err := NewPlaybackController(persistentSender, retirer, nil, ControllerOptions{}); !errors.Is(err, ErrNilTrackProvider) {
		t.Fatalf("nil provider err = %v, want ErrNilTrackProvider", err)
	}

	for i, opts := range []ControllerOptions{
		{TrackBufferFrames: -1},
		{OpenTimeout: -time.Millisecond},
		{CommandTimeout: -time.Millisecond},
		{MaxStuckProviderCalls: -1},
	} {
		if _, err := NewPlaybackController(persistentSender, retirer, prov, opts); err == nil {
			t.Fatalf("case %d: expected invalid option error", i)
		}
	}

	if err := persistentSender.Start(context.Background()); err != nil {
		t.Fatalf("sender.Start error: %v", err)
	}

	ctrl, err := NewPlaybackController(persistentSender, retirer, prov, ControllerOptions{})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{}); !errors.Is(err, ErrInvalidTrackID) {
		t.Fatalf("Play(empty TrackID) = %v, want ErrInvalidTrackID", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = ctrl.Close(context.Background())
		}(i)
	}
	wg.Wait()
	for i, cerr := range errs {
		if cerr != nil {
			t.Fatalf("Close[%d] = %v, want nil", i, cerr)
		}
	}
	mustWaitDone(t, ctrl.Done(), time.Second)

	canceledCtx, cancelAfterClose := context.WithCancel(context.Background())
	cancelAfterClose()
	if err := ctrl.Close(canceledCtx); err != nil {
		t.Fatalf("post-completion Close(canceledCtx) = %v, want nil", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"}); !errors.Is(err, ErrControllerClosed) {
		t.Fatalf("Play after Close = %v, want ErrControllerClosed", err)
	}
	if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrControllerClosed) {
		t.Fatalf("Stop after Close = %v, want ErrControllerClosed", err)
	}
	if err := ctrl.Pause(context.Background()); !errors.Is(err, ErrControllerClosed) {
		t.Fatalf("Pause after Close = %v, want ErrControllerClosed", err)
	}
	if err := ctrl.Resume(context.Background()); !errors.Is(err, ErrControllerClosed) {
		t.Fatalf("Resume after Close = %v, want ErrControllerClosed", err)
	}
	if snap := ctrl.Snapshot(); snap.State != PlaybackClosed {
		t.Fatalf("Snapshot.State = %q, want PlaybackClosed", snap.State)
	}
}

func TestControllerInitialPlayAndNaturalCompletion(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	completionHandled := make(chan struct{}, 4)
	src1, ready1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}}, sourceStep{frame: []byte{0x12}})
	src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x21}}, sourceStep{frame: []byte{0x22}})
	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		switch track.TrackID {
		case "trk-1":
			return src1, nil
		case "trk-2":
			return src2, nil
		default:
			return nil, errors.New("unexpected track")
		}
	})

	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   clk,
		hooks: &controllerTestHooks{
			afterCompletionHandled: func() { completionHandled <- struct{}{} },
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}
	defer mustCloseController(t, ctrl)

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-1", Title: "One"}); err != nil {
		t.Fatalf("Play(1) error: %v", err)
	}
	snap := ctrl.Snapshot()
	if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "trk-1" {
		t.Fatalf("unexpected playing snapshot: %+v", snap)
	}

	mustWaitDone(t, ready1, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 7)
	waitForSignal(t, completionHandled, "track 1 completion")

	snap = ctrl.Snapshot()
	if snap.State != PlaybackIdle || snap.ActiveTrack != nil || snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 {
		t.Fatalf("post-EOF snapshot mismatch: %+v", snap)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-2", Title: "Two"}); err != nil {
		t.Fatalf("Play(2) error: %v", err)
	}
	mustWaitDone(t, ready2, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 14)
	waitForSignal(t, completionHandled, "track 2 completion")

	mustCloseController(t, ctrl)

	var active [][]byte
	for _, f := range tr.OpusFrames() {
		if !bytes.Equal(f, discordSilenceFrame()) {
			active = append(active, f)
		}
	}
	want := [][]byte{{0x11}, {0x12}, {0x21}, {0x22}}
	if len(active) != len(want) {
		t.Fatalf("active frames = %x, want %x", active, want)
	}
	for i := range want {
		if !bytes.Equal(active[i], want[i]) {
			t.Fatalf("frame[%d] = %x, want %x", i, active[i], want[i])
		}
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || metrics.Snapshot().RetiringStreams != 0 {
		t.Fatalf("non-zero retirer counts: reserved=%d retiring=%d metrics=%d",
			retirer.ReservedCount(), retirer.RetiringCount(), metrics.Snapshot().RetiringStreams)
	}
}

func TestControllerOpenBeforeSwapAndFailedReplacementPreservesActiveTrack(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{0xA1}, []byte{0xA2}, []byte{0xA3}, []byte{0xA4}, []byte{0xA5})
	defer relA()
	srcC, readyC := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0xC1}}, sourceStep{frame: []byte{0xC2}})
	openFailErr := errors.New("track B open failed")

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		switch track.TrackID {
		case "A":
			return srcA, nil
		case "B":
			return nil, openFailErr
		case "C":
			return srcC, nil
		default:
			return nil, errors.New("unexpected track")
		}
	})

	// Use separate fakeClocks so controller's OpenTimeout timer does not mask sender's 20ms pacing timers.
	openClk := newFakeClock(time.Unix(1700000000, 0))
	completionHandled := make(chan struct{}, 2)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   openClk,
		hooks:   &controllerTestHooks{afterCompletionHandled: func() { completionHandled <- struct{}{} }},
	})
	defer mustCloseController(t, ctrl)

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "A"}); err != nil {
		t.Fatalf("Play(A) error: %v", err)
	}
	waitForSignal(t, readyA, "Track A buffered")
	stepUntilWrites(t, sender, tr, clk, 2) // sends A1, A2
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	// Failed replacement Play(B) must leave Track A actively playing and release lease B.
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "B"}); !errors.Is(err, openFailErr) {
		t.Fatalf("Play(B) = %v, want %v", err, openFailErr)
	}
	snap := ctrl.Snapshot()
	if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "A" {
		t.Fatalf("Track A disrupted after failed Play(B): %+v", snap)
	}
	if snap.Metrics.ProviderErrors != 1 || retirer.ReservedCount() != 1 {
		t.Fatalf("expected ProviderErrors=1 ReservedCount=1 (Track A only), got %+v reserved=%d",
			snap.Metrics, retirer.ReservedCount())
	}

	// Track A continues cleanly (sends A3).
	stepUntilWrites(t, sender, tr, clk, 3)
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	// Successful replacement Play(C) swaps atomically and retires Track A.
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "C"}); err != nil {
		t.Fatalf("Play(C) error: %v", err)
	}
	snap = ctrl.Snapshot()
	if snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "C" {
		t.Fatalf("Track C not active: %+v", snap)
	}
	if snap.Metrics.TracksDetached != 1 || snap.Metrics.TracksStarted != 2 {
		t.Fatalf("unexpected swap metrics: %+v", snap.Metrics)
	}

	mustWaitDone(t, readyC, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 10)
	waitForSignal(t, completionHandled, "Track C completion")

	wantActive := [][]byte{{0xA1}, {0xA2}, {0xA3}, {0xC1}, {0xC2}}
	var gotActive [][]byte
	for _, f := range tr.OpusFrames() {
		if !bytes.Equal(f, discordSilenceFrame()) {
			gotActive = append(gotActive, f)
		}
	}
	if len(gotActive) != len(wantActive) {
		t.Fatalf("active frames = %x, want %x", gotActive, wantActive)
	}
	for i := range wantActive {
		if !bytes.Equal(gotActive[i], wantActive[i]) {
			t.Fatalf("frame[%d] = %x, want %x", i, gotActive[i], wantActive[i])
		}
	}
}

func TestControllerPlaySupersessionAndCallerCancellation(t *testing.T) {
	t.Run("PlaySupersedesInFlightPlayAndClosesLateSourceOffLoop", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		bEntered := make(chan struct{})
		bGate, releaseB := newReleaseGate(t)
		bCloseEntered := make(chan struct{})
		bCloseGate, releaseBClose := newReleaseGate(t)
		srcB := newFakeTrackSource()
		srcB.onClose = func() error {
			close(bCloseEntered)
			<-bCloseGate
			return nil
		}
		srcC, readyC := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0xCC}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			switch track.TrackID {
			case "B":
				close(bEntered)
				<-bGate
				return srcB, nil
			case "C":
				return srcC, nil
			default:
				return nil, errors.New("unexpected")
			}
		})

		workerExited := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			clock: clk,
			hooks: &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
		})
		defer mustCloseController(t, ctrl)

		bErrCh := make(chan error, 1)
		go func() {
			bErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "B"})
		}()
		waitForSignal(t, bEntered, "Play(B) Open entered")

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "C"}); err != nil {
			t.Fatalf("Play(C) error: %v", err)
		}
		if err := <-bErrCh; !errors.Is(err, ErrCommandSuperseded) {
			t.Fatalf("Play(B) = %v, want ErrCommandSuperseded", err)
		}
		waitForSignal(t, workerExited, "Track C open worker exit")
		mustWaitDone(t, readyC, 2*time.Second)

		// Release late B source: B's worker closes srcB off-loop even while closeB blocks!
		releaseB()
		waitForSignal(t, bCloseEntered, "late srcB Close entered")
		if snap := ctrl.Snapshot(); snap.ActiveProviderCalls != 1 || snap.ActiveTrack.TrackID != "C" {
			t.Fatalf("expected late srcB close holding 1 slot while C stays active: %+v", snap)
		}

		releaseBClose()
		waitForSignal(t, workerExited, "late srcB worker exit")
		if srcB.CloseCount() != 1 {
			t.Fatalf("srcB CloseCount = %d, want 1", srcB.CloseCount())
		}
		if snap := ctrl.Snapshot(); snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 {
			t.Fatalf("expected zero worker counts after late close: %+v", snap)
		}
	})

	t.Run("CallerCancelDuringNonCooperativeOpenAndReadyState", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		entered := make(chan struct{})
		openGate, releaseOpen := newReleaseGate(t)
		lateSrc := newFakeTrackSource()

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			close(entered)
			<-openGate
			return lateSrc, nil
		})

		workerExited := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			OpenTimeout: time.Hour,
			clock:       clk,
			hooks:       &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
		})
		defer mustCloseController(t, ctrl)

		callCtx, cancelCall := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- ctrl.Play(callCtx, TrackDescriptor{TrackID: "cancel-open"})
		}()
		waitForSignal(t, entered, "Open entered")

		cancelCall()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Play after caller cancel = %v, want context.Canceled", err)
		}
		if retirer.ReservedCount() != 0 || ctrl.Snapshot().State != PlaybackIdle {
			t.Fatalf("expected released lease and Idle state, reserved=%d snap=%+v",
				retirer.ReservedCount(), ctrl.Snapshot())
		}

		releaseOpen()
		waitForSignal(t, workerExited, "late canceled worker exit")
		if lateSrc.CloseCount() != 1 {
			t.Fatalf("lateSrc CloseCount = %d, want 1", lateSrc.CloseCount())
		}

		// Also verify supersession after worker already entered openWorkerReady (masking resultCh),
		// using an independent sender/retirer so each controller has exclusive ownership.
		clk2 := newFakeClock(time.Unix(1700000000, 0))
		tr2 := newFakeTransport(clk2)
		retirer2, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender2, _ := NewPersistentAudioSender(tr2, SenderOptions{clock: clk2})
		_ = sender2.Start(context.Background())
		defer sender2.Close()

		entered2 := make(chan struct{})
		releaseMask := make(chan struct{})
		srcReady := newFakeTrackSource()
		srcWin, _ := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x77}})

		prov2 := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "ready-first" {
				close(entered2)
				return srcReady, nil
			}
			return srcWin, nil
		})

		var maskOnce sync.Once
		readyFirstExited := make(chan struct{}, 1)
		ctrl2, _ := NewPlaybackController(sender2, retirer2, prov2, ControllerOptions{
			clock: clk2,
			hooks: &controllerTestHooks{
				beforeOpenSelect: func(h *openWorkerHandle) bool {
					if h.gen == 1 {
						waitForSignal(t, h.resultCh, "worker ready")
						maskOnce.Do(func() { close(releaseMask) })
						return true
					}
					return false
				},
				afterWorkerExit: func(h *openWorkerHandle) {
					if h.gen == 1 {
						readyFirstExited <- struct{}{}
					}
				},
			},
		})
		defer mustCloseController(t, ctrl2)

		firstErrCh := make(chan error, 1)
		go func() {
			firstErrCh <- ctrl2.Play(context.Background(), TrackDescriptor{TrackID: "ready-first"})
		}()
		<-entered2
		<-releaseMask

		if err := ctrl2.Play(context.Background(), TrackDescriptor{TrackID: "winner"}); err != nil {
			t.Fatalf("Play(winner) error: %v", err)
		}
		if err := <-firstErrCh; !errors.Is(err, ErrCommandSuperseded) {
			t.Fatalf("first Play = %v, want ErrCommandSuperseded", err)
		}
		waitForSignal(t, readyFirstExited, "ready-first worker exit")
		if srcReady.CloseCount() != 1 {
			t.Fatalf("srcReady CloseCount = %d, want 1", srcReady.CloseCount())
		}
	})
}

func TestControllerOpenArbitrationTimeoutWinsAndLateSourceClosedOffLoop(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	entered := make(chan struct{})
	openGate, releaseOpen := newReleaseGate(t)
	closeEntered := make(chan struct{})
	closeGate, releaseClose := newReleaseGate(t)
	defer releaseClose()

	lateSrc := newFakeTrackSource()
	lateSrc.onClose = func() error {
		close(closeEntered)
		<-closeGate
		return nil
	}
	src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if track.TrackID == "hung" {
			close(entered)
			<-openGate // intentionally ignores openCtx.Done()
			return lateSrc, nil
		}
		return src2, nil
	})

	workerExited := make(chan struct{}, 2)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:     metrics,
		OpenTimeout: 50 * time.Millisecond,
		clock:       clk,
		hooks:       &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
	})
	defer mustCloseController(t, ctrl)

	errCh := make(chan error, 1)
	go func() {
		errCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "hung"})
	}()
	waitForSignal(t, entered, "hung Open entered")
	clk.waitParkedOrDone(t, ctrl.Done(), 2*time.Second)

	clk.Advance(50 * time.Millisecond)
	if err := <-errCh; !errors.Is(err, ErrProviderOpenTimeout) {
		t.Fatalf("Play(hung) = %v, want ErrProviderOpenTimeout", err)
	}

	snap := ctrl.Snapshot()
	if snap.State != PlaybackIdle || snap.ActiveProviderCalls != 1 || snap.StuckProviderCalls != 1 || snap.Metrics.StuckProviderCalls != 1 {
		t.Fatalf("post-timeout snapshot mismatch: %+v", snap)
	}
	if retirer.ReservedCount() != 0 {
		t.Fatalf("ReservedCount = %d, want 0", retirer.ReservedCount())
	}

	releaseOpen()
	waitForSignal(t, closeEntered, "lateSrc Close entered")

	// Event loop must remain completely responsive while lateSrc.Close blocks off-loop!
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "ok"}); err != nil {
		t.Fatalf("Play(ok) while lateSrc closing error: %v", err)
	}
	waitForSignal(t, workerExited, "ok worker exit")
	mustWaitDone(t, ready2, 2*time.Second)

	snap = ctrl.Snapshot()
	if snap.ActiveProviderCalls != 1 || snap.StuckProviderCalls != 1 || snap.ActiveTrack.TrackID != "ok" {
		t.Fatalf("snapshot while lateSrc close still blocked: %+v", snap)
	}

	releaseClose()
	waitForSignal(t, workerExited, "late worker exit")
	snap = ctrl.Snapshot()
	if snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 || snap.Metrics.StuckProviderCalls != 1 || lateSrc.CloseCount() != 1 {
		t.Fatalf("post-cleanup counts mismatch: snap=%+v closeCount=%d", snap, lateSrc.CloseCount())
	}
}

func TestControllerOpenArbitrationDeterministicTimeoutHandlerPath(t *testing.T) {
	t.Run("SuccessResultThroughTimeoutHandler", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x91}}, sourceStep{frame: []byte{0x92}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		resultPublished := make(chan struct{})
		releaseSelectGate, releaseSelect := newReleaseGate(t)
		workerExited := make(chan struct{}, 1)
		completionHandled := make(chan struct{}, 1)
		var maskOnce sync.Once

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:     metrics,
			OpenTimeout: 50 * time.Millisecond,
			clock:       clk,
			hooks: &controllerTestHooks{
				beforeOpenSelect: func(h *openWorkerHandle) bool {
					masked := false
					maskOnce.Do(func() {
						<-h.resultCh
						close(resultPublished)
						<-releaseSelectGate
						masked = true
					})
					return masked
				},
				afterWorkerExit:        func(_ *openWorkerHandle) { workerExited <- struct{}{} },
				afterCompletionHandled: func() { completionHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		playErrCh := make(chan error, 1)
		go func() {
			playErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "win-success"})
		}()

		waitForSignal(t, resultPublished, "worker completion published")
		clk.Advance(50 * time.Millisecond)
		releaseSelect()

		if err := <-playErrCh; err != nil {
			t.Fatalf("Play returned %v, want nil (worker won arbitration before timeout)", err)
		}
		waitForSignal(t, workerExited, "worker exit")

		mustWaitDone(t, ready, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 7)
		waitForSignal(t, completionHandled, "completion handled")

		snap := ctrl.Snapshot()
		if snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 || snap.Metrics.StuckProviderCalls != 0 ||
			snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFinished != 1 || src.CloseCount() != 1 {
			t.Fatalf("unexpected state after timeout-handler success: snap=%+v closeCount=%d", snap, src.CloseCount())
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("retirer not clean: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
		}
	})

	t.Run("ErrorResultAfterWorkerExitThroughTimeoutHandler", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		wantErr := errors.New("provider 404")
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return nil, wantErr
		})

		resultPublished := make(chan struct{})
		releaseSelectGate, releaseSelect := newReleaseGate(t)
		workerExited := make(chan struct{}, 1)
		var maskOnce sync.Once

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:     metrics,
			OpenTimeout: 50 * time.Millisecond,
			clock:       clk,
			hooks: &controllerTestHooks{
				beforeOpenSelect: func(h *openWorkerHandle) bool {
					masked := false
					maskOnce.Do(func() {
						<-h.resultCh
						close(resultPublished)
						<-releaseSelectGate
						masked = true
					})
					return masked
				},
				afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		playErrCh := make(chan error, 1)
		go func() {
			playErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "win-err"})
		}()

		waitForSignal(t, resultPublished, "worker error published")
		waitForSignal(t, workerExited, "worker exited before timer")

		clk.Advance(50 * time.Millisecond)
		releaseSelect()

		if err := <-playErrCh; !errors.Is(err, wantErr) || errors.Is(err, ErrProviderOpenTimeout) {
			t.Fatalf("Play returned %v, want %v (not ErrProviderOpenTimeout)", err, wantErr)
		}

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 ||
			snap.Metrics.StuckProviderCalls != 0 || snap.Metrics.TracksStarted != 0 || snap.Metrics.ProviderErrors != 1 {
			t.Fatalf("unexpected post-error snapshot: %+v", snap)
		}
		if len(tr.Events()) != 0 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected transport/retirer state: events=%d reserved=%d retiring=%d",
				len(tr.Events()), retirer.ReservedCount(), retirer.RetiringCount())
		}
	})
}

func TestControllerPartialSourceWithErrorClosedOffLoop(t *testing.T) {
	t.Run("PartialSourceClosedOffLoopControllerResponsive", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)
		partialErr := errors.New("partial init failed")
		partialSrc := newFakeTrackSource(sourceStep{frame: []byte{0xFF}})
		partialSrc.onClose = func() error {
			close(closeEntered)
			<-closeGate
			return nil
		}
		src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "partial" {
				return partialSrc, partialErr
			}
			return src2, nil
		})

		workerExited := make(chan struct{}, 2)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks:   &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "partial"}); !errors.Is(err, partialErr) {
			t.Fatalf("Play(partial) = %v, want %v", err, partialErr)
		}
		waitForSignal(t, closeEntered, "partialSrc.Close entered off-loop")

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.ActiveProviderCalls != 1 || snap.StuckProviderCalls != 0 ||
			snap.Metrics.TracksStarted != 0 || snap.Metrics.ProviderErrors != 1 {
			t.Fatalf("unexpected snapshot while partial Close blocked: %+v", snap)
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("ReservedCount = %d, want 0", retirer.ReservedCount())
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "good"}); err != nil {
			t.Fatalf("Play(good) error: %v", err)
		}
		waitForSignal(t, workerExited, "good worker exit")
		mustWaitDone(t, ready2, 2*time.Second)

		releaseClose()
		waitForSignal(t, workerExited, "partial worker exit")

		snap = ctrl.Snapshot()
		if snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 || partialSrc.CloseCount() != 1 {
			t.Fatalf("post-cleanup mismatch: snap=%+v closeCount=%d", snap, partialSrc.CloseCount())
		}
	})

	t.Run("CloseTimeoutWhilePartialSourceCloseBlocked", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)
		partialSrc := newFakeTrackSource()
		partialSrc.onClose = func() error {
			close(closeEntered)
			<-closeGate
			return nil
		}
		partialErr := errors.New("partial fail")
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return partialSrc, partialErr
		})

		workerExited := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks:   &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
		})

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "partial"}); !errors.Is(err, partialErr) {
			t.Fatalf("Play = %v, want %v", err, partialErr)
		}
		waitForSignal(t, closeEntered, "partialSrc.Close entered")

		shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelShort()
		if err := ctrl.Close(shortCtx); !errors.Is(err, ErrProviderOpenTimeout) {
			t.Fatalf("Close(shortCtx) = %v, want ErrProviderOpenTimeout", err)
		}

		snap := ctrl.Snapshot()
		if snap.ActiveProviderCalls != 1 || snap.StuckProviderCalls != 1 || snap.Metrics.StuckProviderCalls != 1 {
			t.Fatalf("expected 1 stuck partial close worker: %+v", snap)
		}

		releaseClose()
		waitForSignal(t, workerExited, "partial worker exit")
		snap = ctrl.Snapshot()
		if snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 || snap.Metrics.StuckProviderCalls != 1 || partialSrc.CloseCount() != 1 {
			t.Fatalf("post-release mismatch: snap=%+v closeCount=%d", snap, partialSrc.CloseCount())
		}
	})

	t.Run("NilSourceNilErrorReturnsErrNilTrackSource", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return nil, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{clock: clk})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "bad"}); !errors.Is(err, ErrNilTrackSource) {
			t.Fatalf("Play(nil,nil) = %v, want ErrNilTrackSource", err)
		}
		if retirer.ReservedCount() != 0 || ctrl.Snapshot().ActiveProviderCalls != 0 {
			t.Fatalf("unexpected counts: reserved=%d snap=%+v", retirer.ReservedCount(), ctrl.Snapshot())
		}
	})
}

func TestControllerWorkerCapEnforcementAndRecovery(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	gate, release := newReleaseGate(t)
	var enteredCount atomic.Int32
	twoEntered := make(chan struct{})
	src3, _ := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x33}})

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if track.TrackID == "hung-1" || track.TrackID == "hung-2" {
			if enteredCount.Add(1) == 2 {
				close(twoEntered)
			}
			<-gate
			return nil, errors.New("unblocked")
		}
		return src3, nil
	})

	workerExited := make(chan struct{}, 4)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		MaxStuckProviderCalls: 2,
		OpenTimeout:           25 * time.Millisecond,
		clock:                 clk,
		hooks:                 &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
	})
	defer mustCloseController(t, ctrl)

	for _, id := range []string{"hung-1", "hung-2"} {
		errCh := make(chan error, 1)
		go func(tid string) {
			errCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: tid})
		}(id)
		clk.waitParkedOrDone(t, ctrl.Done(), 2*time.Second)
		clk.Advance(25 * time.Millisecond)
		if err := <-errCh; !errors.Is(err, ErrProviderOpenTimeout) {
			t.Fatalf("Play(%s) = %v, want ErrProviderOpenTimeout", id, err)
		}
	}
	waitForSignal(t, twoEntered, "two hung opens")

	callsBefore := prov.CallCount()
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "cap-blocked"}); !errors.Is(err, ErrTooManyStuckProviderCalls) {
		t.Fatalf("3rd Play = %v, want ErrTooManyStuckProviderCalls", err)
	}
	if prov.CallCount() != callsBefore || retirer.ReservedCount() != 0 {
		t.Fatalf("provider called or lease leaked on cap rejection: calls=%d/%d reserved=%d",
			prov.CallCount(), callsBefore, retirer.ReservedCount())
	}

	release()
	waitForSignal(t, workerExited, "hung worker 1 exit")
	waitForSignal(t, workerExited, "hung worker 2 exit")

	if snap := ctrl.Snapshot(); snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 {
		t.Fatalf("counts did not recover to 0: %+v", snap)
	}
	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "recovered"}); err != nil {
		t.Fatalf("recovered Play error: %v", err)
	}
}

func TestControllerPauseResumeAndInFlightReplacement(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	bEntered := make(chan struct{})
	bGate, releaseB := newReleaseGate(t)
	srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{1}, []byte{2}, []byte{3}, []byte{4}, []byte{5})
	defer relA()
	srcB, readyB := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0xB1}})

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if track.TrackID == "A" {
			return srcA, nil
		}
		close(bEntered)
		<-bGate
		return srcB, nil
	})

	// Use separate fakeClocks so controller's OpenTimeout timer does not mask sender's 20ms pacing timers.
	openClk := newFakeClock(time.Unix(1700000000, 0))
	completionHandled := make(chan struct{}, 2)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   openClk,
		hooks:   &controllerTestHooks{afterCompletionHandled: func() { completionHandled <- struct{}{} }},
	})
	defer mustCloseController(t, ctrl)

	if err := ctrl.Pause(context.Background()); !errors.Is(err, ErrNothingPlaying) {
		t.Fatalf("Pause while idle = %v, want ErrNothingPlaying", err)
	}
	if err := ctrl.Resume(context.Background()); !errors.Is(err, ErrNothingPlaying) {
		t.Fatalf("Resume while idle = %v, want ErrNothingPlaying", err)
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "A"}); err != nil {
		t.Fatalf("Play(A) error: %v", err)
	}
	waitForSignal(t, readyA, "Track A buffered")
	stepUntilWrites(t, sender, tr, clk, 2) // sends 1, 2
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	// Start opening replacement B, then Pause & Resume A while B is opening -> must NOT cancel B!
	bErrCh := make(chan error, 1)
	go func() {
		bErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "B"})
	}()
	waitForSignal(t, bEntered, "Play(B) entered")

	if err := ctrl.Pause(context.Background()); err != nil {
		t.Fatalf("Pause error: %v", err)
	}
	if err := ctrl.Pause(context.Background()); err != nil {
		t.Fatalf("second Pause error: %v", err)
	}
	if snap := ctrl.Snapshot(); snap.State != PlaybackPaused || !snap.HasPendingOpen {
		t.Fatalf("expected Paused + HasPendingOpen: %+v", snap)
	}

	// Advance 5 silence ticks + 1 quiet paused tick synchronously without letting a non-silent
	// step hang (silence frames = 5 ticks).
	stepUntilWrites(t, sender, tr, clk, 7)
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
	advanceTicks(t, sender, clk, 1, DefaultFrameInterval) // 1 quiet paused tick after SpeakingFlagNone
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	if err := ctrl.Resume(context.Background()); err != nil {
		t.Fatalf("Resume error: %v", err)
	}
	if err := ctrl.Resume(context.Background()); err != nil {
		t.Fatalf("second Resume error: %v", err)
	}
	stepUntilWrites(t, sender, tr, clk, 9) // sends 3, 4 (2 + 5 silence + 2 = 9)
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	releaseB()
	if err := <-bErrCh; err != nil {
		t.Fatalf("Play(B) error: %v", err)
	}
	mustWaitDone(t, readyB, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 15)
	waitForSignal(t, completionHandled, "Track B completion")

	var active [][]byte
	for _, f := range tr.OpusFrames() {
		if !bytes.Equal(f, discordSilenceFrame()) {
			active = append(active, f)
		}
	}
	want := [][]byte{{1}, {2}, {3}, {4}, {0xB1}}
	if len(active) != len(want) {
		t.Fatalf("active frames = %x, want %x", active, want)
	}
	for i := range want {
		if !bytes.Equal(active[i], want[i]) {
			t.Fatalf("frame[%d] = %x, want %x", i, active[i], want[i])
		}
	}

	gateStop, releaseStop := newReleaseGate(t)
	defer releaseStop()
	openStopEntered := make(chan struct{})
	srcD, readyD, relD := newGatedFakeTrackSource(t, []byte{0xD1}, []byte{0xD2})
	defer relD()
	prov.mu.Lock()
	prov.onOpen = func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if track.TrackID == "D" {
			return srcD, nil
		}
		close(openStopEntered)
		<-gateStop
		return newFakeTrackSource(), nil
	}
	prov.mu.Unlock()

	_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "D"})
	waitForSignal(t, readyD, "Track D buffered")
	eErrCh := make(chan error, 1)
	go func() {
		eErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "E"})
	}()
	waitForSignal(t, openStopEntered, "Play(E) entered")

	if err := ctrl.Stop(context.Background()); err != nil {
		t.Fatalf("Stop during Play(E) error: %v", err)
	}
	if err := <-eErrCh; !errors.Is(err, ErrCommandSuperseded) {
		t.Fatalf("Play(E) after Stop = %v, want ErrCommandSuperseded", err)
	}
	if snap := ctrl.Snapshot(); snap.State != PlaybackIdle || snap.Metrics.TracksStopped != 1 {
		t.Fatalf("unexpected post-Stop snapshot: %+v", snap)
	}
}

func TestControllerStopVsNaturalCompletionAllOrderings(t *testing.T) {
	t.Run("Ordering1_StopWinsBeforeEOF", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, ready, rel := newGatedFakeTrackSource(t, []byte{1}, []byte{2}, []byte{3})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{Metrics: metrics, clock: clk})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "ord1"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready, "ord1 buffered")
		stepUntilWrites(t, sender, tr, clk, 2) // sends 2 frames
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		waitControllerTrackIdle(t, sender, tr, clk, 7)
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.Metrics.TracksStopped != 1 || snap.Metrics.TracksFinished != 0 || src.CloseCount() != 1 {
			t.Fatalf("Ordering1 mismatch: snap=%+v closeCount=%d", snap, src.CloseCount())
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("reserved leak: reserved=%d", retirer.ReservedCount())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.RetiringCount() != 0 {
			t.Fatalf("retirer leak: retiring=%d", retirer.RetiringCount())
		}
	})

	t.Run("Ordering2_CompletionProcessedBeforeStop", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{1}}, sourceStep{frame: []byte{2}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		completionHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks:   &controllerTestHooks{afterCompletionHandled: func() { completionHandled <- struct{}{} }},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "ord2"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		mustWaitDone(t, ready, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 7)
		waitForSignal(t, completionHandled, "ord2 completion handled")

		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop after completion error: %v", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksStopped != 0 || src.CloseCount() != 1 {
			t.Fatalf("Ordering2 mismatch: snap=%+v closeCount=%d", snap, src.CloseCount())
		}
	})

	t.Run("Ordering3_CompletionPublishedBeforeStopEntersDetachStream", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)
		src1 := newFakeTrackSource(sourceStep{frame: []byte{0x11}})
		src1.onClose = func() error {
			close(closeEntered)
			<-closeGate
			return nil
		}
		src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x22}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "ord3-1" {
				return src1, nil
			}
			return src2, nil
		})

		var maskCompletion atomic.Bool
		maskCompletion.Store(true)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
			},
		})
		defer mustCloseController(t, ctrl)
		defer releaseClose()

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "ord3-1"}); err != nil {
			t.Fatalf("Play(ord3-1) error: %v", err)
		}
		waitForSignal(t, closeEntered, "ord3-1 Frames closed / onClose entered")

		stepUntilWrites(t, sender, tr, clk, 2) // sends 0x11 + Silence 1 (publishCompletion already ran)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		if _, pending := sender.PendingCompletion(); !pending {
			t.Fatal("expected PendingCompletion == true before Stop")
		}
		if retirer.ReservedCount() != 1 || retirer.RetiringCount() != 0 {
			t.Fatalf("before Stop: reserved=%d retiring=%d, want 1/0",
				retirer.ReservedCount(), retirer.RetiringCount())
		}

		if err := ctrl.Stop(context.Background()); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		if _, pending := sender.PendingCompletion(); pending {
			t.Fatal("Stop did not drain sender PendingCompletion")
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 1 {
			t.Fatalf("after Stop with hung Close: reserved=%d retiring=%d, want 0/1",
				retirer.ReservedCount(), retirer.RetiringCount())
		}
		snap := ctrl.Snapshot()
		if snap.State != PlaybackIdle || snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksStopped != 0 {
			t.Fatalf("Ordering3 mismatch: %+v", snap)
		}

		maskCompletion.Store(false)
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "ord3-2"}); err != nil {
			t.Fatalf("Play(ord3-2) after Stop = %v, want nil", err)
		}
		mustWaitDone(t, ready2, 2*time.Second)
		waitControllerTrackIdle(t, sender, tr, clk, 8) // ord3-1 (1 + 1sil) + ord3-2 (1 + 5sil) = 8 writes

		releaseClose()
		mustCloseController(t, ctrl)
		if src1.CloseCount() != 1 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("final counts mismatch: close1=%d reserved=%d retiring=%d",
				src1.CloseCount(), retirer.ReservedCount(), retirer.RetiringCount())
		}
	})
}

func TestControllerNaturalCompletionWithHungCloseAndErrCompletionPendingRecovery(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	closeEntered := make(chan struct{})
	closeGate, releaseClose := newReleaseGate(t)
	defer releaseClose()
	src1 := newFakeTrackSource(sourceStep{frame: []byte{0x01}})
	src1.onClose = func() error {
		close(closeEntered)
		<-closeGate
		return nil
	}
	src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x02}})

	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if track.TrackID == "t1" {
			return src1, nil
		}
		return src2, nil
	})

	var maskCompletion atomic.Bool
	maskCompletion.Store(true)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   clk,
		hooks: &controllerTestHooks{
			beforeCompletionSelect: func() bool { return maskCompletion.Load() },
		},
	})

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t1"}); err != nil {
		t.Fatalf("Play(t1) error: %v", err)
	}
	waitForSignal(t, closeEntered, "t1 onClose entered")
	stepUntilWrites(t, sender, tr, clk, 2) // sends t1 + Silence 1
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "t2"}); err != nil {
		t.Fatalf("Play(t2) error: %v", err)
	}
	if retirer.RetiringCount() != 1 || metrics.Snapshot().TracksFinished != 1 || metrics.Snapshot().TracksStarted != 2 {
		t.Fatalf("expected t1 retiring & finished while t2 started: retiring=%d metrics=%+v",
			retirer.RetiringCount(), metrics.Snapshot())
	}

	mustWaitDone(t, ready2, 2*time.Second)
	maskCompletion.Store(false)
	waitControllerTrackIdle(t, sender, tr, clk, 8) // t1 (1) + Silence 1 (1) + t2 (1) + 5 silence = 8 writes

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()
	if err := ctrl.Close(shortCtx); !errors.Is(err, ErrStreamRetirementTimeout) {
		t.Fatalf("short Close = %v, want ErrStreamRetirementTimeout", err)
	}
	if got := metrics.Snapshot().StuckSourceCloses; got != 1 {
		t.Fatalf("StuckSourceCloses = %d, want 1", got)
	}

	releaseClose()
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("final WaitAll error: %v", err)
	}
}

func TestControllerShutdownContextAllowsDetachAndHandlesExpiry(t *testing.T) {
	t.Run("NormalCloseDetachesWithLiveCleanupCtx", func(t *testing.T) {
		tr := newFakeTransport(nil)
		writeEntered := make(chan struct{})
		writeGate, releaseWrite := newReleaseGate(t)
		defer releaseWrite()
		var once sync.Once
		tr.SetWriteHandler(func(_ context.Context, _ []byte) error {
			once.Do(func() { close(writeEntered) })
			<-writeGate
			return nil
		})

		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{})
		_ = sender.Start(context.Background())

		src, ready, rel := newGatedFakeTrackSource(t, []byte{1}, []byte{2})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:        metrics,
			CommandTimeout: time.Second,
		})
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "active"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready, "active buffered")
		waitForSignal(t, writeEntered, "WriteOpus entered")

		closeDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeDone <- ctrl.Close(ctx)
		}()

		tr.SetWriteHandler(nil)
		releaseWrite()

		if err := <-closeDone; err != nil {
			t.Fatalf("Close error: %v", err)
		}
		mustWaitDone(t, sender.Done(), time.Second)
		if metrics.Snapshot().TracksDetached != 1 || retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("post-Close mismatch: metrics=%+v reserved=%d retiring=%d",
				metrics.Snapshot(), retirer.ReservedCount(), retirer.RetiringCount())
		}
	})

	t.Run("CloseCtxExpiresDuringHungTransportWrite", func(t *testing.T) {
		tr := newFakeTransport(nil)
		writeEntered := make(chan struct{})
		writeGate, releaseWrite := newReleaseGate(t)
		defer releaseWrite()
		var once sync.Once
		tr.SetWriteHandler(func(_ context.Context, _ []byte) error {
			once.Do(func() { close(writeEntered) })
			<-writeGate
			return nil
		})

		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{WriteTimeout: time.Hour})
		_ = sender.Start(context.Background())

		src, ready, rel := newGatedFakeTrackSource(t, []byte{1}, []byte{2})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{Metrics: metrics})
		_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: "hung-tx"})
		waitForSignal(t, ready, "hung-tx buffered")
		waitForSignal(t, writeEntered, "WriteOpus entered")

		shortCtx, cancelShort := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancelShort()
		if err := ctrl.Close(shortCtx); !errors.Is(err, ErrSenderShutdownTimeout) {
			t.Fatalf("Close(shortCtx) = %v, want ErrSenderShutdownTimeout", err)
		}
		if _, err := retirer.Reserve(); !errors.Is(err, ErrRetirerClosed) {
			t.Fatalf("expected retirer closed after Close, got %v", err)
		}

		tr.SetWriteHandler(nil)
		releaseWrite()
		mustWaitDone(t, sender.Done(), 2*time.Second)
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("non-zero counts: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
		}
	})

	t.Run("CloseWithAlreadyCanceledCtxAndSharedRetirer", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		openEntered := make(chan struct{})
		openGate, releaseOpen := newReleaseGate(t)
		defer releaseOpen()

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			close(openEntered)
			<-openGate
			return nil, errors.New("canceled")
		})
		workerExited := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			SharedRetirer: true,
			clock:         clk,
			hooks:         &controllerTestHooks{afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} }},
		})

		playErrCh := make(chan error, 1)
		go func() {
			playErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "pre-canceled-close"})
		}()
		waitForSignal(t, openEntered, "open entered")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		err := ctrl.Close(canceledCtx)
		if !errors.Is(err, ErrProviderOpenTimeout) && !errors.Is(err, context.Canceled) {
			t.Fatalf("Close(canceledCtx) = %v, want timeout/canceled error", err)
		}
		if playErr := <-playErrCh; !errors.Is(playErr, ErrControllerClosed) {
			t.Fatalf("Play during Close = %v, want ErrControllerClosed", playErr)
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("ReservedCount = %d, want 0", retirer.ReservedCount())
		}
		l, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("expected SharedRetirer still open, got %v", err)
		}
		l.Release()

		releaseOpen()
		waitForSignal(t, workerExited, "worker exit")
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
	})
}

func TestControllerSenderTerminalErrorAndRetirementCapacityExhaustion(t *testing.T) {
	t.Run("SenderTerminalError", func(t *testing.T) {
		tr := newFakeTransport(nil)
		tr.QueueWriteErrors(net.ErrClosed)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{})
		_ = sender.Start(context.Background())

		src, ready, rel := newGatedFakeTrackSource(t, []byte{1}, []byte{2})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		senderDoneHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			hooks:   &controllerTestHooks{afterSenderDone: func() { senderDoneHandled <- struct{}{} }},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "net-err"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready, "buffered")
		mustWaitDone(t, sender.Done(), 2*time.Second)
		waitForSignal(t, senderDoneHandled, "controller handled sender done")

		snap := ctrl.Snapshot()
		if !snap.SenderFailed || !errors.Is(snap.LastErr, net.ErrClosed) || snap.State != PlaybackIdle {
			t.Fatalf("post-terminal snapshot mismatch: %+v", snap)
		}
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "after-fail"}); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Play after sender fail = %v, want ErrSenderClosed", err)
		}
		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Stop after sender fail = %v, want ErrSenderClosed", err)
		}
		mustCloseController(t, ctrl)
		if retirer.ReservedCount() != 0 {
			t.Fatalf("reserved leak: reserved=%d", retirer.ReservedCount())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.RetiringCount() != 0 {
			t.Fatalf("retirer leak: retiring=%d", retirer.RetiringCount())
		}
	})

	t.Run("RetirementCapacityExhaustionPreservesActiveTrack", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 1})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{0xA1}, []byte{0xA2})
		defer relA()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return srcA, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{clock: clk})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "only-slot"}); err != nil {
			t.Fatalf("Play(A) error: %v", err)
		}
		waitForSignal(t, readyA, "Track A buffered")
		callsBefore := prov.CallCount()

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "no-slot"}); !errors.Is(err, ErrTooManyRetiringStreams) {
			t.Fatalf("Play(B) at cap = %v, want ErrTooManyRetiringStreams", err)
		}
		if prov.CallCount() != callsBefore {
			t.Fatalf("Provider.Open called when retirer at capacity")
		}
		if snap := ctrl.Snapshot(); snap.State != PlaybackPlaying || snap.ActiveTrack.TrackID != "only-slot" {
			t.Fatalf("active track disturbed: %+v", snap)
		}
	})
}

func TestControllerConcurrentCommandStormAndShutdownUnderRace(t *testing.T) {
	tr := newFakeTransport(nil)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 8, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{})
	_ = sender.Start(context.Background())

	prov := newFakeTrackProvider(func(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return newFakeTrackSource(
			sourceStep{frame: []byte{0x01}},
			sourceStep{frame: []byte{0x02}},
		), nil
	})
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics:               metrics,
		MaxStuckProviderCalls: 8,
	})

	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for step := range 12 {
				switch step % 4 {
				case 0:
					_ = ctrl.Play(context.Background(), TrackDescriptor{TrackID: fmt.Sprintf("w%d-%d", id, step)})
				case 1:
					_ = ctrl.Pause(context.Background())
				case 2:
					_ = ctrl.Resume(context.Background())
				case 3:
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
	if snap.State != PlaybackClosed || snap.ActiveProviderCalls != 0 || snap.StuckProviderCalls != 0 {
		t.Fatalf("unexpected post-storm snapshot: %+v", snap)
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || metrics.Snapshot().RetiringStreams != 0 {
		t.Fatalf("leaked capacity after command storm: reserved=%d retiring=%d metrics=%d",
			retirer.ReservedCount(), retirer.RetiringCount(), metrics.Snapshot().RetiringStreams)
	}
}

func TestControllerMidPlaybackTrackStreamErrorAndRecovery(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	sourceErr := errors.New("opus decode corruption")
	src1, ready1 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x41}}, sourceStep{err: sourceErr})
	src2, ready2 := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x42}})
	prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
		switch track.TrackID {
		case "trk-err":
			return src1, nil
		case "trk-ok":
			return src2, nil
		default:
			return nil, errors.New("unexpected track")
		}
	})

	completionHandled := make(chan struct{}, 4)
	ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   clk,
		hooks: &controllerTestHooks{
			afterCompletionHandled: func() { completionHandled <- struct{}{} },
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackController error: %v", err)
	}
	defer mustCloseController(t, ctrl)

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-err"}); err != nil {
		t.Fatalf("Play(trk-err) error: %v", err)
	}
	mustWaitDone(t, ready1, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 6) // 1 active + 5 silence
	waitForSignal(t, completionHandled, "trk-err completion")

	snap := ctrl.Snapshot()
	if snap.State != PlaybackIdle || snap.ActiveTrack != nil || snap.SenderFailed || !errors.Is(snap.LastErr, sourceErr) {
		t.Fatalf("unexpected post-failure snapshot: %+v", snap)
	}
	if snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksFailed != 1 || snap.Metrics.TracksFinished != 0 || snap.Metrics.ProviderErrors != 1 {
		t.Fatalf("unexpected failure metrics: %+v", snap.Metrics)
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
		t.Fatalf("retirer leak after stream error: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
	}

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "trk-ok"}); err != nil {
		t.Fatalf("recovery Play(trk-ok) error: %v", err)
	}
	mustWaitDone(t, ready2, 2*time.Second)
	waitControllerTrackIdle(t, sender, tr, clk, 12) // 6 + (1 active + 5 silence)
	waitForSignal(t, completionHandled, "trk-ok completion")

	snap = ctrl.Snapshot()
	if snap.State != PlaybackIdle || snap.SenderFailed || snap.LastErr != nil {
		t.Fatalf("unexpected post-recovery snapshot: %+v", snap)
	}
	if snap.Metrics.TracksStarted != 2 || snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksFailed != 1 || snap.Metrics.ProviderErrors != 1 {
		t.Fatalf("unexpected recovery metrics: %+v", snap.Metrics)
	}

	var active [][]byte
	for _, f := range tr.OpusFrames() {
		if !bytes.Equal(f, discordSilenceFrame()) {
			active = append(active, f)
		}
	}
	want := [][]byte{{0x41}, {0x42}}
	if len(active) != len(want) || !bytes.Equal(active[0], want[0]) || !bytes.Equal(active[1], want[1]) {
		t.Fatalf("active frames = %x, want %x", active, want)
	}
}

func TestControllerPauseAndResumeObserveErrSenderClosed(t *testing.T) {
	t.Run("PauseObservesErrSenderClosed", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, ready, rel := newGatedFakeTrackSource(t, []byte{1}, []byte{2}, []byte{3}, []byte{4})
		defer rel()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		var maskSenderDone atomic.Bool
		maskSenderDone.Store(true)
		senderDoneHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks: &controllerTestHooks{
				beforeSenderDoneSelect: func() bool { return maskSenderDone.Load() },
				afterSenderDone:        func() { senderDoneHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "pause-fail"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, ready, "buffered")
		stepUntilWrites(t, sender, tr, clk, 1)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		tr.QueueWriteErrors(net.ErrClosed)
		clk.Advance(DefaultFrameInterval)
		mustWaitDone(t, sender.Done(), 2*time.Second)

		if err := ctrl.Pause(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Pause on terminal sender = %v, want ErrSenderClosed", err)
		}
		snap := ctrl.Snapshot()
		if !snap.SenderFailed || !errors.Is(snap.LastErr, net.ErrClosed) || snap.State != PlaybackIdle || snap.ActiveTrack != nil {
			t.Fatalf("unexpected Pause terminal snapshot: %+v", snap)
		}
		if snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksDetached != 1 {
			t.Fatalf("unexpected Pause terminal metrics: %+v", snap.Metrics)
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("reserved leak: reserved=%d", retirer.ReservedCount())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.RetiringCount() != 0 {
			t.Fatalf("retirer leak: retiring=%d", retirer.RetiringCount())
		}

		maskSenderDone.Store(false)
		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("wake Stop = %v, want ErrSenderClosed", err)
		}
		waitForSignal(t, senderDoneHandled, "senderDone handled after unmask")
		if snap = ctrl.Snapshot(); snap.Metrics.TracksDetached != 1 || !errors.Is(snap.LastErr, net.ErrClosed) {
			t.Fatalf("duplicate metric or overwritten LastErr after senderDone: %+v", snap)
		}
	})

	t.Run("ResumeObservesErrSenderClosed", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{1}, []byte{2}, []byte{3}, []byte{4})
		defer relA()
		bEntered := make(chan struct{})
		bGate, releaseB := newReleaseGate(t)

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "A" {
				return srcA, nil
			}
			close(bEntered)
			<-bGate
			return newFakeTrackSource(), nil
		})

		var maskSenderDone atomic.Bool
		maskSenderDone.Store(true)
		senderDoneHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   openClk,
			hooks: &controllerTestHooks{
				beforeSenderDoneSelect: func() bool { return maskSenderDone.Load() },
				afterSenderDone:        func() { senderDoneHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)
		defer releaseB()

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "A"}); err != nil {
			t.Fatalf("Play(A) error: %v", err)
		}
		waitForSignal(t, readyA, "Track A buffered")
		stepUntilWrites(t, sender, tr, clk, 1)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		if err := ctrl.Pause(context.Background()); err != nil {
			t.Fatalf("Pause error: %v", err)
		}

		bErrCh := make(chan error, 1)
		go func() {
			bErrCh <- ctrl.Play(context.Background(), TrackDescriptor{TrackID: "B"})
		}()
		waitForSignal(t, bEntered, "Play(B) entered")

		tr.QueueWriteErrors(net.ErrClosed)
		clk.Advance(DefaultFrameInterval) // paused silence tick fails with net.ErrClosed
		mustWaitDone(t, sender.Done(), 2*time.Second)

		if err := ctrl.Resume(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Resume on terminal sender = %v, want ErrSenderClosed", err)
		}
		if errB := <-bErrCh; !errors.Is(errB, ErrSenderClosed) {
			t.Fatalf("in-flight Play(B) = %v, want ErrSenderClosed", errB)
		}
		releaseB()

		snap := ctrl.Snapshot()
		if !snap.SenderFailed || !errors.Is(snap.LastErr, net.ErrClosed) || snap.State != PlaybackIdle || snap.ActiveTrack != nil {
			t.Fatalf("unexpected Resume terminal snapshot: %+v", snap)
		}
		if snap.Metrics.TracksStarted != 1 || snap.Metrics.TracksDetached != 1 {
			t.Fatalf("unexpected Resume terminal metrics: %+v", snap.Metrics)
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("reserved leak: reserved=%d", retirer.ReservedCount())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.RetiringCount() != 0 {
			t.Fatalf("retirer leak: retiring=%d", retirer.RetiringCount())
		}

		maskSenderDone.Store(false)
		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("wake Stop = %v, want ErrSenderClosed", err)
		}
		waitForSignal(t, senderDoneHandled, "senderDone handled after unmask")
		if snap = ctrl.Snapshot(); snap.Metrics.TracksDetached != 1 || !errors.Is(snap.LastErr, net.ErrClosed) {
			t.Fatalf("duplicate metric or overwritten LastErr after senderDone: %+v", snap)
		}
	})

	t.Run("PauseObservesErrSenderClosedWithPendingCleanCompletion", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x11}})
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})

		var maskCompletion atomic.Bool
		maskCompletion.Store(true)
		var maskSenderDone atomic.Bool
		maskSenderDone.Store(true)
		senderDoneHandled := make(chan struct{}, 1)
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   clk,
			hooks: &controllerTestHooks{
				beforeCompletionSelect: func() bool { return maskCompletion.Load() },
				beforeSenderDoneSelect: func() bool { return maskSenderDone.Load() },
				afterSenderDone:        func() { senderDoneHandled <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "comp-pause"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		mustWaitDone(t, ready, 2*time.Second)
		stepUntilWrites(t, sender, tr, clk, 1)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		tr.QueueWriteErrors(net.ErrClosed)
		clk.Advance(DefaultFrameInterval) // publishes clean completion, then fails Silence 1
		mustWaitDone(t, sender.Done(), 2*time.Second)

		if _, pending := sender.PendingCompletion(); !pending {
			t.Fatal("expected PendingCompletion == true before Pause")
		}
		if err := ctrl.Pause(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("Pause = %v, want ErrSenderClosed", err)
		}
		if _, pending := sender.PendingCompletion(); pending {
			t.Fatal("expected PendingCompletion drained by Pause")
		}

		snap := ctrl.Snapshot()
		if !snap.SenderFailed || !errors.Is(snap.LastErr, net.ErrClosed) || snap.State != PlaybackIdle {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}
		if snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksDetached != 0 || snap.Metrics.TracksFailed != 0 {
			t.Fatalf("unexpected metrics: %+v", snap.Metrics)
		}
		if retirer.ReservedCount() != 0 {
			t.Fatalf("reserved leak: reserved=%d", retirer.ReservedCount())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.RetiringCount() != 0 {
			t.Fatalf("retirer leak: retiring=%d", retirer.RetiringCount())
		}

		maskCompletion.Store(false)
		maskSenderDone.Store(false)
		if err := ctrl.Stop(context.Background()); !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("wake Stop = %v, want ErrSenderClosed", err)
		}
		waitForSignal(t, senderDoneHandled, "senderDone handled after unmask")
		if snap = ctrl.Snapshot(); snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksDetached != 0 || !errors.Is(snap.LastErr, net.ErrClosed) {
			t.Fatalf("post-senderDone mismatch: %+v", snap)
		}
	})
}

func TestControllerCooperativeOpenCallerDeadlineArbitration(t *testing.T) {
	t.Run("CooperativeProviderReturnsOnCallerDeadline", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{0xA1}, []byte{0xA2}, []byte{0xA3})
		defer relA()
		prov := newFakeTrackProvider(func(ctx context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "A" {
				return srcA, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})

		var callDone <-chan struct{}
		var maskedCaller atomic.Bool
		var maskOnce sync.Once
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   openClk,
			hooks: &controllerTestHooks{
				beforeOpenCallerSelect: func(h *openWorkerHandle) bool {
					if h.gen != 2 {
						return false
					}
					masked := false
					maskOnce.Do(func() {
						<-h.resultCh
						<-callDone
						maskedCaller.Store(true)
						masked = true
					})
					return masked
				},
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "A"}); err != nil {
			t.Fatalf("Play(A) error: %v", err)
		}
		waitForSignal(t, readyA, "Track A buffered")
		stepUntilWrites(t, sender, tr, clk, 1)
		if snap := ctrl.Snapshot(); snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "A" {
			t.Fatalf("expected Track A actively playing before Track B: %+v", snap)
		}

		callCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		callDone = callCtx.Done()

		err := ctrl.Play(callCtx, TrackDescriptor{TrackID: "B"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Play(B) = %v, want context.DeadlineExceeded", err)
		}
		if prov.CallCount() != 2 {
			t.Fatalf("prov.CallCount() = %d, want 2", prov.CallCount())
		}
		if !maskedCaller.Load() {
			t.Fatal("expected beforeOpenCallerSelect to exercise deadline arbitration path")
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.ProviderErrors != 0 || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "A" {
			t.Fatalf("unexpected post-deadline snapshot: %+v", snap)
		}
		if retirer.ReservedCount() != 1 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected retirer counts: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
		}

		// Track A continues playing undisturbed.
		stepUntilWrites(t, sender, tr, clk, 2)
		if got := tr.OpusFrames(); len(got) < 2 || !bytes.Equal(got[1], []byte{0xA2}) {
			t.Fatalf("Track A interrupted after deadline: %x", got)
		}
	})

	t.Run("ReadySourceReturnedAsCallerDeadlineExpires", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		openClk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		var callDone <-chan struct{}
		var maskedCaller atomic.Bool

		srcA, readyA, relA := newGatedFakeTrackSource(t, []byte{0xA1}, []byte{0xA2}, []byte{0xA3})
		defer relA()
		srcB := newFakeTrackSource(sourceStep{frame: []byte{0xB1}})

		prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
			if track.TrackID == "A" {
				return srcA, nil
			}
			<-callDone
			return srcB, nil
		})

		workerExited := make(chan struct{}, 4)
		var maskOnce sync.Once
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics: metrics,
			clock:   openClk,
			hooks: &controllerTestHooks{
				beforeOpenCallerSelect: func(h *openWorkerHandle) bool {
					if h.gen != 2 {
						return false
					}
					masked := false
					maskOnce.Do(func() {
						<-h.resultCh
						<-callDone
						maskedCaller.Store(true)
						masked = true
					})
					return masked
				},
				afterWorkerExit: func(_ *openWorkerHandle) { workerExited <- struct{}{} },
			},
		})
		defer mustCloseController(t, ctrl)

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "A"}); err != nil {
			t.Fatalf("Play(A) error: %v", err)
		}
		waitForSignal(t, readyA, "Track A buffered")
		waitForSignal(t, workerExited, "Track A open worker exit")
		stepUntilWrites(t, sender, tr, clk, 1)
		if snap := ctrl.Snapshot(); snap.State != PlaybackPlaying || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "A" {
			t.Fatalf("expected Track A actively playing before Track B: %+v", snap)
		}

		callCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		callDone = callCtx.Done()

		err := ctrl.Play(callCtx, TrackDescriptor{TrackID: "B"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Play(B) = %v, want context.DeadlineExceeded", err)
		}
		if prov.CallCount() != 2 {
			t.Fatalf("prov.CallCount() = %d, want 2", prov.CallCount())
		}
		if !maskedCaller.Load() {
			t.Fatal("expected beforeOpenCallerSelect to exercise deadline arbitration path")
		}
		waitForSignal(t, workerExited, "Track B open worker exit")

		if srcB.NextCount() != 0 || srcB.CloseCount() != 1 {
			t.Fatalf("expected no TrackStream pull and off-loop close on srcB: next=%d close=%d",
				srcB.NextCount(), srcB.CloseCount())
		}
		snap := ctrl.Snapshot()
		if snap.Metrics.ProviderErrors != 0 || snap.ActiveTrack == nil || snap.ActiveTrack.TrackID != "A" {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}
		if retirer.ReservedCount() != 1 || retirer.RetiringCount() != 0 {
			t.Fatalf("unexpected retirer counts: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
		}

		// Track A continues playing undisturbed.
		stepUntilWrites(t, sender, tr, clk, 2)
		if got := tr.OpusFrames(); len(got) < 2 || !bytes.Equal(got[1], []byte{0xA2}) {
			t.Fatalf("Track A interrupted after rejected replacement: %x", got)
		}
	})
}

func TestControllerPendingCleanCompletionPlusTerminalSenderError(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	metrics := observe.NewPlaybackMetrics()
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	sender, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	_ = sender.Start(context.Background())

	src, ready := newBufferedFiniteFakeSource(t, sourceStep{frame: []byte{0x51}})
	prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
		return src, nil
	})

	senderDoneHandled := make(chan struct{}, 1)
	ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{
		Metrics: metrics,
		clock:   clk,
		hooks: &controllerTestHooks{
			// Keep completion masked so PendingCompletion stays pending until handleSenderDone drains it.
			beforeCompletionSelect: func() bool { return true },
			afterSenderDone:        func() { senderDoneHandled <- struct{}{} },
		},
	})
	defer mustCloseController(t, ctrl)

	if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "clean-then-err"}); err != nil {
		t.Fatalf("Play error: %v", err)
	}
	mustWaitDone(t, ready, 2*time.Second)
	stepUntilWrites(t, sender, tr, clk, 1)
	clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

	// Next tick hits clean EOF (publishes nil-Err TrackCompletion) and immediately fails Silence 1 with net.ErrClosed.
	tr.QueueWriteErrors(net.ErrClosed)
	clk.Advance(DefaultFrameInterval)
	mustWaitDone(t, sender.Done(), 2*time.Second)
	waitForSignal(t, senderDoneHandled, "controller handled senderDone")

	if _, pending := sender.PendingCompletion(); pending {
		t.Fatal("expected PendingCompletion drained by handleSenderDone")
	}
	snap := ctrl.Snapshot()
	if !snap.SenderFailed || !errors.Is(snap.LastErr, net.ErrClosed) || snap.State != PlaybackIdle || snap.ActiveTrack != nil {
		t.Fatalf("post-terminal snapshot mismatch (LastErr must preserve terminal transport err): %+v", snap)
	}
	if snap.Metrics.TracksFinished != 1 || snap.Metrics.TracksDetached != 0 || snap.Metrics.TracksFailed != 0 {
		t.Fatalf("unexpected metrics (expected clean finish only): %+v", snap.Metrics)
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
		t.Fatalf("retirer leak: reserved=%d retiring=%d", retirer.ReservedCount(), retirer.RetiringCount())
	}
}
