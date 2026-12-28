package voice

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

func setSwitchableOnDrainWait(st *SwitchableTransport, fn func()) {
	st.mu.Lock()
	st.onDrainWait = fn
	st.mu.Unlock()
}

type closableFakeTransport struct {
	*fakeTransport
	closed         atomic.Bool
	postCloseCalls atomic.Int32
	daveCalls      atomic.Int32
	onClose        func()
}

func newClosableFakeTransport(clk senderClock) *closableFakeTransport {
	return &closableFakeTransport{
		fakeTransport: newFakeTransport(clk),
	}
}

func (c *closableFakeTransport) DAVEReady() bool {
	c.daveCalls.Add(1)
	if c.closed.Load() {
		c.postCloseCalls.Add(1)
		return false
	}
	return c.fakeTransport.DAVEReady()
}

func (c *closableFakeTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	if c.closed.Load() {
		c.postCloseCalls.Add(1)
		return net.ErrClosed
	}
	return c.fakeTransport.SetSpeaking(ctx, flags)
}

func (c *closableFakeTransport) WriteOpus(ctx context.Context, frame []byte) error {
	if c.closed.Load() {
		c.postCloseCalls.Add(1)
		return net.ErrClosed
	}
	return c.fakeTransport.WriteOpus(ctx, frame)
}

func (c *closableFakeTransport) Close() {
	c.closed.Store(true)
	if c.onClose != nil {
		c.onClose()
	}
}

func TestSwitchableTransportLifecycleAndValidation(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	st := NewSwitchableTransport()

	if st.Attached() || st.Draining() || st.DAVEReady() || st.TransportEpoch() != 0 {
		t.Fatalf("unexpected initial state: attached=%v draining=%v ready=%v epoch=%d",
			st.Attached(), st.Draining(), st.DAVEReady(), st.TransportEpoch())
	}
	if ep, ready, err := st.DAVEReadyEpoch(); ep != 0 || ready || err != nil {
		t.Fatalf("initial DAVEReadyEpoch = (%d, %v, %v), want (0, false, nil)", ep, ready, err)
	}
	if err := st.SetSpeaking(context.Background(), disgovoice.SpeakingFlagMicrophone); !errors.Is(err, ErrTransportDetached) {
		t.Fatalf("detached SetSpeaking = %v, want ErrTransportDetached", err)
	}
	if err := st.WriteOpus(context.Background(), []byte{0x01}); !errors.Is(err, ErrTransportDetached) {
		t.Fatalf("detached WriteOpus = %v, want ErrTransportDetached", err)
	}
	if old, err := st.Detach(context.Background()); err != nil || old != nil {
		t.Fatalf("idempotent Detach = (%v, %v), want (nil, nil)", old, err)
	}

	// Untyped nil, typed-nil pointer, and self-attachment rejections.
	var typedNil *fakeTransport
	if err := st.Attach(nil); !errors.Is(err, ErrNilTransport) {
		t.Fatalf("Attach(nil) = %v, want ErrNilTransport", err)
	}
	if err := st.Attach(typedNil); !errors.Is(err, ErrNilTransport) {
		t.Fatalf("Attach(typedNil) = %v, want ErrNilTransport", err)
	}
	if err := st.Attach(st); !errors.Is(err, ErrSelfTransportAttach) {
		t.Fatalf("Attach(self) = %v, want ErrSelfTransportAttach", err)
	}

	// Attachment, readiness delegation, forwarding, double-attach error, monotonic epochs.
	for cycle := uint64(1); cycle <= 4; cycle++ {
		tr := newFakeTransport(clk)
		tr.SetDAVEReady(false)
		if err := st.Attach(tr); err != nil {
			t.Fatalf("cycle %d Attach error: %v", cycle, err)
		}
		if !st.Attached() || st.Draining() || st.TransportEpoch() != cycle {
			t.Fatalf("cycle %d unexpected state: attached=%v draining=%v epoch=%d",
				cycle, st.Attached(), st.Draining(), st.TransportEpoch())
		}
		if ep, ready, err := st.DAVEReadyEpoch(); ep != cycle || ready || err != nil || st.DAVEReady() {
			t.Fatalf("cycle %d expected DAVEReadyEpoch=(%d,false,nil), got (%d,%v,%v)", cycle, cycle, ep, ready, err)
		}
		tr.SetDAVEReady(true)
		if ep, ready, err := st.DAVEReadyEpoch(); ep != cycle || !ready || err != nil || !st.DAVEReady() {
			t.Fatalf("cycle %d expected DAVEReadyEpoch=(%d,true,nil), got (%d,%v,%v)", cycle, cycle, ep, ready, err)
		}
		if err := st.Attach(newFakeTransport(clk)); !errors.Is(err, ErrTransportAlreadyAttached) {
			t.Fatalf("cycle %d double Attach = %v, want ErrTransportAlreadyAttached", cycle, err)
		}

		// Epoch mismatch strictly pre-call without touching active conn.
		if err := st.SetSpeakingEpoch(context.Background(), cycle+99, disgovoice.SpeakingFlagMicrophone); !errors.Is(err, ErrTransportEpochMismatch) {
			t.Fatalf("stale SetSpeakingEpoch = %v, want ErrTransportEpochMismatch", err)
		}
		if err := st.WriteOpusEpoch(context.Background(), cycle+99, []byte{0xAA}); !errors.Is(err, ErrTransportEpochMismatch) {
			t.Fatalf("stale WriteOpusEpoch = %v, want ErrTransportEpochMismatch", err)
		}
		if len(tr.Events()) != 0 {
			t.Fatalf("stale-epoch call leaked into active transport: %+v", tr.Events())
		}

		if err := st.SetSpeakingEpoch(context.Background(), cycle, disgovoice.SpeakingFlagMicrophone); err != nil {
			t.Fatalf("SetSpeakingEpoch = %v", err)
		}
		if err := st.WriteOpusEpoch(context.Background(), cycle, []byte{byte(cycle)}); err != nil {
			t.Fatalf("WriteOpusEpoch = %v", err)
		}
		if len(tr.SpeakingHistory()) != 1 || len(tr.OpusFrames()) != 1 {
			t.Fatalf("expected forwarded speak + opus, got speak=%v opus=%v", tr.SpeakingHistory(), tr.OpusFrames())
		}

		old, err := st.Detach(context.Background())
		if err != nil || old != tr {
			t.Fatalf("cycle %d Detach = (%v, %v), want (%v, nil)", cycle, old, err, tr)
		}
		if st.Attached() || st.Draining() || st.TransportEpoch() != 0 || st.DAVEReady() {
			t.Fatalf("cycle %d expected clean detached state", cycle)
		}
	}

	if old, err := st.Close(context.Background()); err != nil || old != nil {
		t.Fatalf("Close while detached = (%v, %v), want (nil, nil)", old, err)
	}
	if ep, ready, err := st.DAVEReadyEpoch(); ep != 0 || ready || !errors.Is(err, ErrTransportClosed) {
		t.Fatalf("closed DAVEReadyEpoch = (%d, %v, %v), want (0, false, ErrTransportClosed)", ep, ready, err)
	}
}

func TestSwitchableTransportGracefulDetachAndZeroWritesAfterClose(t *testing.T) {
	t.Run("GracefulDetachInFlightWriteOpus", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr := newClosableFakeTransport(clk)

		writeEntered := make(chan struct{})
		opCanceled := make(chan struct{})
		releaseGate, release := newReleaseGate(t)
		defer release()

		tr.SetWriteHandler(func(ctx context.Context, _ []byte) error {
			close(writeEntered)
			select {
			case <-ctx.Done():
				close(opCanceled)
				<-releaseGate
				return ctx.Err()
			case <-releaseGate:
				return nil
			}
		})

		if err := st.Attach(tr); err != nil {
			t.Fatalf("Attach: %v", err)
		}

		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- st.WriteOpusEpoch(context.Background(), 1, []byte{0x11})
		}()
		waitForSignal(t, writeEntered, "WriteOpus entered")

		detachDone := make(chan struct {
			tr  Transport
			err error
		}, 1)
		go func() {
			old, err := st.Detach(context.Background())
			detachDone <- struct {
				tr  Transport
				err error
			}{old, err}
		}()

		waitForSignal(t, opCanceled, "Detach canceled in-flight WriteOpus ctx")
		if st.Attached() {
			t.Fatal("expected Attached() == false while Detach draining")
		}
		select {
		case res := <-detachDone:
			t.Fatalf("Detach returned before in-flight WriteOpus exited: %+v", res)
		default:
		}

		// New write attempts while draining fail immediately with ErrTransportDetached.
		if err := st.WriteOpus(context.Background(), []byte{0x22}); !errors.Is(err, ErrTransportDetached) {
			t.Fatalf("write during Detach = %v, want ErrTransportDetached", err)
		}

		release()
		res := <-detachDone
		if res.err != nil || res.tr != tr {
			t.Fatalf("Detach = (%v, %v), want (tr, nil)", res.tr, res.err)
		}
		tr.Close()

		writeErr := <-writeErrCh
		if !errors.Is(writeErr, ErrTransportDetached) || !errors.Is(writeErr, errTransportDetachInterrupted) {
			t.Fatalf("interrupted WriteOpus = %v, want errTransportDetachInterrupted/ErrTransportDetached", writeErr)
		}
		if tr.postCloseCalls.Load() != 0 {
			t.Fatalf("postCloseCalls = %d, want 0", tr.postCloseCalls.Load())
		}
	})

	t.Run("GracefulDetachInFlightSetSpeaking", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr := newClosableFakeTransport(clk)

		speakEntered := make(chan struct{})
		opCanceled := make(chan struct{})
		releaseGate, release := newReleaseGate(t)
		defer release()

		tr.SetSpeakHandler(func(ctx context.Context, _ disgovoice.SpeakingFlags) error {
			close(speakEntered)
			<-ctx.Done()
			close(opCanceled)
			<-releaseGate
			return ctx.Err()
		})

		if err := st.Attach(tr); err != nil {
			t.Fatalf("Attach: %v", err)
		}

		speakErrCh := make(chan error, 1)
		go func() {
			speakErrCh <- st.SetSpeakingEpoch(context.Background(), 1, disgovoice.SpeakingFlagMicrophone)
		}()
		waitForSignal(t, speakEntered, "SetSpeaking entered")

		detachResCh := make(chan error, 1)
		go func() {
			_, err := st.Detach(context.Background())
			detachResCh <- err
		}()
		waitForSignal(t, opCanceled, "Detach canceled in-flight SetSpeaking ctx")
		if !st.Draining() {
			t.Fatal("expected Draining() == true while SetSpeaking still in flight")
		}

		release()
		if err := <-detachResCh; err != nil {
			t.Fatalf("Detach = %v, want nil", err)
		}
		tr.Close()
		if err := <-speakErrCh; !errors.Is(err, ErrTransportDetached) {
			t.Fatalf("interrupted SetSpeaking = %v, want ErrTransportDetached", err)
		}
		if st.Draining() || tr.postCloseCalls.Load() != 0 {
			t.Fatalf("draining=%v postClose=%d, want false/0", st.Draining(), tr.postCloseCalls.Load())
		}
	})

	t.Run("ConcurrentWritersAndHandoffsZeroCallsAfterClose", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()

		initial := newClosableFakeTransport(clk)
		if err := st.Attach(initial); err != nil {
			t.Fatalf("Attach initial: %v", err)
		}

		stopWriters := make(chan struct{})
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopWriters:
						return
					default:
						_ = st.DAVEReady()
						_ = st.SetSpeaking(context.Background(), disgovoice.SpeakingFlagMicrophone)
						_ = st.WriteOpus(context.Background(), []byte{0x01, 0x02})
					}
				}
			}()
		}

		retired := []*closableFakeTransport{}
		for range 6 {
			old, err := st.Detach(context.Background())
			if err != nil {
				t.Fatalf("Detach error: %v", err)
			}
			if old != nil {
				ct := old.(*closableFakeTransport)
				ct.Close()
				retired = append(retired, ct)
			}
			next := newClosableFakeTransport(clk)
			if err := st.Attach(next); err != nil {
				t.Fatalf("Attach next error: %v", err)
			}
		}

		close(stopWriters)
		wg.Wait()

		final, err := st.Close(context.Background())
		if err != nil {
			t.Fatalf("Close error: %v", err)
		}
		if final != nil {
			ct := final.(*closableFakeTransport)
			ct.Close()
			retired = append(retired, ct)
		}
		for i, ct := range retired {
			if ct.postCloseCalls.Load() != 0 {
				t.Fatalf("retired transport[%d] saw %d calls after Close()", i, ct.postCloseCalls.Load())
			}
		}
	})
}

func TestSwitchableTransportForcedTeardownAndDraining(t *testing.T) {
	t.Run("DetachTimeoutDrainingRejectsAttachAndRecoversOnRelease", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)

		writeEntered := make(chan struct{})
		releaseGate, release := newReleaseGate(t)
		defer release()
		tr1.SetWriteHandler(func(_ context.Context, _ []byte) error {
			close(writeEntered)
			<-releaseGate
			return nil
		})

		_ = st.Attach(tr1)
		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- st.WriteOpusEpoch(context.Background(), 1, []byte{0x01})
		}()
		waitForSignal(t, writeEntered, "tr1 WriteOpus blocked ignoring ctx")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		old, err := st.Detach(canceledCtx)
		if !errors.Is(err, ErrTransportDetachTimeout) || old != tr1 {
			t.Fatalf("Detach(canceled) = (%v, %v), want (tr1, ErrTransportDetachTimeout)", old, err)
		}
		if st.Attached() || !st.Draining() {
			t.Fatalf("expected attached=false draining=true, got %v/%v", st.Attached(), st.Draining())
		}

		// Attach while old slot still draining MUST fail cleanly without touching tr2.
		if err := st.Attach(tr2); !errors.Is(err, ErrTransportDetaching) {
			t.Fatalf("Attach while draining = %v, want ErrTransportDetaching", err)
		}
		if tr2.daveCalls.Load() != 0 || len(tr2.Events()) != 0 {
			t.Fatalf("tr2 touched while rejected: %+v", tr2.Events())
		}

		// Retry Detach enters the drain wait while op is still in flight and returns (tr1, nil) on release.
		type detachResult struct {
			tr  Transport
			err error
		}
		retryDone := make(chan detachResult, 1)
		retryWaiting := make(chan struct{})
		setSwitchableOnDrainWait(st, func() {
			setSwitchableOnDrainWait(st, nil)
			close(retryWaiting)
		})
		go func() {
			retryOld, retryErr := st.Detach(context.Background())
			retryDone <- detachResult{tr: retryOld, err: retryErr}
		}()
		waitForSignal(t, retryWaiting, "retry Detach entered drain wait")
		select {
		case res := <-retryDone:
			t.Fatalf("retry Detach returned before op released: %+v", res)
		default:
		}

		release()
		res := <-retryDone
		if res.err != nil || res.tr != tr1 {
			t.Fatalf("retry Detach = (%v, %v), want (tr1, nil)", res.tr, res.err)
		}
		if err := <-writeErrCh; err != nil {
			t.Fatalf("unblocked WriteOpus = %v, want nil", err)
		}
		if st.Draining() {
			t.Fatal("expected Draining() == false after op returned")
		}
		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2) after drain = %v, want nil", err)
		}
	})

	t.Run("ForcedCloseUnblocksSenderAndKeepsAudioSenderAlive", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)

		writeEntered := make(chan struct{})
		closeUnblock := make(chan struct{})
		var closeOnce sync.Once
		tr1.onClose = func() {
			closeOnce.Do(func() { close(closeUnblock) })
		}
		tr1.SetWriteHandler(func(_ context.Context, frame []byte) error {
			if bytes.Equal(frame, []byte{0xAA, 0x02}) {
				close(writeEntered)
				<-closeUnblock
				return net.ErrClosed
			}
			return nil
		})

		_ = st.Attach(tr1)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())
		defer cleanupSenderAndRetirer(t, sender, retirer)

		ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xAA, 0x01}, {0xAA, 0x02}, {0xAA, 0x03}}, nil)
		lease, _ := retirer.Reserve()
		if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}

		// Tick 0 sends frame 1; Tick 1 blocks on frame 2 inside tr1.
		tr1.WaitWrites(t, 1, 2*time.Second)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
		clk.Advance(DefaultFrameInterval)
		waitForSignal(t, writeEntered, "sender blocked inside tr1 WriteOpus(frame 2)")

		// Detach times out because tr1 blocked ignoring ctx -> owner executes Forced Teardown (tr1.Close()).
		expiredCtx, cancel := context.WithCancel(context.Background())
		cancel()
		old, err := st.Detach(expiredCtx)
		if !errors.Is(err, ErrTransportDetachTimeout) || old != tr1 {
			t.Fatalf("Detach = (%v, %v), want (tr1, ErrTransportDetachTimeout)", old, err)
		}
		tr1.Close()

		// Sender MUST survive forced teardown (net.ErrClosed mapped to errTransportDetachInterrupted),
		// draining clears, and tr2 resumes cleanly on frame 3 without duplicating interrupted frame 2.
		if _, err := st.Detach(context.Background()); err != nil {
			t.Fatalf("post-forced-close drain Detach = %v, want nil", err)
		}
		if st.Draining() {
			t.Fatal("expected Draining() == false after forced close")
		}
		select {
		case <-sender.Done():
			t.Fatalf("sender unexpectedly exited on forced teardown: %v", sender.Err())
		default:
		}
		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("expected zero post-Close calls on tr1, got %d", tr1.postCloseCalls.Load())
		}

		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2) = %v, want nil", err)
		}
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
		clk.Advance(DefaultFrameInterval)
		tr2.WaitWrites(t, 1, 2*time.Second)

		if hist := tr2.SpeakingHistory(); len(hist) < 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("expected SpeakingFlagMicrophone on tr2, got %v", hist)
		}
		if got := tr2.OpusFrames(); len(got) != 1 || !bytes.Equal(got[0], []byte{0xAA, 0x03}) {
			t.Fatalf("tr2 OpusFrames = %x, want exact [0xAA03] without duplicating interrupted frame 2", got)
		}
	})

	t.Run("CloseWhileDrainingAndPermanentStuckShutdownBounds", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr1.SetDAVEReady(false)

		writeEntered := make(chan struct{})
		releaseGate, release := newReleaseGate(t)
		t.Cleanup(release)
		tr1.SetWriteHandler(func(_ context.Context, _ []byte) error {
			close(writeEntered)
			<-releaseGate
			return nil
		})

		_ = st.Attach(tr1)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, readyCh, releaseSrc := newGatedFakeTrackSource(t, []byte{0x99})
		defer releaseSrc()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			CommandTimeout: 40 * time.Millisecond,
			clock:          clk,
		})
		if err != nil {
			t.Fatalf("NewPlaybackController: %v", err)
		}
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "stuck"}); err != nil {
			t.Fatalf("Play: %v", err)
		}
		waitForSignal(t, readyCh, "stuck frame buffered")
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		tr1.SetDAVEReady(true)
		clk.Advance(DefaultFrameInterval)
		waitForSignal(t, writeEntered, "WriteOpus permanently stuck")

		// Both SwitchableTransport.Close(shortCtx) and PlaybackController.Close(shortCtx) stay bounded.
		shortCtx1, cancel1 := context.WithCancel(context.Background())
		cancel1()
		closedTr, closeStErr := st.Close(shortCtx1)
		if !errors.Is(closeStErr, ErrTransportDetachTimeout) || closedTr != tr1 {
			t.Fatalf("SwitchableTransport.Close = (%v, %v), want (tr1, ErrTransportDetachTimeout)", closedTr, closeStErr)
		}
		if err := st.Attach(newFakeTransport(clk)); !errors.Is(err, ErrTransportClosed) {
			t.Fatalf("Attach after Close = %v, want ErrTransportClosed", err)
		}
		if err := st.WriteOpus(context.Background(), []byte{0x01}); !errors.Is(err, ErrTransportClosed) {
			t.Fatalf("WriteOpus after Close = %v, want ErrTransportClosed", err)
		}
		if err := st.SetSpeaking(context.Background(), disgovoice.SpeakingFlagMicrophone); !errors.Is(err, ErrTransportClosed) {
			t.Fatalf("SetSpeaking after Close = %v, want ErrTransportClosed", err)
		}

		shortCtx2, cancel2 := context.WithCancel(context.Background())
		cancel2()
		ctrlCloseErr := ctrl.Close(shortCtx2)
		if !errors.Is(ctrlCloseErr, ErrSenderShutdownTimeout) {
			t.Fatalf("PlaybackController.Close = %v, want ErrSenderShutdownTimeout", ctrlCloseErr)
		}

		// Clean release unwinds draining Close waiter cleanly with zero panics or leaks.
		type closeResult struct {
			tr  Transport
			err error
		}
		closeDone := make(chan closeResult, 1)
		closeWaiting := make(chan struct{})
		setSwitchableOnDrainWait(st, func() {
			setSwitchableOnDrainWait(st, nil)
			close(closeWaiting)
		})
		go func() {
			tr, err := st.Close(context.Background())
			closeDone <- closeResult{tr: tr, err: err}
		}()
		waitForSignal(t, closeWaiting, "Close entered drain wait")
		select {
		case res := <-closeDone:
			t.Fatalf("Close returned before op released: %+v", res)
		default:
		}

		release()
		closeRes := <-closeDone
		if closeRes.err != nil || closeRes.tr != tr1 {
			t.Fatalf("post-release Close = (%v, %v), want (tr1, nil)", closeRes.tr, closeRes.err)
		}
		if st.Draining() {
			t.Fatal("expected Draining() == false after release")
		}
		mustWaitDone(t, sender.Done(), 2*time.Second)
	})

	t.Run("ForcedCloseAfterWriteTimeoutKeepsAudioSenderAlive", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)

		writeTimedOut := make(chan struct{})
		writeCtxErrCh := make(chan error, 1)
		closeUnblock := make(chan struct{})
		var closeOnce sync.Once
		tr1.onClose = func() {
			closeOnce.Do(func() { close(closeUnblock) })
		}
		tr1.SetWriteHandler(func(ctx context.Context, frame []byte) error {
			if bytes.Equal(frame, []byte{0xAA, 0x02}) {
				<-ctx.Done()
				writeCtxErrCh <- ctx.Err()
				close(writeTimedOut)
				<-closeUnblock
				return net.ErrClosed
			}
			return nil
		})

		_ = st.Attach(tr1)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{
			clock:        clk,
			WriteTimeout: 15 * time.Millisecond,
		})
		_ = sender.Start(context.Background())
		defer cleanupSenderAndRetirer(t, sender, retirer)

		ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xAA, 0x01}, {0xAA, 0x02}, {0xAA, 0x03}}, nil)
		lease, _ := retirer.Reserve()
		if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}

		// Tick 0 sends frame 1; Tick 1 enters WriteOpus(frame 2) and waits for WriteTimeout to expire.
		tr1.WaitWrites(t, 1, 2*time.Second)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
		clk.Advance(DefaultFrameInterval)
		waitForSignal(t, writeTimedOut, "WriteOpus WriteTimeout expired while blocked in tr1")
		if ctxErr := <-writeCtxErrCh; !errors.Is(ctxErr, context.DeadlineExceeded) {
			t.Fatalf("expected opCtx DeadlineExceeded before Detach, got %v", ctxErr)
		}

		// Detach times out, then owner force-closes tr1 returning net.ErrClosed after WriteTimeout expiry.
		expiredCtx, cancel := context.WithCancel(context.Background())
		cancel()
		old, err := st.Detach(expiredCtx)
		if !errors.Is(err, ErrTransportDetachTimeout) || old != tr1 {
			t.Fatalf("Detach = (%v, %v), want (tr1, ErrTransportDetachTimeout)", old, err)
		}
		tr1.Close()

		if drainedOld, err := st.Detach(context.Background()); err != nil || drainedOld != tr1 {
			t.Fatalf("post-forced-close drain Detach = (%v, %v), want (tr1, nil)", drainedOld, err)
		}
		if st.Draining() {
			t.Fatal("expected Draining() == false after forced close")
		}
		select {
		case <-sender.Done():
			t.Fatalf("sender unexpectedly exited on forced teardown after WriteTimeout: %v", sender.Err())
		default:
		}
		if gotErrs := sender.Stats().WriteErrors; gotErrs != 0 {
			t.Fatalf("expected 0 WriteErrors on post-timeout forced teardown, got %d", gotErrs)
		}
		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("expected zero post-Close calls on tr1, got %d", tr1.postCloseCalls.Load())
		}

		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2) = %v, want nil", err)
		}
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
		clk.Advance(DefaultFrameInterval)
		tr2.WaitWrites(t, 1, 2*time.Second)

		if hist := tr2.SpeakingHistory(); len(hist) < 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("expected SpeakingFlagMicrophone on tr2, got %v", hist)
		}
		if got := tr2.OpusFrames(); len(got) != 1 || !bytes.Equal(got[0], []byte{0xAA, 0x03}) {
			t.Fatalf("tr2 OpusFrames = %x, want exact [0xAA03] without duplicating interrupted frame 2", got)
		}
	})

	t.Run("ForcedCloseAfterSpeakTimeoutKeepsAudioSenderAlive", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			termErr error
		}{
			{name: "NetErrClosed", termErr: net.ErrClosed},
			{name: "GatewayNotConnected", termErr: disgovoice.ErrGatewayNotConnected},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				st := NewSwitchableTransport()
				tr1 := newClosableFakeTransport(clk)
				tr2 := newClosableFakeTransport(clk)

				speakTimedOut := make(chan struct{})
				speakCtxErrCh := make(chan error, 1)
				closeUnblock := make(chan struct{})
				var closeOnce sync.Once
				tr1.onClose = func() {
					closeOnce.Do(func() { close(closeUnblock) })
				}
				tr1.SetSpeakHandler(func(ctx context.Context, _ disgovoice.SpeakingFlags) error {
					<-ctx.Done()
					speakCtxErrCh <- ctx.Err()
					close(speakTimedOut)
					<-closeUnblock
					return tc.termErr
				})

				_ = st.Attach(tr1)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(st, SenderOptions{
					clock:        clk,
					SpeakTimeout: 15 * time.Millisecond,
				})
				_ = sender.Start(context.Background())
				defer cleanupSenderAndRetirer(t, sender, retirer)

				ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xBB, 0x01}, {0xBB, 0x02}}, nil)
				lease, _ := retirer.Reserve()
				if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
					t.Fatalf("SetStream error: %v", err)
				}

				waitForSignal(t, speakTimedOut, "SetSpeaking SpeakTimeout expired while blocked in tr1")
				if ctxErr := <-speakCtxErrCh; !errors.Is(ctxErr, context.DeadlineExceeded) {
					t.Fatalf("expected opCtx DeadlineExceeded before Detach, got %v", ctxErr)
				}

				expiredCtx, cancel := context.WithCancel(context.Background())
				cancel()
				old, err := st.Detach(expiredCtx)
				if !errors.Is(err, ErrTransportDetachTimeout) || old != tr1 {
					t.Fatalf("Detach = (%v, %v), want (tr1, ErrTransportDetachTimeout)", old, err)
				}
				tr1.Close()

				if drainedOld, err := st.Detach(context.Background()); err != nil || drainedOld != tr1 {
					t.Fatalf("post-forced-close drain Detach = (%v, %v), want (tr1, nil)", drainedOld, err)
				}
				if st.Draining() {
					t.Fatal("expected Draining() == false after forced close")
				}
				select {
				case <-sender.Done():
					t.Fatalf("sender unexpectedly exited on forced SpeakTimeout teardown: %v", sender.Err())
				default:
				}
				if gotErrs := sender.Stats().WriteErrors; gotErrs != 0 {
					t.Fatalf("expected 0 WriteErrors on post-SpeakTimeout forced teardown, got %d", gotErrs)
				}
				if tr1.postCloseCalls.Load() != 0 {
					t.Fatalf("expected zero post-Close calls on tr1, got %d", tr1.postCloseCalls.Load())
				}

				if err := st.Attach(tr2); err != nil {
					t.Fatalf("Attach(tr2) = %v, want nil", err)
				}
				clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
				clk.Advance(DefaultFrameInterval)
				tr2.WaitWrites(t, 1, 2*time.Second)

				if hist := tr2.SpeakingHistory(); len(hist) < 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
					t.Fatalf("expected SpeakingFlagMicrophone on tr2, got %v", hist)
				}
				if got := tr2.OpusFrames(); len(got) != 1 || !bytes.Equal(got[0], []byte{0xBB, 0x01}) {
					t.Fatalf("tr2 OpusFrames = %x, want exact [0xBB01] via preserved pendingFrame", got)
				}
			})
		}
	})

	t.Run("ConcurrentDetachCallersDifferentDeadlines", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)

		writeEntered := make(chan struct{})
		releaseGate, release := newReleaseGate(t)
		defer release()
		tr1.SetWriteHandler(func(_ context.Context, _ []byte) error {
			close(writeEntered)
			<-releaseGate
			return nil
		})

		_ = st.Attach(tr1)
		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- st.WriteOpusEpoch(context.Background(), 1, []byte{0x01})
		}()
		waitForSignal(t, writeEntered, "tr1 WriteOpus blocked ignoring ctx")

		type detachRes struct {
			tr  Transport
			err error
		}
		waitersEntered := make(chan struct{}, 2)
		setSwitchableOnDrainWait(st, func() {
			waitersEntered <- struct{}{}
		})
		defer setSwitchableOnDrainWait(st, nil)

		shortCtx, cancelShort := context.WithCancel(context.Background())
		defer cancelShort()
		shortDone := make(chan detachRes, 1)
		longDone := make(chan detachRes, 1)

		go func() {
			tr, err := st.Detach(shortCtx)
			shortDone <- detachRes{tr: tr, err: err}
		}()
		go func() {
			tr, err := st.Detach(context.Background())
			longDone <- detachRes{tr: tr, err: err}
		}()

		waitForSignal(t, waitersEntered, "first Detach waiter entered drain wait")
		waitForSignal(t, waitersEntered, "second Detach waiter entered drain wait")
		setSwitchableOnDrainWait(st, nil)

		select {
		case res := <-shortDone:
			t.Fatalf("short Detach returned before cancel: %+v", res)
		case res := <-longDone:
			t.Fatalf("long Detach returned before release: %+v", res)
		default:
		}

		cancelShort()
		shortRes := <-shortDone
		if shortRes.tr != tr1 || !errors.Is(shortRes.err, ErrTransportDetachTimeout) || !errors.Is(shortRes.err, context.Canceled) {
			t.Fatalf("short Detach = (%v, %v), want (tr1, ErrTransportDetachTimeout wrapping Canceled)", shortRes.tr, shortRes.err)
		}
		if !st.Draining() {
			t.Fatal("expected Draining() == true while long Detach remains waiting")
		}
		select {
		case res := <-longDone:
			t.Fatalf("long Detach returned while in-flight write still blocked: %+v", res)
		default:
		}

		release()
		longRes := <-longDone
		if longRes.err != nil || longRes.tr != tr1 {
			t.Fatalf("long Detach = (%v, %v), want (tr1, nil)", longRes.tr, longRes.err)
		}
		if st.Draining() {
			t.Fatal("expected Draining() == false after release")
		}
		if err := <-writeErrCh; err != nil {
			t.Fatalf("unblocked WriteOpus = %v, want nil", err)
		}
	})
}

func TestSwitchableTransportCloseAndTerminalErrors(t *testing.T) {
	t.Run("CloseBetweenTicksTerminatesAudioSenderDeterministically", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())
		defer cleanupSenderAndRetirer(t, sender, retirer)

		ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xC1}, {0xC2}}, nil)
		lease, _ := retirer.Reserve()
		if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream: %v", err)
		}

		tr1.WaitWrites(t, 1, 2*time.Second)
		clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)

		old, err := st.Close(context.Background())
		if err != nil || old != tr1 {
			t.Fatalf("Close = (%v, %v), want (tr1, nil)", old, err)
		}
		tr1.Close()

		clk.Advance(DefaultFrameInterval)
		mustWaitDone(t, sender.Done(), 2*time.Second)

		if err := sender.Err(); !errors.Is(err, ErrTransportClosed) || !errors.Is(err, net.ErrClosed) {
			t.Fatalf("sender.Err() = %v, want ErrTransportClosed wrapping net.ErrClosed", err)
		}
		if held := sender.Stats().DAVEHeldTicks; held != 0 {
			t.Fatalf("expected 0 DAVEHeldTicks after Close, got %d", held)
		}
		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("postCloseCalls on tr1 = %d, want 0", tr1.postCloseCalls.Load())
		}
	})

	t.Run("CloseDuringInFlightWriteTerminatesAudioSenderDeterministically", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			returnOpErr bool
		}{
			{name: "WriteReturnsErr", returnOpErr: true},
			{name: "WriteReturnsNil", returnOpErr: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				st := NewSwitchableTransport()
				tr1 := newClosableFakeTransport(clk)

				writeEntered := make(chan struct{})
				releaseGate, release := newReleaseGate(t)
				t.Cleanup(release)
				tr1.SetWriteHandler(func(ctx context.Context, frame []byte) error {
					if bytes.Equal(frame, []byte{0xD2}) {
						close(writeEntered)
						if tc.returnOpErr {
							<-ctx.Done()
							<-releaseGate
							return ctx.Err()
						}
						<-releaseGate
					}
					return nil
				})

				_ = st.Attach(tr1)
				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(st, SenderOptions{
					clock:        clk,
					WriteTimeout: 5 * time.Second,
				})
				_ = sender.Start(context.Background())
				defer cleanupSenderAndRetirer(t, sender, retirer)

				ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xD1}, {0xD2}, {0xD3}}, nil)
				lease, _ := retirer.Reserve()
				if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
					t.Fatalf("SetStream: %v", err)
				}

				tr1.WaitWrites(t, 1, 2*time.Second)
				clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
				clk.Advance(DefaultFrameInterval)
				waitForSignal(t, writeEntered, "sender blocked inside tr1 WriteOpus(frame 2)")

				type closeRes struct {
					tr  Transport
					err error
				}
				closeWaiting := make(chan struct{})
				closeResCh := make(chan closeRes, 1)
				setSwitchableOnDrainWait(st, func() {
					setSwitchableOnDrainWait(st, nil)
					close(closeWaiting)
				})
				go func() {
					tr, err := st.Close(context.Background())
					closeResCh <- closeRes{tr: tr, err: err}
				}()

				waitForSignal(t, closeWaiting, "Close entered drain wait during in-flight write")
				select {
				case <-sender.Done():
					t.Fatal("sender exited before in-flight write released")
				case res := <-closeResCh:
					t.Fatalf("Close returned before in-flight write released: %+v", res)
				default:
				}

				release()
				res := <-closeResCh
				if res.err != nil || res.tr != tr1 {
					t.Fatalf("Close = (%v, %v), want (tr1, nil)", res.tr, res.err)
				}
				tr1.Close()

				if !tc.returnOpErr {
					_, exited := clk.waitParkedOrDone(t, sender.Done(), 2*time.Second)
					if !exited {
						clk.Advance(DefaultFrameInterval)
					}
				}
				mustWaitDone(t, sender.Done(), 2*time.Second)

				if err := sender.Err(); !errors.Is(err, ErrTransportClosed) || !errors.Is(err, net.ErrClosed) {
					t.Fatalf("sender.Err() = %v, want ErrTransportClosed wrapping net.ErrClosed", err)
				}
				if st.Draining() {
					t.Fatal("expected Draining() == false after Close unwinds")
				}
				if held := sender.Stats().DAVEHeldTicks; held != 0 {
					t.Fatalf("expected 0 DAVEHeldTicks after Close, got %d", held)
				}
				if tr1.postCloseCalls.Load() != 0 {
					t.Fatalf("postCloseCalls on tr1 = %d, want 0", tr1.postCloseCalls.Load())
				}
			})
		}
	})

	t.Run("AttachedTerminalTransportErrorsTerminateAudioSender", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			op      string
			termErr error
		}{
			{name: "WriteNetErrClosed", op: "write", termErr: net.ErrClosed},
			{name: "WriteGatewayNotConnected", op: "write", termErr: disgovoice.ErrGatewayNotConnected},
			{name: "SpeakNetErrClosed", op: "speak", termErr: net.ErrClosed},
			{name: "SpeakGatewayNotConnected", op: "speak", termErr: disgovoice.ErrGatewayNotConnected},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := newFakeClock(time.Unix(1700000000, 0))
				st := NewSwitchableTransport()
				tr1 := newClosableFakeTransport(clk)
				if tc.op == "write" {
					tr1.QueueWriteErrors(tc.termErr)
				} else {
					tr1.QueueSpeakErrors(tc.termErr)
				}
				_ = st.Attach(tr1)

				retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
				sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
				_ = sender.Start(context.Background())
				defer cleanupSenderAndRetirer(t, sender, retirer)

				ts, _, _ := startGatedTrackStream(t, 1, [][]byte{{0xE1}, {0xE2}}, nil)
				lease, _ := retirer.Reserve()
				if _, err := sender.SetStream(context.Background(), ts, lease); err != nil {
					t.Fatalf("SetStream: %v", err)
				}

				mustWaitDone(t, sender.Done(), 2*time.Second)
				gotErr := sender.Err()
				if !errors.Is(gotErr, tc.termErr) {
					t.Fatalf("sender.Err() = %v, want %v", gotErr, tc.termErr)
				}
				if errors.Is(gotErr, ErrTransportDetached) || errors.Is(gotErr, ErrTransportClosed) {
					t.Fatalf("sender.Err() = %v, should preserve genuine attached error", gotErr)
				}
				_, _ = st.Close(context.Background())
			})
		}
	})
}

func TestSwitchableTransportEpochSyncWithAudioSender(t *testing.T) {
	swapHookedSend := func(
		t *testing.T,
		targetOp string,
		triggerOnCall int,
		pauseBeforeOp bool,
		frames [][]byte,
	) (tr1, tr2 *closableFakeTransport, stats observe.SenderStatsSnapshot) {
		t.Helper()
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 = newClosableFakeTransport(clk)
		tr2 = newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		var seenCalls atomic.Int32
		var swapped atomic.Bool
		var s *AudioSender
		s, _ = NewPersistentAudioSender(st, SenderOptions{
			clock: clk,
			beforeTransportSend: func(op string) {
				if op == targetOp && int(seenCalls.Add(1)) == triggerOnCall && swapped.CompareAndSwap(false, true) {
					old, err := st.Detach(context.Background())
					if err != nil || old != tr1 {
						t.Errorf("hook Detach = (%v, %v)", old, err)
						return
					}
					tr1.Close()
					if err := st.Attach(tr2); err != nil {
						t.Errorf("hook Attach = %v", err)
					}
				}
			},
		})
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		_ = s.Start(context.Background())
		t.Cleanup(func() { cleanupSenderAndRetirer(t, s, retirer) })

		ts, _ := startFiniteTrackStreamReady(t, 10, frames...)
		lease, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), ts, lease)

		if pauseBeforeOp {
			tr1.WaitWrites(t, 1, 2*time.Second)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
			if err := s.Pause(context.Background()); err != nil {
				t.Fatalf("Pause error: %v", err)
			}
			// Advance until targetOp fires (tick 1 for silence #1, or tick 5 for speak_off).
			ticksNeeded := 1
			if targetOp == "speak_off" {
				ticksNeeded = DefaultSilenceTrailFrames
			}
			advanceTicks(t, s, clk, ticksNeeded, DefaultFrameInterval)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
			if !swapped.Load() {
				t.Fatalf("targetOp %q never fired", targetOp)
			}
			advanceTicks(t, s, clk, 4, DefaultFrameInterval)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
			return tr1, tr2, s.Stats()
		}

		if targetOp == "write_opus" && triggerOnCall == 2 {
			// Tick 0 sends frame 1 to tr1; tick 1 triggers handoff (0 writes on tick 1).
			tr1.WaitWrites(t, 1, 2*time.Second)
			advanceTicks(t, s, clk, 1, DefaultFrameInterval)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		} else {
			// Tick 0 triggers speak_on or tick-0 write_opus handoff (0 writes on tick 0).
			advanceTicks(t, s, clk, 1, DefaultFrameInterval)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		}
		if !swapped.Load() {
			t.Fatalf("targetOp %q (call #%d) never fired", targetOp, triggerOnCall)
		}

		// Finite track: wantTr2Writes includes remaining active frames + 5 silence trail frames.
		wantTr2Writes := len(frames) + DefaultSilenceTrailFrames
		if targetOp == "write_opus" && triggerOnCall == 2 {
			// Frame 1 was sent to tr1 before the tick-1 swap.
			wantTr2Writes--
		}
		waitControllerTrackIdle(t, s, tr2.fakeTransport, clk, wantTr2Writes)
		return tr1, tr2, s.Stats()
	}

	t.Run("EpochChangeBetweenDAVEReadyAndSetSpeaking", func(t *testing.T) {
		want := [][]byte{{0x01}, {0x02}, {0x03}}
		tr1, tr2, stats := swapHookedSend(t, "speak_on", 1, false, want)

		if tr1.postCloseCalls.Load() != 0 || len(tr1.Events()) != 0 {
			t.Fatalf("tr1 received unexpected calls: postClose=%d events=%+v", tr1.postCloseCalls.Load(), tr1.Events())
		}
		if hist := tr2.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("tr2 speaking history = %v, want [Microphone, None]", hist)
		}
		got := tr2.OpusFrames()
		if len(got) != len(want)+DefaultSilenceTrailFrames {
			t.Fatalf("tr2 frames len = %d, want %d", len(got), len(want)+DefaultSilenceTrailFrames)
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("frame[%d] = %x, want %x", i, got[i], want[i])
			}
		}
		if stats.WriteErrors != 0 {
			t.Fatalf("expected 0 WriteErrors on handoff, got %d", stats.WriteErrors)
		}
	})

	t.Run("EpochChangeSameTickBetweenSetSpeakingAndWriteOpus", func(t *testing.T) {
		want := [][]byte{{0x31}, {0x32}, {0x33}}
		// triggerOnCall=1 on write_opus: tick 0 sends SpeakingFlagMicrophone on tr1,
		// then swaps tr1 -> tr2 immediately before WriteOpusEpoch(1, 0x31).
		tr1, tr2, stats := swapHookedSend(t, "write_opus", 1, false, want)

		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("postCloseCalls on tr1 = %d", tr1.postCloseCalls.Load())
		}
		if hist := tr1.SpeakingHistory(); len(hist) != 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("tr1 speaking history = %v, want [Microphone]", hist)
		}
		if len(tr1.OpusFrames()) != 0 {
			t.Fatalf("stale frame reached tr1: %x", tr1.OpusFrames())
		}
		if hist := tr2.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("tr2 speaking history = %v, want [Microphone, None]", hist)
		}
		ev2 := tr2.Events()
		if len(ev2) == 0 || ev2[0].kind != "speak" || ev2[0].flags != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("tr2 first event must be SpeakingFlagMicrophone, got %+v", ev2)
		}
		got2 := tr2.OpusFrames()
		if len(got2) != len(want)+DefaultSilenceTrailFrames {
			t.Fatalf("tr2 frames len = %d, want %d", len(got2), len(want)+DefaultSilenceTrailFrames)
		}
		for i := range want {
			if !bytes.Equal(got2[i], want[i]) {
				t.Fatalf("tr2 frame[%d] = %x, want %x", i, got2[i], want[i])
			}
		}
		if stats.WriteErrors != 0 {
			t.Fatalf("expected 0 WriteErrors on same-tick handoff, got %d", stats.WriteErrors)
		}
	})

	t.Run("EpochChangeBetweenDAVEReadyAndWriteOpusAfterSpeakingOnOldConn", func(t *testing.T) {
		want := [][]byte{{0x11}, {0x12}, {0x13}}
		// triggerOnCall=2: tick 0 sends SpeakingFlagMicrophone + frame 1 (0x11) to tr1;
		// tick 1 triggers handoff right before WriteOpusEpoch(1, 0x12).
		tr1, tr2, stats := swapHookedSend(t, "write_opus", 2, false, want)

		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("postCloseCalls on tr1 = %d", tr1.postCloseCalls.Load())
		}
		// tr1 sent SpeakingFlagMicrophone + frame 1; tr2 MUST still receive SpeakingFlagMicrophone before frames 2 & 3!
		if hist := tr1.SpeakingHistory(); len(hist) != 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("tr1 speaking history = %v, want [Microphone]", hist)
		}
		if hist := tr2.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("tr2 speaking history = %v, want [Microphone, None]", hist)
		}
		ev2 := tr2.Events()
		if len(ev2) == 0 || ev2[0].kind != "speak" || ev2[0].flags != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("tr2 first event must be SpeakingFlagMicrophone, got %+v", ev2)
		}
		// Verify no frame dropped or duplicated: tr1 frames + tr2 active frames == want.
		got1 := tr1.OpusFrames()
		got2 := tr2.OpusFrames()
		combined := append(got1, got2[:len(got2)-DefaultSilenceTrailFrames]...)
		if len(combined) != len(want) {
			t.Fatalf("combined active frames = %x, want %x", combined, want)
		}
		for i := range want {
			if !bytes.Equal(combined[i], want[i]) {
				t.Fatalf("combined[%d] = %x, want %x", i, combined[i], want[i])
			}
		}
		if stats.WriteErrors != 0 {
			t.Fatalf("expected 0 WriteErrors on handoff, got %d", stats.WriteErrors)
		}
	})

	t.Run("NoStaleSilenceFramesOrSpeakingNoneOnReplacementConn", func(t *testing.T) {
		for _, target := range []string{"write_silence", "speak_off"} {
			t.Run(target, func(t *testing.T) {
				_, tr2, stats := swapHookedSend(t, target, 1, true, [][]byte{{0x21}, {0x22}})
				if len(tr2.Events()) != 0 {
					t.Fatalf("expected zero stale silence/speak_off events on tr2, got %+v", tr2.Events())
				}
				if stats.WriteErrors != 0 {
					t.Fatalf("expected 0 WriteErrors on handoff, got %d", stats.WriteErrors)
				}
			})
		}
	})

	t.Run("SetStreamAndDetachClearPendingFrame", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		var swapped atomic.Bool
		pausedDetached := make(chan struct{})
		s, _ := NewPersistentAudioSender(st, SenderOptions{
			clock: clk,
			beforeTransportSend: func(op string) {
				if op == "speak_on" && swapped.CompareAndSwap(false, true) {
					_, _ = st.Detach(context.Background())
					close(pausedDetached)
				}
			},
		})
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		_ = s.Start(context.Background())
		defer cleanupSenderAndRetirer(t, s, retirer)

		tsA, _, _ := startGatedTrackStream(t, 20, [][]byte{{0xA1}, {0xA2}}, nil)
		leaseA, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), tsA, leaseA)
		waitForSignal(t, pausedDetached, "Track A rejected pre-call and stashed pendingFrame")
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		// Replace Track A with Track B while detached -> Track A's pendingFrame must NOT leak to Track B.
		tsB, _, _ := startGatedTrackStream(t, 21, [][]byte{{0xB1}}, nil)
		leaseB, _ := retirer.Reserve()
		detA, err := s.SetStream(context.Background(), tsB, leaseB)
		if err != nil {
			t.Fatalf("SetStream(tsB) error: %v", err)
		}
		_ = detA.Lease.Consume(detA.Stream)

		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2): %v", err)
		}
		advanceTicks(t, s, clk, 7, DefaultFrameInterval)
		got := tr2.OpusFrames()
		if len(got) == 0 || !bytes.Equal(got[0], []byte{0xB1}) {
			t.Fatalf("expected Track B frame [0xB1] first (no Track A leak), got %x", got)
		}
	})

	t.Run("DetachStreamClearsPendingFrame", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		var swapped atomic.Bool
		pausedDetached := make(chan struct{})
		s, _ := NewPersistentAudioSender(st, SenderOptions{
			clock: clk,
			beforeTransportSend: func(op string) {
				if op == "speak_on" && swapped.CompareAndSwap(false, true) {
					_, _ = st.Detach(context.Background())
					close(pausedDetached)
				}
			},
		})
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		_ = s.Start(context.Background())
		defer cleanupSenderAndRetirer(t, s, retirer)

		tsA, _, _ := startGatedTrackStream(t, 22, [][]byte{{0xA1}, {0xA2}}, nil)
		leaseA, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), tsA, leaseA)
		waitForSignal(t, pausedDetached, "Track A rejected pre-call and stashed pendingFrame")
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		detA, err := s.DetachStream(context.Background())
		if err != nil || detA.Stream != tsA {
			t.Fatalf("DetachStream = (%+v, %v), want tsA", detA, err)
		}
		_ = detA.Lease.Consume(detA.Stream)

		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2): %v", err)
		}
		if len(tr2.Events()) != 0 {
			t.Fatalf("Track A pendingFrame or speaking leaked after DetachStream: %+v", tr2.Events())
		}

		tsB, _, _ := startGatedTrackStream(t, 23, [][]byte{{0xB1}}, nil)
		leaseB, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), tsB, leaseB); err != nil {
			t.Fatalf("SetStream(tsB): %v", err)
		}
		tr2.WaitWrites(t, 1, 2*time.Second)
		got := tr2.OpusFrames()
		if len(got) == 0 || !bytes.Equal(got[0], []byte{0xB1}) {
			t.Fatalf("expected Track B frame [0xB1] first after DetachStream, got %x", got)
		}
	})
}

func TestSwitchableTransportPlaybackControllerContinuityAndMultiGuild(t *testing.T) {
	t.Run("ChannelMovePreservesTrackAndSuppressesFalseEvents", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		metrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		frames := make([][]byte, 10)
		for i := range frames {
			frames[i] = []byte{0x50, byte(i + 1)}
		}
		src, readyCh, release := newGatedFakeTrackSource(t, frames...)
		defer release()

		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		obs := newRecordingObserver(nil)
		completionHandled := make(chan struct{}, 1)
		ctrl, err := NewPlaybackController(sender, retirer, prov, ControllerOptions{
			Metrics:  metrics,
			Observer: obs,
			clock:    clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() {
					completionHandled <- struct{}{}
				},
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackController: %v", err)
		}

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "move-track"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, readyCh, "track frames buffered")

		// Transmit first 3 frames on tr1.
		stepUntilWrites(t, sender, tr1.fakeTransport, clk, 3)

		// Move handoff: detach tr1, close tr1, advance while detached, attach unready tr2, then mark tr2 DAVE-ready.
		old, err := st.Detach(context.Background())
		if err != nil || old != tr1 {
			t.Fatalf("Detach = (%v, %v)", old, err)
		}
		tr1.Close()

		advanceTicks(t, sender, clk, 3, DefaultFrameInterval)

		tr2.SetDAVEReady(false)
		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2): %v", err)
		}
		advanceTicks(t, sender, clk, 2, DefaultFrameInterval)
		if len(tr2.Events()) != 0 {
			t.Fatalf("expected zero events on unready tr2, got %+v", tr2.Events())
		}

		tr2.SetDAVEReady(true)
		stepUntilWrites(t, sender, tr2.fakeTransport, clk, 7) // frames 4..10
		// Allow finite track source to emit io.EOF and wait for Frames() closure before draining 5 silence frames.
		release()
		waitForSignal(t, src.closeCh, "TrackStream closed Frames() at EOF")
		waitControllerTrackIdle(t, sender, tr2.fakeTransport, clk, 12)
		waitForSignal(t, completionHandled, "controller handled track completion")

		if snap := ctrl.Snapshot(); snap.State != PlaybackIdle {
			t.Fatalf("expected natural completion back to PlaybackIdle, got %+v", snap)
		}
		waitControllerClose(t, ctrl)
		_, _ = st.Close(context.Background())

		if tr1.postCloseCalls.Load() != 0 {
			t.Fatalf("postCloseCalls on tr1 = %d, want 0", tr1.postCloseCalls.Load())
		}
		if len(tr1.OpusFrames()) != 3 {
			t.Fatalf("tr1 frames = %x, want 3 frames", tr1.OpusFrames())
		}
		if hist := tr2.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("tr2 speaking = %v, want [Microphone, None]", hist)
		}
		ev2 := tr2.Events()
		if len(ev2) == 0 || ev2[0].kind != "speak" || ev2[0].flags != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("expected SpeakingFlagMicrophone first on tr2, got %+v", ev2)
		}
		got1 := tr1.OpusFrames()
		got2 := tr2.OpusFrames()
		combined := append(got1, got2[:7]...)
		if len(combined) != 10 {
			t.Fatalf("expected 10 total active frames, got %d", len(combined))
		}
		for i := range frames {
			if !bytes.Equal(combined[i], frames[i]) {
				t.Fatalf("frame[%d] = %x, want %x", i, combined[i], frames[i])
			}
		}

		// Zero spurious TrackPaused/TrackResumed/SenderFailed observer events; exactly one TrackStarted + TrackEnded(finished).
		var started, finished int
		for _, ev := range obs.Events() {
			switch ev.Type {
			case PlaybackEventTrackStarted:
				started++
			case PlaybackEventTrackEnded:
				if ev.EndReason != TrackEndFinished {
					t.Fatalf("unexpected EndReason = %s", ev.EndReason)
				}
				finished++
			case PlaybackEventTrackPaused, PlaybackEventTrackResumed, PlaybackEventSenderFailed:
				t.Fatalf("unexpected spurious lifecycle event during move: %+v", ev)
			}
		}
		if started != 1 || finished != 1 {
			t.Fatalf("started=%d finished=%d, want 1/1 (%+v)", started, finished, obs.Events())
		}
	})

	t.Run("PauseAndResumeAcrossHandoff", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		tr2 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, readyCh, release := newGatedFakeTrackSource(t, []byte{0x01}, []byte{0x02}, []byte{0x03})
		defer release()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{clock: clk})

		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "pause-move"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, readyCh, "frames ready")
		stepUntilWrites(t, sender, tr1.fakeTransport, clk, 1)

		_, _ = st.Detach(context.Background())
		tr1.Close()

		// Explicit Pause while detached MUST remain effective once tr2 attaches.
		if err := ctrl.Pause(context.Background()); err != nil {
			t.Fatalf("Pause while detached error: %v", err)
		}
		if err := st.Attach(tr2); err != nil {
			t.Fatalf("Attach(tr2): %v", err)
		}
		advanceTicks(t, sender, clk, 4, DefaultFrameInterval)
		if len(tr2.Events()) != 0 {
			t.Fatalf("paused track leaked events onto tr2 before Resume: %+v", tr2.Events())
		}

		// Resume after handoff transmits SpeakingFlagMicrophone + exact remaining frames [0x02, 0x03].
		if err := ctrl.Resume(context.Background()); err != nil {
			t.Fatalf("Resume after handoff error: %v", err)
		}
		stepUntilWrites(t, sender, tr2.fakeTransport, clk, 2)
		got := tr2.OpusFrames()
		if !bytes.Equal(got[0], []byte{0x02}) || !bytes.Equal(got[1], []byte{0x03}) {
			t.Fatalf("resumed frames = %x, want [02 03]", got)
		}
		if hist := tr2.SpeakingHistory(); len(hist) == 0 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("expected SpeakingFlagMicrophone on tr2 after Resume, got %v", hist)
		}

		waitControllerClose(t, ctrl)
		_, _ = st.Close(context.Background())
	})

	t.Run("ShutdownWhileDetached", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		st := NewSwitchableTransport()
		tr1 := newClosableFakeTransport(clk)
		_ = st.Attach(tr1)

		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sender, _ := NewPersistentAudioSender(st, SenderOptions{clock: clk})
		_ = sender.Start(context.Background())

		src, readyCh, release := newGatedFakeTrackSource(t, []byte{0x01}, []byte{0x02})
		defer release()
		prov := newFakeTrackProvider(func(_ context.Context, _ TrackDescriptor) (audio.TrackSource, error) {
			return src, nil
		})
		ctrl, _ := NewPlaybackController(sender, retirer, prov, ControllerOptions{clock: clk})
		if err := ctrl.Play(context.Background(), TrackDescriptor{TrackID: "shut-detached"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitForSignal(t, readyCh, "frames ready")
		stepUntilWrites(t, sender, tr1.fakeTransport, clk, 1)

		_, _ = st.Detach(context.Background())
		tr1.Close()

		waitControllerClose(t, ctrl)
		if old, err := st.Close(context.Background()); err != nil || old != nil {
			t.Fatalf("Close while detached = (%v, %v), want (nil, nil)", old, err)
		}
	})

	t.Run("MultiGuildIndependentTransports", func(t *testing.T) {
		clkA := newFakeClock(time.Unix(1700000000, 0))
		clkB := newFakeClock(time.Unix(1700000000, 0))
		stA := NewSwitchableTransport()
		stB := NewSwitchableTransport()

		trA1 := newClosableFakeTransport(clkA)
		trA2 := newClosableFakeTransport(clkA)
		trB := newClosableFakeTransport(clkB)
		_ = stA.Attach(trA1)
		_ = stB.Attach(trB)

		retA, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		retB, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		sendA, _ := NewPersistentAudioSender(stA, SenderOptions{clock: clkA})
		sendB, _ := NewPersistentAudioSender(stB, SenderOptions{clock: clkB})
		_ = sendA.Start(context.Background())
		_ = sendB.Start(context.Background())

		framesA := [][]byte{{0xA1}, {0xA2}, {0xA3}, {0xA4}}
		framesB := [][]byte{{0xB1}, {0xB2}, {0xB3}, {0xB4}, {0xB5}, {0xB6}}
		srcA, readyA, relA := newGatedFakeTrackSource(t, framesA...)
		defer relA()
		srcB, readyB, relB := newGatedFakeTrackSource(t, framesB...)
		defer relB()

		ctrlA, _ := NewPlaybackController(sendA, retA, newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			return srcA, nil
		}), ControllerOptions{clock: clkA})
		ctrlB, _ := NewPlaybackController(sendB, retB, newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			return srcB, nil
		}), ControllerOptions{clock: clkB})

		_ = ctrlA.Play(context.Background(), TrackDescriptor{TrackID: "A"})
		_ = ctrlB.Play(context.Background(), TrackDescriptor{TrackID: "B"})
		waitForSignal(t, readyA, "Guild A buffered")
		waitForSignal(t, readyB, "Guild B buffered")

		// Guild A detaches/moves while Guild B continues streaming uninterrupted.
		stepUntilWrites(t, sendA, trA1.fakeTransport, clkA, 1)
		stepUntilWrites(t, sendB, trB.fakeTransport, clkB, 3)

		_, _ = stA.Detach(context.Background())
		trA1.Close()

		stepUntilWrites(t, sendB, trB.fakeTransport, clkB, 6)

		_ = stA.Attach(trA2)
		stepUntilWrites(t, sendA, trA2.fakeTransport, clkA, 3)

		waitControllerClose(t, ctrlA)
		waitControllerClose(t, ctrlB)
		_, _ = stA.Close(context.Background())
		_, _ = stB.Close(context.Background())

		if stB.TransportEpoch() != 0 || stA.TransportEpoch() != 0 {
			t.Fatal("expected closed transports at epoch 0")
		}
		if trA1.postCloseCalls.Load() != 0 {
			t.Fatalf("Guild A trA1 saw post-close calls: %d", trA1.postCloseCalls.Load())
		}
		if len(trB.OpusFrames()) < 6 || !bytes.Equal(trB.OpusFrames()[5], []byte{0xB6}) {
			t.Fatalf("Guild B disrupted by Guild A handoff: %x", trB.OpusFrames())
		}
	})
}
