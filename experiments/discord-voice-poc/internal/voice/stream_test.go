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

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

func TestTrackStreamValidationAndBoundedBackpressure(t *testing.T) {
	src := newFakeTrackSource()
	if _, err := StartTrackStream(context.Background(), nil, TrackStreamOptions{StreamID: 1}); !errors.Is(err, ErrNilTrackSource) {
		t.Fatalf("StartTrackStream(nil) err = %v, want ErrNilTrackSource", err)
	}
	if _, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 0}); !errors.Is(err, ErrInvalidStreamID) {
		t.Fatalf("StartTrackStream(StreamID=0) err = %v, want ErrInvalidStreamID", err)
	}
	if _, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 1, BufferFrames: -1}); err == nil {
		t.Fatalf("expected error for negative BufferFrames")
	}

	defSrc := newFakeTrackSource()
	defStream, err := StartTrackStream(context.Background(), defSrc, TrackStreamOptions{StreamID: 7, TrackID: "trk-7"})
	if err != nil {
		t.Fatalf("StartTrackStream(default) error: %v", err)
	}
	if defStream.BufferCapacity() != DefaultTrackBufferFrames {
		t.Fatalf("BufferCapacity = %d, want %d", defStream.BufferCapacity(), DefaultTrackBufferFrames)
	}
	if defStream.StreamID() != 7 || defStream.TrackID() != "trk-7" {
		t.Fatalf("unexpected identity: id=%d track=%q", defStream.StreamID(), defStream.TrackID())
	}
	mustWaitDone(t, defStream.Done(), time.Second)

	// Prove bounded backpressure with BufferFrames=3:
	// Calls 1..3 fill buffer, call 4 blocks on channel send, so call 5 cannot start until consumer reads 1 frame.
	var call atomic.Int32
	call4Entered := make(chan struct{})
	call5Entered := make(chan struct{})
	bpSrc := newFakeTrackSource()
	bpSrc.onNext = func(ctx context.Context) ([]byte, error) {
		n := call.Add(1)
		if n == 4 {
			close(call4Entered)
		}
		if n == 5 {
			close(call5Entered)
		}
		if n <= 5 {
			return []byte{byte(n)}, nil
		}
		return nil, io.EOF
	}

	ts, err := StartTrackStream(context.Background(), bpSrc, TrackStreamOptions{StreamID: 1, BufferFrames: 3})
	if err != nil {
		t.Fatalf("StartTrackStream(bp) error: %v", err)
	}
	defer func() {
		ts.Cancel()
		mustWaitDone(t, ts.Done(), time.Second)
	}()

	<-call4Entered
	select {
	case <-call5Entered:
		t.Fatal("pump pulled frame 5 before consumer drained full 3-frame buffer")
	case <-time.After(25 * time.Millisecond):
	}

	first, ok := <-ts.Frames()
	if !ok || !bytes.Equal(first, []byte{1}) {
		t.Fatalf("first frame = (%v, %t), want [1]", first, ok)
	}
	select {
	case <-call5Entered:
	case <-time.After(time.Second):
		t.Fatal("pump did not advance to frame 5 after consumer freed buffer slot")
	}

	var rest [][]byte
	for pkt := range ts.Frames() {
		rest = append(rest, pkt)
	}
	if len(rest) != 4 {
		t.Fatalf("remaining buffered frames = %d, want 4", len(rest))
	}
	mustWaitDone(t, ts.Done(), time.Second)
	if ts.Err() != nil {
		t.Fatalf("ts.Err() = %v, want nil", ts.Err())
	}
}

func TestTrackStreamProducerBufferReuseIsolation(t *testing.T) {
	// Producer reuses one shared backing buffer across all NextFrame calls, mutating it immediately
	// on the next call while previous frames remain buffered inside TrackStream.
	shared := make([]byte, 8)
	var seq atomic.Int32
	src := newFakeTrackSource()
	src.onNext = func(ctx context.Context) ([]byte, error) {
		n := seq.Add(1)
		if n > 10 {
			return nil, io.EOF
		}
		for i := range shared {
			shared[i] = byte(n)
		}
		return shared, nil
	}

	ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{
		StreamID:     2,
		BufferFrames: 16,
	})
	if err != nil {
		t.Fatalf("StartTrackStream error: %v", err)
	}
	mustWaitDone(t, ts.Done(), time.Second)

	var got [][]byte
	for pkt := range ts.Frames() {
		got = append(got, pkt)
	}
	if len(got) != 10 {
		t.Fatalf("got %d frames, want 10", len(got))
	}
	for i, pkt := range got {
		want := bytes.Repeat([]byte{byte(i + 1)}, 8)
		if !bytes.Equal(pkt, want) {
			t.Fatalf("frame %d = %x, want %x (producer buffer reuse corrupted buffered frame)", i, pkt, want)
		}
	}
}

func TestTrackStreamConsumerMutationIsolation(t *testing.T) {
	shared := []byte{0x10, 0x20, 0x30, 0x40}
	src := newFakeTrackSource(
		sourceStep{frame: []byte{0x10, 0x20, 0x30, 0x40}},
		sourceStep{frame: []byte{0x10, 0x20, 0x30, 0x40}},
	)
	src.reuseBuf = shared

	ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 3, BufferFrames: 4})
	if err != nil {
		t.Fatalf("StartTrackStream error: %v", err)
	}
	mustWaitDone(t, ts.Done(), time.Second)

	f1 := <-ts.Frames()
	// Consumer mutates received frame aggressively in place.
	for i := range f1 {
		f1[i] = 0xFF
	}
	f2 := <-ts.Frames()
	if !bytes.Equal(f2, []byte{0x10, 0x20, 0x30, 0x40}) {
		t.Fatalf("second frame mutated by consumer edit of first frame: %x", f2)
	}
}

func TestTrackStreamEmptyAndOversizedFrameRejection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		frame   []byte
		wantErr error
	}{
		{name: "nil frame", frame: nil, wantErr: ErrEmptyTrackFrame},
		{name: "empty slice", frame: []byte{}, wantErr: ErrEmptyTrackFrame},
		{name: "oversized frame", frame: bytes.Repeat([]byte{0xAA}, audio.MaxOpusFrameBytes+1), wantErr: ErrOversizedOpusFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newFakeTrackSource()
			src.onNext = func(ctx context.Context) ([]byte, error) {
				return tc.frame, nil
			}
			ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 4})
			if err != nil {
				t.Fatalf("StartTrackStream error: %v", err)
			}
			for range ts.Frames() {
				t.Fatal("invalid frame should not be enqueued")
			}
			mustWaitDone(t, ts.Done(), time.Second)
			if !errors.Is(ts.Err(), tc.wantErr) {
				t.Fatalf("ts.Err() = %v, want %v", ts.Err(), tc.wantErr)
			}
		})
	}

	// Exact MaxOpusFrameBytes is accepted cleanly.
	maxFrame := bytes.Repeat([]byte{0x5A}, audio.MaxOpusFrameBytes)
	okSrc := newFakeTrackSource(sourceStep{frame: maxFrame})
	okTS, err := StartTrackStream(context.Background(), okSrc, TrackStreamOptions{StreamID: 5})
	if err != nil {
		t.Fatalf("StartTrackStream(max) error: %v", err)
	}
	pkt, ok := <-okTS.Frames()
	if !ok || !bytes.Equal(pkt, maxFrame) {
		t.Fatalf("max-size frame mismatch: ok=%t len=%d", ok, len(pkt))
	}
	if _, more := <-okTS.Frames(); more {
		t.Fatal("expected frames channel closed after EOF")
	}
	mustWaitDone(t, okTS.Done(), time.Second)
	if okTS.Err() != nil {
		t.Fatalf("okTS.Err() = %v, want nil", okTS.Err())
	}
}

func newReleaseGate(t *testing.T) (gate <-chan struct{}, release func()) {
	t.Helper()
	ch := make(chan struct{})
	var once sync.Once
	release = func() {
		once.Do(func() {
			close(ch)
		})
	}
	t.Cleanup(release)
	return ch, release
}

func TestTrackStreamEOFErrorAndFramesCloseBeforeSlowClose(t *testing.T) {
	// 1. Frames channel must close BEFORE source.Close returns.
	closeEntered := make(chan struct{})
	closeGate, releaseClose := newReleaseGate(t)
	slowCloseSrc := newFakeTrackSource(sourceStep{frame: []byte{0x01, 0x02}})
	slowCloseSrc.onClose = func() error {
		close(closeEntered)
		<-closeGate
		return nil
	}

	ts, err := StartTrackStream(context.Background(), slowCloseSrc, TrackStreamOptions{StreamID: 6})
	if err != nil {
		t.Fatalf("StartTrackStream error: %v", err)
	}

	pkt, ok := <-ts.Frames()
	if !ok || !bytes.Equal(pkt, []byte{0x01, 0x02}) {
		t.Fatalf("frame = (%v, %t), want [1 2]", pkt, ok)
	}
	<-closeEntered
	// Frames() must ALREADY be closed even while source.Close is still blocked.
	select {
	case _, open := <-ts.Frames():
		if open {
			t.Fatal("expected Frames() closed")
		}
	case <-time.After(time.Second):
		t.Fatal("Frames() remained open while source.Close blocked")
	}
	if ts.Err() != nil {
		t.Fatalf("ts.Err() = %v, want nil", ts.Err())
	}
	select {
	case <-ts.Done():
		t.Fatal("ts.Done() closed before CloseSource returned")
	default:
	}

	releaseClose()
	mustWaitDone(t, ts.Done(), time.Second)
	if slowCloseSrc.CloseCount() != 1 {
		t.Fatalf("CloseCount = %d, want 1", slowCloseSrc.CloseCount())
	}

	// 2. Concurrent CloseSource calls are idempotent and cache error.
	wantCloseErr := errors.New("close err")
	errSrc := newFakeTrackSource()
	errSrc.onClose = func() error { return wantCloseErr }
	wantReadErr := errors.New("decode fail")
	errSrc.onNext = func(ctx context.Context) ([]byte, error) { return nil, wantReadErr }
	tsErr, err := StartTrackStream(context.Background(), errSrc, TrackStreamOptions{StreamID: 7})
	if err != nil {
		t.Fatalf("StartTrackStream(err) error: %v", err)
	}
	for range tsErr.Frames() {
	}
	mustWaitDone(t, tsErr.Done(), time.Second)
	if !errors.Is(tsErr.Err(), wantReadErr) {
		t.Fatalf("tsErr.Err() = %v, want %v", tsErr.Err(), wantReadErr)
	}
	if got := tsErr.CloseSource(); !errors.Is(got, wantCloseErr) {
		t.Fatalf("CloseSource = %v, want %v", got, wantCloseErr)
	}
	if errSrc.CloseCount() != 1 {
		t.Fatalf("CloseCount = %d, want 1", errSrc.CloseCount())
	}
}

func TestTrackStreamCancellationUnblocksPumpAndFullBuffer(t *testing.T) {
	// 1. Cancel unblocks cooperative NextFrame.
	entered := make(chan struct{})
	src1 := newFakeTrackSource()
	src1.onNext = func(ctx context.Context) ([]byte, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ts1, err := StartTrackStream(context.Background(), src1, TrackStreamOptions{StreamID: 8})
	if err != nil {
		t.Fatalf("StartTrackStream(1) error: %v", err)
	}
	<-entered
	ts1.Cancel()
	ts1.Cancel() // idempotent
	for range ts1.Frames() {
	}
	mustWaitDone(t, ts1.Done(), time.Second)
	if !errors.Is(ts1.Err(), context.Canceled) {
		t.Fatalf("ts1.Err() = %v, want context.Canceled", ts1.Err())
	}
	if src1.CloseCount() != 1 {
		t.Fatalf("src1 CloseCount = %d, want 1", src1.CloseCount())
	}

	// 2. Cancel unblocks pump blocked on full buffer send.
	var produced atomic.Int32
	fullReached := make(chan struct{})
	src2 := newFakeTrackSource()
	src2.onNext = func(ctx context.Context) ([]byte, error) {
		if produced.Add(1) == 3 {
			close(fullReached)
		}
		return []byte{0x42}, nil
	}
	ts2, err := StartTrackStream(context.Background(), src2, TrackStreamOptions{StreamID: 9, BufferFrames: 2})
	if err != nil {
		t.Fatalf("StartTrackStream(2) error: %v", err)
	}
	<-fullReached
	ts2.Cancel()
	for range ts2.Frames() {
	}
	mustWaitDone(t, ts2.Done(), time.Second)
	if !errors.Is(ts2.Err(), context.Canceled) {
		t.Fatalf("ts2.Err() = %v, want context.Canceled", ts2.Err())
	}
}

func newHungFakeTrackSource(t *testing.T) (*fakeTrackSource, <-chan struct{}, func()) {
	t.Helper()
	entered := make(chan struct{})
	gate, release := newReleaseGate(t)
	var once sync.Once
	src := newFakeTrackSource()
	src.onNext = func(ctx context.Context) ([]byte, error) {
		once.Do(func() { close(entered) })
		<-gate
		return nil, io.EOF
	}
	src.onClose = func() error {
		<-gate
		return nil
	}
	return src, entered, release
}

func TestStreamRetirerConcurrentReservationsAtCap(t *testing.T) {
	if _, err := NewStreamRetirer(RetirerOptions{MaxRetiring: -1}); err == nil {
		t.Fatal("expected error for negative MaxRetiring")
	}

	metrics := observe.NewPlaybackMetrics()
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	// Occupy 3 retiring slots with hung streams.
	releases := make([]func(), 3)
	for i := range 3 {
		src, entered, rel := newHungFakeTrackSource(t)
		releases[i] = rel
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: uint64(i + 1)})
		if err != nil {
			t.Fatalf("StartTrackStream(%d) error: %v", i, err)
		}
		<-entered
		lease, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("Reserve(%d) error: %v", i, err)
		}
		if err := lease.Consume(ts); err != nil {
			t.Fatalf("Consume(%d) error: %v", i, err)
		}
	}
	if retirer.RetiringCount() != 3 || !retirer.CanAdmit() {
		t.Fatalf("RetiringCount=%d CanAdmit=%t, want 3/true", retirer.RetiringCount(), retirer.CanAdmit())
	}

	// Launch 8 concurrent Reserve attempts on a barrier when only 1 slot remains.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var won atomic.Int32
	var rejected atomic.Int32
	var wonLease *RetirementLease
	var leaseMu sync.Mutex

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			lease, err := retirer.Reserve()
			if err == nil {
				won.Add(1)
				leaseMu.Lock()
				wonLease = lease
				leaseMu.Unlock()
				return
			}
			if errors.Is(err, ErrTooManyRetiringStreams) {
				rejected.Add(1)
				return
			}
			t.Errorf("unexpected Reserve error: %v", err)
		}()
	}

	close(start)
	wg.Wait()

	if won.Load() != 1 || rejected.Load() != 7 {
		t.Fatalf("won=%d rejected=%d, want 1 and 7", won.Load(), rejected.Load())
	}
	if retirer.ReservedCount() != 1 || retirer.RetiringCount() != 3 || retirer.CanAdmit() {
		t.Fatalf("reserved=%d retiring=%d canAdmit=%t, want 1/3/false",
			retirer.ReservedCount(), retirer.RetiringCount(), retirer.CanAdmit())
	}

	wonLease.Release()
	for _, rel := range releases {
		rel()
	}
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll error: %v", err)
	}
	if metrics.Snapshot().RetiringStreams != 0 {
		t.Fatalf("RetiringStreams = %d, want 0", metrics.Snapshot().RetiringStreams)
	}
}

func TestStreamRetirerLeaseReleaseAndIdempotency(t *testing.T) {
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	l1, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve 1 error: %v", err)
	}
	l2, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve 2 error: %v", err)
	}
	if _, err := retirer.Reserve(); !errors.Is(err, ErrTooManyRetiringStreams) {
		t.Fatalf("Reserve 3 err = %v, want ErrTooManyRetiringStreams", err)
	}

	// Double Release is idempotent and restores exactly one slot.
	l1.Release()
	l1.Release()
	if retirer.ReservedCount() != 1 {
		t.Fatalf("ReservedCount = %d, want 1", retirer.ReservedCount())
	}
	if err := l1.Consume(nil); !errors.Is(err, ErrLeaseClosed) {
		t.Fatalf("Consume after Release err = %v, want ErrLeaseClosed", err)
	}

	// Consume(nil) frees the slot idempotently.
	if err := l2.Consume(nil); err != nil {
		t.Fatalf("Consume(nil) error: %v", err)
	}
	if err := l2.Consume(nil); !errors.Is(err, ErrLeaseClosed) {
		t.Fatalf("second Consume err = %v, want ErrLeaseClosed", err)
	}
	l2.Release() // no-op after Consume
	if retirer.ReservedCount() != 0 {
		t.Fatalf("ReservedCount = %d, want 0", retirer.ReservedCount())
	}
}

func TestStreamRetirerReservationTransferAndDuplicateStreamIDs(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	// Create two distinct TrackStreams that intentionally share StreamID == 42.
	srcA, entA, relA := newHungFakeTrackSource(t)
	srcB, entB, relB := newHungFakeTrackSource(t)
	tsA, err := StartTrackStream(context.Background(), srcA, TrackStreamOptions{StreamID: 42})
	if err != nil {
		t.Fatalf("StartTrackStream(A) error: %v", err)
	}
	tsB, err := StartTrackStream(context.Background(), srcB, TrackStreamOptions{StreamID: 42})
	if err != nil {
		t.Fatalf("StartTrackStream(B) error: %v", err)
	}
	<-entA
	<-entB

	lA, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve A error: %v", err)
	}
	lB, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve B error: %v", err)
	}
	if retirer.ReservedCount() != 2 {
		t.Fatalf("ReservedCount = %d, want 2", retirer.ReservedCount())
	}

	if err := lA.Consume(tsA); err != nil {
		t.Fatalf("Consume A error: %v", err)
	}
	if err := lB.Consume(tsB); err != nil {
		t.Fatalf("Consume B error: %v", err)
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 2 {
		t.Fatalf("reserved=%d retiring=%d, want 0/2 (must key by *TrackStream, not StreamID)",
			retirer.ReservedCount(), retirer.RetiringCount())
	}
	if got := metrics.Snapshot().RetiringStreams; got != 2 {
		t.Fatalf("PlaybackMetrics.RetiringStreams = %d, want 2", got)
	}

	// Releasing A leaves B retiring; releasing B drains both.
	relA()
	mustWaitDone(t, tsA.Done(), time.Second)
	waitDeadline := time.NewTimer(time.Second)
	defer waitDeadline.Stop()
	for {
		retirer.mu.Lock()
		cnt := len(retirer.retiring)
		ch := retirer.drainCh
		retirer.mu.Unlock()
		if cnt == 1 {
			break
		}
		select {
		case <-ch:
		case <-waitDeadline.C:
			t.Fatalf("RetiringCount after A finished = %d, want 1", cnt)
		}
	}

	relB()
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll error: %v", err)
	}
	if retirer.RetiringCount() != 0 || metrics.Snapshot().RetiringStreams != 0 {
		t.Fatalf("expected clean drain, retiring=%d metrics=%d",
			retirer.RetiringCount(), metrics.Snapshot().RetiringStreams)
	}
}

func TestStreamRetirerDuplicateRetirementSameStream(t *testing.T) {
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	src, entered, release := newHungFakeTrackSource(t)
	ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 99})
	if err != nil {
		t.Fatalf("StartTrackStream error: %v", err)
	}
	<-entered

	l1, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve 1 error: %v", err)
	}
	l2, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve 2 error: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, l := range []*RetirementLease{l1, l2} {
		wg.Add(1)
		go func(lease *RetirementLease) {
			defer wg.Done()
			<-start
			if err := lease.Consume(ts); err != nil {
				t.Errorf("Consume error: %v", err)
			}
		}(l)
	}
	close(start)
	wg.Wait()

	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 1 {
		t.Fatalf("reserved=%d retiring=%d, want 0/1", retirer.ReservedCount(), retirer.RetiringCount())
	}
	release()
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll error: %v", err)
	}
	if src.CloseCount() != 1 {
		t.Fatalf("source CloseCount = %d, want 1", src.CloseCount())
	}
}

func TestStreamRetirerShutdownWithOutstandingLeasesAndTimeout(t *testing.T) {
	metrics := observe.NewPlaybackMetrics()
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	// Reserve 1 outstanding lease and retire 2 hung streams.
	outstandingLease, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve(outstanding) error: %v", err)
	}
	src1, ent1, rel1 := newHungFakeTrackSource(t)
	src2, ent2, rel2 := newHungFakeTrackSource(t)
	ts1, _ := StartTrackStream(context.Background(), src1, TrackStreamOptions{StreamID: 1})
	ts2, _ := StartTrackStream(context.Background(), src2, TrackStreamOptions{StreamID: 2})
	<-ent1
	<-ent2
	l1, _ := retirer.Reserve()
	l2, _ := retirer.Reserve()
	_ = l1.Consume(ts1)
	_ = l2.Consume(ts2)

	// Close rejects new reservations while permitting outstandingLease to finish later.
	retirer.Close()
	if _, err := retirer.Reserve(); !errors.Is(err, ErrRetirerClosed) {
		t.Fatalf("Reserve after Close err = %v, want ErrRetirerClosed", err)
	}

	// Short WaitAll times out boundedly and records StuckSourceCloses == 2.
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()
	if err := retirer.WaitAll(shortCtx); !errors.Is(err, ErrStreamRetirementTimeout) {
		t.Fatalf("short WaitAll err = %v, want ErrStreamRetirementTimeout", err)
	}
	if got := metrics.Snapshot().StuckSourceCloses; got != 2 {
		t.Fatalf("StuckSourceCloses = %d, want 2", got)
	}

	// A second timeout on the same still-retiring streams must NOT double-count StuckSourceCloses.
	shortCtx2, cancelShort2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort2()
	if err := retirer.WaitAll(shortCtx2); !errors.Is(err, ErrStreamRetirementTimeout) {
		t.Fatalf("second short WaitAll err = %v, want ErrStreamRetirementTimeout", err)
	}
	if got := metrics.Snapshot().StuckSourceCloses; got != 2 {
		t.Fatalf("StuckSourceCloses after repeated timeout = %d, want 2", got)
	}

	// WaitAll in background must wait for BOTH active retiring streams AND outstanding lease.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- retirer.WaitAll(context.Background())
	}()

	rel1()
	rel2()

	// Active retiring streams are done, but outstandingLease is still unconsumed.
	select {
	case err := <-waitDone:
		t.Fatalf("WaitAll returned early with outstanding lease: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	// Consuming the outstanding lease with a 3rd hung stream keeps WaitAll blocked until it exits.
	src3, ent3, rel3 := newHungFakeTrackSource(t)
	ts3, _ := StartTrackStream(context.Background(), src3, TrackStreamOptions{StreamID: 3})
	<-ent3
	if err := outstandingLease.Consume(ts3); err != nil {
		t.Fatalf("outstandingLease.Consume error: %v", err)
	}

	select {
	case err := <-waitDone:
		t.Fatalf("WaitAll returned while 3rd retiring stream still hung: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	rel3()
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("WaitAll returned error after all released: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitAll did not complete after final retiring stream exited")
	}
	if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || metrics.Snapshot().RetiringStreams != 0 {
		t.Fatalf("non-zero counts after WaitAll: reserved=%d retiring=%d metrics=%d",
			retirer.ReservedCount(), retirer.RetiringCount(), metrics.Snapshot().RetiringStreams)
	}
}

func TestTrackStreamCancellationVsEOFAndFrameRaces(t *testing.T) {
	t.Run("CleanEOF", func(t *testing.T) {
		src := newFakeTrackSource(sourceStep{frame: []byte{0x11, 0x22}})
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 101})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}

		pkt, ok := <-ts.Frames()
		if !ok || !bytes.Equal(pkt, []byte{0x11, 0x22}) {
			t.Fatalf("frame = (%v, %t), want [11 22]", pkt, ok)
		}
		if _, more := <-ts.Frames(); more {
			t.Fatal("expected Frames() closed after EOF")
		}
		mustWaitDone(t, ts.Done(), time.Second)
		if ts.Err() != nil {
			t.Fatalf("ts.Err() = %v, want nil", ts.Err())
		}
		if src.CloseCount() != 1 {
			t.Fatalf("CloseCount = %d, want 1", src.CloseCount())
		}
	})

	t.Run("CancelFollowedByEOF", func(t *testing.T) {
		entered := make(chan struct{})
		gate, release := newReleaseGate(t)
		src := newFakeTrackSource()
		src.onNext = func(ctx context.Context) ([]byte, error) {
			close(entered)
			<-gate
			return nil, io.EOF
		}

		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 102})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		<-entered
		ts.Cancel()
		release()

		for range ts.Frames() {
			t.Fatal("expected no frames after cancel + EOF")
		}
		mustWaitDone(t, ts.Done(), time.Second)
		if !errors.Is(ts.Err(), context.Canceled) {
			t.Fatalf("ts.Err() = %v, want context.Canceled", ts.Err())
		}
		if src.CloseCount() != 1 {
			t.Fatalf("CloseCount = %d, want 1", src.CloseCount())
		}
	})

	t.Run("CancelRacingWithValidFrame", func(t *testing.T) {
		entered := make(chan struct{})
		gate, release := newReleaseGate(t)
		src := newFakeTrackSource()
		src.onNext = func(ctx context.Context) ([]byte, error) {
			close(entered)
			<-gate
			return []byte{0xAA, 0xBB}, nil
		}

		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 103, BufferFrames: 4})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		<-entered
		ts.Cancel()
		release()

		for pkt := range ts.Frames() {
			t.Fatalf("valid frame %x must not be enqueued after cancellation observed", pkt)
		}
		mustWaitDone(t, ts.Done(), time.Second)
		if !errors.Is(ts.Err(), context.Canceled) {
			t.Fatalf("ts.Err() = %v, want context.Canceled", ts.Err())
		}
	})

	t.Run("ProviderErrorPreserved", func(t *testing.T) {
		wantErr := errors.New("provider decode failed")

		t.Run("ActiveContext", func(t *testing.T) {
			src := newFakeTrackSource(sourceStep{err: wantErr})
			ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 104})
			if err != nil {
				t.Fatalf("StartTrackStream error: %v", err)
			}
			for range ts.Frames() {
				t.Fatal("expected no frames on provider error")
			}
			mustWaitDone(t, ts.Done(), time.Second)
			if !errors.Is(ts.Err(), wantErr) {
				t.Fatalf("ts.Err() = %v, want %v", ts.Err(), wantErr)
			}
		})

		t.Run("CanceledContextStillPreservesNonEOFError", func(t *testing.T) {
			entered := make(chan struct{})
			gate, release := newReleaseGate(t)
			src := newFakeTrackSource()
			src.onNext = func(ctx context.Context) ([]byte, error) {
				close(entered)
				<-gate
				return nil, wantErr
			}

			ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 105})
			if err != nil {
				t.Fatalf("StartTrackStream error: %v", err)
			}
			<-entered
			ts.Cancel()
			release()

			for range ts.Frames() {
				t.Fatal("expected no frames on provider error")
			}
			mustWaitDone(t, ts.Done(), time.Second)
			if !errors.Is(ts.Err(), wantErr) {
				t.Fatalf("ts.Err() = %v, want %v", ts.Err(), wantErr)
			}
		})
	})

	t.Run("PreCanceledParentContext", func(t *testing.T) {
		parentCtx, cancel := context.WithCancel(context.Background())
		cancel()

		src := newFakeTrackSource(sourceStep{frame: []byte{0x01}})
		ts, err := StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 106})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		for range ts.Frames() {
			t.Fatal("expected no frames with pre-canceled parent context")
		}
		mustWaitDone(t, ts.Done(), time.Second)
		if src.NextCount() != 0 {
			t.Fatalf("NextCount = %d, want 0", src.NextCount())
		}
		if !errors.Is(ts.Err(), context.Canceled) {
			t.Fatalf("ts.Err() = %v, want context.Canceled", ts.Err())
		}
		if src.CloseCount() != 1 {
			t.Fatalf("CloseCount = %d, want 1", src.CloseCount())
		}
	})
}

func TestTrackStreamDerivedContextCleanupAndOrdering(t *testing.T) {
	t.Run("NaturalEOFOrderingAndCleanup", func(t *testing.T) {
		parentCtx, parentCancel := context.WithCancel(context.Background())
		defer parentCancel()

		derivedCh := make(chan context.Context, 1)
		afterFuncFired := make(chan struct{})
		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)

		var hookOnce sync.Once
		var call atomic.Int32
		var derivedCanceledBeforeClose atomic.Bool

		src := newFakeTrackSource()
		src.onNext = func(ctx context.Context) ([]byte, error) {
			hookOnce.Do(func() {
				stop := context.AfterFunc(ctx, func() {
					close(afterFuncFired)
				})
				_ = stop
				derivedCh <- ctx
			})
			if call.Add(1) == 1 {
				return []byte{0x55, 0x66}, nil
			}
			return nil, io.EOF
		}
		src.onClose = func() error {
			derived := <-derivedCh
			derivedCanceledBeforeClose.Store(errors.Is(derived.Err(), context.Canceled))
			// Put derived back only for main goroutine read after closeEntered.
			derivedCh <- derived
			close(closeEntered)
			<-closeGate
			return nil
		}

		ts, err := StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 201})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}

		pkt, ok := <-ts.Frames()
		if !ok || !bytes.Equal(pkt, []byte{0x55, 0x66}) {
			t.Fatalf("frame = (%v, %t), want [55 66]", pkt, ok)
		}

		<-closeEntered
		derived := <-derivedCh

		// While Close() is still blocked:
		// Steps 1-3 (Err published, Frames closed, derivedCtx canceled) must have completed;
		// Step 5 (Done closed) must still be pending.
		select {
		case _, open := <-ts.Frames():
			if open {
				t.Fatal("Frames() still open when source Close() entered")
			}
		case <-time.After(time.Second):
			t.Fatal("Frames() not closed before source Close()")
		}
		if ts.Err() != nil {
			t.Fatalf("ts.Err() = %v, want nil (cleanup cancel must not clobber clean EOF)", ts.Err())
		}
		if !derivedCanceledBeforeClose.Load() {
			t.Fatal("derived context was not canceled before source Close() ran")
		}
		select {
		case <-afterFuncFired:
		case <-time.After(time.Second):
			t.Fatal("derived context AfterFunc hook did not fire on natural EOF before Close()")
		}
		select {
		case <-derived.Done():
		default:
			t.Fatal("derived.Done() not closed before Close()")
		}
		if parentCtx.Err() != nil {
			t.Fatalf("parentCtx unexpectedly canceled: %v", parentCtx.Err())
		}
		select {
		case <-ts.Done():
			t.Fatal("ts.Done() closed before source Close() returned")
		default:
		}

		releaseClose()
		mustWaitDone(t, ts.Done(), time.Second)
		if ts.Err() != nil {
			t.Fatalf("final ts.Err() = %v, want nil", ts.Err())
		}
		if src.CloseCount() != 1 {
			t.Fatalf("CloseCount = %d, want 1", src.CloseCount())
		}
	})

	exitCases := []struct {
		name              string
		expectParentAlive bool
		run               func(t *testing.T, parentCtx context.Context, parentCancel context.CancelFunc, onNext func(ctx context.Context)) (*TrackStream, error)
		checkErr          func(t *testing.T, err error)
	}{
		{
			name:              "NaturalEOF",
			expectParentAlive: true,
			run: func(t *testing.T, parentCtx context.Context, _ context.CancelFunc, capture func(context.Context)) (*TrackStream, error) {
				src := newFakeTrackSource()
				src.onNext = func(ctx context.Context) ([]byte, error) {
					capture(ctx)
					return nil, io.EOF
				}
				return StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 202})
			},
			checkErr: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Err() = %v, want nil", err)
				}
			},
		},
		{
			name:              "ProviderError",
			expectParentAlive: true,
			run: func(t *testing.T, parentCtx context.Context, _ context.CancelFunc, capture func(context.Context)) (*TrackStream, error) {
				wantErr := errors.New("boom")
				src := newFakeTrackSource()
				src.onNext = func(ctx context.Context) ([]byte, error) {
					capture(ctx)
					return nil, wantErr
				}
				return StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 203})
			},
			checkErr: func(t *testing.T, err error) {
				if err == nil || err.Error() != "boom" {
					t.Fatalf("Err() = %v, want boom", err)
				}
			},
		},
		{
			name:              "ValidationError",
			expectParentAlive: true,
			run: func(t *testing.T, parentCtx context.Context, _ context.CancelFunc, capture func(context.Context)) (*TrackStream, error) {
				src := newFakeTrackSource()
				src.onNext = func(ctx context.Context) ([]byte, error) {
					capture(ctx)
					return []byte{}, nil
				}
				return StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 204})
			},
			checkErr: func(t *testing.T, err error) {
				if !errors.Is(err, ErrEmptyTrackFrame) {
					t.Fatalf("Err() = %v, want ErrEmptyTrackFrame", err)
				}
			},
		},
		{
			name:              "ParentContextCancel",
			expectParentAlive: false,
			run: func(t *testing.T, parentCtx context.Context, parentCancel context.CancelFunc, capture func(context.Context)) (*TrackStream, error) {
				entered := make(chan struct{})
				src := newFakeTrackSource()
				src.onNext = func(ctx context.Context) ([]byte, error) {
					capture(ctx)
					close(entered)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				ts, err := StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 205})
				if err != nil {
					return nil, err
				}
				<-entered
				parentCancel()
				return ts, nil
			},
			checkErr: func(t *testing.T, err error) {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Err() = %v, want context.Canceled", err)
				}
			},
		},
		{
			name:              "ExplicitCancel",
			expectParentAlive: true,
			run: func(t *testing.T, parentCtx context.Context, _ context.CancelFunc, capture func(context.Context)) (*TrackStream, error) {
				entered := make(chan struct{})
				src := newFakeTrackSource()
				src.onNext = func(ctx context.Context) ([]byte, error) {
					capture(ctx)
					close(entered)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				ts, err := StartTrackStream(parentCtx, src, TrackStreamOptions{StreamID: 206})
				if err != nil {
					return nil, err
				}
				<-entered
				ts.Cancel()
				return ts, nil
			},
			checkErr: func(t *testing.T, err error) {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Err() = %v, want context.Canceled", err)
				}
			},
		},
	}

	for _, tc := range exitCases {
		t.Run(tc.name, func(t *testing.T) {
			parentCtx, parentCancel := context.WithCancel(context.Background())
			defer parentCancel()

			afterFuncFired := make(chan struct{})
			derivedCh := make(chan context.Context, 1)
			var once sync.Once
			capture := func(ctx context.Context) {
				once.Do(func() {
					context.AfterFunc(ctx, func() {
						close(afterFuncFired)
					})
					derivedCh <- ctx
				})
			}

			ts, err := tc.run(t, parentCtx, parentCancel, capture)
			if err != nil {
				t.Fatalf("start error: %v", err)
			}
			for range ts.Frames() {
			}
			mustWaitDone(t, ts.Done(), time.Second)
			tc.checkErr(t, ts.Err())

			derived := <-derivedCh
			select {
			case <-afterFuncFired:
			case <-time.After(time.Second):
				t.Fatal("derived context was not canceled on pump exit")
			}
			if !errors.Is(derived.Err(), context.Canceled) {
				t.Fatalf("derived.Err() = %v, want context.Canceled", derived.Err())
			}
			if tc.expectParentAlive && parentCtx.Err() != nil {
				t.Fatalf("parentCtx unexpectedly canceled: %v", parentCtx.Err())
			}
		})
	}
}

func TestStreamRetirerConcurrentReleaseVsConsumeSameLease(t *testing.T) {
	for iter := range 32 {
		metrics := observe.NewPlaybackMetrics()
		retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		if err != nil {
			t.Fatalf("iter %d NewStreamRetirer error: %v", iter, err)
		}

		src, entered, release := newHungFakeTrackSource(t)
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: uint64(iter + 1)})
		if err != nil {
			t.Fatalf("iter %d StartTrackStream error: %v", iter, err)
		}
		<-entered

		lease, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("iter %d Reserve error: %v", iter, err)
		}

		start := make(chan struct{})
		consumeErrCh := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			lease.Release()
		}()
		go func() {
			defer wg.Done()
			<-start
			consumeErrCh <- lease.Consume(ts)
		}()
		close(start)
		wg.Wait()

		consumeErr := <-consumeErrCh
		switch {
		case consumeErr == nil:
			if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 1 {
				t.Fatalf("iter %d after Consume win: reserved=%d retiring=%d, want 0/1",
					iter, retirer.ReservedCount(), retirer.RetiringCount())
			}
			release()
			if err := retirer.WaitAll(context.Background()); err != nil {
				t.Fatalf("iter %d WaitAll error: %v", iter, err)
			}
		case errors.Is(consumeErr, ErrLeaseClosed):
			if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
				t.Fatalf("iter %d after Release win: reserved=%d retiring=%d, want 0/0",
					iter, retirer.ReservedCount(), retirer.RetiringCount())
			}
			ts.Cancel()
			release()
			mustWaitDone(t, ts.Done(), time.Second)
		default:
			t.Fatalf("iter %d unexpected Consume error: %v", iter, consumeErr)
		}

		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || !retirer.CanAdmit() {
			t.Fatalf("iter %d post-cleanup reserved=%d retiring=%d canAdmit=%t, want 0/0/true",
				iter, retirer.ReservedCount(), retirer.RetiringCount(), retirer.CanAdmit())
		}
		if got := metrics.Snapshot().RetiringStreams; got != 0 {
			t.Fatalf("iter %d RetiringStreams = %d, want 0", iter, got)
		}
		if src.CloseCount() != 1 {
			t.Fatalf("iter %d CloseCount = %d, want 1", iter, src.CloseCount())
		}
	}
}

func TestStreamRetirerNaturalCompletionBeforeAndDuringConsume(t *testing.T) {
	t.Run("BeforeConsume", func(t *testing.T) {
		metrics := observe.NewPlaybackMetrics()
		retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
		if err != nil {
			t.Fatalf("NewStreamRetirer error: %v", err)
		}

		src := newFakeTrackSource(sourceStep{frame: []byte{0x01}})
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 301})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		for range ts.Frames() {
		}
		mustWaitDone(t, ts.Done(), time.Second)

		lease, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("Reserve error: %v", err)
		}
		waitDone := make(chan error, 1)
		go func() {
			waitDone <- retirer.WaitAll(context.Background())
		}()

		if err := lease.Consume(ts); err != nil {
			t.Fatalf("Consume error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("reserved=%d retiring=%d, want 0/0", retirer.ReservedCount(), retirer.RetiringCount())
		}
		select {
		case err := <-waitDone:
			if err != nil {
				t.Fatalf("WaitAll error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitAll did not wake when fast-path Consume finished")
		}

		// A second lease consuming the same completed stream also frees capacity cleanly.
		lease2, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("Reserve 2 error: %v", err)
		}
		if err := lease2.Consume(ts); err != nil {
			t.Fatalf("Consume 2 error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("after 2nd Consume reserved=%d retiring=%d, want 0/0",
				retirer.ReservedCount(), retirer.RetiringCount())
		}
		if got := metrics.Snapshot().RetiringStreams; got != 0 {
			t.Fatalf("RetiringStreams = %d, want 0", got)
		}
		if src.CloseCount() != 1 {
			t.Fatalf("CloseCount = %d, want 1", src.CloseCount())
		}
	})

	t.Run("RacingWithConsume", func(t *testing.T) {
		for iter := range 32 {
			metrics := observe.NewPlaybackMetrics()
			retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: metrics})
			if err != nil {
				t.Fatalf("iter %d NewStreamRetirer error: %v", iter, err)
			}

			entered := make(chan struct{})
			start, releaseStart := newReleaseGate(t)
			src := newFakeTrackSource()
			src.onNext = func(ctx context.Context) ([]byte, error) {
				close(entered)
				<-start
				return nil, io.EOF
			}

			ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: uint64(400 + iter)})
			if err != nil {
				t.Fatalf("iter %d StartTrackStream error: %v", iter, err)
			}
			<-entered

			lease, err := retirer.Reserve()
			if err != nil {
				t.Fatalf("iter %d Reserve error: %v", iter, err)
			}

			consumeErrCh := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				consumeErrCh <- lease.Consume(ts)
			}()

			releaseStart()
			wg.Wait()
			if err := <-consumeErrCh; err != nil {
				t.Fatalf("iter %d Consume error: %v", iter, err)
			}
			if err := retirer.WaitAll(context.Background()); err != nil {
				t.Fatalf("iter %d WaitAll error: %v", iter, err)
			}
			mustWaitDone(t, ts.Done(), time.Second)
			if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || !retirer.CanAdmit() {
				t.Fatalf("iter %d counts reserved=%d retiring=%d canAdmit=%t, want 0/0/true",
					iter, retirer.ReservedCount(), retirer.RetiringCount(), retirer.CanAdmit())
			}
			if got := metrics.Snapshot().RetiringStreams; got != 0 {
				t.Fatalf("iter %d RetiringStreams = %d, want 0", iter, got)
			}
			if src.CloseCount() != 1 {
				t.Fatalf("iter %d CloseCount = %d, want 1", iter, src.CloseCount())
			}
		}
	})
}

func TestStreamRetirerConcurrentReserveAndClose(t *testing.T) {
	for iter := range 16 {
		metrics := observe.NewPlaybackMetrics()
		retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: metrics})
		if err != nil {
			t.Fatalf("iter %d NewStreamRetirer error: %v", iter, err)
		}

		start := make(chan struct{})
		var mu sync.Mutex
		var leases []*RetirementLease

		var wg sync.WaitGroup
		wg.Add(9)
		go func() {
			defer wg.Done()
			<-start
			retirer.Close()
		}()
		for range 8 {
			go func() {
				defer wg.Done()
				<-start
				lease, err := retirer.Reserve()
				if err == nil {
					mu.Lock()
					leases = append(leases, lease)
					mu.Unlock()
					return
				}
				if !errors.Is(err, ErrTooManyRetiringStreams) && !errors.Is(err, ErrRetirerClosed) {
					t.Errorf("iter %d unexpected Reserve error: %v", iter, err)
				}
			}()
		}

		close(start)
		wg.Wait()

		if len(leases) > 4 {
			t.Fatalf("iter %d won %d leases > cap 4", iter, len(leases))
		}
		if _, err := retirer.Reserve(); !errors.Is(err, ErrRetirerClosed) {
			t.Fatalf("iter %d post-Close Reserve err = %v, want ErrRetirerClosed", iter, err)
		}
		if retirer.ReservedCount() != len(leases) {
			t.Fatalf("iter %d ReservedCount = %d, want %d", iter, retirer.ReservedCount(), len(leases))
		}

		// Cleanly exercise both Release and Consume(nil) on any leases won before Close.
		for i, lease := range leases {
			if i%2 == 0 {
				lease.Release()
			} else if err := lease.Consume(nil); err != nil {
				t.Fatalf("iter %d Consume(nil) error: %v", iter, err)
			}
		}

		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("iter %d WaitAll error: %v", iter, err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 {
			t.Fatalf("iter %d reserved=%d retiring=%d, want 0/0",
				iter, retirer.ReservedCount(), retirer.RetiringCount())
		}
		if got := metrics.Snapshot().RetiringStreams; got != 0 {
			t.Fatalf("iter %d RetiringStreams = %d, want 0", iter, got)
		}
	}
}
