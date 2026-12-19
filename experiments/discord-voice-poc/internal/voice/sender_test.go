package voice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
)

func advanceTicks(t *testing.T, s *AudioSender, clk *fakeClock, ticks int, step time.Duration) {
	t.Helper()
	for range ticks {
		_, exited := clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		if exited {
			return
		}
		clk.Advance(step)
	}
}

func TestSenderValidationAndLifecycle(t *testing.T) {
	src := newFakeFrameSource()
	tr := newFakeTransport(nil)

	if _, err := NewAudioSender(nil, tr, SenderOptions{}); !errors.Is(err, ErrNilSource) {
		t.Fatalf("expected ErrNilSource, got %v", err)
	}
	if _, err := NewAudioSender(src, nil, SenderOptions{}); !errors.Is(err, ErrNilTransport) {
		t.Fatalf("expected ErrNilTransport, got %v", err)
	}

	badOpts := []SenderOptions{
		{FrameInterval: -1},
		{ResyncThreshold: -1},
		{SilenceTrailFrames: -1},
		{WriteTimeout: -1},
		{SpeakTimeout: -1},
		{MaxConsecutiveSourceErrors: -1},
	}
	for i, opts := range badOpts {
		if _, err := NewAudioSender(src, tr, opts); err == nil {
			t.Fatalf("case %d: expected invalid option error", i)
		}
	}

	// Stop before Start closes Done() cleanly and prevents subsequent Start().
	unstarted, err := NewAudioSender(src, tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	unstarted.Stop()
	mustWaitDone(t, unstarted.Done(), time.Second)
	if err := unstarted.Start(context.Background()); !errors.Is(err, ErrSenderClosed) {
		t.Fatalf("Start after Stop expected ErrSenderClosed, got %v", err)
	}
	if err := unstarted.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	if src.CloseCount() != 1 {
		t.Fatalf("source CloseCount = %d, want 1", src.CloseCount())
	}

	// Double Start returns ErrAlreadyStarted; idempotent Stop and Close.
	clk := newFakeClock(time.Unix(1700000000, 0))
	src2 := newFakeFrameSource(sourceStep{frame: []byte{1, 2, 3}})
	s, err := NewAudioSender(src2, newFakeTransport(clk), SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("first Start error: %v", err)
	}
	if err := s.Start(context.Background()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start expected ErrAlreadyStarted, got %v", err)
	}
	s.Stop()
	s.Stop()
	if err := s.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close error: %v", err)
	}
	if src2.CloseCount() != 1 {
		t.Fatalf("src2 CloseCount = %d, want 1", src2.CloseCount())
	}
}

func TestSender20msMonotonicPacingDeterministic(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	clk := newFakeClock(t0)
	tr := newFakeTransport(clk)

	src, err := audio.NewToneSource(audio.ToneOptions{MaxFrames: 50})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	// Tick 0 runs at t0; 49 audio ticks + 5 silence ticks = 54 advances after start,
	// plus one final park check until Done() closes.
	advanceTicks(t, s, clk, 60, DefaultFrameInterval)
	mustWaitDone(t, s.Done(), 2*time.Second)

	if err := s.Err(); err != nil {
		t.Fatalf("unexpected sender Err(): %v", err)
	}

	var opusTimes []time.Time
	for _, ev := range tr.Events() {
		if ev.kind == "opus" && !bytes.Equal(ev.frame, discordSilenceFrame()) {
			opusTimes = append(opusTimes, ev.at)
		}
	}
	if len(opusTimes) != 50 {
		t.Fatalf("opus frame count = %d, want 50", len(opusTimes))
	}
	for i := 1; i < len(opusTimes); i++ {
		if delta := opusTimes[i].Sub(opusTimes[i-1]); delta != DefaultFrameInterval {
			t.Fatalf("frame %d spacing = %s, want %s", i, delta, DefaultFrameInterval)
		}
	}

	stats := s.Stats()
	if stats.FramesSent != 50 || stats.SilenceFramesSent != 5 || stats.ResyncCount != 0 || stats.DroppedFrames != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.LatenessMax != 0 {
		t.Fatalf("LatenessMax = %s, want 0", stats.LatenessMax)
	}
}

func TestSender20msRealClockPacing(t *testing.T) {
	tr := newFakeTransport(nil)
	src, err := audio.NewToneSource(audio.ToneOptions{MaxFrames: 10})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}

	s, err := NewAudioSender(src, tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}

	start := time.Now()
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}
	mustWaitDone(t, s.Done(), 3*time.Second)
	elapsed := time.Since(start)

	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
	stats := s.Stats()
	if stats.FramesSent != 10 || stats.SilenceFramesSent != 5 {
		t.Fatalf("unexpected real-clock stats: %+v", stats)
	}
	// 10 audio + 5 silence frames span 14 intervals (280 ms nominal); allow generous CI headroom.
	if elapsed < 200*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("unexpected real-clock duration %s for 15 frames", elapsed)
	}
}

func TestSenderDAVEReadinessHoldAndMidStreamTransition(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	tr.SetDAVEReady(false)

	src := newFakeFrameSource(
		sourceStep{frame: []byte{1, 1}},
		sourceStep{frame: []byte{2, 2}},
		sourceStep{frame: []byte{3, 3}},
		sourceStep{frame: []byte{4, 4}},
	)

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	// 5 ticks while !DAVEReady(): must not pull from source or send any frames/speaking.
	advanceTicks(t, s, clk, 5, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	if src.PullCount() != 0 || len(tr.Events()) != 0 {
		t.Fatalf("expected 0 pulls and 0 events while DAVE unready; pulls=%d events=%d", src.PullCount(), len(tr.Events()))
	}
	if got := s.Stats().DAVEHeldTicks; got != 6 {
		// Tick 0 ran at start + 5 advanced ticks = 6 held ticks.
		t.Fatalf("DAVEHeldTicks = %d, want 6", got)
	}

	// Become ready for 2 ticks (emits 2 frames), then drop readiness mid-stream.
	tr.SetDAVEReady(true)
	advanceTicks(t, s, clk, 2, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	if len(tr.OpusFrames()) != 2 || src.PullCount() != 2 {
		t.Fatalf("expected 2 pulls/writes after ready, got pulls=%d writes=%d", src.PullCount(), len(tr.OpusFrames()))
	}

	tr.SetDAVEReady(false)
	advanceTicks(t, s, clk, 4, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	if src.PullCount() != 2 || len(tr.OpusFrames()) != 2 {
		t.Fatalf("source pulled during mid-stream DAVE unready: pulls=%d writes=%d", src.PullCount(), len(tr.OpusFrames()))
	}
	if got := s.Stats().DAVEHeldTicks; got != 10 {
		t.Fatalf("DAVEHeldTicks = %d, want 10", got)
	}

	// Restore readiness and drain remaining 2 frames + 5 silence + EOF.
	tr.SetDAVEReady(true)
	advanceTicks(t, s, clk, 10, DefaultFrameInterval)
	mustWaitDone(t, s.Done(), 2*time.Second)

	stats := s.Stats()
	if stats.FramesSent != 4 || stats.SilenceFramesSent != 5 || stats.DAVEHeldTicks != 10 {
		t.Fatalf("final stats mismatch: %+v", stats)
	}
}

func TestSenderSpeakingAndFiveSilenceTrailOnPauseAndResume(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)

	src, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: 440})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	// 4 active frames (tick 0 + 3 advances, then park before tick 4).
	advanceTicks(t, s, clk, 3, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	// Pause for 10 ticks -> emits 5 silence frames + SpeakingFlagNone, then stays idle.
	src.SetPaused(true)
	advanceTicks(t, s, clk, 10, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	// Resume for 3 active frames.
	src.SetPaused(false)
	advanceTicks(t, s, clk, 3, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	s.Stop()
	mustWaitDone(t, s.Done(), 2*time.Second)

	events := tr.Events()
	// Expected: Speak(Mic), 4 opus, 5 silence, Speak(None), Speak(Mic), 3 opus = 15 events.
	if len(events) != 15 {
		t.Fatalf("event count = %d, want 15; events=%+v", len(events), events)
	}
	if events[0].kind != "speak" || events[0].flags != disgovoice.SpeakingFlagMicrophone {
		t.Fatalf("event[0] = %+v, want SpeakingFlagMicrophone", events[0])
	}
	for i := 1; i <= 4; i++ {
		if events[i].kind != "opus" || bytes.Equal(events[i].frame, discordSilenceFrame()) {
			t.Fatalf("event[%d] expected active opus frame", i)
		}
	}
	for i := 5; i <= 9; i++ {
		if events[i].kind != "opus" || !bytes.Equal(events[i].frame, discordSilenceFrame()) {
			t.Fatalf("event[%d] expected 3-byte silence frame, got %x", i, events[i].frame)
		}
	}
	if events[10].kind != "speak" || events[10].flags != disgovoice.SpeakingFlagNone {
		t.Fatalf("event[10] = %+v, want SpeakingFlagNone", events[10])
	}
	if events[11].kind != "speak" || events[11].flags != disgovoice.SpeakingFlagMicrophone {
		t.Fatalf("event[11] = %+v, want SpeakingFlagMicrophone on resume", events[11])
	}
	for i := 12; i <= 14; i++ {
		if events[i].kind != "opus" || bytes.Equal(events[i].frame, discordSilenceFrame()) {
			t.Fatalf("event[%d] expected resumed active opus frame", i)
		}
	}
	if s.Stats().SilenceFramesSent != 5 || s.Stats().FramesSent != 7 {
		t.Fatalf("unexpected stats: %+v", s.Stats())
	}
}

func TestSenderNeverSpokeEmitsNoSilenceOrSpeaking(t *testing.T) {
	// Immediate EOF source.
	clk1 := newFakeClock(time.Unix(1700000000, 0))
	tr1 := newFakeTransport(clk1)
	s1, err := NewAudioSender(newFakeFrameSource(), tr1, SenderOptions{clock: clk1})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s1.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}
	mustWaitDone(t, s1.Done(), 2*time.Second)
	if len(tr1.Events()) != 0 || s1.Err() != nil || s1.Stats().SilenceFramesSent != 0 {
		t.Fatalf("immediate EOF emitted unexpected events=%d err=%v stats=%+v", len(tr1.Events()), s1.Err(), s1.Stats())
	}

	// Paused for several ticks then EOF, never having produced audio.
	clk2 := newFakeClock(time.Unix(1700000000, 0))
	tr2 := newFakeTransport(clk2)
	src2 := newFakeFrameSource(
		sourceStep{frame: nil},
		sourceStep{frame: nil},
		sourceStep{frame: nil},
		sourceStep{err: io.EOF},
	)
	s2, err := NewAudioSender(src2, tr2, SenderOptions{clock: clk2})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s2.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}
	advanceTicks(t, s2, clk2, 5, DefaultFrameInterval)
	mustWaitDone(t, s2.Done(), 2*time.Second)

	if len(tr2.Events()) != 0 || s2.Err() != nil || s2.Stats().SilenceFramesSent != 0 {
		t.Fatalf("paused-only EOF emitted unexpected events=%d err=%v stats=%+v", len(tr2.Events()), s2.Err(), s2.Stats())
	}
}

func TestSenderResumeMidSilenceTrail(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)

	src := newFakeFrameSource(
		sourceStep{frame: []byte{1}},
		sourceStep{frame: []byte{2}},
		sourceStep{frame: nil}, // pause tick 1 -> silence 1
		sourceStep{frame: nil}, // pause tick 2 -> silence 2
		sourceStep{frame: []byte{3}},
		sourceStep{frame: []byte{4}},
	)

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	advanceTicks(t, s, clk, 15, DefaultFrameInterval)
	mustWaitDone(t, s.Done(), 2*time.Second)

	speakHist := tr.SpeakingHistory()
	if len(speakHist) != 2 || speakHist[0] != disgovoice.SpeakingFlagMicrophone || speakHist[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("expected exactly [Microphone, None] across mid-trail resume, got %v", speakHist)
	}
	// 2 active + 2 silence + 2 active + 5 silence = 11 opus writes (7 silence total).
	stats := s.Stats()
	if stats.FramesSent != 4 || stats.SilenceFramesSent != 7 {
		t.Fatalf("expected FramesSent=4 SilenceFramesSent=7, got %+v", stats)
	}
}

func TestSenderFiniteSourceExhaustion(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	src, err := audio.NewToneSource(audio.ToneOptions{MaxFrames: 6})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	advanceTicks(t, s, clk, 15, DefaultFrameInterval)
	mustWaitDone(t, s.Done(), 2*time.Second)

	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
	stats := s.Stats()
	if stats.FramesSent != 6 || stats.SilenceFramesSent != 5 {
		t.Fatalf("unexpected finite stats: %+v", stats)
	}
	speakHist := tr.SpeakingHistory()
	if len(speakHist) != 2 || speakHist[0] != disgovoice.SpeakingFlagMicrophone || speakHist[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("unexpected speaking history: %v", speakHist)
	}
}

func TestSenderHardCancellationAndStopNoExtraSpeakingRPC(t *testing.T) {
	t.Run("parent context canceled while parked on timer", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		src := newFakeFrameSource(sourceStep{frame: []byte{1}}, sourceStep{frame: []byte{2}})

		s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		if err := s.Start(ctx); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		cancel()
		mustWaitDone(t, s.Done(), time.Second)

		if !errors.Is(s.Err(), context.Canceled) {
			t.Fatalf("Err() = %v, want context.Canceled", s.Err())
		}
		if hist := tr.SpeakingHistory(); len(hist) != 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("hard cancel must not emit SpeakingFlagNone; got %v", hist)
		}
	})

	t.Run("Stop interrupts context-aware blocked WriteOpus", func(t *testing.T) {
		tr := newFakeTransport(nil)
		writeEntered := make(chan struct{})
		tr.SetWriteHandler(func(ctx context.Context, _ []byte) error {
			select {
			case <-writeEntered:
			default:
				close(writeEntered)
			}
			<-ctx.Done()
			return ctx.Err()
		})

		src := newFakeFrameSource(sourceStep{frame: []byte{1}}, sourceStep{frame: []byte{2}})
		s, err := NewAudioSender(src, tr, SenderOptions{WriteTimeout: 200 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		select {
		case <-writeEntered:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for WriteOpus")
		}

		stopStart := time.Now()
		s.Stop()
		if elapsed := time.Since(stopStart); elapsed > time.Second {
			t.Fatalf("Stop() took %s, expected bounded shutdown <= 1s", elapsed)
		}
		if s.Err() != nil {
			t.Fatalf("Stop() expected Err() == nil, got %v", s.Err())
		}
		if hist := tr.SpeakingHistory(); len(hist) != 1 || hist[0] != disgovoice.SpeakingFlagMicrophone {
			t.Fatalf("Stop must not emit SpeakingFlagNone; got %v", hist)
		}
	})

	t.Run("WriteTimeout bounds uncooperative blocking write", func(t *testing.T) {
		tr := newFakeTransport(nil)
		unblock := make(chan struct{})
		defer close(unblock)

		writeEntered := make(chan struct{})
		tr.SetWriteHandler(func(ctx context.Context, _ []byte) error {
			select {
			case <-writeEntered:
			default:
				close(writeEntered)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-unblock:
				return nil
			}
		})

		src := newFakeFrameSource(sourceStep{frame: []byte{1}})
		s, err := NewAudioSender(src, tr, SenderOptions{WriteTimeout: 40 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		<-writeEntered
		s.Stop()
		mustWaitDone(t, s.Done(), time.Second)
	})
}

func TestSenderResyncThresholdAnd100msStallNoBurst(t *testing.T) {
	t.Run("exact 60ms threshold boundary vs 61ms", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		src, err := audio.NewToneSource(audio.ToneOptions{})
		if err != nil {
			t.Fatalf("NewToneSource error: %v", err)
		}

		s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer s.Stop()

		// Tick 0 sent at t0. Next tick scheduled at t0+20ms.
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		// Advance by 80ms -> lateness = 60ms (NOT strictly > 60ms) -> NO resync.
		clk.Advance(80 * time.Millisecond)
		// Drain the 3 catch-up ticks (20ms, 40ms, 60ms) by stepping until parked on 20ms.
		for {
			dur, exited := clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
			if exited {
				t.Fatalf("unexpected exit")
			}
			if dur == DefaultFrameInterval {
				break
			}
		}
		if stats := s.Stats(); stats.ResyncCount != 0 || stats.DroppedFrames != 0 {
			t.Fatalf("60ms exact lateness must not resync: %+v", stats)
		}

		// Now advance by 81ms -> lateness = 61ms (> 60ms) -> MUST resync immediately with NO burst.
		beforeFrames := len(tr.OpusFrames())
		clk.Advance(81 * time.Millisecond)
		dur, exited := clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		if exited {
			t.Fatalf("unexpected exit")
		}
		if dur != DefaultFrameInterval {
			t.Fatalf("expected next timer to be %s after resync, got %s", DefaultFrameInterval, dur)
		}
		afterFrames := len(tr.OpusFrames())
		if afterFrames-beforeFrames != 1 {
			t.Fatalf("expected exactly 1 frame on recovery (no burst), got %d", afterFrames-beforeFrames)
		}
		if stats := s.Stats(); stats.ResyncCount != 1 || stats.DroppedFrames != 1 {
			t.Fatalf("61ms lateness expected ResyncCount=1 DroppedFrames=1, got %+v", stats)
		}
	})

	t.Run("100ms stall during slow write resyncs without burst", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		var stallOnce sync.Once
		tr.SetWriteHandler(func(_ context.Context, _ []byte) error {
			stallOnce.Do(func() {
				clk.Advance(100 * time.Millisecond)
			})
			return nil
		})

		src, err := audio.NewToneSource(audio.ToneOptions{})
		if err != nil {
			t.Fatalf("NewToneSource error: %v", err)
		}
		s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer s.Stop()

		// Tick 0 stalls 100ms -> tick 1 detects 80ms lateness (> 60ms), resyncs nextTick=now,
		// sends 1 recovery frame, and schedules tick 2 at now+20ms.
		dur, exited := clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		if exited || dur != DefaultFrameInterval {
			t.Fatalf("expected sender to resync and park for 20ms, exited=%t dur=%s", exited, dur)
		}

		frames := tr.OpusFrames()
		if len(frames) != 2 {
			t.Fatalf("expected 2 frames (stalled tick 0 + single recovery tick 1, no burst), got %d", len(frames))
		}
		stats := s.Stats()
		if stats.ResyncCount != 1 || stats.DroppedFrames != 1 || stats.LatenessMax < 80*time.Millisecond {
			t.Fatalf("unexpected stall stats: %+v", stats)
		}

		// Subsequent ticks stay at exact 20ms spacing.
		advanceTicks(t, s, clk, 3, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		events := tr.Events()
		var lastTimes []time.Time
		for _, ev := range events {
			if ev.kind == "opus" {
				lastTimes = append(lastTimes, ev.at)
			}
		}
		for i := 2; i < len(lastTimes); i++ {
			if d := lastTimes[i].Sub(lastTimes[i-1]); d != DefaultFrameInterval {
				t.Fatalf("post-resync frame %d spacing = %s, want %s", i, d, DefaultFrameInterval)
			}
		}
	})
}

func TestSenderTransportErrorsTransientAndTerminal(t *testing.T) {
	t.Run("transient write error continues", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		tr.QueueWriteErrors(errors.New("temporary udp error"))

		src := newFakeFrameSource(
			sourceStep{frame: []byte{1}},
			sourceStep{frame: []byte{2}},
			sourceStep{frame: []byte{3}},
		)
		s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		advanceTicks(t, s, clk, 12, DefaultFrameInterval)
		mustWaitDone(t, s.Done(), 2*time.Second)

		if s.Err() != nil {
			t.Fatalf("transient write error must not fail sender: %v", s.Err())
		}
		stats := s.Stats()
		if stats.WriteErrors != 1 || stats.DroppedFrames != 1 || stats.FramesSent != 2 || stats.SilenceFramesSent != 5 {
			t.Fatalf("unexpected transient error stats: %+v", stats)
		}
	})

	for _, tc := range []struct {
		name    string
		termErr error
		onSpeak bool
	}{
		{name: "net.ErrClosed on WriteOpus", termErr: net.ErrClosed},
		{name: "ErrGatewayNotConnected on WriteOpus", termErr: disgovoice.ErrGatewayNotConnected},
		{name: "ErrGatewayNotConnected on SetSpeaking", termErr: disgovoice.ErrGatewayNotConnected, onSpeak: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock(time.Unix(1700000000, 0))
			tr := newFakeTransport(clk)
			if tc.onSpeak {
				tr.QueueSpeakErrors(tc.termErr)
			} else {
				tr.QueueWriteErrors(tc.termErr)
			}

			src := newFakeFrameSource(sourceStep{frame: []byte{1}}, sourceStep{frame: []byte{2}})
			s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
			if err != nil {
				t.Fatalf("NewAudioSender error: %v", err)
			}
			if err := s.Start(context.Background()); err != nil {
				t.Fatalf("Start error: %v", err)
			}

			mustWaitDone(t, s.Done(), 2*time.Second)
			if !errors.Is(s.Err(), tc.termErr) {
				t.Fatalf("Err() = %v, want %v", s.Err(), tc.termErr)
			}
			stats := s.Stats()
			if stats.WriteErrors != 1 || stats.DroppedFrames != 1 {
				t.Fatalf("expected WriteErrors=1 DroppedFrames=1, got %+v", stats)
			}
		})
	}
}

func TestSenderBoundedConsecutiveSourceErrors(t *testing.T) {
	errBoom := errors.New("encoder failure")

	t.Run("resets consecutive error count on success", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		src := newFakeFrameSource(
			sourceStep{err: errBoom},
			sourceStep{err: errBoom},
			sourceStep{err: errBoom}, // 3 <= limit 3
			sourceStep{frame: []byte{10}},
			sourceStep{err: errBoom},
			sourceStep{err: errBoom},
			sourceStep{err: errBoom}, // reset worked, still 3 <= limit 3
			sourceStep{frame: []byte{20}},
		)

		s, err := NewAudioSender(src, tr, SenderOptions{
			MaxConsecutiveSourceErrors: 3,
			clock:                      clk,
		})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		advanceTicks(t, s, clk, 16, DefaultFrameInterval)
		mustWaitDone(t, s.Done(), 2*time.Second)

		if s.Err() != nil {
			t.Fatalf("unexpected Err(): %v", s.Err())
		}
		stats := s.Stats()
		if stats.EncodeErrors != 6 || stats.DroppedFrames != 6 || stats.FramesSent != 2 || stats.SilenceFramesSent != 5 {
			t.Fatalf("unexpected recovery stats: %+v", stats)
		}
	})

	t.Run("terminates when consecutive errors exceed limit", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		src := newFakeFrameSource(
			sourceStep{err: errBoom},
			sourceStep{err: errBoom},
			sourceStep{err: errBoom},
			sourceStep{err: errBoom}, // 4 > limit 3
			sourceStep{frame: []byte{99}},
		)

		s, err := NewAudioSender(src, tr, SenderOptions{
			MaxConsecutiveSourceErrors: 3,
			clock:                      clk,
		})
		if err != nil {
			t.Fatalf("NewAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		advanceTicks(t, s, clk, 10, DefaultFrameInterval)
		mustWaitDone(t, s.Done(), 2*time.Second)

		if !errors.Is(s.Err(), errBoom) {
			t.Fatalf("Err() = %v, want %v", s.Err(), errBoom)
		}
		stats := s.Stats()
		if stats.EncodeErrors != 4 || stats.DroppedFrames != 4 || stats.FramesSent != 0 {
			t.Fatalf("unexpected failure stats: %+v", stats)
		}
	})
}

func TestSenderMetricsAccuracy(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	tr.SetDAVEReady(false)
	tr.QueueWriteErrors(errors.New("transient"))

	srcErr := errors.New("bad source")
	src := newFakeFrameSource(
		sourceStep{frame: []byte{1}},
		sourceStep{err: srcErr},
		sourceStep{frame: []byte{2}},
		sourceStep{frame: []byte{3}},
	)

	s, err := NewAudioSender(src, tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}

	// 2 DAVE held ticks (tick 0 + 1 advance).
	advanceTicks(t, s, clk, 1, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	tr.SetDAVEReady(true)
	// Tick 2 hits transient write error; tick 3 hits source encode error;
	// tick 4 gets a 70ms lateness (>60ms) -> 1 resync + 1 dropped frame, and sends frame {2} recording 70ms lateness.
	advanceTicks(t, s, clk, 2, DefaultFrameInterval)
	clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

	clk.Advance(90 * time.Millisecond)
	advanceTicks(t, s, clk, 15, DefaultFrameInterval)
	mustWaitDone(t, s.Done(), 2*time.Second)

	stats := s.Stats()
	if stats.DAVEHeldTicks != 2 ||
		stats.ResyncCount != 1 ||
		stats.WriteErrors != 1 ||
		stats.EncodeErrors != 1 ||
		stats.DroppedFrames != 3 || // 1 resync + 1 write err + 1 encode err
		stats.FramesSent != 2 ||
		stats.SilenceFramesSent != 5 {
		t.Fatalf("metrics mismatch: %+v", stats)
	}
	if !(stats.LatenessP50 <= stats.LatenessP99 && stats.LatenessP99 <= stats.LatenessMax) || stats.LatenessMax < 70*time.Millisecond {
		t.Fatalf("invalid lateness percentiles: %+v", stats)
	}
}

func TestSenderConcurrentControlAndIndependentGuilds(t *testing.T) {
	srcA, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: 440})
	if err != nil {
		t.Fatalf("NewToneSource(A) error: %v", err)
	}
	srcB, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: 660})
	if err != nil {
		t.Fatalf("NewToneSource(B) error: %v", err)
	}

	trA := newFakeTransport(nil)
	trB := newFakeTransport(nil)

	sA, err := NewAudioSender(srcA, trA, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender(A) error: %v", err)
	}
	sB, err := NewAudioSender(srcB, trB, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender(B) error: %v", err)
	}

	if err := sA.Start(context.Background()); err != nil {
		t.Fatalf("sA.Start error: %v", err)
	}
	if err := sB.Start(context.Background()); err != nil {
		t.Fatalf("sB.Start error: %v", err)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 10 {
			_ = srcA.SetFrequency(440 + float64(i*10))
			trA.SetDAVEReady(i%3 != 0)
			_ = sA.Stats()
			time.Sleep(5 * time.Millisecond)
		}
		trA.SetDAVEReady(true)
	})
	wg.Go(func() {
		for i := range 10 {
			_ = srcB.SetFrequency(660 + float64(i*10))
			_ = sB.Stats()
			time.Sleep(5 * time.Millisecond)
		}
	})
	wg.Wait()

	// Wait for B to send several frames, close A, and confirm B keeps sending cleanly.
	trB.WaitWrites(t, 5, 2*time.Second)
	if err := sA.Close(); err != nil {
		t.Fatalf("sA.Close error: %v", err)
	}
	mustWaitDone(t, sA.Done(), time.Second)

	bBefore := len(trB.OpusFrames())
	trB.WaitWrites(t, bBefore+5, 2*time.Second)

	if err := sB.Close(); err != nil {
		t.Fatalf("sB.Close error: %v", err)
	}
	mustWaitDone(t, sB.Done(), time.Second)

	bStats := sB.Stats()
	if bStats.FramesSent < 10 || bStats.WriteErrors != 0 || bStats.EncodeErrors != 0 {
		t.Fatalf("guild B affected by guild A operations: %+v", bStats)
	}
}

func TestDisGoTransportValidation(t *testing.T) {
	if _, err := NewDisGoTransport(nil, 0); !errors.Is(err, ErrNilConn) {
		t.Fatalf("expected ErrNilConn, got %v", err)
	}
	if _, err := NewDisGoTransport(nil, -time.Millisecond); !errors.Is(err, ErrNilConn) {
		t.Fatalf("expected ErrNilConn first, got %v", err)
	}
}
