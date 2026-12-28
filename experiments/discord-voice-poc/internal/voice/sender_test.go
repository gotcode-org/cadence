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

	disgovoice "github.com/disgoorg/disgo/voice"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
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

func startFiniteTrackStreamReady(t *testing.T, streamID uint64, frames ...[]byte) (*TrackStream, *fakeTrackSource) {
	t.Helper()
	steps := make([]sourceStep, len(frames))
	for i, f := range frames {
		steps[i] = sourceStep{frame: f}
	}
	src := newFakeTrackSource(steps...)
	bufCap := len(frames) + 2
	ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{
		StreamID:     streamID,
		BufferFrames: bufCap,
	})
	if err != nil {
		t.Fatalf("StartTrackStream(%d) error: %v", streamID, err)
	}
	// Waiting for Done guarantees all finite frames and channel closure are ready before tick 0.
	mustWaitDone(t, ts.Done(), 2*time.Second)
	return ts, src
}

func startGatedTrackStream(t *testing.T, streamID uint64, frames [][]byte, tailErr error) (*TrackStream, *fakeTrackSource, func()) {
	t.Helper()
	buffered := make(chan struct{})
	tailGate, releaseTail := newReleaseGate(t)
	var idx atomic.Int32
	src := newFakeTrackSource()
	src.onNext = func(ctx context.Context) ([]byte, error) {
		i := int(idx.Add(1)) - 1
		if i < len(frames) {
			return frames[i], nil
		}
		if i == len(frames) {
			close(buffered)
		}
		select {
		case <-tailGate:
			if tailErr != nil {
				return nil, tailErr
			}
			return nil, io.EOF
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{
		StreamID:     streamID,
		BufferFrames: len(frames) + 2,
	})
	if err != nil {
		t.Fatalf("StartTrackStream(%d) error: %v", streamID, err)
	}
	t.Cleanup(func() {
		ts.Cancel()
		releaseTail()
		mustWaitDone(t, ts.Done(), 2*time.Second)
	})
	select {
	case <-buffered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %d frames to buffer", len(frames))
	}
	return ts, src, releaseTail
}

func mustWaitCompletionReady(t *testing.T, s *AudioSender, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-s.CompletionReady():
	case <-timer.C:
		t.Fatalf("timed out waiting for CompletionReady")
	}
}

func waitPersistentIdle(t *testing.T, s *AudioSender, tr *fakeTransport, wantWrites int, clk *fakeClock, advances int) {
	t.Helper()
	advanceTicks(t, s, clk, advances, DefaultFrameInterval)
	tr.WaitWrites(t, wantWrites, 2*time.Second)
	// A no-op Pause command only completes after the final silence/SpeakingFlagNone tick
	// returns to idle parking in loopPersistent.
	if err := s.Pause(context.Background()); err != nil {
		t.Fatalf("sync Pause barrier error: %v", err)
	}
}

func cleanupSenderAndRetirer(t *testing.T, s *AudioSender, retirer *StreamRetirer) {
	t.Helper()
	_ = s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = retirer.WaitAll(ctx)
}

func TestPersistentSenderValidationAndLegacyBoundary(t *testing.T) {
	tr := newFakeTransport(nil)

	if _, err := NewPersistentAudioSender(nil, SenderOptions{}); !errors.Is(err, ErrNilTransport) {
		t.Fatalf("NewPersistentAudioSender(nil) = %v, want ErrNilTransport", err)
	}
	if _, err := NewPersistentAudioSender(tr, SenderOptions{FrameInterval: -time.Millisecond}); err == nil {
		t.Fatal("expected invalid SenderOptions error")
	}

	// Legacy AudioSender rejects persistent commands while preserving CompletionReady() == nil.
	legacy, err := NewAudioSender(newFakeFrameSource(), tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewAudioSender error: %v", err)
	}
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}
	l, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve error: %v", err)
	}
	defer l.Release()
	ts, _ := startFiniteTrackStreamReady(t, 1, []byte{1})

	if _, err := legacy.SetStream(context.Background(), ts, l); !errors.Is(err, ErrNotPersistentSender) {
		t.Fatalf("legacy.SetStream = %v, want ErrNotPersistentSender", err)
	}
	if _, err := legacy.DetachStream(context.Background()); !errors.Is(err, ErrNotPersistentSender) {
		t.Fatalf("legacy.DetachStream = %v, want ErrNotPersistentSender", err)
	}
	if err := legacy.Pause(context.Background()); !errors.Is(err, ErrNotPersistentSender) {
		t.Fatalf("legacy.Pause = %v, want ErrNotPersistentSender", err)
	}
	if err := legacy.Resume(context.Background()); !errors.Is(err, ErrNotPersistentSender) {
		t.Fatalf("legacy.Resume = %v, want ErrNotPersistentSender", err)
	}
	if legacy.CompletionReady() != nil {
		t.Fatal("expected legacy.CompletionReady() == nil")
	}
	if _, ok := legacy.PendingCompletion(); ok {
		t.Fatal("expected legacy.PendingCompletion() == false")
	}
	if _, ok := legacy.AckCompletion(); ok {
		t.Fatal("expected legacy.AckCompletion() == false")
	}
	legacy.Stop()

	// Persistent sender before Start rejects commands cleanly; SetStream validates args.
	p, err := NewPersistentAudioSender(tr, SenderOptions{})
	if err != nil {
		t.Fatalf("NewPersistentAudioSender error: %v", err)
	}
	if _, err := p.SetStream(context.Background(), nil, l); !errors.Is(err, ErrNilTrackStream) {
		t.Fatalf("SetStream(nil stream) = %v, want ErrNilTrackStream", err)
	}
	if _, err := p.SetStream(context.Background(), ts, nil); !errors.Is(err, ErrNilRetirementLease) {
		t.Fatalf("SetStream(nil lease) = %v, want ErrNilRetirementLease", err)
	}
	if _, err := p.SetStream(context.Background(), ts, l); !errors.Is(err, ErrSenderNotStarted) {
		t.Fatalf("SetStream before Start = %v, want ErrSenderNotStarted", err)
	}
	if _, err := p.DetachStream(context.Background()); !errors.Is(err, ErrSenderNotStarted) {
		t.Fatalf("DetachStream before Start = %v, want ErrSenderNotStarted", err)
	}
	if err := p.Pause(context.Background()); !errors.Is(err, ErrSenderNotStarted) {
		t.Fatalf("Pause before Start = %v, want ErrSenderNotStarted", err)
	}
	if err := p.Resume(context.Background()); !errors.Is(err, ErrSenderNotStarted) {
		t.Fatalf("Resume before Start = %v, want ErrSenderNotStarted", err)
	}

	// Stop before Start closes Done() and rejects future Start and commands with ErrSenderClosed.
	p.Stop()
	mustWaitDone(t, p.Done(), time.Second)
	if err := p.Start(context.Background()); !errors.Is(err, ErrSenderClosed) {
		t.Fatalf("Start after Stop = %v, want ErrSenderClosed", err)
	}
	if _, err := p.DetachStream(context.Background()); !errors.Is(err, ErrSenderClosed) {
		t.Fatalf("DetachStream after Stop = %v, want ErrSenderClosed", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close after Stop error: %v", err)
	}
}

func TestPersistentSenderAttachAndTransmitFrames(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	clk := newFakeClock(t0)
	tr := newFakeTransport(clk)
	retirer, err := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	if err != nil {
		t.Fatalf("NewStreamRetirer error: %v", err)
	}

	s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewPersistentAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}
	defer cleanupSenderAndRetirer(t, s, retirer)

	ts, _ := startFiniteTrackStreamReady(t, 10, []byte{1, 1}, []byte{2, 2}, []byte{3, 3}, []byte{4, 4})
	lease, err := retirer.Reserve()
	if err != nil {
		t.Fatalf("Reserve error: %v", err)
	}

	detached, err := s.SetStream(context.Background(), ts, lease)
	if err != nil {
		lease.Release()
		t.Fatalf("SetStream error: %v", err)
	}
	if detached.Stream != nil || detached.Lease != nil {
		t.Fatalf("expected empty initial detached result, got %+v", detached)
	}

	// Tick 0 sends frame 1; 3 advances send frames 2..4; 5 advances drain EOF + 5 silence ticks.
	waitPersistentIdle(t, s, tr, 9, clk, 8)
	mustWaitCompletionReady(t, s, time.Second)

	select {
	case <-s.Done():
		t.Fatal("persistent sender exited after natural EOF")
	default:
	}
	if err := s.Err(); err != nil {
		t.Fatalf("s.Err() = %v, want nil", err)
	}

	comp, ok := s.AckCompletion()
	if !ok || comp.Stream != ts || comp.Lease != lease || comp.Err != nil {
		t.Fatalf("unexpected completion: ok=%t comp=%+v", ok, comp)
	}
	if err := comp.Lease.Consume(comp.Stream); err != nil {
		t.Fatalf("Consume error: %v", err)
	}
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll error: %v", err)
	}

	var opusTimes []time.Time
	var opusFrames [][]byte
	for _, ev := range tr.Events() {
		if ev.kind == "opus" && !bytes.Equal(ev.frame, discordSilenceFrame()) {
			opusTimes = append(opusTimes, ev.at)
			opusFrames = append(opusFrames, ev.frame)
		}
	}
	if len(opusFrames) != 4 {
		t.Fatalf("sent %d active frames, want 4", len(opusFrames))
	}
	for i := range opusFrames {
		want := []byte{byte(i + 1), byte(i + 1)}
		if !bytes.Equal(opusFrames[i], want) {
			t.Fatalf("frame %d = %v, want %v", i, opusFrames[i], want)
		}
		if i > 0 && opusTimes[i].Sub(opusTimes[i-1]) != DefaultFrameInterval {
			t.Fatalf("frame %d delta = %s, want %s", i, opusTimes[i].Sub(opusTimes[i-1]), DefaultFrameInterval)
		}
	}
	stats := s.Stats()
	if stats.FramesSent != 4 || stats.SilenceFramesSent != 5 || stats.ResyncCount != 0 || stats.LatenessMax != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if hist := tr.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("unexpected speaking history: %v", hist)
	}
}

func TestPersistentSenderDetachBarrierPreventsStaleWrites(t *testing.T) {
	t.Run("BufferedFramesNotSentAfterDetach", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		frames := make([][]byte, 10)
		for i := range frames {
			frames[i] = []byte{byte(0xA0 + i)}
		}
		ts, _, _ := startGatedTrackStream(t, 20, frames, nil)
		lease, _ := retirer.Reserve()

		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			lease.Release()
			t.Fatalf("SetStream error: %v", err)
		}
		// Transmit frames 0 and 1 (tick 0 + 1 advance), then park before tick 2.
		advanceTicks(t, s, clk, 1, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		beforeDetachWrites := len(tr.OpusFrames())
		if beforeDetachWrites != 2 {
			t.Fatalf("writes before detach = %d, want 2", beforeDetachWrites)
		}

		// Detach WITHOUT calling ts.Cancel(): buffered frames 2..9 stay in ts.Frames().
		detached, err := s.DetachStream(context.Background())
		if err != nil {
			t.Fatalf("DetachStream error: %v", err)
		}
		if detached.Stream != ts || detached.Lease != lease {
			t.Fatalf("unexpected detached pair: %+v", detached)
		}

		// Advance 5 silence ticks -> must emit ONLY 5 silence frames + SpeakingFlagNone, and ZERO 0xA* frames.
		waitPersistentIdle(t, s, tr, 7, clk, 5)
		if err := detached.Lease.Consume(detached.Stream); err != nil {
			t.Fatalf("Consume error: %v", err)
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		allFrames := tr.OpusFrames()
		if len(allFrames) != 7 {
			t.Fatalf("total writes = %d, want 7 (2 active + 5 silence)", len(allFrames))
		}
		for i := 2; i < len(allFrames); i++ {
			if !bytes.Equal(allFrames[i], discordSilenceFrame()) {
				t.Fatalf("post-detach write[%d] = %x, want silence frame (stale buffered frame leaked)", i, allFrames[i])
			}
		}
		if _, hasComp := s.PendingCompletion(); hasComp {
			t.Fatal("manual detach must not publish a natural completion")
		}
	})

	t.Run("DetachWaitsForInFlightWrite", func(t *testing.T) {
		tr := newFakeTransport(nil)
		writeEntered := make(chan struct{})
		writeGate, releaseWrite := newReleaseGate(t)
		var writeGateOnce sync.Once
		tr.SetWriteHandler(func(ctx context.Context, _ []byte) error {
			writeGateOnce.Do(func() { close(writeEntered) })
			<-writeGate
			return nil
		})

		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		s, err := NewPersistentAudioSender(tr, SenderOptions{WriteTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer func() {
			releaseWrite()
			cleanupSenderAndRetirer(t, s, retirer)
		}()

		frames := [][]byte{{0x11}, {0x22}, {0x33}, {0x44}}
		ts, _, _ := startGatedTrackStream(t, 21, frames, nil)
		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}

		select {
		case <-writeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for WriteOpus to enter")
		}

		type detachRes struct {
			d   DetachedStream
			err error
		}
		detachDone := make(chan detachRes, 1)
		go func() {
			d, err := s.DetachStream(context.Background())
			detachDone <- detachRes{d: d, err: err}
		}()

		select {
		case res := <-detachDone:
			t.Fatalf("DetachStream returned while in-flight write was still executing: %+v", res)
		case <-time.After(25 * time.Millisecond):
		}

		// Setting speak handler catches SpeakingFlagNone deterministically without sleeping.
		spokeNone := make(chan struct{})
		var spokeNoneOnce sync.Once
		tr.SetSpeakHandler(func(_ context.Context, flags disgovoice.SpeakingFlags) error {
			if flags == disgovoice.SpeakingFlagNone {
				spokeNoneOnce.Do(func() { close(spokeNone) })
			}
			return nil
		})

		// Clearing write handler + releasing gate lets the single in-flight write finish;
		// DetachStream must then return immediately and prevent frames {0x22,0x33,0x44}.
		tr.SetWriteHandler(nil)
		releaseWrite()

		var res detachRes
		select {
		case res = <-detachDone:
		case <-time.After(2 * time.Second):
			t.Fatal("DetachStream did not complete after in-flight write finished")
		}
		if res.err != nil || res.d.Stream != ts || res.d.Lease != lease {
			t.Fatalf("unexpected detach result: %+v", res)
		}

		// Wait for real-clock silence trail + SpeakingFlagNone; verify zero frames > {0x11} appeared.
		select {
		case <-spokeNone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for post-detach silence trail")
		}

		_ = res.d.Lease.Consume(res.d.Stream)
		_ = retirer.WaitAll(context.Background())

		for i, f := range tr.OpusFrames() {
			if i == 0 && !bytes.Equal(f, []byte{0x11}) {
				t.Fatalf("frame[0] = %x, want 11", f)
			}
			if i > 0 && !bytes.Equal(f, discordSilenceFrame()) {
				t.Fatalf("frame[%d] = %x after detach barrier, want silence only", i, f)
			}
		}
	})
}

func TestPersistentSenderReplacementBarrierAndRepeatedReplacement(t *testing.T) {
	t.Run("ReplacementBarrierWithoutCancel", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		framesA := make([][]byte, 10)
		for i := range framesA {
			framesA[i] = []byte{byte(0xA0 + i)}
		}
		tsA, _, _ := startGatedTrackStream(t, 30, framesA, nil)
		lA, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), tsA, lA); err != nil {
			t.Fatalf("SetStream(A) error: %v", err)
		}

		// Send 2 frames from A, then park before tick 2.
		advanceTicks(t, s, clk, 1, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		tsB, _ := startFiniteTrackStreamReady(t, 31, []byte{0xB0}, []byte{0xB1}, []byte{0xB2})
		lB, _ := retirer.Reserve()

		// Replace A with B synchronously; do NOT cancel A yet to prove barrier isolates A's buffer.
		detached, err := s.SetStream(context.Background(), tsB, lB)
		if err != nil {
			lB.Release()
			t.Fatalf("SetStream(B) error: %v", err)
		}
		if detached.Stream != tsA || detached.Lease != lA {
			t.Fatalf("detached = %+v, want (tsA, lA)", detached)
		}

		// 3 frames (B0..B2) + 5 silence ticks = 8 advances from parked tick 2.
		waitPersistentIdle(t, s, tr, 10, clk, 8)
		mustWaitCompletionReady(t, s, time.Second)
		comp, ok := s.AckCompletion()
		if !ok || comp.Stream != tsB || comp.Err != nil {
			t.Fatalf("unexpected B completion: ok=%t comp=%+v", ok, comp)
		}
		_ = detached.Lease.Consume(detached.Stream)
		_ = comp.Lease.Consume(comp.Stream)
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		wantActive := [][]byte{{0xA0}, {0xA1}, {0xB0}, {0xB1}, {0xB2}}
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
		// Seamless track transition keeps SpeakingFlagMicrophone active with zero extra speak toggles.
		if hist := tr.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("unexpected speaking history across seamless replacement: %v", hist)
		}
	})

	t.Run("RepeatedReplacementsSameTransport", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		pbMetrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4, Metrics: pbMetrics})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		const numTracks = 6
		for i := range numTracks {
			frames := [][]byte{{byte(i + 1), 0x01}, {byte(i + 1), 0x02}, {byte(i + 1), 0x03}}
			ts, _, _ := startGatedTrackStream(t, uint64(40+i), frames, nil)
			lease, err := retirer.Reserve()
			if err != nil {
				t.Fatalf("track %d Reserve error: %v", i, err)
			}
			detached, err := s.SetStream(context.Background(), ts, lease)
			if err != nil {
				lease.Release()
				t.Fatalf("track %d SetStream error: %v", i, err)
			}
			if detached.Lease != nil {
				if err := detached.Lease.Consume(detached.Stream); err != nil {
					t.Fatalf("track %d Consume error: %v", i, err)
				}
			}
			// Track 0 wakes idle and sends frame 1 immediately at tick 0; subsequent tracks replace
			// on the parked tick boundary so 2 advances transmit 2 frames on the exact 20ms grid.
			ticks := 1
			if i > 0 {
				ticks = 2
			}
			advanceTicks(t, s, clk, ticks, DefaultFrameInterval)
			clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		}

		detached, err := s.DetachStream(context.Background())
		if err != nil {
			t.Fatalf("final DetachStream error: %v", err)
		}
		_ = detached.Lease.Consume(detached.Stream)
		waitPersistentIdle(t, s, tr, numTracks*2+5, clk, 5)
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}

		if hist := tr.SpeakingHistory(); len(hist) != 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
			t.Fatalf("expected continuous speaking across %d replacements, got %v", numTracks, hist)
		}
		stats := s.Stats()
		if stats.FramesSent != numTracks*2 || stats.SilenceFramesSent != 5 || stats.ResyncCount != 0 {
			t.Fatalf("unexpected stats after %d replacements: %+v", numTracks, stats)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || pbMetrics.Snapshot().RetiringStreams != 0 {
			t.Fatalf("retirer leak: reserved=%d retiring=%d metrics=%d",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}
	})
}

func TestPersistentSenderNaturalEOFAndProviderErrorCompletion(t *testing.T) {
	t.Run("NaturalEOFStaysAlive", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		ts, _ := startFiniteTrackStreamReady(t, 50, []byte{1}, []byte{2})
		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}
		waitPersistentIdle(t, s, tr, 7, clk, 6)
		mustWaitCompletionReady(t, s, time.Second)

		comp, ok := s.AckCompletion()
		if !ok || comp.Stream != ts || comp.Lease != lease || comp.Err != nil {
			t.Fatalf("unexpected EOF completion: ok=%t comp=%+v", ok, comp)
		}
		_ = comp.Lease.Consume(comp.Stream)
		_ = retirer.WaitAll(context.Background())

		select {
		case <-s.Done():
			t.Fatal("sender closed after natural EOF")
		default:
		}
		if stats := s.Stats(); stats.FramesSent != 2 || stats.SilenceFramesSent != 5 || stats.EncodeErrors != 0 {
			t.Fatalf("unexpected stats: %+v", stats)
		}
	})

	t.Run("ProviderErrorDetachesAndPreservesError", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		wantErr := errors.New("opus source decode error")
		src := newFakeTrackSource(
			sourceStep{frame: []byte{0x10}},
			sourceStep{frame: []byte{0x20}},
			sourceStep{err: wantErr},
		)
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 51, BufferFrames: 8})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		mustWaitDone(t, ts.Done(), time.Second)

		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}
		waitPersistentIdle(t, s, tr, 7, clk, 6)
		mustWaitCompletionReady(t, s, time.Second)

		comp, ok := s.AckCompletion()
		if !ok || comp.Stream != ts || comp.Lease != lease || !errors.Is(comp.Err, wantErr) {
			t.Fatalf("unexpected error completion: ok=%t comp=%+v wantErr=%v", ok, comp, wantErr)
		}
		_ = comp.Lease.Consume(comp.Stream)

		select {
		case <-s.Done():
			t.Fatal("sender closed after provider error")
		default:
		}
		if s.Err() != nil {
			t.Fatalf("sender Err() = %v, want nil", s.Err())
		}
		if stats := s.Stats(); stats.FramesSent != 2 || stats.SilenceFramesSent != 5 || stats.EncodeErrors != 1 {
			t.Fatalf("unexpected error stats: %+v", stats)
		}

		// Sender remains usable for a subsequent track after ack.
		tsNext, _ := startFiniteTrackStreamReady(t, 52, []byte{0x30})
		leaseNext, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), tsNext, leaseNext); err != nil {
			t.Fatalf("SetStream(next) error: %v", err)
		}
		waitPersistentIdle(t, s, tr, 13, clk, 5)
		mustWaitCompletionReady(t, s, time.Second)
		compNext, _ := s.AckCompletion()
		_ = compNext.Lease.Consume(compNext.Stream)
		_ = retirer.WaitAll(context.Background())

		if stats := s.Stats(); stats.FramesSent != 3 || stats.SilenceFramesSent != 10 {
			t.Fatalf("unexpected follow-up stats: %+v", stats)
		}
	})
}

func TestPersistentSenderCompletionNotOverwrittenAndAckAllowsNextTrack(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	tr := newFakeTransport(clk)
	retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
	s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
	if err != nil {
		t.Fatalf("NewPersistentAudioSender error: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start error: %v", err)
	}
	defer cleanupSenderAndRetirer(t, s, retirer)

	ts1, _ := startFiniteTrackStreamReady(t, 60, []byte{1})
	lease1, _ := retirer.Reserve()
	if _, err := s.SetStream(context.Background(), ts1, lease1); err != nil {
		t.Fatalf("SetStream(1) error: %v", err)
	}

	// Complete Track 1 + silence trail so sender parks idle with an unacknowledged completion.
	waitPersistentIdle(t, s, tr, 6, clk, 5)
	mustWaitCompletionReady(t, s, time.Second)

	ts2, _ := startFiniteTrackStreamReady(t, 61, []byte{2})
	lease2, _ := retirer.Reserve()
	defer lease2.Release()

	// Attempting to attach Track 2 before acknowledging Track 1 must fail with ErrCompletionPending.
	if detached, err := s.SetStream(context.Background(), ts2, lease2); !errors.Is(err, ErrCompletionPending) || detached.Stream != nil || detached.Lease != nil {
		t.Fatalf("SetStream before ack = (%+v, %v), want ErrCompletionPending and empty DetachedStream", detached, err)
	}

	// PendingCompletion remains intact and uncorrupted.
	peek, ok := s.PendingCompletion()
	if !ok || peek.Stream != ts1 || peek.Lease != lease1 || peek.Err != nil {
		t.Fatalf("PendingCompletion corrupted: ok=%t peek=%+v", ok, peek)
	}

	comp, ok := s.AckCompletion()
	if !ok || comp.Stream != ts1 || comp.Lease != lease1 {
		t.Fatalf("AckCompletion = (%+v, %t), want ts1/lease1", comp, ok)
	}
	if _, ok := s.PendingCompletion(); ok {
		t.Fatal("expected PendingCompletion == false after AckCompletion")
	}
	if _, ok := s.AckCompletion(); ok {
		t.Fatal("expected second AckCompletion == false")
	}
	_ = comp.Lease.Consume(comp.Stream)

	// Now SetStream(ts2, lease2) succeeds and plays Track 2.
	if _, err := s.SetStream(context.Background(), ts2, lease2); err != nil {
		t.Fatalf("SetStream(2) after AckCompletion error: %v", err)
	}
	waitPersistentIdle(t, s, tr, 12, clk, 5)
	mustWaitCompletionReady(t, s, time.Second)
	comp2, ok := s.AckCompletion()
	if !ok || comp2.Stream != ts2 || comp2.Lease != lease2 {
		t.Fatalf("AckCompletion(2) = (%+v, %t), want ts2/lease2", comp2, ok)
	}
	_ = comp2.Lease.Consume(comp2.Stream)
	if err := retirer.WaitAll(context.Background()); err != nil {
		t.Fatalf("WaitAll error: %v", err)
	}
	if stats := s.Stats(); stats.FramesSent != 2 || stats.SilenceFramesSent != 10 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestPersistentSenderRetirementLeaseSurvivesEOFAndHungClose(t *testing.T) {
	t.Run("NaturallyCompletedHungCloseRemainsTrackedUntilAckAndWaitAll", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		pbMetrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: pbMetrics})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)
		src1 := newFakeTrackSource(sourceStep{frame: []byte{1}}, sourceStep{frame: []byte{2}})
		src1.onClose = func() error {
			close(closeEntered)
			<-closeGate
			return nil
		}
		ts1, err := StartTrackStream(context.Background(), src1, TrackStreamOptions{StreamID: 70, BufferFrames: 8})
		if err != nil {
			t.Fatalf("StartTrackStream(1) error: %v", err)
		}

		// Wait for ts1's Frames() to close (Close() entered and blocked on closeGate).
		<-closeEntered
		lease1, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("Reserve(1) error: %v", err)
		}
		if _, err := s.SetStream(context.Background(), ts1, lease1); err != nil {
			t.Fatalf("SetStream(1) error: %v", err)
		}

		// Play both frames + observe closed Frames() -> natural completion recorded while Close() hangs.
		waitPersistentIdle(t, s, tr, 7, clk, 6)
		mustWaitCompletionReady(t, s, time.Second)

		// Lease1 MUST remain reserved across natural EOF until AckCompletion + Consume.
		if retirer.ReservedCount() != 1 || retirer.RetiringCount() != 0 || retirer.CanAdmit() == false {
			t.Fatalf("before Ack: reserved=%d retiring=%d canAdmit=%t, want 1/0/true",
				retirer.ReservedCount(), retirer.RetiringCount(), retirer.CanAdmit())
		}

		comp1, ok := s.AckCompletion()
		if !ok || comp1.Stream != ts1 || comp1.Lease != lease1 || comp1.Err != nil {
			t.Fatalf("unexpected comp1: ok=%t comp=%+v", ok, comp1)
		}
		if err := comp1.Lease.Consume(comp1.Stream); err != nil {
			t.Fatalf("Consume(1) error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 1 || pbMetrics.Snapshot().RetiringStreams != 1 {
			t.Fatalf("after Consume(1): reserved=%d retiring=%d metrics=%d, want 0/1/1",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}

		// WaitAll times out boundedly and counts StuckSourceCloses == 1 for the naturally completed stream.
		shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelShort()
		if err := retirer.WaitAll(shortCtx); !errors.Is(err, ErrStreamRetirementTimeout) {
			t.Fatalf("short WaitAll err = %v, want ErrStreamRetirementTimeout", err)
		}
		if got := pbMetrics.Snapshot().StuckSourceCloses; got != 1 {
			t.Fatalf("StuckSourceCloses = %d, want 1", got)
		}

		// Meanwhile, remaining slot permits attaching Track 2 on the same live sender.
		ts2, _ := startFiniteTrackStreamReady(t, 71, []byte{3})
		lease2, err := retirer.Reserve()
		if err != nil {
			t.Fatalf("Reserve(2) error: %v", err)
		}
		if _, err := s.SetStream(context.Background(), ts2, lease2); err != nil {
			t.Fatalf("SetStream(2) error: %v", err)
		}
		// Total reserved+retiring == 2 == MaxRetiring; a 3rd Reserve must now reject.
		if _, err := retirer.Reserve(); !errors.Is(err, ErrTooManyRetiringStreams) {
			t.Fatalf("3rd Reserve = %v, want ErrTooManyRetiringStreams", err)
		}

		waitPersistentIdle(t, s, tr, 13, clk, 5)
		mustWaitCompletionReady(t, s, time.Second)
		comp2, _ := s.AckCompletion()
		_ = comp2.Lease.Consume(comp2.Stream)

		releaseClose()
		_ = s.Close()
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("final WaitAll error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || pbMetrics.Snapshot().RetiringStreams != 0 {
			t.Fatalf("post-drain counts non-zero: reserved=%d retiring=%d metrics=%d",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}
	})

	t.Run("CloseRetiresUnacknowledgedCompletionWithoutBlockingSenderTeardown", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		pbMetrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: pbMetrics})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		closeEntered := make(chan struct{})
		closeGate, releaseClose := newReleaseGate(t)
		src := newFakeTrackSource(sourceStep{frame: []byte{9}})
		src.onClose = func() error {
			close(closeEntered)
			<-closeGate
			return nil
		}
		ts, err := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 72, BufferFrames: 4})
		if err != nil {
			t.Fatalf("StartTrackStream error: %v", err)
		}
		<-closeEntered

		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}
		waitPersistentIdle(t, s, tr, 6, clk, 5)
		mustWaitCompletionReady(t, s, time.Second)

		// Intentionally do NOT call AckCompletion(); call s.Close() while onClose is blocked.
		closeStart := time.Now()
		if err := s.Close(); err != nil {
			t.Fatalf("s.Close error: %v", err)
		}
		if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
			t.Fatalf("s.Close blocked %s on hung CloseSource or unacknowledged completion", elapsed)
		}
		mustWaitDone(t, s.Done(), time.Second)

		// Lease was safely moved to StreamRetirer so WaitAll still tracks the hung Close().
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 1 || pbMetrics.Snapshot().RetiringStreams != 1 {
			t.Fatalf("after s.Close: reserved=%d retiring=%d metrics=%d, want 0/1/1",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}

		releaseClose()
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
	})
}

func TestPersistentSenderPauseResumeAndRacingDetach(t *testing.T) {
	t.Run("PausePastSilenceTrailAndResumePreservesPosition", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, err := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}
		defer cleanupSenderAndRetirer(t, s, retirer)

		frames := [][]byte{{1}, {2}, {3}, {4}, {5}, {6}}
		ts, _, _ := startGatedTrackStream(t, 80, frames, nil)
		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}

		// Play frames 1 and 2, then park before tick 2.
		advanceTicks(t, s, clk, 1, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		if err := s.Pause(context.Background()); err != nil {
			t.Fatalf("Pause error: %v", err)
		}
		// Advance 8 ticks while paused -> 5 silence + SpeakingFlagNone + 3 quiet ticks (still keeping 20ms cadence).
		advanceTicks(t, s, clk, 8, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		if err := s.Resume(context.Background()); err != nil {
			t.Fatalf("Resume error: %v", err)
		}
		// Advance 4 ticks -> plays frames 3, 4, 5, 6 cleanly with zero replay and zero burst.
		advanceTicks(t, s, clk, 4, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		detached, err := s.DetachStream(context.Background())
		if err != nil {
			t.Fatalf("DetachStream error: %v", err)
		}
		_ = detached.Lease.Consume(detached.Stream)
		waitPersistentIdle(t, s, tr, 16, clk, 5)
		_ = retirer.WaitAll(context.Background())

		var active [][]byte
		var activeTimes []time.Time
		for _, ev := range tr.Events() {
			if ev.kind == "opus" && !bytes.Equal(ev.frame, discordSilenceFrame()) {
				active = append(active, ev.frame)
				activeTimes = append(activeTimes, ev.at)
			}
		}
		if len(active) != 6 {
			t.Fatalf("active frames count = %d, want 6 (%x)", len(active), active)
		}
		for i := range 6 {
			if !bytes.Equal(active[i], []byte{byte(i + 1)}) {
				t.Fatalf("frame[%d] = %x, want [%d]", i, active[i], i+1)
			}
		}
		// Paused interval spans 9 * 20ms between frame 2 and frame 3; consecutive frames around it are 20ms apart.
		if activeTimes[1].Sub(activeTimes[0]) != DefaultFrameInterval {
			t.Fatalf("pre-pause delta = %s, want 20ms", activeTimes[1].Sub(activeTimes[0]))
		}
		for i := 3; i < 6; i++ {
			if d := activeTimes[i].Sub(activeTimes[i-1]); d != DefaultFrameInterval {
				t.Fatalf("post-resume frame %d delta = %s, want 20ms", i, d)
			}
		}
		stats := s.Stats()
		if stats.ResyncCount != 0 || stats.FramesSent != 6 || stats.SilenceFramesSent != 10 {
			t.Fatalf("unexpected pause/resume stats: %+v", stats)
		}
		wantSpeak := []disgovoice.SpeakingFlags{
			disgovoice.SpeakingFlagMicrophone,
			disgovoice.SpeakingFlagNone,
			disgovoice.SpeakingFlagMicrophone,
			disgovoice.SpeakingFlagNone,
		}
		if hist := tr.SpeakingHistory(); len(hist) != len(wantSpeak) {
			t.Fatalf("speaking history = %v, want %v", hist, wantSpeak)
		} else {
			for i := range wantSpeak {
				if hist[i] != wantSpeak[i] {
					t.Fatalf("speaking[%d] = %v, want %v", i, hist[i], wantSpeak[i])
				}
			}
		}
	})

	t.Run("ResumeMidSilenceTrail", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = s.Start(context.Background())
		defer cleanupSenderAndRetirer(t, s, retirer)

		ts, _, _ := startGatedTrackStream(t, 81, [][]byte{{1}, {2}, {3}, {4}}, nil)
		lease, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), ts, lease)

		advanceTicks(t, s, clk, 1, DefaultFrameInterval) // sends 1, 2
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		_ = s.Pause(context.Background())
		advanceTicks(t, s, clk, 2, DefaultFrameInterval) // sends 2 silence frames
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		_ = s.Resume(context.Background())
		advanceTicks(t, s, clk, 2, DefaultFrameInterval) // sends 3, 4
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		d, _ := s.DetachStream(context.Background())
		_ = d.Lease.Consume(d.Stream)
		waitPersistentIdle(t, s, tr, 11, clk, 5)
		_ = retirer.WaitAll(context.Background())

		if hist := tr.SpeakingHistory(); len(hist) != 2 {
			t.Fatalf("expected [Mic, None] when resuming mid-trail, got %v", hist)
		}
		if stats := s.Stats(); stats.FramesSent != 4 || stats.SilenceFramesSent != 7 {
			t.Fatalf("unexpected mid-trail stats: %+v", stats)
		}
	})

	t.Run("PauseResumeRacingDetach", func(t *testing.T) {
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 4})
		tr := newFakeTransport(nil)
		s, _ := NewPersistentAudioSender(tr, SenderOptions{})
		_ = s.Start(context.Background())
		defer cleanupSenderAndRetirer(t, s, retirer)

		for iter := range 16 {
			ts, _, _ := startGatedTrackStream(t, uint64(90+iter), [][]byte{{byte(iter + 1)}}, nil)
			lease, err := retirer.Reserve()
			if err != nil {
				t.Fatalf("iter %d Reserve error: %v", iter, err)
			}
			if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
				lease.Release()
				t.Fatalf("iter %d SetStream error: %v", iter, err)
			}

			start := make(chan struct{})
			var wg sync.WaitGroup
			var detached DetachedStream
			var detachErr error
			wg.Add(3)
			go func() {
				defer wg.Done()
				<-start
				_ = s.Pause(context.Background())
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = s.Resume(context.Background())
			}()
			go func() {
				defer wg.Done()
				<-start
				detached, detachErr = s.DetachStream(context.Background())
			}()
			close(start)
			wg.Wait()

			if detachErr != nil {
				t.Fatalf("iter %d DetachStream error: %v", iter, detachErr)
			}
			if detached.Lease != lease || detached.Stream != ts {
				t.Fatalf("iter %d unexpected detached pair: %+v", iter, detached)
			}
			_ = detached.Lease.Consume(detached.Stream)
			if err := retirer.WaitAll(context.Background()); err != nil {
				t.Fatalf("iter %d WaitAll error: %v", iter, err)
			}
		}
	})
}

func TestPersistentSenderDAVEReadinessUnderrunAndSilenceTrail(t *testing.T) {
	t.Run("DAVEHoldMidStreamAndNeverSpoke", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		tr.SetDAVEReady(false)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = s.Start(context.Background())
		defer cleanupSenderAndRetirer(t, s, retirer)

		// 1. Empty stream while DAVE ready -> emits zero silence and zero speaking events.
		tr.SetDAVEReady(true)
		tsEmpty, _ := startFiniteTrackStreamReady(t, 110)
		lEmpty, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), tsEmpty, lEmpty)
		mustWaitCompletionReady(t, s, time.Second)
		cEmpty, _ := s.AckCompletion()
		_ = cEmpty.Lease.Consume(cEmpty.Stream)
		if len(tr.Events()) != 0 {
			t.Fatalf("empty stream emitted unexpected events: %+v", tr.Events())
		}

		// 2. DAVE unready holds buffered TrackStream frames without consuming them.
		tr.SetDAVEReady(false)
		ts, _ := startFiniteTrackStreamReady(t, 111, []byte{1}, []byte{2}, []byte{3})
		lease, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), ts, lease)
		advanceTicks(t, s, clk, 4, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		if len(tr.Events()) != 0 || s.Stats().DAVEHeldTicks != 5 {
			t.Fatalf("while DAVE unready: events=%d DAVEHeldTicks=%d, want 0 and 5",
				len(tr.Events()), s.Stats().DAVEHeldTicks)
		}

		// Ready for 1 tick -> emits frame 1, then drop readiness again for 2 ticks.
		tr.SetDAVEReady(true)
		advanceTicks(t, s, clk, 1, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		if got := len(tr.OpusFrames()); got != 1 {
			t.Fatalf("writes after 1 ready tick = %d, want 1", got)
		}

		tr.SetDAVEReady(false)
		advanceTicks(t, s, clk, 2, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		if got := len(tr.OpusFrames()); got != 1 || s.Stats().DAVEHeldTicks != 7 {
			t.Fatalf("during 2nd hold: writes=%d held=%d, want 1/7", got, s.Stats().DAVEHeldTicks)
		}

		// Restore DAVE -> drains remaining frames [2], [3] + EOF + 5 silence ticks = 7 advances.
		tr.SetDAVEReady(true)
		waitPersistentIdle(t, s, tr, 8, clk, 7)
		mustWaitCompletionReady(t, s, time.Second)
		c, _ := s.AckCompletion()
		_ = c.Lease.Consume(c.Stream)
		_ = retirer.WaitAll(context.Background())

		if stats := s.Stats(); stats.FramesSent != 3 || stats.SilenceFramesSent != 5 {
			t.Fatalf("unexpected DAVE recovery stats: %+v", stats)
		}
	})

	t.Run("UnderrunRecordedWithoutDetachingStream", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = s.Start(context.Background())
		defer func() {
			_ = s.Close()
			_ = retirer.WaitAll(context.Background())
		}()

		gate1, release1 := newReleaseGate(t)
		gate2, release2 := newReleaseGate(t)
		var step atomic.Int32
		frame1Buffered := make(chan struct{})
		frame2Buffered := make(chan struct{})
		src := newFakeTrackSource()
		src.onNext = func(ctx context.Context) ([]byte, error) {
			switch step.Add(1) {
			case 1:
				return []byte{0x01}, nil
			case 2:
				close(frame1Buffered)
				<-gate1
				return []byte{0x02}, nil
			case 3:
				close(frame2Buffered)
				<-gate2
				return nil, io.EOF
			default:
				return nil, io.EOF
			}
		}
		ts, _ := StartTrackStream(context.Background(), src, TrackStreamOptions{StreamID: 112, BufferFrames: 4})
		<-frame1Buffered
		lease, _ := retirer.Reserve()
		_, _ = s.SetStream(context.Background(), ts, lease)

		// Frame 1 is buffered; advance 2 ticks to send frame 1 + hit 2 underrun ticks while gate1 holds frame 2.
		advanceTicks(t, s, clk, 2, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)

		if stats := s.Stats(); stats.FramesSent != 1 || stats.UnderrunTicks != 2 {
			t.Fatalf("expected FramesSent=1 UnderrunTicks=2, got %+v", stats)
		}
		if _, ok := s.PendingCompletion(); ok {
			t.Fatal("underrun must not complete or detach stream")
		}

		// Deliver frame 2, wait until buffered, resume sending, then release EOF.
		release1()
		<-frame2Buffered
		advanceTicks(t, s, clk, 1, DefaultFrameInterval)
		clk.waitParkedOrDone(t, s.Done(), 2*time.Second)
		release2()
		mustWaitDone(t, ts.Done(), time.Second)
		waitPersistentIdle(t, s, tr, 7, clk, 5)
		mustWaitCompletionReady(t, s, time.Second)
		c, _ := s.AckCompletion()
		_ = c.Lease.Consume(c.Stream)
		_ = retirer.WaitAll(context.Background())

		if stats := s.Stats(); stats.FramesSent != 2 || stats.SilenceFramesSent != 5 || stats.UnderrunTicks != 2 {
			t.Fatalf("unexpected underrun recovery stats: %+v", stats)
		}
	})
}

func TestPersistentSenderConcurrentCommandsShutdownAndErrors(t *testing.T) {
	t.Run("CallerCanceledContextDoesNotMutateOrLeakLease", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1700000000, 0))
		tr := newFakeTransport(clk)
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2})
		s, _ := NewPersistentAudioSender(tr, SenderOptions{clock: clk})
		_ = s.Start(context.Background())
		defer func() {
			_ = s.Close()
			_ = retirer.WaitAll(context.Background())
		}()

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		ts, _ := startFiniteTrackStreamReady(t, 120, []byte{1})
		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(canceledCtx, ts, lease); !errors.Is(err, context.Canceled) {
			t.Fatalf("SetStream(canceledCtx) = %v, want context.Canceled", err)
		}
		lease.Release()
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
	})

	t.Run("TerminalTransportErrorAutoRetiresActiveStreamBeforeDone", func(t *testing.T) {
		tr := newFakeTransport(nil)
		tr.QueueWriteErrors(net.ErrClosed)
		pbMetrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 2, Metrics: pbMetrics})
		s, _ := NewPersistentAudioSender(tr, SenderOptions{})
		_ = s.Start(context.Background())
		defer func() {
			_ = s.Close()
			_ = retirer.WaitAll(context.Background())
		}()

		ts, _, _ := startGatedTrackStream(t, 121, [][]byte{{1}, {2}}, nil)
		lease, _ := retirer.Reserve()
		if _, err := s.SetStream(context.Background(), ts, lease); err != nil {
			t.Fatalf("SetStream error: %v", err)
		}

		mustWaitDone(t, s.Done(), 2*time.Second)
		if !errors.Is(s.Err(), net.ErrClosed) {
			t.Fatalf("s.Err() = %v, want net.ErrClosed", s.Err())
		}
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || pbMetrics.Snapshot().RetiringStreams != 0 {
			t.Fatalf("non-zero retirer counts after transport failure: reserved=%d retiring=%d metrics=%d",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}
	})

	t.Run("ConcurrentCommandsRacingShutdownUnderRace", func(t *testing.T) {
		pbMetrics := observe.NewPlaybackMetrics()
		retirer, _ := NewStreamRetirer(RetirerOptions{MaxRetiring: 8, Metrics: pbMetrics})
		tr := newFakeTransport(nil)
		s, err := NewPersistentAudioSender(tr, SenderOptions{})
		if err != nil {
			t.Fatalf("NewPersistentAudioSender error: %v", err)
		}
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start error: %v", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for worker := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for step := range 10 {
					if comp, ok := s.AckCompletion(); ok && comp.Lease != nil {
						_ = comp.Lease.Consume(comp.Stream)
					}
					switch step % 4 {
					case 0:
						lease, err := retirer.Reserve()
						if err != nil {
							continue
						}
						src := newFakeTrackSource(sourceStep{frame: []byte{byte(id + 1), byte(step + 1)}})
						ts, tsErr := StartTrackStream(context.Background(), src, TrackStreamOptions{
							StreamID:     uint64(id*100 + step + 1),
							TrackID:      fmt.Sprintf("w%d-s%d", id, step),
							BufferFrames: 4,
						})
						if tsErr != nil {
							lease.Release()
							continue
						}
						detached, setErr := s.SetStream(context.Background(), ts, lease)
						if setErr != nil {
							ts.Cancel()
							_ = lease.Consume(ts)
						} else if detached.Lease != nil {
							_ = detached.Lease.Consume(detached.Stream)
						}
					case 1:
						_ = s.Pause(context.Background())
					case 2:
						_ = s.Resume(context.Background())
					case 3:
						detached, err := s.DetachStream(context.Background())
						if err == nil && detached.Lease != nil {
							_ = detached.Lease.Consume(detached.Stream)
						}
					}
					_ = s.Stats()
					_, _ = s.PendingCompletion()
				}
			}(worker)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			time.Sleep(5 * time.Millisecond)
			_ = s.Close()
			_ = s.Close()
			s.Stop()
		}()

		close(start)
		wg.Wait()
		mustWaitDone(t, s.Done(), 2*time.Second)

		if err := s.Close(); err != nil {
			t.Fatalf("final Close error: %v", err)
		}
		retirer.Close()
		if err := retirer.WaitAll(context.Background()); err != nil {
			t.Fatalf("WaitAll error: %v", err)
		}
		if retirer.ReservedCount() != 0 || retirer.RetiringCount() != 0 || pbMetrics.Snapshot().RetiringStreams != 0 {
			t.Fatalf("leaked capacity after shutdown race: reserved=%d retiring=%d metrics=%d",
				retirer.ReservedCount(), retirer.RetiringCount(), pbMetrics.Snapshot().RetiringStreams)
		}
	})
}
