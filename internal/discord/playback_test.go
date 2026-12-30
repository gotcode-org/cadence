// ======================================================================
//   MM'"""""`MM            dP   MM'""""'YMM                dP
//   M' .mmm. `M            88   M' .mmm. `M                88
//   M  MMMMMMMM .d8888b. d8888P M  MMMMMooM .d8888b. .d888b88 .d8888b.
//   M  MMM   `M 88'  `88   88   M  MMMMMMMM 88'  `88 88'  `88 88ooood8
//   M. `MMM' .M 88.  .88   88   M. `MMM' .M 88.  .88 88.  .88 88.  ...
//   MM.     .MM `88888P'   dP   MM.     .dM `88888P' `88888P8 `88888P'
//   MMMMMMMMMMM                 MMMMMMMMMMM
// ======================================================================
// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 Justin Ovens
// Copyright (C) 2026 The GotCode Collective
// Copyright (C) 2026 GOTUNIX Networks
//
// See the LICENSE file in the project root for the full license details
// ======================================================================

package discord

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type fakePlaybackTrack struct {
	name       string
	closeCount atomic.Int32
}

func (f *fakePlaybackTrack) NextFrame(context.Context) ([]byte, error) {
	return nil, io.EOF
}

func (f *fakePlaybackTrack) Close() error {
	f.closeCount.Add(1)
	return nil
}

type fakeVoiceCall struct {
	op      string
	guildID snowflake.ID
	trackID uint64
	paused  bool
}

type fakeVoiceTarget struct {
	mu      sync.Mutex
	current map[snowflake.ID]audio.TrackSource
	paused  map[snowflake.ID]bool
	calls   []fakeVoiceCall

	setSourceErr   error
	clearSourceErr error
	setPausedErr   error
	setSourceFn    func(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error
}

func newFakeVoiceTarget() *fakeVoiceTarget {
	return &fakeVoiceTarget{
		current: make(map[snowflake.ID]audio.TrackSource),
		paused:  make(map[snowflake.ID]bool),
	}
}

func (v *fakeVoiceTarget) SetSourceWithID(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
	v.mu.Lock()
	v.calls = append(v.calls, fakeVoiceCall{op: "set", guildID: guildID, trackID: trackID})
	fn := v.setSourceFn
	err := v.setSourceErr
	v.mu.Unlock()
	if fn != nil {
		return fn(ctx, guildID, trackID, src)
	}
	if err != nil {
		return err
	}
	v.mu.Lock()
	if prev := v.current[guildID]; prev != nil {
		_ = prev.Close()
	}
	v.current[guildID] = src
	v.mu.Unlock()
	return nil
}

func (v *fakeVoiceTarget) ClearSource(_ context.Context, guildID snowflake.ID) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls = append(v.calls, fakeVoiceCall{op: "clear", guildID: guildID})
	if v.clearSourceErr != nil {
		return v.clearSourceErr
	}
	if prev := v.current[guildID]; prev != nil {
		_ = prev.Close()
		delete(v.current, guildID)
	}
	return nil
}

func (v *fakeVoiceTarget) SetPlaybackPaused(_ context.Context, guildID snowflake.ID, paused bool) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls = append(v.calls, fakeVoiceCall{op: "pause", guildID: guildID, paused: paused})
	if v.setPausedErr != nil {
		return v.setPausedErr
	}
	v.paused[guildID] = paused
	return nil
}

func (v *fakeVoiceTarget) closeAll() {
	v.mu.Lock()
	defer v.mu.Unlock()
	for id, src := range v.current {
		_ = src.Close()
		delete(v.current, id)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", msg)
}

func TestPlaybackManagerFIFOQueueLimitAndSnapshots(t *testing.T) {
	vt := newFakeVoiceTarget()
	defer vt.closeAll()

	var opened []*fakePlaybackTrack
	var mu sync.Mutex
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice:       vt,
		MaxQueueLen: 3,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			tr := &fakePlaybackTrack{name: spec.Source}
			mu.Lock()
			opened = append(opened, tr)
			mu.Unlock()
			return tr, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	guildID := snowflake.ID(100)
	res1, err := mgr.Play(context.Background(), guildID, TrackSpec{Source: "t1.mp3", DisplayName: "t1"})
	if err != nil || !res1.StartedNow || res1.Position != 0 {
		t.Fatalf("Play(t1) = %+v, err=%v", res1, err)
	}
	for i := 2; i <= 4; i++ {
		res, err := mgr.Play(context.Background(), guildID, TrackSpec{Source: fmt.Sprintf("t%d.mp3", i)})
		if err != nil || res.StartedNow || res.Position != i-1 {
			t.Fatalf("Play(t%d) = %+v, err=%v", i, res, err)
		}
	}
	if _, err := mgr.Play(context.Background(), guildID, TrackSpec{Source: "t5.mp3"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Play(t5) = %v, want ErrQueueFull", err)
	}

	mu.Lock()
	if len(opened) != 1 {
		t.Fatalf("opened %d sources, want 1 (queued tracks must not open eagerly)", len(opened))
	}
	mu.Unlock()

	snap := mgr.Snapshot(guildID)
	if snap.State != PlaybackPlaying || snap.Current == nil || snap.Current.Spec.Source != "t1.mp3" || len(snap.Queue) != 3 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	// Mutate snapshot copies and verify internal state is untouched.
	snap.Current.Spec.Source = "mutated"
	snap.Queue[0].Spec.Source = "mutated"
	snap2 := mgr.Snapshot(guildID)
	if snap2.Current.Spec.Source != "t1.mp3" || snap2.Queue[0].Spec.Source != "t2.mp3" {
		t.Fatalf("snapshot mutation leaked into internal state: %+v", snap2)
	}
}

func TestPlaybackManagerPauseResumeClearStopAndDisconnect(t *testing.T) {
	vt := newFakeVoiceTarget()
	defer vt.closeAll()

	sources := make(map[string]*fakePlaybackTrack)
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			tr := &fakePlaybackTrack{name: spec.Source}
			sources[spec.Source] = tr
			return tr, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	g := snowflake.ID(200)
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "a.mp3"})
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "b.mp3"})
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "c.mp3"})

	changed, err := mgr.Pause(context.Background(), g)
	if err != nil || !changed {
		t.Fatalf("Pause() = %v, %v; want true, nil", changed, err)
	}
	if changed, err := mgr.Pause(context.Background(), g); err != nil || changed {
		t.Fatalf("second Pause() = %v, %v; want false, nil", changed, err)
	}
	if snap := mgr.Snapshot(g); snap.State != PlaybackPaused {
		t.Fatalf("State = %v, want PlaybackPaused", snap.State)
	}

	changed, err = mgr.Resume(context.Background(), g)
	if err != nil || !changed {
		t.Fatalf("Resume() = %v, %v; want true, nil", changed, err)
	}
	if snap := mgr.Snapshot(g); snap.State != PlaybackPlaying {
		t.Fatalf("State = %v, want PlaybackPlaying", snap.State)
	}

	cleared, err := mgr.Clear(context.Background(), g)
	if err != nil || cleared != 2 {
		t.Fatalf("Clear() = %d, %v; want 2, nil", cleared, err)
	}
	if snap := mgr.Snapshot(g); snap.Current == nil || snap.Current.Spec.Source != "a.mp3" || len(snap.Queue) != 0 {
		t.Fatalf("unexpected state after Clear: %+v", snap)
	}

	if err := mgr.Stop(context.Background(), g); err != nil {
		t.Fatalf("Stop() error: %v", err)
	}
	if snap := mgr.Snapshot(g); snap.State != PlaybackIdle || snap.Current != nil || len(snap.Queue) != 0 {
		t.Fatalf("unexpected state after Stop: %+v", snap)
	}
	if sources["a.mp3"].closeCount.Load() != 1 {
		t.Fatalf("a.mp3 closeCount = %d, want 1", sources["a.mp3"].closeCount.Load())
	}

	// Verify HandleLeave and HandleExternalDisconnect clear both current and pending queue.
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "d.mp3"})
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "e.mp3"})
	if err := mgr.HandleLeave(context.Background(), g); err != nil {
		t.Fatalf("HandleLeave() error: %v", err)
	}
	if snap := mgr.Snapshot(g); snap.State != PlaybackIdle || snap.Current != nil || len(snap.Queue) != 0 {
		t.Fatalf("unexpected state after HandleLeave: %+v", snap)
	}

	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "f.mp3"})
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "g.mp3"})
	if err := mgr.HandleExternalDisconnect(context.Background(), g); err != nil {
		t.Fatalf("HandleExternalDisconnect() error: %v", err)
	}
	if snap := mgr.Snapshot(g); snap.State != PlaybackIdle || snap.Current != nil || len(snap.Queue) != 0 {
		t.Fatalf("unexpected state after HandleExternalDisconnect: %+v", snap)
	}
}

func TestPlaybackManagerSkipAndFailureRecovery(t *testing.T) {
	t.Run("SkipWhilePausedResumesAndOpenFailureSkipsToNext", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		openErr := errors.New("missing file")
		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "bad.mp3" {
					return nil, openErr
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		g := snowflake.ID(301)
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "bad.mp3"})
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t3.mp3"})
		_, _ = mgr.Pause(context.Background(), g)

		skipped, next, err := mgr.Skip(context.Background(), g)
		if err != nil || skipped == nil || skipped.Spec.Source != "t1.mp3" || next == nil || next.Spec.Source != "t3.mp3" {
			t.Fatalf("Skip() = (%+v, %+v, %v), want t1->t3, nil", skipped, next, err)
		}
		if snap := mgr.Snapshot(g); snap.State != PlaybackPlaying || snap.Current.Spec.Source != "t3.mp3" {
			t.Fatalf("unexpected state after skip: %+v", snap)
		}
	})

	t.Run("AllPendingFailTransitionsToIdleAndClearsSource", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		openErr := errors.New("all bad")
		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source != "t1.mp3" {
					return nil, openErr
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		g := snowflake.ID(302)
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "bad1.mp3"})
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "bad2.mp3"})

		skipped, next, err := mgr.Skip(context.Background(), g)
		if !errors.Is(err, openErr) || skipped == nil || next != nil {
			t.Fatalf("Skip() = (%+v, %+v, %v), want err=%v", skipped, next, err, openErr)
		}
		if snap := mgr.Snapshot(g); snap.State != PlaybackIdle || snap.Current != nil {
			t.Fatalf("State after all pending fail = %+v, want PlaybackIdle/nil", snap)
		}
	})

	t.Run("ClearSourceSucceedsButUnpauseFailsAndSubsequentPlayRecovers", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		g := snowflake.ID(303)
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
		_, _ = mgr.Pause(context.Background(), g)

		unpauseErr := errors.New("unpause failed")
		vt.mu.Lock()
		vt.setPausedErr = unpauseErr
		vt.mu.Unlock()

		_, _, err := mgr.Skip(context.Background(), g)
		if !errors.Is(err, unpauseErr) {
			t.Fatalf("Skip() err = %v, want %v", err, unpauseErr)
		}
		if snap := mgr.Snapshot(g); snap.Current != nil || snap.State != PlaybackPaused {
			t.Fatalf("Snapshot after unpause fail = %+v, want Current=nil State=PlaybackPaused", snap)
		}

		// Subsequent Play must attempt unpause first and close untransferred source if unpause still fails.
		var created []*fakePlaybackTrack
		mgr.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			tr := &fakePlaybackTrack{name: spec.Source}
			created = append(created, tr)
			return tr, nil
		}
		if _, err := mgr.Play(context.Background(), g, TrackSpec{Source: "t2.mp3"}); !errors.Is(err, unpauseErr) {
			t.Fatalf("Play() while unpause still fails = %v, want %v", err, unpauseErr)
		}
		if len(created) != 0 {
			t.Fatalf("created %d sources when unpause failed before OpenTrack, want 0", len(created))
		}

		vt.mu.Lock()
		vt.setPausedErr = nil
		vt.mu.Unlock()
		res, err := mgr.Play(context.Background(), g, TrackSpec{Source: "t2.mp3"})
		if err != nil || !res.StartedNow {
			t.Fatalf("Play() recovery = %+v, %v; want StartedNow=true, nil", res, err)
		}
		if snap := mgr.Snapshot(g); snap.State != PlaybackPlaying || snap.Current.Spec.Source != "t2.mp3" {
			t.Fatalf("Snapshot after recovery = %+v", snap)
		}
	})

	t.Run("ClearSourceFailurePreservesCurrentAndState", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		g := snowflake.ID(304)
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})

		clearErr := errors.New("clear failed")
		vt.mu.Lock()
		vt.clearSourceErr = clearErr
		vt.mu.Unlock()

		_, _, err := mgr.Skip(context.Background(), g)
		if !errors.Is(err, clearErr) {
			t.Fatalf("Skip() err = %v, want %v", err, clearErr)
		}
		if snap := mgr.Snapshot(g); snap.State != PlaybackPlaying || snap.Current == nil || snap.Current.Spec.Source != "t1.mp3" {
			t.Fatalf("Snapshot after ClearSource failure = %+v, want t1 preserved", snap)
		}
	})

	t.Run("SetSourceWithIDFailureClosesUntransferredSourceAndPreservesCurrent", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		created := make(map[string]*fakePlaybackTrack)
		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				tr := &fakePlaybackTrack{name: spec.Source}
				created[spec.Source] = tr
				return tr, nil
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		g := snowflake.ID(305)
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
		_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "t2.mp3"})

		setErr := errors.New("set failed")
		vt.mu.Lock()
		vt.setSourceErr = setErr
		vt.mu.Unlock()

		_, _, err := mgr.Skip(context.Background(), g)
		if !errors.Is(err, setErr) {
			t.Fatalf("Skip() err = %v, want %v", err, setErr)
		}
		if created["t2.mp3"].closeCount.Load() != 1 {
			t.Fatalf("untransferred t2.mp3 closeCount = %d, want 1", created["t2.mp3"].closeCount.Load())
		}
		if snap := mgr.Snapshot(g); snap.State != PlaybackPlaying || snap.Current == nil || snap.Current.Spec.Source != "t1.mp3" {
			t.Fatalf("Snapshot after SetSourceWithID failure = %+v, want t1 preserved", snap)
		}
	})
}

func TestPlaybackManagerCompletionAdvancementAndStaleProtection(t *testing.T) {
	vt := newFakeVoiceTarget()
	defer vt.closeAll()

	openErr := errors.New("open err")
	mgr, _ := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if spec.Source == "broken.mp3" {
				return nil, openErr
			}
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	g := snowflake.ID(400)
	r1, _ := mgr.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
	r2, _ := mgr.Play(context.Background(), g, TrackSpec{Source: "t2.mp3"})
	_, _ = mgr.Play(context.Background(), g, TrackSpec{Source: "broken.mp3"})
	r4, _ := mgr.Play(context.Background(), g, TrackSpec{Source: "t4.mp3"})

	// Stale track ID must be ignored.
	mgr.OnTrackEnded(g, r1.Track.ID+999, voice.TrackEndEOF, nil)
	time.Sleep(15 * time.Millisecond)
	if snap := mgr.Snapshot(g); snap.Current == nil || snap.Current.ID != r1.Track.ID {
		t.Fatalf("stale completion altered current track: %+v", snap)
	}

	// EOF advances t1 -> t2.
	mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)
	waitForCondition(t, time.Second, func() bool {
		s := mgr.Snapshot(g)
		return s.Current != nil && s.Current.ID == r2.Track.ID
	}, "advance to t2 after EOF")

	// TrackEndError advances t2 -> skips broken.mp3 -> t4.
	readErr := errors.New("decode error")
	mgr.OnTrackEnded(g, r2.Track.ID, voice.TrackEndError, readErr)
	waitForCondition(t, time.Second, func() bool {
		s := mgr.Snapshot(g)
		return s.Current != nil && s.Current.ID == r4.Track.ID
	}, "advance to t4 after error and open failure")
	if snap := mgr.Snapshot(g); snap.LastEndReason != voice.TrackEndError || !errors.Is(snap.LastEndErr, readErr) {
		t.Fatalf("LastEndReason=%v LastEndErr=%v, want TrackEndError/readErr", snap.LastEndReason, snap.LastEndErr)
	}

	// TrackEndEmptyFrame on last track -> PlaybackIdle.
	mgr.OnTrackEnded(g, r4.Track.ID, voice.TrackEndEmptyFrame, voice.ErrEmptyAudioFrame)
	waitForCondition(t, time.Second, func() bool {
		s := mgr.Snapshot(g)
		return s.State == PlaybackIdle && s.Current == nil
	}, "transition to PlaybackIdle after final track empty frame")
}

func TestPlaybackManagerShutdownDrainTimeoutAndIsolation(t *testing.T) {
	t.Run("CancelInFlightOpAndCloseUntransferredSource", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		lateSrc := &fakePlaybackTrack{name: "late.mp3"}
		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, _ TrackSpec) (audio.TrackSource, error) {
				close(openStarted)
				<-releaseOpen
				return lateSrc, nil
			},
		})

		playErr := make(chan error, 1)
		go func() {
			_, err := mgr.Play(context.Background(), 501, TrackSpec{Source: "late.mp3"})
			playErr <- err
		}()
		<-openStarted

		// Short shutdown timeout expires while OpenTrack ignores ctx.
		shutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := mgr.Shutdown(shutCtx)
		if !errors.Is(err, ErrPlaybackTimeout) {
			t.Fatalf("Shutdown() = %v, want ErrPlaybackTimeout", err)
		}
		// Repeated Shutdown receives cached timeout error.
		if err2 := mgr.Shutdown(context.Background()); !errors.Is(err2, ErrPlaybackTimeout) {
			t.Fatalf("second Shutdown() = %v, want ErrPlaybackTimeout", err2)
		}
		// New operations rejected after Shutdown begins.
		if _, err := mgr.Play(context.Background(), 501, TrackSpec{Source: "new.mp3"}); !errors.Is(err, ErrPlaybackClosed) {
			t.Fatalf("Play after Shutdown = %v, want ErrPlaybackClosed", err)
		}

		// Unblocking rogue OpenTrack must close lateSrc without calling voice.
		close(releaseOpen)
		if err := <-playErr; !errors.Is(err, ErrPlaybackClosed) {
			t.Fatalf("Play unblocked after Shutdown = %v, want ErrPlaybackClosed", err)
		}
		waitUntil(t, time.Second, "lateSrc closed once after Shutdown", func() bool {
			return lateSrc.closeCount.Load() == 1
		})
		vt.mu.Lock()
		callCount := len(vt.calls)
		vt.mu.Unlock()
		if callCount != 0 {
			t.Fatalf("voice target received %d calls after Shutdown, want 0", callCount)
		}
	})

	t.Run("ConcurrentPlaySkipPauseClearStopAndShutdownRace", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		defer vt.closeAll()

		mgr, _ := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})

		var wg sync.WaitGroup
		for g := 1; g <= 4; g++ {
			guildID := snowflake.ID(600 + g)
			wg.Add(1)
			go func(gid snowflake.ID) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					res, err := mgr.Play(context.Background(), gid, TrackSpec{Source: fmt.Sprintf("track-%d.mp3", i)})
					if err == nil && i%4 == 0 {
						mgr.OnTrackEnded(gid, res.Track.ID, voice.TrackEndEOF, nil)
					}
					_, _ = mgr.Pause(context.Background(), gid)
					_, _ = mgr.Resume(context.Background(), gid)
					if i%3 == 0 {
						_, _, _ = mgr.Skip(context.Background(), gid)
					}
					if i%5 == 0 {
						_, _ = mgr.Clear(context.Background(), gid)
					}
					_ = mgr.Snapshot(gid)
				}
			}(guildID)
		}
		time.Sleep(5 * time.Millisecond)
		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() error: %v", err)
		}
		wg.Wait()
	})
}

type sessionVoiceAdapter struct {
	mgr *voice.SessionManager
}

func (a *sessionVoiceAdapter) SetSourceWithID(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
	sess, ok := a.mgr.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.SetSourceWithID(ctx, trackID, src)
}

func (a *sessionVoiceAdapter) ClearSource(ctx context.Context, guildID snowflake.ID) error {
	sess, ok := a.mgr.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.ClearSource(ctx)
}

func (a *sessionVoiceAdapter) SetPlaybackPaused(ctx context.Context, guildID snowflake.ID, paused bool) error {
	sess, ok := a.mgr.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.SetPlaybackPaused(ctx, paused)
}

type integrationVoiceConn struct {
	tr voice.Transport
}

func (c *integrationVoiceConn) Open(context.Context, snowflake.ID, bool, bool) error { return nil }
func (c *integrationVoiceConn) Close(context.Context) error                          { return nil }
func (c *integrationVoiceConn) ChannelID() *snowflake.ID                             { return nil }

type integrationTransport struct{}

func (integrationTransport) DAVEReady() bool { return true }
func (integrationTransport) SetSpeaking(context.Context, disgovoice.SpeakingFlags) error {
	return nil
}
func (integrationTransport) WriteOpus(context.Context, []byte) error { return nil }

var _ interface {
	DAVEReady() bool
	SetSpeaking(context.Context, disgovoice.SpeakingFlags) error
	WriteOpus(context.Context, []byte) error
} = integrationTransport{}

type integrationSource struct {
	frames [][]byte
	idx    int
	mu     sync.Mutex
}

func (s *integrationSource) NextFrame(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx >= len(s.frames) {
		return nil, io.EOF
	}
	f := s.frames[s.idx]
	s.idx++
	return f, nil
}

func (s *integrationSource) Close() error { return nil }

func TestPlaybackManagerWithRealGuildSessionMovePreservesQueue(t *testing.T) {
	var pm *PlaybackManager
	sm, err := voice.NewSessionManager(func(snowflake.ID) (voice.VoiceConn, error) {
		return &integrationVoiceConn{tr: integrationTransport{}}, nil
	}, voice.ManagerOptions{
		Session: voice.SessionOptions{
			OnTrackEnded: func(guildID snowflake.ID, trackID uint64, reason voice.TrackEndReason, err error) {
				if pm != nil {
					pm.OnTrackEnded(guildID, trackID, reason, err)
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager() error: %v", err)
	}
	defer func() { _ = sm.Shutdown(context.Background()) }()

	pm, err = NewPlaybackManager(PlaybackOptions{
		Voice: &sessionVoiceAdapter{mgr: sm},
		OpenTrack: func(_ context.Context, _ TrackSpec) (audio.TrackSource, error) {
			return &integrationSource{frames: [][]byte{{1}, {2}}}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pm.Shutdown(context.Background()) }()

	g := snowflake.ID(701)
	if err := sm.Join(context.Background(), g, 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}
	r1, err := pm.Play(context.Background(), g, TrackSpec{Source: "t1.mp3"})
	if err != nil {
		t.Fatalf("Play(t1) error: %v", err)
	}
	r2, err := pm.Play(context.Background(), g, TrackSpec{Source: "t2.mp3"})
	if err != nil {
		t.Fatalf("Play(t2) error: %v", err)
	}
	if _, err := pm.Pause(context.Background(), g); err != nil {
		t.Fatalf("Pause() error: %v", err)
	}
	sess, ok := sm.Get(g)
	if !ok || !sess.PlaybackPaused() {
		t.Fatalf("expected real GuildSession.PlaybackPaused() = true, ok=%v", ok)
	}

	if err := sm.Move(context.Background(), g, 20); err != nil {
		t.Fatalf("Move(20) error: %v", err)
	}
	if !sess.PlaybackPaused() {
		t.Fatal("real GuildSession.PlaybackPaused() cleared by Move, want true")
	}
	snap := pm.Snapshot(g)
	if snap.State != PlaybackPaused || snap.Current == nil || snap.Current.Spec.Source != "t1.mp3" || len(snap.Queue) != 1 {
		t.Fatalf("Move broke playback state: %+v", snap)
	}

	if _, err := pm.Resume(context.Background(), g); err != nil {
		t.Fatalf("Resume() error: %v", err)
	}
	if sess.PlaybackPaused() {
		t.Fatal("real GuildSession.PlaybackPaused() = true after Resume, want false")
	}

	pm.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)
	waitForCondition(t, time.Second, func() bool {
		s := pm.Snapshot(g)
		return s.Current != nil && s.Current.ID == r2.Track.ID
	}, "advance to t2 after t1 EOF")

	pm.OnTrackEnded(g, r2.Track.ID, voice.TrackEndEOF, nil)
	waitForCondition(t, time.Second, func() bool {
		s := pm.Snapshot(g)
		return s.State == PlaybackIdle && s.Current == nil && len(s.Queue) == 0
	}, "return to PlaybackIdle after t2 EOF")
}

func TestPlaybackMetadataAndRequesterPlumbing(t *testing.T) {
	vt := newFakeVoiceTarget()
	pm, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.DisplayName}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pm.Shutdown(context.Background()) }()

	const guildID snowflake.ID = 9001
	m1 := audio.TrackMetadata{
		Title:    "Digital Love",
		Artist:   "Daft Punk",
		Album:    "Discovery",
		Duration: 301 * time.Second,
		Provider: "local",
	}
	m2 := audio.TrackMetadata{
		Title:    "fallback_two.flac",
		Provider: "local",
	}

	r1, err := pm.Play(context.Background(), guildID, TrackSpec{
		Source:          "/media/t1.mp3",
		Metadata:        m1,
		RequestedBy:     111,
		RequestedByName: "Alice",
	})
	if err != nil {
		t.Fatalf("Play(t1) error: %v", err)
	}
	r2, err := pm.Play(context.Background(), guildID, TrackSpec{
		Source:          "/media/t2.flac",
		Metadata:        m2,
		RequestedBy:     222,
		RequestedByName: "Bob",
	})
	if err != nil {
		t.Fatalf("Play(t2) error: %v", err)
	}

	snap := pm.Snapshot(guildID)
	if snap.Current == nil || snap.Current.Spec.Metadata != m1 || snap.Current.RequestedByName != "Alice" || snap.Current.Spec.RequestedBy != 111 {
		t.Fatalf("unexpected current track metadata/requester: %+v", snap.Current)
	}
	if len(snap.Queue) != 1 || snap.Queue[0].Spec.Metadata != m2 || snap.Queue[0].RequestedByName != "Bob" || snap.Queue[0].Spec.RequestedBy != 222 {
		t.Fatalf("unexpected queued track metadata/requester: %+v", snap.Queue)
	}

	pm.OnTrackEnded(guildID, r1.Track.ID, voice.TrackEndEOF, nil)
	waitForCondition(t, time.Second, func() bool {
		s := pm.Snapshot(guildID)
		return s.Current != nil && s.Current.ID == r2.Track.ID
	}, "advance to t2")

	snap2 := pm.Snapshot(guildID)
	if snap2.Current.Spec.Metadata != m2 || snap2.Current.RequestedByName != "Bob" || snap2.Current.Spec.RequestedBy != 222 {
		t.Fatalf("after advance, metadata/requester leaked or mismatched: %+v", snap2.Current)
	}
}

func TestChannelNameAndPlaybackContextLifecycle(t *testing.T) {
	var nilClient *Client
	if got := nilClient.ChannelName(0); got != "" {
		t.Fatalf("nilClient.ChannelName(0) = %q, want empty", got)
	}
	if got := nilClient.ChannelName(445566); got != "#445566" {
		t.Fatalf("nilClient.ChannelName(445566) = %q, want #445566", got)
	}

	mediaDir := t.TempDir()
	reg, _ := makeReadyRegistry(t, mediaDir, "bot1")
	defer func() { _ = reg.Shutdown(context.Background()) }()
	bot1, _ := reg.Identity("bot1")
	router := reg.router

	voiceCh := snowflake.ID(7001)
	sessState := voice.StateConnected
	hasSession := true
	router.sessionStateFn = func(_ *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		return sessState, voiceCh, hasSession
	}

	ctx1 := router.resolvePlaybackContext(bot1, 10)
	if ctx1.GuildID != 10 || ctx1.ChannelID != 7001 || ctx1.ChannelName != "#7001" || ctx1.IdentityID != "bot1" {
		t.Fatalf("unexpected connected playback context: %+v", ctx1)
	}

	// Simulate channel Move and Moving state: context follows actual voice channel.
	voiceCh = 7002
	sessState = voice.StateMoving
	ctx2 := router.resolvePlaybackContext(bot1, 10)
	if ctx2.ChannelID != 7002 || ctx2.ChannelName != "#7002" {
		t.Fatalf("unexpected moved/reconnecting playback context: %+v", ctx2)
	}

	// Simulate Leave / disconnected session: ChannelID/Name clear cleanly.
	hasSession = false
	ctx3 := router.resolvePlaybackContext(bot1, 10)
	if ctx3.ChannelID != 0 || ctx3.ChannelName != "" {
		t.Fatalf("expected cleared voice channel when session absent, got %+v", ctx3)
	}
}

func TestPlaybackOpenTimeoutHardening(t *testing.T) {
	t.Run("NegativeOpenTimeoutRejected", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		if _, err := NewPlaybackManager(PlaybackOptions{Voice: vt, OpenTimeout: -time.Millisecond}); !errors.Is(err, ErrInvalidOpenTimeout) {
			t.Fatalf("NewPlaybackManager(-1ms) = %v, want ErrInvalidOpenTimeout", err)
		}
	})

	t.Run("CooperativeTimeoutReleasesOpSem", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 30 * time.Millisecond,
			OpenTrack: func(ctx context.Context, _ TrackSpec) (audio.TrackSource, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if _, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "slow.mp3"}); !errors.Is(err, ErrTrackOpenTimeout) {
			t.Fatalf("Play() = %v, want ErrTrackOpenTimeout", err)
		}
		// opSem must be released so Stop succeeds immediately.
		stopCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := mgr.Stop(stopCtx, 101); err != nil {
			t.Fatalf("Stop() after open timeout failed: %v", err)
		}
	})

	t.Run("NonCooperativeOpenerGuardedLateCleanupAndNoReplacement", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		entered := make(chan struct{}, 2)
		releaseFirst := make(chan struct{})
		lateSrc := &fakePlaybackTrack{name: "late.mp3"}
		goodSrc := &fakePlaybackTrack{name: "good.mp3"}
		var calls atomic.Int32

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 25 * time.Millisecond,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				n := calls.Add(1)
				if n == 1 {
					entered <- struct{}{}
					<-releaseFirst
					return lateSrc, nil
				}
				return goodSrc, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		// 1. First Play times out while non-cooperative opener is still wedged.
		if _, err := mgr.Play(context.Background(), 202, TrackSpec{Source: "wedged.mp3"}); !errors.Is(err, ErrTrackOpenTimeout) {
			t.Fatalf("first Play() = %v, want ErrTrackOpenTimeout", err)
		}
		<-entered

		// 2. Second Play while still wedged is rejected without spawning another goroutine.
		if _, err := mgr.Play(context.Background(), 202, TrackSpec{Source: "blocked.mp3"}); !errors.Is(err, ErrTrackOpenInProgress) {
			t.Fatalf("second Play() while wedged = %v, want ErrTrackOpenInProgress", err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("opener calls while wedged = %d, want 1", got)
		}

		// 3. Release wedged opener: lateSrc must be closed once without calling voice.
		close(releaseFirst)
		waitUntil(t, time.Second, "lateSrc closed once", func() bool {
			return lateSrc.closeCount.Load() == 1
		})

		// 4. Subsequent Play succeeds with goodSrc; lateSrc cannot replace it.
		res, err := mgr.Play(context.Background(), 202, TrackSpec{Source: "good.mp3"})
		if err != nil || !res.StartedNow {
			t.Fatalf("third Play() = (%+v, %v), want StartedNow=true", res, err)
		}
		snap := mgr.Snapshot(202)
		if snap.Current == nil || snap.Current.Spec.Source != "good.mp3" || goodSrc.closeCount.Load() != 0 {
			t.Fatalf("unexpected snapshot after good Play: %+v (good close=%d)", snap, goodSrc.closeCount.Load())
		}
	})

	t.Run("SkipAndAdvanceLoopTimeoutNextCandidateSucceeds", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		firstSrc := &fakePlaybackTrack{name: "first.mp3"}
		goodSkipSrc := &fakePlaybackTrack{name: "good-skip.mp3"}
		goodAdvSrc := &fakePlaybackTrack{name: "good-adv.mp3"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 25 * time.Millisecond,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				switch spec.Source {
				case "first.mp3":
					return firstSrc, nil
				case "slow-skip.mp3", "slow-adv.mp3":
					<-ctx.Done()
					return nil, ctx.Err()
				case "good-skip.mp3":
					return goodSkipSrc, nil
				case "good-adv.mp3":
					return goodAdvSrc, nil
				default:
					return nil, errors.New("unexpected track")
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if _, err := mgr.Play(context.Background(), 303, TrackSpec{Source: "first.mp3"}); err != nil {
			t.Fatalf("Play(first) error: %v", err)
		}
		if _, err := mgr.Play(context.Background(), 303, TrackSpec{Source: "slow-skip.mp3"}); err != nil {
			t.Fatalf("Play(slow-skip) error: %v", err)
		}
		if _, err := mgr.Play(context.Background(), 303, TrackSpec{Source: "good-skip.mp3"}); err != nil {
			t.Fatalf("Play(good-skip) error: %v", err)
		}
		if _, err := mgr.Play(context.Background(), 303, TrackSpec{Source: "slow-adv.mp3"}); err != nil {
			t.Fatalf("Play(slow-adv) error: %v", err)
		}
		if _, err := mgr.Play(context.Background(), 303, TrackSpec{Source: "good-adv.mp3"}); err != nil {
			t.Fatalf("Play(good-adv) error: %v", err)
		}

		// Skip times out slow-skip.mp3 and advances to good-skip.mp3.
		skipped, next, err := mgr.Skip(context.Background(), 303)
		if err != nil || skipped == nil || next == nil || next.Spec.Source != "good-skip.mp3" {
			t.Fatalf("Skip() = (%v, %v, %v), want next=good-skip.mp3", skipped, next, err)
		}

		// Natural completion of good-skip.mp3 times out slow-adv.mp3 and advances to good-adv.mp3.
		mgr.OnTrackEnded(303, next.ID, voice.TrackEndEOF, nil)
		waitUntil(t, time.Second, "advanceLoop moved to good-adv.mp3", func() bool {
			snap := mgr.Snapshot(303)
			return snap.Current != nil && snap.Current.Spec.Source == "good-adv.mp3"
		})
	})

	t.Run("ErrTrackOpenInProgressPreservesQueueInSkipAndAdvanceLoop", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		curSrc := &fakePlaybackTrack{name: "cur.mp3"}
		lateSrc := &fakePlaybackTrack{name: "late.mp3"}
		q1Src := &fakePlaybackTrack{name: "q1.mp3"}
		q2Src := &fakePlaybackTrack{name: "q2.mp3"}

		wedgedEntered := make(chan struct{}, 1)
		releaseWedged := make(chan struct{})
		var mode atomic.Int32 // 0=normal, 1=wedge

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 25 * time.Millisecond,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if mode.Load() == 1 && spec.Source == "wedged.mp3" {
					select {
					case wedgedEntered <- struct{}{}:
					default:
					}
					<-releaseWedged
					return lateSrc, nil
				}
				switch spec.Source {
				case "cur.mp3":
					return curSrc, nil
				case "q1.mp3":
					return q1Src, nil
				case "q2.mp3":
					return q2Src, nil
				default:
					return nil, errors.New("unexpected")
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		// Part A: Skip while a previous uncooperative opener is wedged preserves [q1, q2].
		mode.Store(1)
		if _, err := mgr.Play(context.Background(), 404, TrackSpec{Source: "wedged.mp3"}); !errors.Is(err, ErrTrackOpenTimeout) {
			t.Fatalf("Play(wedged) = %v, want ErrTrackOpenTimeout", err)
		}
		<-wedgedEntered

		// Manually seed an active current track and queued [q1, q2] via gp, or test Skip after cur.mp3:
		// Re-test cleanly on guild 405 for handleTrackEnded and guild 404 for Skip:
		gp404, err := mgr.getOrCreateGuild(404)
		if err != nil {
			t.Fatalf("getOrCreateGuild(404) error: %v", err)
		}
		gp404.mu.Lock()
		gp404.current = &QueueTrack{ID: 900, Spec: TrackSpec{Source: "cur.mp3", DisplayName: "cur.mp3"}}
		gp404.state = PlaybackPlaying
		gp404.queue = []QueueTrack{
			{ID: 901, Spec: TrackSpec{Source: "q1.mp3", DisplayName: "q1.mp3"}},
			{ID: 902, Spec: TrackSpec{Source: "q2.mp3", DisplayName: "q2.mp3"}},
		}
		gp404.mu.Unlock()

		_, next, skipErr := mgr.Skip(context.Background(), 404)
		if !errors.Is(skipErr, ErrTrackOpenInProgress) || next != nil {
			t.Fatalf("Skip while wedged = (%v, %v), want (nil, ErrTrackOpenInProgress)", next, skipErr)
		}
		snap := mgr.Snapshot(404)
		if len(snap.Queue) != 2 || snap.Queue[0].Spec.Source != "q1.mp3" || snap.Queue[1].Spec.Source != "q2.mp3" {
			t.Fatalf("Skip dropped queued candidates during ErrTrackOpenInProgress: %+v", snap.Queue)
		}

		// Part B: handleTrackEnded while wedged also preserves [q1, q2].
		gp404.mu.Lock()
		gp404.current = &QueueTrack{ID: 903, Spec: TrackSpec{Source: "cur.mp3", DisplayName: "cur.mp3"}}
		gp404.state = PlaybackPlaying
		gp404.mu.Unlock()

		mgr.OnTrackEnded(404, 903, voice.TrackEndEOF, nil)
		waitUntil(t, time.Second, "handleTrackEnded transitions to idle while preserving queue", func() bool {
			s := mgr.Snapshot(404)
			return s.State == PlaybackIdle && s.Current == nil
		})
		snap2 := mgr.Snapshot(404)
		if len(snap2.Queue) != 2 || snap2.Queue[0].Spec.Source != "q1.mp3" || snap2.Queue[1].Spec.Source != "q2.mp3" {
			t.Fatalf("handleTrackEnded dropped queued candidates during ErrTrackOpenInProgress: %+v", snap2.Queue)
		}

		// Unblock wedged opener: lateSrc closes, and queued tracks remain playable.
		mode.Store(0)
		close(releaseWedged)
		waitUntil(t, time.Second, "lateSrc closed and guild opener unblocked", func() bool {
			return lateSrc.closeCount.Load() == 1 && !gp404.opening.Load()
		})

		// Queued candidates q1 and q2 are still intact and can be popped/played.
		if _, err := mgr.Play(context.Background(), 404, TrackSpec{Source: "q1.mp3"}); err != nil {
			t.Fatalf("Play after wedged opener returned failed: %v", err)
		}
		_, nextAfter, err := mgr.Skip(context.Background(), 404)
		if err != nil || nextAfter == nil || nextAfter.Spec.Source != "q1.mp3" {
			t.Fatalf("Skip after unblock = (%v, %v), want q1.mp3 from preserved queue", nextAfter, err)
		}
	})
}
