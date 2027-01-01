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
	"log/slog"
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
	clearSourceFn  func(ctx context.Context, guildID snowflake.ID) error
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

func (v *fakeVoiceTarget) ClearSource(ctx context.Context, guildID snowflake.ID) error {
	v.mu.Lock()
	v.calls = append(v.calls, fakeVoiceCall{op: "clear", guildID: guildID})
	fn := v.clearSourceFn
	err := v.clearSourceErr
	v.mu.Unlock()
	if fn != nil {
		return fn(ctx, guildID)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		return err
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

		// Queued candidates q1 and q2 are still intact; Play appends q3 behind them and starts q1 first (FIFO).
		res, err := mgr.Play(context.Background(), 404, TrackSpec{Source: "q3.mp3"})
		if err != nil {
			t.Fatalf("Play after wedged opener returned failed: %v", err)
		}
		if res.StartedNow {
			t.Fatalf("Play StartedNow = true, want false when starting preserved queue head q1.mp3")
		}
		snapAfterPlay := mgr.Snapshot(404)
		if snapAfterPlay.Current == nil || snapAfterPlay.Current.Spec.Source != "q1.mp3" {
			t.Fatalf("Current = %+v, want q1.mp3", snapAfterPlay.Current)
		}
		_, nextAfter, err := mgr.Skip(context.Background(), 404)
		if err != nil || nextAfter == nil || nextAfter.Spec.Source != "q2.mp3" {
			t.Fatalf("Skip after unblock = (%v, %v), want q2.mp3 from preserved queue", nextAfter, err)
		}
	})
}

func TestPlaybackFIFOPreservedAfterErrTrackOpenInProgress(t *testing.T) {
	vt := newFakeVoiceTarget()
	wedgedStarted := make(chan struct{})
	releaseWedged := make(chan struct{})
	var mode atomic.Int32 // 0 = normal, 1 = wedged non-cooperative
	var opened []string
	var openMu sync.Mutex

	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice:       vt,
		OpenTimeout: 30 * time.Millisecond,
		MaxQueueLen: 3,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			openMu.Lock()
			opened = append(opened, spec.Source)
			openMu.Unlock()
			if mode.Load() == 1 {
				close(wedgedStarted)
				<-releaseWedged
				return &fakePlaybackTrack{name: spec.Source}, nil
			}
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWedged) }) }
	defer func() { _ = mgr.Shutdown(context.Background()) }()
	defer release()

	if _, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "cur.mp3"}); err != nil {
		t.Fatalf("initial Play error: %v", err)
	}
	if _, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "q1.mp3"}); err != nil {
		t.Fatalf("enqueue q1 error: %v", err)
	}
	if _, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "q2.mp3"}); err != nil {
		t.Fatalf("enqueue q2 error: %v", err)
	}

	// Wedge opener on q1 (ErrTrackOpenTimeout) so q2 hits ErrTrackOpenInProgress and is preserved.
	mode.Store(1)
	_, _, skipErr := mgr.Skip(context.Background(), 101)
	if !errors.Is(skipErr, ErrTrackOpenInProgress) {
		t.Fatalf("first Skip = %v, want ErrTrackOpenInProgress", skipErr)
	}
	<-wedgedStarted
	// Put q1 and q2 in idle state as left by ErrTrackOpenInProgress.
	gp, _ := mgr.lookupGuild(101)
	gp.mu.Lock()
	gp.current = nil
	gp.state = PlaybackIdle
	gp.queue = []QueueTrack{
		{ID: 10, Spec: TrackSpec{Source: "q1.mp3", DisplayName: "q1.mp3"}},
		{ID: 11, Spec: TrackSpec{Source: "q2.mp3", DisplayName: "q2.mp3"}},
	}
	gp.mu.Unlock()

	// While wedged, Play(q3) appends q3 behind [q1, q2] and preserves FIFO without dropping q1.
	res3, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "q3.mp3"})
	if err != nil {
		t.Fatalf("Play(q3) while wedged error: %v", err)
	}
	if res3.StartedNow || res3.Position != 3 {
		t.Fatalf("Play(q3) = %+v, want StartedNow=false, Position=3", res3)
	}
	if _, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "q4.mp3"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Play(q4) = %v, want ErrQueueFull", err)
	}

	// Unblock wedged opener and verify Play(q4) starts q2 (head) rather than q4.
	mode.Store(0)
	release()
	waitForCondition(t, time.Second, func() bool { return !gp.opening.Load() }, "wedged opener cleared")

	// Pop one to make room for q4? No, test with MaxQueueLen=3: q1, q2, q3 are queued; Skip is no-op because Idle.
	// Instead, raise MaxQueueLen? We can test starting q1 by verifying Play(q4) when queue has 2 items.
	_, _ = gp.popNextLocked() // pop q1 -> queue has [q2, q3]
	res4, err := mgr.Play(context.Background(), 101, TrackSpec{Source: "q4.mp3"})
	if err != nil {
		t.Fatalf("Play(q4) error: %v", err)
	}
	if res4.StartedNow || res4.Position != 2 {
		t.Fatalf("Play(q4) = %+v, want StartedNow=false, Position=2", res4)
	}
	snap := mgr.Snapshot(101)
	if snap.Current == nil || snap.Current.Spec.Source != "q2.mp3" {
		t.Fatalf("Current = %+v, want q2.mp3", snap.Current)
	}
	if len(snap.Queue) != 2 || snap.Queue[0].Spec.Source != "q3.mp3" || snap.Queue[1].Spec.Source != "q4.mp3" {
		t.Fatalf("Queue = %+v, want [q3.mp3, q4.mp3]", snap.Queue)
	}
}

type signalDoneContext struct {
	context.Context
	onDone func()
	once   sync.Once
}

func (c *signalDoneContext) Done() <-chan struct{} {
	c.once.Do(func() {
		if c.onDone != nil {
			c.onDone()
		}
	})
	return c.Context.Done()
}

func TestPlaybackResetPreemptionAndAdmissionBarrier(t *testing.T) {
	t.Run("StopPreemptsCooperativeOpener", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		inOpen := make(chan struct{})
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 5 * time.Second,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				close(inOpen)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		playErrCh := make(chan error, 1)
		go func() {
			_, err := mgr.Play(context.Background(), 201, TrackSpec{Source: "slow.mp3"})
			playErrCh <- err
		}()
		<-inOpen

		stopCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := mgr.Stop(stopCtx, 201); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		playErr := <-playErrCh
		if !errors.Is(playErr, ErrTrackOpenCanceled) && !errors.Is(playErr, ErrPlaybackResetInProgress) {
			t.Fatalf("Play err = %v, want ErrTrackOpenCanceled or ErrPlaybackResetInProgress", playErr)
		}
		snap := mgr.Snapshot(201)
		if snap.State != PlaybackIdle || snap.Current != nil {
			t.Fatalf("Snapshot = %+v, want Idle/nil", snap)
		}
	})

	t.Run("StopPreemptsNonCooperativeOpenerAndClosesLateSourceOnce", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		inOpen := make(chan struct{})
		release := make(chan struct{})
		lateSrc := &fakePlaybackTrack{name: "late.mp3"}
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 5 * time.Second,
			OpenTrack: func(_ context.Context, _ TrackSpec) (audio.TrackSource, error) {
				close(inOpen)
				<-release
				return lateSrc, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		playErrCh := make(chan error, 1)
		go func() {
			_, err := mgr.Play(context.Background(), 202, TrackSpec{Source: "wedged.mp3"})
			playErrCh <- err
		}()
		<-inOpen

		start := time.Now()
		stopCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := mgr.Stop(stopCtx, 202); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
			t.Fatalf("Stop took %v, expected bounded <=10ms cooperative wait", elapsed)
		}
		if playErr := <-playErrCh; !errors.Is(playErr, ErrTrackOpenCanceled) && !errors.Is(playErr, ErrPlaybackResetInProgress) {
			t.Fatalf("Play err = %v, want ErrTrackOpenCanceled or ErrPlaybackResetInProgress", playErr)
		}

		close(release)
		waitForCondition(t, time.Second, func() bool { return lateSrc.closeCount.Load() == 1 }, "lateSrc closed once")
		vt.mu.Lock()
		_, hasCurrent := vt.current[202]
		vt.mu.Unlock()
		if hasCurrent {
			t.Fatalf("lateSrc was installed in voice target after Stop")
		}
	})

	t.Run("Play2WaitingBehindPlay1RejectedByStopAndPostResetPlayWorks", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		inOpen1 := make(chan struct{})
		release1 := make(chan struct{})
		var openCount atomic.Int32
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 5 * time.Second,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				n := openCount.Add(1)
				if n == 1 {
					close(inOpen1)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release1:
					}
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		var releaseOnce sync.Once
		releaseOpener := func() { releaseOnce.Do(func() { close(release1) }) }
		defer func() { _ = mgr.Shutdown(context.Background()) }()
		defer releaseOpener()

		p1Err := make(chan error, 1)
		go func() {
			_, err := mgr.Play(context.Background(), 203, TrackSpec{Source: "p1.mp3"})
			p1Err <- err
		}()
		<-inOpen1

		// Queue Play #2 behind Play #1 on opSem and wait deterministically until it enters lockOp.
		inLockOp2 := make(chan struct{})
		ctx2 := &signalDoneContext{
			Context: context.Background(),
			onDone:  func() { close(inLockOp2) },
		}
		p2Err := make(chan error, 1)
		go func() {
			_, err := mgr.Play(ctx2, 203, TrackSpec{Source: "p2.mp3"})
			p2Err <- err
		}()
		<-inLockOp2

		if err := mgr.Stop(context.Background(), 203); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		if err1 := <-p1Err; !errors.Is(err1, ErrTrackOpenCanceled) && !errors.Is(err1, ErrPlaybackResetInProgress) {
			t.Fatalf("Play #1 err = %v, want ErrTrackOpenCanceled or ErrPlaybackResetInProgress", err1)
		}
		err2 := <-p2Err
		if !errors.Is(err2, ErrPlaybackResetInProgress) {
			t.Fatalf("Play #2 err = %v, want ErrPlaybackResetInProgress", err2)
		}
		if got := openCount.Load(); got != 1 {
			t.Fatalf("openCount = %d, want 1 (Play #2 must not open)", got)
		}

		// Post-reset Play #3 must succeed cleanly and not be canceled by the earlier Stop.
		res3, err3 := mgr.Play(context.Background(), 203, TrackSpec{Source: "p3.mp3"})
		if err3 != nil || !res3.StartedNow {
			t.Fatalf("Play #3 = (%+v, %v), want StartedNow=true, nil", res3, err3)
		}
	})

	t.Run("ConcurrentResetsAndPlayDuringReset", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		inClear1 := make(chan struct{})
		releaseClear1 := make(chan struct{})
		inClear2 := make(chan struct{})
		releaseClear2 := make(chan struct{})
		var clearCall atomic.Int32
		clear1Err := errors.New("transient clear failure")
		vt.clearSourceFn = func(_ context.Context, _ snowflake.ID) error {
			switch clearCall.Add(1) {
			case 1:
				close(inClear1)
				<-releaseClear1
				return clear1Err
			case 2:
				close(inClear2)
				<-releaseClear2
				return nil
			default:
				return nil
			}
		}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		var r1Once, r2Once sync.Once
		release1 := func() { r1Once.Do(func() { close(releaseClear1) }) }
		release2 := func() { r2Once.Do(func() { close(releaseClear2) }) }
		defer func() { _ = mgr.Shutdown(context.Background()) }()
		defer release2()
		defer release1()

		if _, err := mgr.Play(context.Background(), 204, TrackSpec{Source: "cur.mp3"}); err != nil {
			t.Fatalf("initial Play error: %v", err)
		}

		stop1Done := make(chan error, 1)
		go func() {
			stop1Done <- mgr.Stop(context.Background(), 204)
		}()
		<-inClear1

		// Play arriving during Reset #1 is rejected immediately.
		if _, err := mgr.Play(context.Background(), 204, TrackSpec{Source: "during1.mp3"}); !errors.Is(err, ErrPlaybackResetInProgress) {
			t.Fatalf("Play during Reset #1 = %v, want ErrPlaybackResetInProgress", err)
		}

		// Failed ForceResetGuild with canceled ctx while Reset #1 holds opSem must not leak resettingCount.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.ForceResetGuild(canceledCtx, 204); !errors.Is(err, context.Canceled) {
			t.Fatalf("ForceResetGuild(canceled) = %v, want context.Canceled", err)
		}

		// Reset #2 begins with a non-canceled context and waits for opSem while Reset #1 is still in ClearSource.
		inLockOp2 := make(chan struct{})
		stop2Ctx := &signalDoneContext{
			Context: context.Background(),
			onDone:  func() { close(inLockOp2) },
		}
		stop2Done := make(chan error, 1)
		go func() {
			stop2Done <- mgr.Stop(stop2Ctx, 204)
		}()
		<-inLockOp2

		// Complete Reset #1; Reset #2 acquires opSem and blocks in ClearSource, keeping the barrier closed.
		release1()
		if err := <-stop1Done; !errors.Is(err, clear1Err) {
			t.Fatalf("Reset #1 err = %v, want clear1Err", err)
		}
		<-inClear2

		// Play arriving while Reset #2 remains active is still rejected.
		if _, err := mgr.Play(context.Background(), 204, TrackSpec{Source: "during2.mp3"}); !errors.Is(err, ErrPlaybackResetInProgress) {
			t.Fatalf("Play during Reset #2 = %v, want ErrPlaybackResetInProgress", err)
		}

		// Complete Reset #2; barrier is now released and subsequent Play succeeds.
		release2()
		if err := <-stop2Done; err != nil {
			t.Fatalf("Reset #2 err = %v, want nil", err)
		}
		if _, err := mgr.Play(context.Background(), 204, TrackSpec{Source: "after.mp3"}); err != nil {
			t.Fatalf("Play after Reset #2 error: %v", err)
		}
	})

	t.Run("StopPreemptsSkipAndAdvanceLoopOpeners", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		inOpen := make(chan struct{})
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice:       vt,
			OpenTimeout: 5 * time.Second,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "cur.mp3" {
					return &fakePlaybackTrack{name: spec.Source}, nil
				}
				select {
				case <-inOpen:
				default:
					close(inOpen)
				}
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if _, err := mgr.Play(context.Background(), 205, TrackSpec{Source: "cur.mp3"}); err != nil {
			t.Fatalf("Play cur error: %v", err)
		}
		if _, err := mgr.Play(context.Background(), 205, TrackSpec{Source: "next.mp3"}); err != nil {
			t.Fatalf("Play next error: %v", err)
		}

		skipErrCh := make(chan error, 1)
		go func() {
			_, _, err := mgr.Skip(context.Background(), 205)
			skipErrCh <- err
		}()
		<-inOpen

		stopCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		if err := mgr.HandleLeave(stopCtx, 205); err != nil {
			t.Fatalf("HandleLeave error: %v", err)
		}
		if err := <-skipErrCh; !errors.Is(err, ErrPlaybackResetInProgress) {
			t.Fatalf("Skip err = %v, want ErrPlaybackResetInProgress", err)
		}
	})
}

func TestPlaybackPlayAfterUnpauseFailureTransitionsToIdle(t *testing.T) {
	vt := newFakeVoiceTarget()
	openErr := errors.New("open failed")
	var failOpen atomic.Bool
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if failOpen.Load() {
				return nil, openErr
			}
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	// Seed gp.current == nil && gp.state == PlaybackPaused (as after a mid-unpause Stop failure).
	gp, err := mgr.getOrCreateGuild(301)
	if err != nil {
		t.Fatalf("getOrCreateGuild error: %v", err)
	}
	gp.mu.Lock()
	gp.current = nil
	gp.state = PlaybackPaused
	gp.mu.Unlock()

	failOpen.Store(true)
	if _, err := mgr.Play(context.Background(), 301, TrackSpec{Source: "bad.mp3"}); !errors.Is(err, openErr) {
		t.Fatalf("Play(bad) = %v, want openErr", err)
	}
	if snap := mgr.Snapshot(301); snap.State != PlaybackIdle {
		t.Fatalf("Snapshot().State after failed open = %v, want PlaybackIdle", snap.State)
	}

	// Also verify failed SetSourceWithID after unpause leaves PlaybackIdle.
	gp.mu.Lock()
	gp.current = nil
	gp.state = PlaybackPaused
	gp.mu.Unlock()
	failOpen.Store(false)
	vt.mu.Lock()
	vt.setSourceErr = errors.New("set source failed")
	vt.mu.Unlock()

	if _, err := mgr.Play(context.Background(), 301, TrackSpec{Source: "good.mp3"}); err == nil {
		t.Fatalf("expected SetSourceWithID error, got nil")
	}
	if snap := mgr.Snapshot(301); snap.State != PlaybackIdle {
		t.Fatalf("Snapshot().State after failed SetSourceWithID = %v, want PlaybackIdle", snap.State)
	}
}

func TestPlaybackManagerPlayBatchValidationAndAtomicAdmission(t *testing.T) {
	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		MaxQueueLen: 4,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	const guildID = snowflake.ID(701)

	// 1. Empty batch rejected.
	if _, err := mgr.PlayBatch(ctx, guildID, nil); !errors.Is(err, ErrInvalidTrack) {
		t.Fatalf("PlayBatch(nil) = %v, want ErrInvalidTrack", err)
	}
	if _, err := mgr.PlayBatch(ctx, guildID, []TrackSpec{}); !errors.Is(err, ErrInvalidTrack) {
		t.Fatalf("PlayBatch([]) = %v, want ErrInvalidTrack", err)
	}

	// 2. Invalid TrackSpec in batch rejects entire batch without mutating caller slice.
	badSpecs := []TrackSpec{
		{Source: "valid1.mp3"},
		{Source: "   "},
		{Source: "valid2.mp3"},
	}
	if _, err := mgr.PlayBatch(ctx, guildID, badSpecs); !errors.Is(err, ErrInvalidTrack) {
		t.Fatalf("PlayBatch(invalid spec) = %v, want ErrInvalidTrack", err)
	}
	if badSpecs[0].DisplayName != "" || badSpecs[2].DisplayName != "" {
		t.Fatalf("PlayBatch mutated caller TrackSpecs: %+v", badSpecs)
	}
	if snap := mgr.Snapshot(guildID); snap.Current != nil || len(snap.Queue) != 0 {
		t.Fatalf("invalid PlayBatch modified state: %+v", snap)
	}

	// 3 & 4. Idle guild: first track starts immediately, rest queued in exact order.
	res1, err := mgr.PlayBatch(ctx, guildID, []TrackSpec{
		{Source: "alb1-01.mp3", DisplayName: "A1"},
		{Source: "alb1-02.mp3", DisplayName: "A2"},
		{Source: "alb1-03.mp3", DisplayName: "A3"},
	})
	if err != nil {
		t.Fatalf("PlayBatch(idle) error: %v", err)
	}
	if !res1.StartedNow || res1.FirstPosition != 0 || len(res1.Tracks) != 3 {
		t.Fatalf("PlayBatch(idle) = %+v, want StartedNow=true, FirstPosition=0, 3 tracks", res1)
	}
	snap := mgr.Snapshot(guildID)
	if snap.Current == nil || snap.Current.Spec.Source != "alb1-01.mp3" || len(snap.Queue) != 2 ||
		snap.Queue[0].Spec.Source != "alb1-02.mp3" || snap.Queue[1].Spec.Source != "alb1-03.mp3" {
		t.Fatalf("unexpected snapshot after idle PlayBatch: %+v", snap)
	}
	if res1.Tracks[0].ID+1 != res1.Tracks[1].ID || res1.Tracks[1].ID+1 != res1.Tracks[2].ID {
		t.Fatalf("non-sequential track IDs: %d, %d, %d", res1.Tracks[0].ID, res1.Tracks[1].ID, res1.Tracks[2].ID)
	}

	// 7 & 8. Insufficient capacity rejects entire batch with zero partial changes.
	// MaxQueueLen=4, currently 2 queued -> 2 slots free; 3-track batch must fail.
	if _, err := mgr.PlayBatch(ctx, guildID, []TrackSpec{
		{Source: "too-big-1.mp3"},
		{Source: "too-big-2.mp3"},
		{Source: "too-big-3.mp3"},
	}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("PlayBatch(exceeds capacity) = %v, want ErrQueueFull", err)
	}
	snapAfterReject := mgr.Snapshot(guildID)
	if len(snapAfterReject.Queue) != 2 || snapAfterReject.Queue[0].Spec.Source != "alb1-02.mp3" || snapAfterReject.Queue[1].Spec.Source != "alb1-03.mp3" {
		t.Fatalf("rejected PlayBatch mutated queue: %+v", snapAfterReject.Queue)
	}

	// 5. Batch of 2 fits exactly behind current track + existing queue.
	res2, err := mgr.PlayBatch(ctx, guildID, []TrackSpec{
		{Source: "alb2-01.mp3"},
		{Source: "alb2-02.mp3"},
	})
	if err != nil {
		t.Fatalf("PlayBatch(append) error: %v", err)
	}
	if res2.StartedNow || res2.FirstPosition != 3 || len(res2.Tracks) != 2 {
		t.Fatalf("PlayBatch(append) = %+v, want StartedNow=false, FirstPosition=3, 2 tracks", res2)
	}
	snapFull := mgr.Snapshot(guildID)
	if len(snapFull.Queue) != 4 || snapFull.Queue[2].Spec.Source != "alb2-01.mp3" || snapFull.Queue[3].Spec.Source != "alb2-02.mp3" {
		t.Fatalf("unexpected queue after append PlayBatch: %+v", snapFull.Queue)
	}
}

func TestPlaybackManagerPlayBatchBacklogResetClosedAndFirstTrackFailure(t *testing.T) {
	vt := newFakeVoiceTarget()
	var blockOpen atomic.Bool
	openEntered := make(chan struct{}, 2)
	releaseOpen := make(chan struct{})
	var failFirst atomic.Bool
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if failFirst.Load() && spec.Source == "bad-first.mp3" {
				return nil, errors.New("corrupt first track")
			}
			if blockOpen.Load() {
				select {
				case openEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseOpen:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		OpenTimeout: 50 * time.Millisecond,
		MaxQueueLen: 5,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}

	ctx := context.Background()

	// First-track open failure preserves remaining batch tracks in queue rather than losing them.
	failFirst.Store(true)
	if _, err := mgr.PlayBatch(ctx, 801, []TrackSpec{
		{Source: "bad-first.mp3"},
		{Source: "good-second.mp3"},
		{Source: "good-third.mp3"},
	}); err == nil {
		t.Fatal("expected error when first track fails to open")
	}
	snapFail := mgr.Snapshot(801)
	if snapFail.Current != nil || len(snapFail.Queue) != 2 ||
		snapFail.Queue[0].Spec.Source != "good-second.mp3" || snapFail.Queue[1].Spec.Source != "good-third.mp3" {
		t.Fatalf("remaining batch tracks lost after first-track open failure: %+v", snapFail)
	}
	failFirst.Store(false)

	// 6. Existing backlog (current == nil, len(queue) > 0) appends batch behind backlog and starts head.
	resBacklog, err := mgr.PlayBatch(ctx, 801, []TrackSpec{
		{Source: "tail-1.mp3"},
		{Source: "tail-2.mp3"},
	})
	if err != nil {
		t.Fatalf("PlayBatch(behind backlog) error: %v", err)
	}
	if resBacklog.FirstPosition != 3 {
		t.Fatalf("PlayBatch(behind backlog) FirstPosition = %d, want 3", resBacklog.FirstPosition)
	}
	snapBacklog := mgr.Snapshot(801)
	if snapBacklog.Current == nil || snapBacklog.Current.Spec.Source != "good-second.mp3" {
		t.Fatalf("expected good-second.mp3 to start from backlog head, got %+v", snapBacklog.Current)
	}
	if len(snapBacklog.Queue) != 3 || snapBacklog.Queue[0].Spec.Source != "good-third.mp3" ||
		snapBacklog.Queue[1].Spec.Source != "tail-1.mp3" || snapBacklog.Queue[2].Spec.Source != "tail-2.mp3" {
		t.Fatalf("backlog queue order corrupted: %+v", snapBacklog.Queue)
	}

	// 9. Reset in progress rejects PlayBatch.
	gp, err := mgr.getOrCreateGuild(802)
	if err != nil {
		t.Fatalf("getOrCreateGuild error: %v", err)
	}
	gp.mu.Lock()
	gp.resettingCount = 1
	gp.mu.Unlock()
	if _, err := mgr.PlayBatch(ctx, 802, []TrackSpec{{Source: "r.mp3"}}); !errors.Is(err, ErrPlaybackResetInProgress) {
		t.Fatalf("PlayBatch during reset = %v, want ErrPlaybackResetInProgress", err)
	}
	gp.mu.Lock()
	gp.resettingCount = 0
	gp.mu.Unlock()

	// 10. Closed PlaybackManager rejects PlayBatch.
	if err := mgr.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	if _, err := mgr.PlayBatch(ctx, 802, []TrackSpec{{Source: "c.mp3"}}); !errors.Is(err, ErrPlaybackClosed) {
		t.Fatalf("PlayBatch after Shutdown = %v, want ErrPlaybackClosed", err)
	}
}

func TestPlaybackManagerConcurrentPlayAndPlayBatchNoInterleaving(t *testing.T) {
	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		MaxQueueLen: 100,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	const guildID = snowflake.ID(901)

	// Seed a current track so all concurrent Play/PlayBatch calls append atomically.
	if _, err := mgr.Play(ctx, guildID, TrackSpec{Source: "seed.mp3"}); err != nil {
		t.Fatalf("seed Play() error: %v", err)
	}

	const numBatches = 8
	const batchLen = 4
	const numSingles = 8
	startGate := make(chan struct{})
	var wg sync.WaitGroup

	for b := 0; b < numBatches; b++ {
		wg.Add(1)
		go func(batchID int) {
			defer wg.Done()
			<-startGate
			specs := make([]TrackSpec, batchLen)
			for i := 0; i < batchLen; i++ {
				specs[i] = TrackSpec{Source: fmt.Sprintf("batch-%02d-%02d.mp3", batchID, i)}
			}
			res, err := mgr.PlayBatch(ctx, guildID, specs)
			if err != nil {
				t.Errorf("PlayBatch(%d) error: %v", batchID, err)
				return
			}
			for i := 1; i < len(res.Tracks); i++ {
				if res.Tracks[i].ID != res.Tracks[i-1].ID+1 {
					t.Errorf("batch %d non-contiguous IDs: %+v", batchID, res.Tracks)
				}
			}
		}(b)
	}

	for s := 0; s < numSingles; s++ {
		wg.Add(1)
		go func(singleID int) {
			defer wg.Done()
			<-startGate
			if _, err := mgr.Play(ctx, guildID, TrackSpec{Source: fmt.Sprintf("single-%02d.mp3", singleID)}); err != nil {
				t.Errorf("Play(%d) error: %v", singleID, err)
			}
		}(s)
	}

	close(startGate)
	wg.Wait()

	snap := mgr.Snapshot(guildID)
	wantTotal := numBatches*batchLen + numSingles
	if len(snap.Queue) != wantTotal {
		t.Fatalf("len(Queue) = %d, want %d", len(snap.Queue), wantTotal)
	}

	// Verify unique sequential IDs and that every batch's tracks appear contiguously in order.
	seenIDs := make(map[uint64]struct{}, wantTotal)
	posBySource := make(map[string]int, wantTotal)
	for idx, qt := range snap.Queue {
		if _, dup := seenIDs[qt.ID]; dup {
			t.Fatalf("duplicate track ID %d", qt.ID)
		}
		seenIDs[qt.ID] = struct{}{}
		if idx > 0 && qt.ID <= snap.Queue[idx-1].ID {
			t.Fatalf("non-increasing queue IDs at %d: %d <= %d", idx, qt.ID, snap.Queue[idx-1].ID)
		}
		posBySource[qt.Spec.Source] = idx
	}
	for b := 0; b < numBatches; b++ {
		basePos := posBySource[fmt.Sprintf("batch-%02d-00.mp3", b)]
		for i := 1; i < batchLen; i++ {
			pos := posBySource[fmt.Sprintf("batch-%02d-%02d.mp3", b, i)]
			if pos != basePos+i {
				t.Fatalf("batch %d interleaved: item 0 at %d, item %d at %d", b, basePos, i, pos)
			}
		}
	}
}

func TestPlaybackManagerDefaultQueueCapacity8000AndAtomicity(t *testing.T) {
	if DefaultMaxQueueLen != 8000 {
		t.Fatalf("DefaultMaxQueueLen = %d, want 8000", DefaultMaxQueueLen)
	}

	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	if mgr.MaxQueueLen() != 8000 {
		t.Fatalf("mgr.MaxQueueLen() = %d, want 8000", mgr.MaxQueueLen())
	}

	ctx := context.Background()
	makeBatch := func(prefix string, n int) []TrackSpec {
		out := make([]TrackSpec, n)
		for i := 0; i < n; i++ {
			out[i] = TrackSpec{Source: fmt.Sprintf("%s-%04d.mp3", prefix, i)}
		}
		return out
	}

	// 1. Guild already playing: batch of 8,001 pending tracks is rejected; batch of 8,000 is accepted.
	const g1 = snowflake.ID(1001)
	if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "current.mp3"}); err != nil {
		t.Fatalf("Play(current) error: %v", err)
	}
	if _, err := mgr.PlayBatch(ctx, g1, makeBatch("too-many", 8001)); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("PlayBatch(8001 pending) = %v, want ErrQueueFull", err)
	}
	if snap := mgr.Snapshot(g1); snap.Current == nil || snap.Current.Spec.Source != "current.mp3" || len(snap.Queue) != 0 {
		t.Fatalf("rejected 8001 batch mutated state: %+v", snap)
	}
	resExact, err := mgr.PlayBatch(ctx, g1, makeBatch("exact", 8000))
	if err != nil {
		t.Fatalf("PlayBatch(8000 pending) error: %v", err)
	}
	if resExact.StartedNow || resExact.FirstPosition != 1 || len(resExact.Tracks) != 8000 {
		t.Fatalf("PlayBatch(8000 pending) = (StartedNow=%v, FirstPos=%d, len=%d)", resExact.StartedNow, resExact.FirstPosition, len(resExact.Tracks))
	}
	if snap := mgr.Snapshot(g1); len(snap.Queue) != 8000 {
		t.Fatalf("len(Queue) = %d, want 8000", len(snap.Queue))
	}
	// One more track is rejected.
	if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "overflow.mp3"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Play(8001st pending) = %v, want ErrQueueFull", err)
	}

	// 2. Existing queued tracks accounted for; large (>100 track) artist/album batch accepted,
	//    and batch exceeding remaining capacity rejected atomically without altering existing queue.
	const g2 = snowflake.ID(1002)
	if _, err := mgr.PlayBatch(ctx, g2, makeBatch("artist150", 151)); err != nil { // 1 current + 150 pending
		t.Fatalf("PlayBatch(151 artist tracks) error: %v", err)
	}
	snap2 := mgr.Snapshot(g2)
	if snap2.Current == nil || len(snap2.Queue) != 150 {
		t.Fatalf("artist >100 tracks snapshot = (current=%v, queue=%d), want (non-nil, 150)", snap2.Current != nil, len(snap2.Queue))
	}
	// 7,850 slots remain; 7,851 must fail atomically without modifying the 150 queued tracks.
	if _, err := mgr.PlayBatch(ctx, g2, makeBatch("over", 7851)); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("PlayBatch(7851 into 7850 free) = %v, want ErrQueueFull", err)
	}
	snap2After := mgr.Snapshot(g2)
	if snap2After.Current == nil || snap2After.Current.Spec.Source != "artist150-0000.mp3" || len(snap2After.Queue) != 150 {
		t.Fatalf("rejected batch mutated existing 150-track queue: current=%v queue=%d", snap2After.Current, len(snap2After.Queue))
	}

	// 3. Concurrent PlayBatch calls cannot exceed DefaultMaxQueueLen.
	const g3 = snowflake.ID(1003)
	if _, err := mgr.Play(ctx, g3, TrackSpec{Source: "seed.mp3"}); err != nil {
		t.Fatalf("Play(seed) error: %v", err)
	}
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			if _, err := mgr.PlayBatch(ctx, g3, makeBatch(fmt.Sprintf("conc%d", id), 1000)); err == nil {
				admitted.Add(1)
			}
		}(i)
	}
	close(startGate)
	wg.Wait()
	if admitted.Load() != 8 {
		t.Fatalf("admitted = %d batches of 1000, want 8 (8000)", admitted.Load())
	}
	if got := len(mgr.Snapshot(g3).Queue); got != 8000 {
		t.Fatalf("concurrent queue len = %d, want 8000", got)
	}
}

type scriptSetSourceVoiceTarget struct {
	*fakeVoiceTarget
	onSetSource func(guildID snowflake.ID, trackID uint64, src audio.TrackSource) error
}

func (s *scriptSetSourceVoiceTarget) SetSourceWithID(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
	if s.onSetSource != nil {
		if err := s.onSetSource(guildID, trackID, src); err != nil {
			return err
		}
	}
	return s.fakeVoiceTarget.SetSourceWithID(ctx, guildID, trackID, src)
}

func TestPlaybackManagerAdvancementSetSourceFailureRecovery(t *testing.T) {
	ctx := context.Background()

	// 1. Recoverable non-session SetSourceWithID failure closes failed TrackSource and advances to next queued track.
	t.Run("TransientFailureAdvancesToNextQueuedTrack", func(t *testing.T) {
		var openedMu sync.Mutex
		opened := make(map[string]*fakePlaybackTrack)
		var setCalls atomic.Int32

		vt := &scriptSetSourceVoiceTarget{
			fakeVoiceTarget: newFakeVoiceTarget(),
			onSetSource: func(_ snowflake.ID, _ uint64, _ audio.TrackSource) error {
				call := setCalls.Add(1)
				if call == 2 {
					return errors.New("transient sender error")
				}
				return nil
			},
		}
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				tr := &fakePlaybackTrack{name: spec.Source}
				openedMu.Lock()
				opened[spec.Source] = tr
				openedMu.Unlock()
				return tr, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(ctx) }()

		const g = snowflake.ID(801)
		r1, err := mgr.Play(ctx, g, TrackSpec{Source: "t1.mp3"})
		if err != nil {
			t.Fatalf("Play(t1) error: %v", err)
		}
		if _, err := mgr.Play(ctx, g, TrackSpec{Source: "t2.mp3"}); err != nil {
			t.Fatalf("Play(t2) error: %v", err)
		}
		if _, err := mgr.Play(ctx, g, TrackSpec{Source: "t3.mp3"}); err != nil {
			t.Fatalf("Play(t3) error: %v", err)
		}

		mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)

		waitUntil(t, time.Second, "advancement past transient SetSourceWithID failure to t3.mp3", func() bool {
			snap := mgr.Snapshot(g)
			return snap.State == PlaybackPlaying && snap.Current != nil && snap.Current.Spec.Source == "t3.mp3"
		})

		openedMu.Lock()
		t2 := opened["t2.mp3"]
		openedMu.Unlock()
		if t2 == nil || t2.closeCount.Load() != 1 {
			t.Fatalf("expected failed t2 TrackSource to be closed once, got %+v", t2)
		}
		if snap := mgr.Snapshot(g); len(snap.Queue) != 0 {
			t.Fatalf("expected empty remaining queue, got %d", len(snap.Queue))
		}
	})

	// 2. Consecutive transient failures close all failed sources and settle cleanly into PlaybackIdle.
	t.Run("ConsecutiveTransientFailuresReachIdle", func(t *testing.T) {
		var openedMu sync.Mutex
		var created []*fakePlaybackTrack
		var setCalls atomic.Int32

		vt := &scriptSetSourceVoiceTarget{
			fakeVoiceTarget: newFakeVoiceTarget(),
			onSetSource: func(_ snowflake.ID, _ uint64, _ audio.TrackSource) error {
				if setCalls.Add(1) >= 2 {
					return errors.New("transient sender error")
				}
				return nil
			},
		}
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				tr := &fakePlaybackTrack{name: spec.Source}
				openedMu.Lock()
				created = append(created, tr)
				openedMu.Unlock()
				return tr, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(ctx) }()

		const g = snowflake.ID(802)
		r1, _ := mgr.Play(ctx, g, TrackSpec{Source: "a1.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "a2.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "a3.mp3"})

		mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)

		waitUntil(t, time.Second, "consecutive SetSourceWithID failures settling to PlaybackIdle", func() bool {
			snap := mgr.Snapshot(g)
			return snap.State == PlaybackIdle && snap.Current == nil && len(snap.Queue) == 0 && setCalls.Load() == 3
		})

		openedMu.Lock()
		for _, tr := range created[1:] {
			if tr.closeCount.Load() != 1 {
				openedMu.Unlock()
				t.Fatalf("failed TrackSource %q closeCount = %d, want 1", tr.name, tr.closeCount.Load())
			}
		}
		openedMu.Unlock()
	})

	// 3. Session-closed (isNoSessionErr) stops advancement, closes opened src, and preserves remaining queue.
	t.Run("SessionErrorStopsAndPreservesRemainingQueue", func(t *testing.T) {
		var openedMu sync.Mutex
		opened := make(map[string]*fakePlaybackTrack)
		var setCalls atomic.Int32

		vt := &scriptSetSourceVoiceTarget{
			fakeVoiceTarget: newFakeVoiceTarget(),
			onSetSource: func(_ snowflake.ID, _ uint64, _ audio.TrackSource) error {
				if setCalls.Add(1) == 2 {
					return voice.ErrSessionClosed
				}
				return nil
			},
		}
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				tr := &fakePlaybackTrack{name: spec.Source}
				openedMu.Lock()
				opened[spec.Source] = tr
				openedMu.Unlock()
				return tr, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(ctx) }()

		const g = snowflake.ID(803)
		r1, _ := mgr.Play(ctx, g, TrackSpec{Source: "s1.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "s2.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "s3.mp3"})

		mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)

		waitUntil(t, time.Second, "session error stopping advancement", func() bool {
			snap := mgr.Snapshot(g)
			return snap.State == PlaybackIdle && snap.Current == nil && setCalls.Load() == 2
		})

		openedMu.Lock()
		s2 := opened["s2.mp3"]
		s3 := opened["s3.mp3"]
		openedMu.Unlock()
		if s2 == nil || s2.closeCount.Load() != 1 {
			t.Fatalf("expected s2 closed once, got %+v", s2)
		}
		if s3 != nil {
			t.Fatalf("expected s3 not to be opened after ErrSessionClosed")
		}
		snap := mgr.Snapshot(g)
		if len(snap.Queue) != 1 || snap.Queue[0].Spec.Source != "s3.mp3" {
			t.Fatalf("expected s3.mp3 preserved in queue, got %+v", snap.Queue)
		}
	})

	// 4. Unstarted sender (voice.ErrSenderNotStarted) stops advancement, closes opened src, and preserves remaining queue.
	t.Run("UnstartedSenderStopsAndPreservesRemainingQueue", func(t *testing.T) {
		var openedMu sync.Mutex
		opened := make(map[string]*fakePlaybackTrack)
		var setCalls atomic.Int32

		vt := &scriptSetSourceVoiceTarget{
			fakeVoiceTarget: newFakeVoiceTarget(),
			onSetSource: func(_ snowflake.ID, _ uint64, _ audio.TrackSource) error {
				if setCalls.Add(1) == 2 {
					return voice.ErrSenderNotStarted
				}
				return nil
			},
		}
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				tr := &fakePlaybackTrack{name: spec.Source}
				openedMu.Lock()
				opened[spec.Source] = tr
				openedMu.Unlock()
				return tr, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(ctx) }()

		const g = snowflake.ID(805)
		r1, _ := mgr.Play(ctx, g, TrackSpec{Source: "u1.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "u2.mp3"})
		_, _ = mgr.Play(ctx, g, TrackSpec{Source: "u3.mp3"})

		mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)

		waitUntil(t, time.Second, "unstarted sender error stopping advancement", func() bool {
			snap := mgr.Snapshot(g)
			return snap.State == PlaybackIdle && snap.Current == nil && setCalls.Load() == 2
		})

		openedMu.Lock()
		u2 := opened["u2.mp3"]
		u3 := opened["u3.mp3"]
		openedMu.Unlock()
		if u2 == nil || u2.closeCount.Load() != 1 {
			t.Fatalf("expected u2 closed once, got %+v", u2)
		}
		if u3 != nil {
			t.Fatalf("expected u3 not to be opened after ErrSenderNotStarted")
		}
		snap := mgr.Snapshot(g)
		if len(snap.Queue) != 1 || snap.Queue[0].Spec.Source != "u3.mp3" {
			t.Fatalf("expected u3.mp3 preserved in queue, got %+v", snap.Queue)
		}
	})
}

type playbackLogCapture struct {
	mu      sync.Mutex
	records []struct {
		msg   string
		attrs map[string]any
	}
}

func (h *playbackLogCapture) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *playbackLogCapture) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, struct {
		msg   string
		attrs map[string]any
	}{msg: r.Message, attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *playbackLogCapture) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *playbackLogCapture) WithGroup(_ string) slog.Handler        { return h }

func (h *playbackLogCapture) Find(msg string) []map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []map[string]any
	for _, rec := range h.records {
		if rec.msg == msg {
			out = append(out, rec.attrs)
		}
	}
	return out
}

func TestPlaybackManagerAdvancementTransitionTimingLogs(t *testing.T) {
	capture := &playbackLogCapture{}
	logger := slog.New(capture)
	vt := newFakeVoiceTarget()

	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice:  vt,
		Logger: logger,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return audio.NewStartupTrackSource(&fakePlaybackTrack{name: spec.Source}, spec.Startup), nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	const g = snowflake.ID(804)
	r1, err := mgr.Play(context.Background(), g, TrackSpec{Source: "p1.mp3"})
	if err != nil {
		t.Fatalf("Play(p1) error: %v", err)
	}
	r2, err := mgr.Play(context.Background(), g, TrackSpec{
		Source:  "p2.mp3",
		Startup: audio.NewStartupTrace("youtube", uint64(g), logger),
	})
	if err != nil {
		t.Fatalf("Play(p2) error: %v", err)
	}

	mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)

	waitUntil(t, time.Second, "advancement to p2.mp3 with timing log", func() bool {
		snap := mgr.Snapshot(g)
		return snap.State == PlaybackPlaying && snap.Current != nil && snap.Current.ID == r2.Track.ID
	})

	advs := capture.Find("playback advanced to next track")
	if len(advs) != 1 {
		t.Fatalf("expected 1 advancement log, got %d: %+v", len(advs), advs)
	}
	ev := advs[0]
	if ev["prev_track_id"] != r1.Track.ID || ev["track_id"] != r2.Track.ID {
		t.Fatalf("unexpected track IDs in advancement log: %+v", ev)
	}
	for _, key := range []string{"advance_queue_wait_ms", "advance_open_ms", "set_source_ms"} {
		if ms, ok := ev[key].(int64); !ok || ms < 0 {
			t.Fatalf("%s = %v, want int64 >= 0", key, ev[key])
		}
	}
	if ev["attempts"] != int64(1) {
		t.Fatalf("attempts = %v, want 1", ev["attempts"])
	}
}

func TestPlaybackManagerProviderAwareTrackOpenTimeout(t *testing.T) {
	vt := newFakeVoiceTarget()

	// 1. Default YouTubeOpenTimeout is 25s (audio.DefaultYouTubeTrackOpenTimeout) while OpenTimeout is 10s.
	defMgr, err := NewPlaybackManager(PlaybackOptions{Voice: vt})
	if err != nil {
		t.Fatalf("NewPlaybackManager(default) error: %v", err)
	}
	defer func() { _ = defMgr.Shutdown(context.Background()) }()
	if defMgr.openTimeout != DefaultTrackOpenTimeout || defMgr.youtubeOpenTimeout != audio.DefaultYouTubeTrackOpenTimeout {
		t.Fatalf("defaults = (%s, %s), want (%s, %s)", defMgr.openTimeout, defMgr.youtubeOpenTimeout, DefaultTrackOpenTimeout, audio.DefaultYouTubeTrackOpenTimeout)
	}
	if _, err := NewPlaybackManager(PlaybackOptions{Voice: vt, YouTubeOpenTimeout: -time.Second}); !errors.Is(err, ErrInvalidOpenTimeout) {
		t.Fatalf("expected ErrInvalidOpenTimeout for negative YouTubeOpenTimeout, got %v", err)
	}

	// 2. Local/generic tracks use OpenTimeout; YouTube tracks use YouTubeOpenTimeout.
	var mu sync.Mutex
	seenBudgets := make(map[string]time.Duration)
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice:              vt,
		OpenTimeout:        30 * time.Millisecond,
		YouTubeOpenTimeout: 200 * time.Millisecond,
		OpenTrack: func(openCtx context.Context, spec TrackSpec) (audio.TrackSource, error) {
			if dl, ok := openCtx.Deadline(); ok {
				mu.Lock()
				seenBudgets[spec.Source] = time.Until(dl)
				mu.Unlock()
			}
			if spec.Source == "yt-slow" {
				select {
				case <-time.After(70 * time.Millisecond):
					return &fakePlaybackTrack{name: spec.Source}, nil
				case <-openCtx.Done():
					return nil, openCtx.Err()
				}
			}
			if spec.Source == "yt-too-slow" || spec.Source == "local-too-slow" {
				<-openCtx.Done()
				return nil, openCtx.Err()
			}
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	// Generic track (empty provider) uses OpenTimeout (30ms).
	if _, err := mgr.Play(ctx, 901, TrackSpec{Source: "generic.mp3"}); err != nil {
		t.Fatalf("Play(generic) error: %v", err)
	}
	// Local track uses OpenTimeout (30ms) and times out when >30ms.
	if _, err := mgr.Play(ctx, 902, TrackSpec{Source: "local-too-slow", Metadata: audio.TrackMetadata{Provider: "local"}}); !errors.Is(err, ErrTrackOpenTimeout) {
		t.Fatalf("Play(local-too-slow) = %v, want ErrTrackOpenTimeout", err)
	}
	// YouTube track (70ms > OpenTimeout 30ms, < YouTubeOpenTimeout 200ms) succeeds!
	if _, err := mgr.Play(ctx, 903, TrackSpec{Source: "yt-slow", Metadata: audio.TrackMetadata{Provider: " YouTube "}}); err != nil {
		t.Fatalf("Play(yt-slow) error: %v", err)
	}
	// YouTube track exceeding YouTubeOpenTimeout returns ErrTrackOpenTimeout.
	if _, err := mgr.Play(ctx, 904, TrackSpec{Source: "yt-too-slow", Metadata: audio.TrackMetadata{Provider: "youtube"}}); !errors.Is(err, ErrTrackOpenTimeout) {
		t.Fatalf("Play(yt-too-slow) = %v, want ErrTrackOpenTimeout", err)
	}

	mu.Lock()
	genBudget := seenBudgets["generic.mp3"]
	ytBudget := seenBudgets["yt-slow"]
	mu.Unlock()
	if genBudget <= 0 || genBudget > 40*time.Millisecond {
		t.Fatalf("generic budget = %s, want <= 40ms", genBudget)
	}
	if ytBudget < 100*time.Millisecond || ytBudget > 220*time.Millisecond {
		t.Fatalf("youtube budget = %s, want ~200ms", ytBudget)
	}
}

func TestPlaybackManagerProgressTrackingLifecycleAndSourceGenSafety(t *testing.T) {
	var clkMu sync.Mutex
	now := time.Unix(1700000000, 0)
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}
	nowFn := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}

	vt := newFakeVoiceTarget()
	var mgr *PlaybackManager
	var err error
	mgr, err = NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		nowFn: nowFn,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	const g = snowflake.ID(950)

	// 1. Startup delay before OnTrackStarted is excluded from Elapsed.
	r1, err := mgr.Play(ctx, g, TrackSpec{Source: "t1.mp3"})
	if err != nil {
		t.Fatalf("Play(t1) error: %v", err)
	}
	advance(12 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed before first frame = %s, want 0", snap.Elapsed)
	}

	vt.mu.Lock()
	curSrc1 := vt.current[g]
	vt.mu.Unlock()
	src1, ok := curSrc1.(interface{ SourceGen() uint64 })
	if !ok || src1.SourceGen() == 0 {
		t.Fatalf("expected installed source to expose non-zero SourceGen()")
	}
	gen1 := src1.SourceGen()

	// Duplicate and stale-gen callbacks are ignored; valid first-frame starts timing.
	mgr.OnTrackStarted(g, r1.Track.ID, gen1+999) // stale/unknown gen
	advance(5 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed after wrong-gen callback = %s, want 0", snap.Elapsed)
	}

	mgr.OnTrackStarted(g, r1.Track.ID, gen1)
	advance(10 * time.Second)
	mgr.OnTrackStarted(g, r1.Track.ID, gen1) // duplicate callback must not reset playingSince
	advance(5 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 15*time.Second {
		t.Fatalf("Elapsed after 15s = %s, want 15s", snap.Elapsed)
	}

	// 2. Pause freezes elapsed time; Resume continues from accumulated elapsed.
	if paused, err := mgr.Pause(ctx, g); err != nil || !paused {
		t.Fatalf("Pause() = (%v, %v), want (true, nil)", paused, err)
	}
	advance(20 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 15*time.Second {
		t.Fatalf("Elapsed during pause = %s, want frozen 15s", snap.Elapsed)
	}
	if resumed, err := mgr.Resume(ctx, g); err != nil || !resumed {
		t.Fatalf("Resume() = (%v, %v), want (true, nil)", resumed, err)
	}
	advance(7 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 22*time.Second {
		t.Fatalf("Elapsed after resume = %s, want 22s", snap.Elapsed)
	}

	// 3. Queue transition / EOF resets elapsed until new track's first frame.
	r2, err := mgr.Play(ctx, g, TrackSpec{Source: "t2.mp3"})
	if err != nil {
		t.Fatalf("Play(t2) error: %v", err)
	}
	mgr.OnTrackEnded(g, r1.Track.ID, voice.TrackEndEOF, nil)
	waitUntil(t, time.Second, "advancement to t2.mp3", func() bool {
		snap := mgr.Snapshot(g)
		return snap.Current != nil && snap.Current.ID == r2.Track.ID
	})
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed after EOF transition before first frame = %s, want 0", snap.Elapsed)
	}
	// Delayed callback from obsolete gen1 (or even with r1.Track.ID) is rejected.
	mgr.OnTrackStarted(g, r1.Track.ID, gen1)
	mgr.OnTrackStarted(g, r2.Track.ID, gen1)
	advance(4 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed after stale gen1 callback = %s, want 0", snap.Elapsed)
	}
	vt.mu.Lock()
	curSrc2 := vt.current[g]
	vt.mu.Unlock()
	gen2 := curSrc2.(interface{ SourceGen() uint64 }).SourceGen()
	mgr.OnTrackStarted(g, r2.Track.ID, gen2)
	advance(6 * time.Second)
	if snap := mgr.Snapshot(g); snap.Elapsed != 6*time.Second {
		t.Fatalf("Elapsed on t2 = %s, want 6s", snap.Elapsed)
	}

	// 4. Skip resets elapsed; ForceResetGuild resets elapsed and rejects obsolete gen.
	if _, err := mgr.Play(ctx, g, TrackSpec{Source: "t3.mp3"}); err != nil {
		t.Fatalf("Play(t3) error: %v", err)
	}
	if _, next, err := mgr.Skip(ctx, g); err != nil || next == nil {
		t.Fatalf("Skip() = (%+v, %v), want next track", next, err)
	}
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed after Skip = %s, want 0", snap.Elapsed)
	}
	if err := mgr.ForceResetGuild(ctx, g); err != nil {
		t.Fatalf("ForceResetGuild() error: %v", err)
	}
	if snap := mgr.Snapshot(g); snap.Elapsed != 0 {
		t.Fatalf("Elapsed after ForceResetGuild = %s, want 0", snap.Elapsed)
	}

	// 5. Early callback arriving INSIDE SetSourceWithID (before gp.current is installed) is captured via pendingTrackID.
	const gEarly = snowflake.ID(951)
	vtEarly := &scriptSetSourceVoiceTarget{
		fakeVoiceTarget: newFakeVoiceTarget(),
		onSetSource: func(guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
			gen := src.(interface{ SourceGen() uint64 }).SourceGen()
			mgr.OnTrackStarted(guildID, trackID, gen)
			return nil
		},
	}
	mgrEarly, err := NewPlaybackManager(PlaybackOptions{
		Voice: vtEarly,
		nowFn: nowFn,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(early) error: %v", err)
	}
	defer func() { _ = mgrEarly.Shutdown(ctx) }()
	// Re-route vtEarly callback to mgrEarly.
	vtEarly.onSetSource = func(guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
		gen := src.(interface{ SourceGen() uint64 }).SourceGen()
		mgrEarly.OnTrackStarted(guildID, trackID, gen)
		return nil
	}
	if _, err := mgrEarly.Play(ctx, gEarly, TrackSpec{Source: "early.mp3"}); err != nil {
		t.Fatalf("Play(early) error: %v", err)
	}
	advance(3 * time.Second)
	if snap := mgrEarly.Snapshot(gEarly); snap.Elapsed != 3*time.Second {
		t.Fatalf("Elapsed with early OnTrackStarted before gp.current = %s, want 3s", snap.Elapsed)
	}

	// 6. Concurrent Pause, Resume, Snapshot, and OnTrackStarted race safety.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = mgrEarly.Pause(ctx, gEarly)
				_ = mgrEarly.Snapshot(gEarly)
				_, _ = mgrEarly.Resume(ctx, gEarly)
				mgrEarly.OnTrackStarted(gEarly, 1, 1)
			}
		}()
	}
	wg.Wait()
}

func TestPlaybackManagerSkipSetSourceFailurePreservesAndDetachesProgress(t *testing.T) {
	var clkMu sync.Mutex
	now := time.Unix(1700000500, 0)
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}
	nowFn := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}

	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		nowFn: nowFn,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	const g1 = snowflake.ID(960)
	r1, err := mgr.Play(ctx, g1, TrackSpec{Source: "keep-playing.mp3"})
	if err != nil {
		t.Fatalf("Play(keep-playing) error: %v", err)
	}
	if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "next-fails.mp3"}); err != nil {
		t.Fatalf("Play(next-fails) error: %v", err)
	}
	vt.mu.Lock()
	gen1 := vt.current[g1].(interface{ SourceGen() uint64 }).SourceGen()
	vt.mu.Unlock()
	mgr.OnTrackStarted(g1, r1.Track.ID, gen1)
	advance(10 * time.Second)

	// 1. Non-session SetSourceWithID failure leaves old track active and preserves activeSourceGen + elapsed.
	vt.mu.Lock()
	vt.setSourceErr = errors.New("transient transport write error")
	vt.mu.Unlock()
	if _, _, err := mgr.Skip(ctx, g1); err == nil {
		t.Fatal("expected Skip error on transient SetSourceWithID failure")
	}
	vt.mu.Lock()
	vt.setSourceErr = nil
	vt.mu.Unlock()

	advance(5 * time.Second)
	snap := mgr.Snapshot(g1)
	if snap.Current == nil || snap.Current.ID != r1.Track.ID || snap.Elapsed != 15*time.Second {
		t.Fatalf("expected old track and 15s elapsed preserved after non-session Skip failure, got current=%+v elapsed=%s", snap.Current, snap.Elapsed)
	}

	// 2. Session-detached SetSourceWithID failure (ErrSessionNotFound) clears current and resets progress.
	if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "next-nosession.mp3"}); err != nil {
		t.Fatalf("Play(next-nosession) error: %v", err)
	}
	vt.mu.Lock()
	vt.setSourceErr = voice.ErrSessionNotFound
	vt.mu.Unlock()
	if _, _, err := mgr.Skip(ctx, g1); !errors.Is(err, voice.ErrSessionNotFound) {
		t.Fatalf("Skip(ErrSessionNotFound) = %v, want voice.ErrSessionNotFound", err)
	}
	snapAfter := mgr.Snapshot(g1)
	if snapAfter.Current != nil || snapAfter.State != PlaybackIdle || snapAfter.Elapsed != 0 {
		t.Fatalf("expected cleared state and 0 elapsed after ErrSessionNotFound Skip failure, got %+v", snapAfter)
	}
}

func TestPlaybackManagerPreparationLifecycleAndOneSlotBound(t *testing.T) {
	vt := newFakeVoiceTarget()
	yt2Started := make(chan struct{})
	yt2Release := make(chan struct{})
	var openCalls atomic.Int32
	yt2Src := &fakePlaybackTrack{name: "yt-2"}

	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
			openCalls.Add(1)
			switch spec.Source {
			case "https://www.youtube.com/watch?v=yt2":
				close(yt2Started)
				select {
				case <-yt2Release:
					return yt2Src, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
				return &fakePlaybackTrack{name: spec.Source}, nil
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	const g1 = snowflake.ID(8801)

	// 1. Local queued track should not trigger background preparation.
	if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
		{Source: "local-1.mp3", Metadata: audio.TrackMetadata{Provider: "local"}},
		{Source: "local-2.mp3", Metadata: audio.TrackMetadata{Provider: "local"}},
	}); err != nil {
		t.Fatalf("PlayBatch(local) error: %v", err)
	}
	if got := openCalls.Load(); got != 1 {
		t.Fatalf("local PlayBatch openCalls = %d, want 1", got)
	}
	if _, err := mgr.Clear(ctx, g1); err != nil {
		t.Fatalf("Clear(local) error: %v", err)
	}
	if err := mgr.Stop(ctx, g1); err != nil {
		t.Fatalf("Stop(local) error: %v", err)
	}

	// 2. YouTube PlayBatch prepares only queue[0] (yt-2), not yt-3, without holding gp.mu or gp.opSem.
	openCalls.Store(0)
	res, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
		{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		{Source: "https://www.youtube.com/watch?v=yt3", Metadata: audio.TrackMetadata{Provider: "youtube"}},
	})
	if err != nil {
		t.Fatalf("PlayBatch(youtube) error: %v", err)
	}

	select {
	case <-yt2Started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background preparation of yt-2")
	}

	// Snapshot and Pause/Resume must not block while yt-2 is mid-open.
	snap := mgr.Snapshot(g1)
	if snap.Current == nil || snap.Current.ID != res.Tracks[0].ID {
		t.Fatalf("unexpected current track while yt-2 preparing: %+v", snap.Current)
	}
	if changed, err := mgr.Pause(ctx, g1); err != nil || !changed {
		t.Fatalf("Pause while yt-2 preparing = (%v, %v), want (true, nil)", changed, err)
	}
	if changed, err := mgr.Resume(ctx, g1); err != nil || !changed {
		t.Fatalf("Resume while yt-2 preparing = (%v, %v), want (true, nil)", changed, err)
	}
	if got := openCalls.Load(); got != 2 {
		t.Fatalf("openCalls while yt-2 preparing = %d, want 2 (yt-1 + yt-2 only)", got)
	}

	close(yt2Release)
	gp, ok := mgr.lookupGuild(g1)
	if !ok {
		t.Fatal("expected guild playback to exist")
	}
	gp.mu.Lock()
	doneCh := gp.prepDone
	gp.mu.Unlock()
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for yt-2 preparation completion")
		}
	}

	gp.mu.Lock()
	state := gp.prepState
	prepTrackID := gp.prepTrackID
	var hasSrc bool
	if gp.prepResult != nil {
		hasSrc = gp.prepResult.src == yt2Src
	}
	gp.mu.Unlock()
	if state != prepReady || prepTrackID != res.Tracks[1].ID || !hasSrc {
		t.Fatalf("unexpected prep state after completion: state=%v prepTrackID=%d want=%d hasSrc=%v", state, prepTrackID, res.Tracks[1].ID, hasSrc)
	}
	if got := openCalls.Load(); got != 2 {
		t.Fatalf("openCalls after yt-2 ready = %d, want 2 (no yt-3 prep)", got)
	}
}

func TestPlaybackManagerPreparationInvalidationCleanupAndStaleRejection(t *testing.T) {
	t.Run("clear_cancels_inflight_and_closes_stale_and_ready", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		prepStarted := make(chan struct{})
		prepCanceled := make(chan struct{})
		allowLateReturn := make(chan struct{})
		staleSrc := &fakePlaybackTrack{name: "stale-yt"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=inflight" {
					close(prepStarted)
					<-ctx.Done()
					close(prepCanceled)
					<-allowLateReturn
					// Simulate opener returning a source just as cancellation landed.
					return staleSrc, nil
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8802)
		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=cur", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=inflight", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}

		<-prepStarted
		cleared, err := mgr.Clear(ctx, g1)
		if err != nil || cleared != 1 {
			t.Fatalf("Clear = (%d, %v), want (1, nil)", cleared, err)
		}

		select {
		case <-prepCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("Clear did not cancel in-flight preparation context")
		}
		close(allowLateReturn)
		mgr.prepWG.Wait()

		if got := staleSrc.closeCount.Load(); got != 1 {
			t.Fatalf("staleSrc closeCount = %d, want 1", got)
		}
		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		state := gp.prepState
		gp.mu.Unlock()
		if state != prepNone {
			t.Fatalf("prepState after Clear = %v, want prepNone", state)
		}
	})

	t.Run("force_reset_and_shutdown_close_ready_source_once", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		readySrc1 := &fakePlaybackTrack{name: "ready-1"}
		readySrc2 := &fakePlaybackTrack{name: "ready-2"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				switch spec.Source {
				case "https://www.youtube.com/watch?v=ready1":
					return readySrc1, nil
				case "https://www.youtube.com/watch?v=ready2":
					return readySrc2, nil
				default:
					return &fakePlaybackTrack{name: spec.Source}, nil
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		ctx := context.Background()
		const g1 = snowflake.ID(8803)
		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=cur1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=ready1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch(1) error: %v", err)
		}

		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		done1 := gp.prepDone
		gp.mu.Unlock()
		if done1 != nil {
			<-done1
		}

		if err := mgr.ForceResetGuild(ctx, g1); err != nil {
			t.Fatalf("ForceResetGuild error: %v", err)
		}
		if got := readySrc1.closeCount.Load(); got != 1 {
			t.Fatalf("readySrc1 closeCount after ForceResetGuild = %d, want 1", got)
		}

		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=cur2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=ready2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch(2) error: %v", err)
		}
		gp.mu.Lock()
		done2 := gp.prepDone
		gp.mu.Unlock()
		if done2 != nil {
			<-done2
		}

		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
		if got := readySrc2.closeCount.Load(); got != 1 {
			t.Fatalf("readySrc2 closeCount after Shutdown = %d, want 1", got)
		}
	})
}

func TestPlaybackManagerPreparationSkipAndEOFConsumption(t *testing.T) {
	t.Run("skip_uses_prepared_source_without_reopening", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var yt2Opens atomic.Int32
		yt2Src := &fakePlaybackTrack{name: "yt-2"}
		var yt2Startup *audio.StartupTrace

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					yt2Opens.Add(1)
					yt2Startup = spec.Startup
					return yt2Src, nil
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8901)
		res, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		})
		if err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}

		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		done := gp.prepDone
		gp.mu.Unlock()
		if done != nil {
			<-done
		}

		skipped, next, err := mgr.Skip(ctx, g1)
		if err != nil || skipped == nil || next == nil || next.ID != res.Tracks[1].ID {
			t.Fatalf("Skip = (%+v, %+v, %v), want next=%d", skipped, next, err, res.Tracks[1].ID)
		}
		if got := yt2Opens.Load(); got != 1 {
			t.Fatalf("yt2Opens = %d, want 1", got)
		}
		if yt2Startup == nil {
			t.Fatal("expected StartupTrace attached to prepared YouTube track")
		}
		if got := yt2Src.closeCount.Load(); got != 0 {
			t.Fatalf("yt2Src closeCount while active = %d, want 0", got)
		}
		vt.mu.Lock()
		installed := vt.current[g1]
		vt.mu.Unlock()
		if installed == nil {
			t.Fatal("expected yt2Src installed in voice target")
		}
	})

	t.Run("skip_during_inflight_prep_clears_old_and_waits_without_duplicate_open", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		clearCalled := make(chan struct{})
		vt.clearSourceFn = func(context.Context, snowflake.ID) error {
			select {
			case <-clearCalled:
			default:
				close(clearCalled)
			}
			return nil
		}

		prepStarted := make(chan struct{})
		allowPrepFinish := make(chan struct{})
		var yt2Opens atomic.Int32
		yt2Src := &fakePlaybackTrack{name: "yt-2"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					yt2Opens.Add(1)
					close(prepStarted)
					select {
					case <-allowPrepFinish:
						return yt2Src, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8902)
		res, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		})
		if err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}
		<-prepStarted

		type skipRes struct {
			next *QueueTrack
			err  error
		}
		skipCh := make(chan skipRes, 1)
		go func() {
			_, next, err := mgr.Skip(ctx, g1)
			skipCh <- skipRes{next: next, err: err}
		}()

		select {
		case <-clearCalled:
		case <-time.After(2 * time.Second):
			t.Fatal("expected ClearSource immediately when Skip occurs during in-flight preparation")
		}

		close(allowPrepFinish)
		sr := <-skipCh
		if sr.err != nil || sr.next == nil || sr.next.ID != res.Tracks[1].ID {
			t.Fatalf("Skip during in-flight prep = (%+v, %v), want track %d", sr.next, sr.err, res.Tracks[1].ID)
		}
		if got := yt2Opens.Load(); got != 1 {
			t.Fatalf("yt2Opens = %d, want 1 (no duplicate open)", got)
		}
	})

	t.Run("eof_consumes_prepared_source", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var yt2Opens atomic.Int32
		yt2Src := &fakePlaybackTrack{name: "yt-2"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					yt2Opens.Add(1)
					return yt2Src, nil
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8903)
		res, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		})
		if err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}

		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		done := gp.prepDone
		gp.mu.Unlock()
		if done != nil {
			<-done
		}

		mgr.OnTrackEnded(g1, res.Tracks[0].ID, voice.TrackEndEOF, nil)

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			snap := mgr.Snapshot(g1)
			if snap.Current != nil && snap.Current.ID == res.Tracks[1].ID {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		snap := mgr.Snapshot(g1)
		if snap.Current == nil || snap.Current.ID != res.Tracks[1].ID {
			t.Fatalf("expected EOF advancement to yt-2 (%d), got %+v", res.Tracks[1].ID, snap.Current)
		}
		if got := yt2Opens.Load(); got != 1 {
			t.Fatalf("yt2Opens = %d, want 1", got)
		}
	})

	t.Run("prep_failed_does_not_retry_on_tail_play_and_falls_back_on_skip", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var yt2Opens atomic.Int32
		yt2FallbackSrc := &fakePlaybackTrack{name: "yt-2-fallback"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					if yt2Opens.Add(1) == 1 {
						return nil, errors.New("transient prep failure")
					}
					return yt2FallbackSrc, nil
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8904)
		res, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		})
		if err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}

		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		done := gp.prepDone
		gp.mu.Unlock()
		if done != nil {
			<-done
		}

		// Appending to tail must not re-trigger preparation for failed queue[0].
		if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "https://www.youtube.com/watch?v=yt3", Metadata: audio.TrackMetadata{Provider: "youtube"}}); err != nil {
			t.Fatalf("Play(tail) error: %v", err)
		}
		if got := yt2Opens.Load(); got != 1 {
			t.Fatalf("yt2Opens after tail Play = %d, want 1", got)
		}

		// Skip falls back to openTrackBounded for yt-2 and succeeds.
		_, next, err := mgr.Skip(ctx, g1)
		if err != nil || next == nil || next.ID != res.Tracks[1].ID {
			t.Fatalf("Skip fallback = (%+v, %v), want track %d", next, err, res.Tracks[1].ID)
		}
		if got := yt2Opens.Load(); got != 2 {
			t.Fatalf("yt2Opens after Skip fallback = %d, want 2", got)
		}
	})

	t.Run("stop_and_shutdown_during_inflight_prep_and_skip_wait", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		prepStarted := make(chan struct{})
		prepCanceled := make(chan struct{})
		staleSrc := &fakePlaybackTrack{name: "stale-inflight"}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					close(prepStarted)
					<-ctx.Done()
					close(prepCanceled)
					return staleSrc, nil
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		ctx := context.Background()
		const g1 = snowflake.ID(8905)
		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}
		<-prepStarted

		skipErrCh := make(chan error, 1)
		go func() {
			_, _, err := mgr.Skip(ctx, g1)
			skipErrCh <- err
		}()

		// Wait briefly for Skip to enter wait on prepDone, then Stop.
		time.Sleep(20 * time.Millisecond)
		if err := mgr.Stop(ctx, g1); err != nil {
			t.Fatalf("Stop error: %v", err)
		}

		<-prepCanceled
		if err := <-skipErrCh; !errors.Is(err, ErrPlaybackResetInProgress) {
			t.Fatalf("Skip error after Stop = %v, want ErrPlaybackResetInProgress", err)
		}
		mgr.prepWG.Wait()
		if got := staleSrc.closeCount.Load(); got != 1 {
			t.Fatalf("staleSrc closeCount = %d, want 1", got)
		}

		// Also verify Shutdown while prepInFlight cancels and drains cleanly.
		prepStarted2 := make(chan struct{})
		mgr2, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2b" {
					close(prepStarted2)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager(2) error: %v", err)
		}
		if _, err := mgr2.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1b", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2b", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch(2) error: %v", err)
		}
		<-prepStarted2
		if err := mgr2.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown(inflight) error: %v", err)
		}
	})

	t.Run("skip_caller_cancel_after_prep_publishes_closes_prepared_source_once", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		prepStarted := make(chan struct{})
		allowPrepFinish := make(chan struct{})
		yt2Src := &fakePlaybackTrack{name: "yt-2-cancel-race"}
		var setSourceCallsForYT2 atomic.Int32

		vt.setSourceFn = func(_ context.Context, _ snowflake.ID, _ uint64, src audio.TrackSource) error {
			if src == yt2Src {
				setSourceCallsForYT2.Add(1)
			}
			return nil
		}

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
				if spec.Source == "https://www.youtube.com/watch?v=yt2" {
					close(prepStarted)
					select {
					case <-allowPrepFinish:
						return yt2Src, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(8906)
		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{
			{Source: "https://www.youtube.com/watch?v=yt1", Metadata: audio.TrackMetadata{Provider: "youtube"}},
			{Source: "https://www.youtube.com/watch?v=yt2", Metadata: audio.TrackMetadata{Provider: "youtube"}},
		}); err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}
		<-prepStarted

		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		doneCh := gp.prepDone
		gp.mu.Unlock()

		skipCtx, skipCancel := context.WithCancel(ctx)
		var clearOnce sync.Once
		vt.clearSourceFn = func(context.Context, snowflake.ID) error {
			// Skip has claimed the in-flight prep. Finish preparation and cancel skipCtx
			// before Skip enters select, so prepDone and ctx.Done are both ready.
			clearOnce.Do(func() {
				close(allowPrepFinish)
				<-doneCh
				skipCancel()
			})
			return nil
		}

		_, next, err := mgr.Skip(skipCtx, g1)
		if !errors.Is(err, context.Canceled) || next != nil {
			t.Fatalf("Skip = (%+v, %v), want (nil, context.Canceled)", next, err)
		}
		if got := yt2Src.closeCount.Load(); got != 1 {
			t.Fatalf("yt2Src closeCount = %d, want 1", got)
		}
		if got := setSourceCallsForYT2.Load(); got != 0 {
			t.Fatalf("expected yt2Src never installed, got %d SetSourceWithID calls", got)
		}
		gp.mu.Lock()
		state := gp.prepState
		claimed := gp.prepClaimed
		res := gp.prepResult
		gp.mu.Unlock()
		if state != prepNone || claimed || res != nil {
			t.Fatalf("expected cleared prep slot, got state=%v claimed=%v res=%+v", state, claimed, res)
		}
	})
}

func TestPlaybackManagerOnStateChangedObserver(t *testing.T) {
	t.Run("all_transitions_and_outside_locks_and_coalescing", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var (
			mu     sync.Mutex
			events []PlaybackStateEvent
		)
		coalesceCh := make(chan struct{}, 1)
		var mgr *PlaybackManager

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(ev PlaybackStateEvent) {
				// Must be safe to acquire gp.mu via Snapshot inside the callback (proves no lock held).
				_ = mgr.Snapshot(ev.GuildID)
				mu.Lock()
				events = append(events, ev)
				mu.Unlock()
				// Coalescing buffered signal pattern.
				select {
				case coalesceCh <- struct{}{}:
				default:
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(9101)

		// 1. Play
		r1, err := mgr.Play(ctx, g1, TrackSpec{Source: "t1.mp3"})
		if err != nil {
			t.Fatalf("Play error: %v", err)
		}
		<-coalesceCh
		// 2. OnTrackStarted (first frame) - repeated call with same sourceGen must not duplicate.
		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		sg1 := gp.activeSourceGen
		gp.mu.Unlock()
		mgr.OnTrackStarted(g1, r1.Track.ID, sg1)
		mgr.OnTrackStarted(g1, r1.Track.ID, sg1)
		<-coalesceCh

		// 3. PlayBatch
		rBatch, err := mgr.PlayBatch(ctx, g1, []TrackSpec{{Source: "t2.mp3"}, {Source: "t3.mp3"}, {Source: "t4.mp3"}})
		if err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}
		<-coalesceCh
		// 4. Pause & Resume
		if changed, err := mgr.Pause(ctx, g1); err != nil || !changed {
			t.Fatalf("Pause = (%v, %v)", changed, err)
		}
		<-coalesceCh
		if changed, err := mgr.Resume(ctx, g1); err != nil || !changed {
			t.Fatalf("Resume = (%v, %v)", changed, err)
		}
		<-coalesceCh
		// 5. Skip
		if _, _, err := mgr.Skip(ctx, g1); err != nil {
			t.Fatalf("Skip error: %v", err)
		}
		<-coalesceCh
		// 6. OnTrackEnded -> handleTrackEnded advances to t3.mp3
		mgr.OnTrackEnded(g1, rBatch.Tracks[0].ID, voice.TrackEndEOF, nil)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			snap := mgr.Snapshot(g1)
			if snap.Current != nil && snap.Current.ID == rBatch.Tracks[1].ID {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		<-coalesceCh
		// 7. Clear remaining t4.mp3
		if cleared, err := mgr.Clear(ctx, g1); err != nil || cleared != 1 {
			t.Fatalf("Clear = (%d, %v), want (1, nil)", cleared, err)
		}
		<-coalesceCh
		// 8. Stop
		if err := mgr.Stop(ctx, g1); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		<-coalesceCh
		// 9. ForceResetGuild
		if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "t5.mp3"}); err != nil {
			t.Fatalf("Play(t5) error: %v", err)
		}
		<-coalesceCh
		if err := mgr.ForceResetGuild(ctx, g1); err != nil {
			t.Fatalf("ForceResetGuild error: %v", err)
		}
		<-coalesceCh
		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}

		mu.Lock()
		got := append([]PlaybackStateEvent(nil), events...)
		mu.Unlock()

		wantKinds := []PlaybackEventKind{
			PlaybackEventPlay,
			PlaybackEventTrackStarted,
			PlaybackEventPlayBatch,
			PlaybackEventPause,
			PlaybackEventResume,
			PlaybackEventSkip,
			PlaybackEventTrackEnded,
			PlaybackEventClear,
			PlaybackEventStop,
			PlaybackEventPlay,
			PlaybackEventForceReset,
		}
		if len(got) != len(wantKinds) {
			t.Fatalf("event count = %d, want %d; got=%+v", len(got), len(wantKinds), got)
		}
		for i, want := range wantKinds {
			if got[i].Kind != want {
				t.Fatalf("event[%d].Kind = %q, want %q (all=%+v)", i, got[i].Kind, want, got)
			}
		}
	})

	t.Run("panic_in_callback_is_recovered_and_does_not_destabilize", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var calls atomic.Int32
		done2 := make(chan struct{})
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(PlaybackStateEvent) {
				if calls.Add(1) == 2 {
					close(done2)
				}
				panic("observer boom")
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1 = snowflake.ID(9102)
		if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "p1.mp3"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		// Wait briefly for Play callback so Play and Stop don't coalesce into 1 call.
		deadline := time.Now().Add(2 * time.Second)
		for calls.Load() < 1 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if err := mgr.Stop(ctx, g1); err != nil {
			t.Fatalf("Stop error: %v", err)
		}
		select {
		case <-done2:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for second panic-recovered callback")
		}
		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("callback calls = %d, want 2", got)
		}
		if snap := mgr.Snapshot(g1); snap.State != PlaybackIdle {
			t.Fatalf("expected PlaybackIdle after Stop despite callback panic, got %+v", snap)
		}
	})

	t.Run("blocked_observer_coalesces_over_64_events_and_delivers_final_event", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		observerEntered := make(chan struct{})
		releaseObserver := make(chan struct{})
		finalPauseSeen := make(chan struct{})
		var (
			observed atomic.Int32
			mu       sync.Mutex
			seen     []PlaybackStateEvent
		)

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(ev PlaybackStateEvent) {
				n := observed.Add(1)
				mu.Lock()
				seen = append(seen, ev)
				mu.Unlock()
				if n == 1 {
					close(observerEntered)
					<-releaseObserver
					return
				}
				if ev.Kind == PlaybackEventPause && ev.State == PlaybackPaused {
					select {
					case <-finalPauseSeen:
					default:
						close(finalPauseSeen)
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		ctx := context.Background()
		const g1 = snowflake.ID(9103)
		r1, err := mgr.Play(ctx, g1, TrackSpec{Source: "b1.mp3"})
		if err != nil {
			t.Fatalf("Play error: %v", err)
		}
		<-observerEntered

		// Observer is blocked. Send >64 events (OnTrackStarted + 80 Pause/Resume + final Pause)
		// followed by no further events. Must not block AudioSender or playback ops.
		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		sg1 := gp.activeSourceGen
		gp.mu.Unlock()

		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			mgr.OnTrackStarted(g1, r1.Track.ID, sg1)
			for i := 0; i < 80; i++ {
				if _, err := mgr.Pause(ctx, g1); err != nil {
					t.Errorf("Pause(%d) error: %v", i, err)
					return
				}
				if _, err := mgr.Resume(ctx, g1); err != nil {
					t.Errorf("Resume(%d) error: %v", i, err)
					return
				}
			}
			if _, err := mgr.Pause(ctx, g1); err != nil {
				t.Errorf("final Pause error: %v", err)
			}
		}()

		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			close(releaseObserver)
			t.Fatal("blocked observer stalled AudioSender/OnTrackStarted or playback operations")
		}

		close(releaseObserver)
		select {
		case <-finalPauseSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("final Pause event was lost after >64 coalesced events")
		}
		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
		if got := observed.Load(); got != 2 {
			t.Fatalf("expected 2 coalesced callbacks (initial Play + final Pause), got %d (seen=%+v)", got, seen)
		}
	})

	t.Run("observer_reentrancy_does_not_deadlock", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		pausedDone := make(chan struct{})
		var mgr *PlaybackManager
		var pauseOnce sync.Once

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(ev PlaybackStateEvent) {
				if ev.Kind == PlaybackEventPlay {
					pauseOnce.Do(func() {
						if _, err := mgr.Pause(context.Background(), ev.GuildID); err != nil {
							t.Errorf("reentrant Pause error: %v", err)
						}
						close(pausedDone)
					})
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		const g1 = snowflake.ID(9104)
		if _, err := mgr.Play(context.Background(), g1, TrackSpec{Source: "re1.mp3"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		select {
		case <-pausedDone:
		case <-time.After(2 * time.Second):
			t.Fatal("reentrant Pause from observer timed out")
		}
		if snap := mgr.Snapshot(g1); snap.State != PlaybackPaused {
			t.Fatalf("expected PlaybackPaused after reentrant Pause, got %+v", snap)
		}
	})

	t.Run("skip_error_paths_emit_state_notifications", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		var (
			mu     sync.Mutex
			events []PlaybackStateEvent
		)
		skipCh := make(chan PlaybackStateEvent, 4)
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(ev PlaybackStateEvent) {
				mu.Lock()
				events = append(events, ev)
				mu.Unlock()
				if ev.Kind == PlaybackEventSkip {
					skipCh <- ev
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		ctx := context.Background()
		const g1 = snowflake.ID(9105)
		// 1. SetSourceWithID ErrSessionNotFound clears current -> PlaybackEventSkip(PlaybackIdle).
		if _, err := mgr.PlayBatch(ctx, g1, []TrackSpec{{Source: "s1.mp3"}, {Source: "s2.mp3"}}); err != nil {
			t.Fatalf("PlayBatch error: %v", err)
		}
		vt.mu.Lock()
		vt.setSourceErr = voice.ErrSessionNotFound
		vt.mu.Unlock()
		if _, _, err := mgr.Skip(ctx, g1); !errors.Is(err, voice.ErrSessionNotFound) {
			t.Fatalf("Skip(ErrSessionNotFound) = %v, want voice.ErrSessionNotFound", err)
		}
		skip1 := <-skipCh
		vt.mu.Lock()
		vt.setSourceErr = nil
		vt.mu.Unlock()

		// 2. Paused empty-queue Skip with SetPlaybackPaused error -> PlaybackEventSkip(PlaybackPaused).
		if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "s3.mp3"}); err != nil {
			t.Fatalf("Play(s3) error: %v", err)
		}
		if _, err := mgr.Pause(ctx, g1); err != nil {
			t.Fatalf("Pause error: %v", err)
		}
		vt.mu.Lock()
		vt.setPausedErr = errors.New("unpause failed")
		vt.mu.Unlock()
		if _, _, err := mgr.Skip(ctx, g1); err == nil {
			t.Fatal("expected Skip error when unpause fails")
		}
		skip2 := <-skipCh

		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}

		if skip1.State != PlaybackIdle || skip2.State != PlaybackPaused {
			t.Fatalf("unexpected skip error-path events: skip1=%+v skip2=%+v", skip1, skip2)
		}
	})

	t.Run("multiple_guilds_retain_independent_latest_events", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		blockFirst := make(chan struct{})
		enteredFirst := make(chan struct{})
		bothDone := make(chan struct{})
		var (
			mu     sync.Mutex
			latest = make(map[snowflake.ID]PlaybackStateEvent)
			calls  atomic.Int32
		)

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(ev PlaybackStateEvent) {
				n := calls.Add(1)
				if n == 1 {
					close(enteredFirst)
					<-blockFirst
				}
				mu.Lock()
				latest[ev.GuildID] = ev
				_, ok1 := latest[snowflake.ID(9106)]
				_, ok2 := latest[snowflake.ID(9107)]
				_, ok3 := latest[snowflake.ID(9108)]
				mu.Unlock()
				if ok1 && ok2 && ok3 {
					select {
					case <-bothDone:
					default:
						close(bothDone)
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		ctx := context.Background()
		const g1, g2, g3 = snowflake.ID(9106), snowflake.ID(9107), snowflake.ID(9108)
		if _, err := mgr.Play(ctx, g1, TrackSpec{Source: "g1.mp3"}); err != nil {
			t.Fatalf("Play(g1) error: %v", err)
		}
		<-enteredFirst

		if _, err := mgr.Play(ctx, g2, TrackSpec{Source: "g2.mp3"}); err != nil {
			t.Fatalf("Play(g2) error: %v", err)
		}
		if _, err := mgr.Pause(ctx, g2); err != nil {
			t.Fatalf("Pause(g2) error: %v", err)
		}
		if _, err := mgr.Play(ctx, g3, TrackSpec{Source: "g3.mp3"}); err != nil {
			t.Fatalf("Play(g3) error: %v", err)
		}
		if err := mgr.Stop(ctx, g3); err != nil {
			t.Fatalf("Stop(g3) error: %v", err)
		}

		close(blockFirst)
		select {
		case <-bothDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for multi-guild coalesced events")
		}

		mu.Lock()
		ev2 := latest[g2]
		ev3 := latest[g3]
		mu.Unlock()
		if ev2.Kind != PlaybackEventPause || ev2.State != PlaybackPaused {
			t.Fatalf("g2 latest = %+v, want Pause/Paused", ev2)
		}
		if ev3.Kind != PlaybackEventStop || ev3.State != PlaybackIdle {
			t.Fatalf("g3 latest = %+v, want Stop/Idle", ev3)
		}
	})

	t.Run("shutdown_with_blocked_observer_times_out_then_exits_cleanly", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		entered := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32

		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(PlaybackStateEvent) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
			},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		const g1 = snowflake.ID(9109)
		if _, err := mgr.Play(context.Background(), g1, TrackSpec{Source: "s1.mp3"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		<-entered

		shortCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		if err := mgr.Shutdown(shortCtx); !errors.Is(err, ErrPlaybackTimeout) {
			close(release)
			t.Fatalf("Shutdown(shortCtx) = %v, want ErrPlaybackTimeout", err)
		}

		// After unblocking, runObserver must exit cleanly and not invoke stale callbacks.
		close(release)
		mgr.eventWG.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected 1 callback call (no stale callbacks after Shutdown), got %d", got)
		}
	})

	t.Run("concurrent_shutdown_and_on_track_started_race_safe", func(t *testing.T) {
		vt := newFakeVoiceTarget()
		mgr, err := NewPlaybackManager(PlaybackOptions{
			Voice: vt,
			OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
				return &fakePlaybackTrack{name: spec.Source}, nil
			},
			OnStateChanged: func(PlaybackStateEvent) {},
		})
		if err != nil {
			t.Fatalf("NewPlaybackManager error: %v", err)
		}

		const g1 = snowflake.ID(9110)
		r1, err := mgr.Play(context.Background(), g1, TrackSpec{Source: "r1.mp3"})
		if err != nil {
			t.Fatalf("Play error: %v", err)
		}
		gp, _ := mgr.lookupGuild(g1)
		gp.mu.Lock()
		sg1 := gp.activeSourceGen
		gp.mu.Unlock()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				mgr.OnTrackStarted(g1, r1.Track.ID, sg1)
			}
		}()
		go func() {
			defer wg.Done()
			_ = mgr.Shutdown(context.Background())
		}()
		wg.Wait()
		mgr.eventWG.Wait()
	})
}

func TestPlaybackManagerSkipRetentionAndAck(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var nowMu sync.Mutex
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		nowFn: func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	const guildID = snowflake.ID(9201)

	// Queue 40 tracks so we can exceed maxPendingSkipsPerGuild (32).
	specs := make([]TrackSpec, 40)
	for i := range specs {
		specs[i] = TrackSpec{Source: fmt.Sprintf("t%d.mp3", i+1), DisplayName: fmt.Sprintf("Track %d", i+1)}
	}
	res, err := mgr.PlayBatch(context.Background(), guildID, specs)
	if err != nil || len(res.Tracks) != 40 {
		t.Fatalf("PlayBatch error=%v len=%d", err, len(res.Tracks))
	}

	// Start Track 1 timing and advance 12s, then pause and advance 10s (ignored), then Skip.
	gp, _ := mgr.lookupGuild(guildID)
	gp.mu.Lock()
	sg1 := gp.activeSourceGen
	gp.mu.Unlock()
	mgr.OnTrackStarted(guildID, res.Tracks[0].ID, sg1)
	advance(12 * time.Second)
	if _, err := mgr.Pause(context.Background(), guildID); err != nil {
		t.Fatalf("Pause error: %v", err)
	}
	advance(10 * time.Second)

	// Rapidly skip 35 times without calling AckSkips.
	for i := 0; i < 35; i++ {
		if _, _, err := mgr.Skip(context.Background(), guildID); err != nil {
			t.Fatalf("Skip %d error: %v", i, err)
		}
		advance(2 * time.Second)
	}

	snap := mgr.Snapshot(guildID)
	if len(snap.PendingSkips) != maxPendingSkipsPerGuild {
		t.Fatalf("len(PendingSkips) = %d, want %d", len(snap.PendingSkips), maxPendingSkipsPerGuild)
	}
	// Oldest record (Track 1) must be pinned at index 0 with its exact 12s paused elapsed time!
	if snap.PendingSkips[0].TrackID != res.Tracks[0].ID || snap.PendingSkips[0].Elapsed != 12*time.Second {
		t.Fatalf("PendingSkips[0] = %+v, want {TrackID:%d Elapsed:12s}", snap.PendingSkips[0], res.Tracks[0].ID)
	}

	// AckSkips up to Track 10 removes <= 10 and preserves 11..32.
	mgr.AckSkips(guildID, res.Tracks[9].ID)
	snapAfterAck := mgr.Snapshot(guildID)
	if len(snapAfterAck.PendingSkips) != maxPendingSkipsPerGuild-10 {
		t.Fatalf("len(PendingSkips) after Ack = %d, want %d", len(snapAfterAck.PendingSkips), maxPendingSkipsPerGuild-10)
	}
	if snapAfterAck.PendingSkips[0].TrackID != res.Tracks[10].ID {
		t.Fatalf("PendingSkips[0].TrackID = %d, want %d", snapAfterAck.PendingSkips[0].TrackID, res.Tracks[10].ID)
	}

	// ForceResetGuild clears pendingSkips.
	if err := mgr.ForceResetGuild(context.Background(), guildID); err != nil {
		t.Fatalf("ForceResetGuild error: %v", err)
	}
	if snapReset := mgr.Snapshot(guildID); len(snapReset.PendingSkips) != 0 {
		t.Fatalf("expected PendingSkips cleared on ForceResetGuild, got %+v", snapReset.PendingSkips)
	}

	// Failed SetSourceWithID rollback must NOT record a skip.
	rPlay, err := mgr.Play(context.Background(), guildID, TrackSpec{Source: "a.mp3"})
	if err != nil {
		t.Fatalf("Play a error: %v", err)
	}
	if _, err := mgr.Play(context.Background(), guildID, TrackSpec{Source: "b.mp3"}); err != nil {
		t.Fatalf("Play b error: %v", err)
	}
	vt.mu.Lock()
	vt.setSourceErr = errors.New("transient voice error")
	vt.mu.Unlock()
	if _, _, err := mgr.Skip(context.Background(), guildID); err == nil {
		t.Fatal("expected Skip error on SetSourceWithID failure")
	}
	vt.mu.Lock()
	vt.setSourceErr = nil
	vt.mu.Unlock()
	snapFail := mgr.Snapshot(guildID)
	if snapFail.Current == nil || snapFail.Current.ID != rPlay.Track.ID {
		t.Fatalf("expected rollback to Track %d, got %+v", rPlay.Track.ID, snapFail.Current)
	}
	if len(snapFail.PendingSkips) != 0 {
		t.Fatalf("failed Skip rollback must not record PendingSkips, got %+v", snapFail.PendingSkips)
	}
}

func TestPlaybackPendingStopsRetentionAckAndResetSemantics(t *testing.T) {
	nowMu := sync.Mutex{}
	now := time.Unix(1_700_000_000, 0)
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	vt := newFakeVoiceTarget()
	mgr, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		nowFn: func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	const guildID = snowflake.ID(9202)
	ctx := context.Background()

	// 1. Explicit Stop records pause-aware elapsed playback time; successive stops retain earlier records.
	var firstTrackID uint64
	for i := 0; i < 35; i++ {
		res, err := mgr.Play(ctx, guildID, TrackSpec{Source: fmt.Sprintf("stop-%d.mp3", i+1), DisplayName: fmt.Sprintf("Stop Track %d", i+1)})
		if err != nil {
			t.Fatalf("Play %d error: %v", i, err)
		}
		if i == 0 {
			firstTrackID = res.Track.ID
			gp, _ := mgr.lookupGuild(guildID)
			gp.mu.Lock()
			sg := gp.activeSourceGen
			gp.mu.Unlock()
			mgr.OnTrackStarted(guildID, res.Track.ID, sg)
			advance(14 * time.Second)
			if _, err := mgr.Pause(ctx, guildID); err != nil {
				t.Fatalf("Pause error: %v", err)
			}
			advance(9 * time.Second) // ignored while paused
		}
		if err := mgr.Stop(ctx, guildID); err != nil {
			t.Fatalf("Stop %d error: %v", i, err)
		}
	}

	snap := mgr.Snapshot(guildID)
	if len(snap.PendingStops) != maxPendingStopsPerGuild {
		t.Fatalf("len(PendingStops) = %d, want %d", len(snap.PendingStops), maxPendingStopsPerGuild)
	}
	if snap.PendingStops[0].TrackID != firstTrackID || snap.PendingStops[0].Elapsed != 14*time.Second {
		t.Fatalf("PendingStops[0] = %+v, want {TrackID:%d Elapsed:14s}", snap.PendingStops[0], firstTrackID)
	}

	// 2. Non-Stop resets (ForceResetGuild, HandleLeave, HandleExternalDisconnect) must NOT discard
	// unacknowledged stop records and must NOT record new explicit stops.
	rLeave, err := mgr.Play(ctx, guildID, TrackSpec{Source: "leave.mp3"})
	if err != nil {
		t.Fatalf("Play leave error: %v", err)
	}
	if err := mgr.HandleLeave(ctx, guildID); err != nil {
		t.Fatalf("HandleLeave error: %v", err)
	}
	rExt, err := mgr.Play(ctx, guildID, TrackSpec{Source: "ext.mp3"})
	if err != nil {
		t.Fatalf("Play ext error: %v", err)
	}
	if err := mgr.HandleExternalDisconnect(ctx, guildID); err != nil {
		t.Fatalf("HandleExternalDisconnect error: %v", err)
	}
	rForce, err := mgr.Play(ctx, guildID, TrackSpec{Source: "force.mp3"})
	if err != nil {
		t.Fatalf("Play force error: %v", err)
	}
	if err := mgr.ForceResetGuild(ctx, guildID); err != nil {
		t.Fatalf("ForceResetGuild error: %v", err)
	}

	snapAfterResets := mgr.Snapshot(guildID)
	if len(snapAfterResets.PendingStops) != maxPendingStopsPerGuild {
		t.Fatalf("resets must not discard unacknowledged PendingStops: got %d, want %d", len(snapAfterResets.PendingStops), maxPendingStopsPerGuild)
	}
	for _, rec := range snapAfterResets.PendingStops {
		if rec.TrackID == rLeave.Track.ID || rec.TrackID == rExt.Track.ID || rec.TrackID == rForce.Track.ID {
			t.Fatalf("non-Stop reset recorded unexpected stop record %+v", rec)
		}
	}

	// 3. AckStops prunes <= upToTrackID without affecting PendingSkips.
	if _, err := mgr.PlayBatch(ctx, guildID, []TrackSpec{{Source: "sk1.mp3"}, {Source: "sk2.mp3"}}); err != nil {
		t.Fatalf("PlayBatch error: %v", err)
	}
	if _, _, err := mgr.Skip(ctx, guildID); err != nil {
		t.Fatalf("Skip error: %v", err)
	}
	ackTarget := snapAfterResets.PendingStops[9].TrackID
	mgr.AckStops(guildID, ackTarget)
	snapAfterAck := mgr.Snapshot(guildID)
	if len(snapAfterAck.PendingStops) != maxPendingStopsPerGuild-10 {
		t.Fatalf("len(PendingStops) after AckStops = %d, want %d", len(snapAfterAck.PendingStops), maxPendingStopsPerGuild-10)
	}
	if len(snapAfterAck.PendingSkips) != 1 {
		t.Fatalf("AckStops must not prune PendingSkips, got %+v", snapAfterAck.PendingSkips)
	}
}
