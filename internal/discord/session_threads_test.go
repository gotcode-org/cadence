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
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
)

type fakeThreadCreateCall struct {
	parentID    snowflake.ID
	name        string
	autoArchive disgodiscord.AutoArchiveDuration
}

type fakeMsgCreateCall struct {
	channelID snowflake.ID
	msg       disgodiscord.MessageCreate
}

type fakeMsgUpdateCall struct {
	channelID snowflake.ID
	messageID snowflake.ID
	msg       disgodiscord.MessageUpdate
}

type fakeSessionThreadREST struct {
	mu              sync.Mutex
	nextID          snowflake.ID
	channels        map[snowflake.ID]disgodiscord.Channel
	getChannelCalls atomic.Int32
	threadCreates   []fakeThreadCreateCall
	msgCreates      []fakeMsgCreateCall
	msgUpdates      []fakeMsgUpdateCall
	archivedThreads []snowflake.ID

	createThreadErr error
	createMsgErrFn  func(channelID snowflake.ID, msg disgodiscord.MessageCreate, callIdx int) error
	updateMsgErrFn  func(channelID, messageID snowflake.ID, msg disgodiscord.MessageUpdate, callIdx int) error
	onUpdateMsg     func(channelID, messageID snowflake.ID, msg disgodiscord.MessageUpdate)
	onCreateThread  func(parentID snowflake.ID)
}

func newFakeSessionThreadREST() *fakeSessionThreadREST {
	return &fakeSessionThreadREST{
		nextID:   5000,
		channels: make(map[snowflake.ID]disgodiscord.Channel),
	}
}

func (f *fakeSessionThreadREST) GetChannel(_ context.Context, channelID snowflake.ID) (disgodiscord.Channel, error) {
	f.getChannelCalls.Add(1)
	f.mu.Lock()
	ch := f.channels[channelID]
	f.mu.Unlock()
	return ch, nil
}

func (f *fakeSessionThreadREST) CreateThread(_ context.Context, channelID snowflake.ID, name string, autoArchive disgodiscord.AutoArchiveDuration) (snowflake.ID, error) {
	if f.onCreateThread != nil {
		f.onCreateThread(channelID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.threadCreates = append(f.threadCreates, fakeThreadCreateCall{parentID: channelID, name: name, autoArchive: autoArchive})
	if f.createThreadErr != nil {
		return 0, f.createThreadErr
	}
	f.nextID++
	return f.nextID, nil
}

func (f *fakeSessionThreadREST) CreateMessage(_ context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) (snowflake.ID, error) {
	f.mu.Lock()
	idx := len(f.msgCreates)
	fn := f.createMsgErrFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(channelID, msg, idx); err != nil {
			return 0, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgCreates = append(f.msgCreates, fakeMsgCreateCall{channelID: channelID, msg: msg})
	f.nextID++
	return f.nextID, nil
}

func (f *fakeSessionThreadREST) UpdateMessage(_ context.Context, channelID, messageID snowflake.ID, msg disgodiscord.MessageUpdate) error {
	if f.onUpdateMsg != nil {
		f.onUpdateMsg(channelID, messageID, msg)
	}
	f.mu.Lock()
	idx := len(f.msgUpdates)
	fn := f.updateMsgErrFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(channelID, messageID, msg, idx); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.msgUpdates = append(f.msgUpdates, fakeMsgUpdateCall{channelID: channelID, messageID: messageID, msg: msg})
	f.mu.Unlock()
	return nil
}

func (f *fakeSessionThreadREST) ArchiveThread(_ context.Context, threadID snowflake.ID) error {
	f.mu.Lock()
	f.archivedThreads = append(f.archivedThreads, threadID)
	f.mu.Unlock()
	return nil
}

type fakeSessionTicker struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func newFakeSessionTicker() *fakeSessionTicker {
	return &fakeSessionTicker{ch: make(chan time.Time, 4)}
}

func (t *fakeSessionTicker) C() <-chan time.Time { return t.ch }
func (t *fakeSessionTicker) Stop()             { t.stopped.Store(true) }

func waitThreadUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal(msg)
}

func mustTextChannel(t *testing.T, id snowflake.ID) disgodiscord.GuildTextChannel {
	t.Helper()
	var ch disgodiscord.GuildTextChannel
	if err := json.Unmarshal([]byte(`{"id":"`+id.String()+`","type":0}`), &ch); err != nil {
		t.Fatalf("unmarshal GuildTextChannel: %v", err)
	}
	return ch
}

func mustGuildThread(t *testing.T, id, parentID snowflake.ID) disgodiscord.GuildThread {
	t.Helper()
	var ch disgodiscord.GuildThread
	if err := json.Unmarshal([]byte(`{"id":"`+id.String()+`","parent_id":"`+parentID.String()+`","type":11}`), &ch); err != nil {
		t.Fatalf("unmarshal GuildThread: %v", err)
	}
	return ch
}

func TestSessionThreadManagerLifecycleAndParentResolution(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID       = snowflake.ID(101)
		voiceCh1      = snowflake.ID(201)
		voiceCh2      = snowflake.ID(202)
		textParentCh  = snowflake.ID(301)
		existingThCh  = snowflake.ID(302)
		otherParentCh = snowflake.ID(303)
	)
	r.channels[textParentCh] = mustTextChannel(t, textParentCh)
	r.channels[existingThCh] = mustGuildThread(t, existingThCh, otherParentCh)

	var (
		snapMu sync.Mutex
		snap   = PlaybackSnapshot{GuildID: guildID, State: PlaybackIdle}
	)
	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:       r,
		SnapshotFn: func(snowflake.ID) PlaybackSnapshot {
			snapMu.Lock()
			defer snapMu.Unlock()
			return snap
		},
		ContextFn: func(snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: guildID, ChannelName: "lounge"}
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	// 1. Idle EnsureSession does not eagerly create a thread.
	mgr.EnsureSession(context.Background(), guildID, voiceCh1, textParentCh)
	mgr.Notify(guildID)
	time.Sleep(15 * time.Millisecond)
	r.mu.Lock()
	if len(r.threadCreates) != 0 {
		t.Fatalf("expected lazy creation (0 threads while idle), got %d", len(r.threadCreates))
	}
	r.mu.Unlock()

	// 2. Starting playback lazily creates 1 public 60m thread with approved name + 1 parent notice + 1 NP msg.
	snapMu.Lock()
	snap = PlaybackSnapshot{
		GuildID: guildID,
		State:   PlaybackPlaying,
		Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track 1", Metadata: audio.TrackMetadata{Duration: 60 * time.Second}}},
		Elapsed: 5 * time.Second,
	}
	snapMu.Unlock()
	mgr.Notify(guildID)

	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.threadCreates) == 1 && len(r.msgCreates) == 2
	}, "timed out waiting for lazy thread, parent notice, and initial NP message")

	r.mu.Lock()
	tc := r.threadCreates[0]
	if tc.parentID != textParentCh || tc.autoArchive != disgodiscord.AutoArchiveDuration1h || tc.name != "🎵 Playback — #lounge" {
		t.Fatalf("unexpected CreateThread args: %+v", tc)
	}
	thread1 := mgr.ThreadID(guildID)
	if thread1 == 0 {
		t.Fatal("expected non-zero ThreadID")
	}
	if r.msgCreates[0].channelID != textParentCh || !strings.Contains(r.msgCreates[0].msg.Content, thread1.String()) {
		t.Fatalf("expected parent notice in %d linking %d, got %+v", textParentCh, thread1, r.msgCreates[0])
	}
	if r.msgCreates[1].channelID != thread1 {
		t.Fatalf("expected NP message in thread %d, got %d", thread1, r.msgCreates[1].channelID)
	}
	r.mu.Unlock()

	// 3. Reusing the same voice session reuses the thread and edits the same NP message (no second notice or GetChannel call).
	getCallsBeforeReuse := r.getChannelCalls.Load()
	mgr.EnsureSession(context.Background(), guildID, voiceCh1, textParentCh)
	if got := r.getChannelCalls.Load(); got != getCallsBeforeReuse {
		t.Fatalf("expected EnsureSession reuse to skip GetChannel, got %d -> %d", getCallsBeforeReuse, got)
	}
	snapMu.Lock()
	snap.Elapsed = 20 * time.Second
	snapMu.Unlock()
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) == 1
	}, "timed out waiting for NP UpdateMessage")

	r.mu.Lock()
	if len(r.threadCreates) != 1 || len(r.msgCreates) != 2 {
		t.Fatalf("expected thread reuse without extra creates: threads=%d msgs=%d", len(r.threadCreates), len(r.msgCreates))
	}
	r.mu.Unlock()

	// 4. Moving to voiceCh2 archives thread1 and resolves existingThCh to otherParentCh (no nested thread).
	mgr.EnsureSession(context.Background(), guildID, voiceCh2, existingThCh)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.archivedThreads) == 1 && r.archivedThreads[0] == thread1
	}, "expected old thread archived on voice channel move")

	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.threadCreates) == 2
	}, "expected new thread created in resolved parent")

	r.mu.Lock()
	if r.threadCreates[1].parentID != otherParentCh {
		t.Fatalf("expected existing thread resolved to parent %d, got %d", otherParentCh, r.threadCreates[1].parentID)
	}
	r.mu.Unlock()
}

func TestSessionThreadManagerErrorsAndEmbedFallback(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(102)
		voiceCh  = snowflake.ID(202)
		parentCh = snowflake.ID(302)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	var step atomic.Int32
	r.updateMsgErrFn = func(_, _ snowflake.ID, msg disgodiscord.MessageUpdate, _ int) error {
		// Allow plain-text fallback retry to succeed when testing embed rejection.
		if msg.Content != nil && *msg.Content != "" {
			return nil
		}
		switch step.Add(1) {
		case 1:
			// First update: embed rejected -> plain-text fallback retry succeeds.
			return &rest.Error{
				Response: &http.Response{StatusCode: http.StatusForbidden},
				Code:     rest.JSONErrorCodeLackPermissionsToPerformAction,
				Message:  "Missing Embed Links permission",
			}
		case 2:
			// Second update: 404 Unknown Message -> recreates message in thread.
			return &rest.Error{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Code:     rest.JSONErrorCodeUnknownMessage,
				Message:  "Unknown Message",
			}
		case 3:
			// Third update: 404 Unknown Channel (thread deleted) -> disables thread, falls back to parent.
			return &rest.Error{
				Response: &http.Response{StatusCode: http.StatusNotFound},
				Code:     rest.JSONErrorCodeUnknownChannel,
				Message:  "Unknown Channel",
			}
		default:
			return nil
		}
	}

	snap := PlaybackSnapshot{
		GuildID: guildID,
		State:   PlaybackPlaying,
		Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Song A"}},
	}
	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:       r,
		SnapshotFn: func(snowflake.ID) PlaybackSnapshot { return snap },
		ContextFn:  func(snowflake.ID) PlaybackContext { return PlaybackContext{GuildID: guildID, ChannelName: "vc"} },
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	mgr.EnsureSession(context.Background(), guildID, voiceCh, parentCh)
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 2
	}, "expected thread notice + initial NP message")

	// 1. Trigger embed rejection -> fallback plain-text UpdateMessage succeeds.
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) == 1
	}, "expected plain-text fallback UpdateMessage")
	r.mu.Lock()
	if r.msgUpdates[0].msg.Content == nil || *r.msgUpdates[0].msg.Content == "" {
		t.Fatal("expected non-empty plain-text fallback content")
	}
	r.mu.Unlock()

	// 2. Trigger 404 Unknown Message -> recreates NP message in existing thread.
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 3
	}, "expected NP message recreation after 404 Unknown Message")

	// 3. Trigger 404 Unknown Channel -> clears threadID and disables thread presentation.
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		return mgr.ThreadID(guildID) == 0
	}, "expected ThreadID cleared after 404 Unknown Channel")

	// 4. Subsequent update falls back to parentCh.
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 4 && r.msgCreates[3].channelID == parentCh
	}, "expected fallback NP message posted in parentCh")
}

func TestSessionThreadManagerWorkerPeriodicCoalescingAndStaleGen(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guild1   = snowflake.ID(103)
		guild2   = snowflake.ID(104)
		voiceCh  = snowflake.ID(203)
		parent1  = snowflake.ID(303)
		parent2  = snowflake.ID(304)
	)
	r.channels[parent1] = mustTextChannel(t, parent1)
	r.channels[parent2] = mustTextChannel(t, parent2)

	var (
		tickerMu sync.Mutex
		tickers  []*fakeSessionTicker
	)
	var (
		snapMu sync.Mutex
		snaps  = map[snowflake.ID]PlaybackSnapshot{
			guild1: {GuildID: guild1, State: PlaybackPlaying, Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "T1"}}},
			guild2: {GuildID: guild2, State: PlaybackPlaying, Current: &QueueTrack{ID: 2, Spec: TrackSpec{DisplayName: "T2"}}},
		}
	)

	updateEntered := make(chan struct{})
	releaseUpdate := make(chan struct{})
	var blockOnce sync.Once
	r.onUpdateMsg = func(chID, _ snowflake.ID, _ disgodiscord.MessageUpdate) {
		if chID != parent1 {
			blockOnce.Do(func() {
				close(updateEntered)
				<-releaseUpdate
			})
		}
	}

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:           r,
		DrainTimeout: 25 * time.Millisecond,
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			snapMu.Lock()
			defer snapMu.Unlock()
			return snaps[gID]
		},
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelName: "vc"}
		},
		NewTicker: func(time.Duration) SessionTicker {
			tk := newFakeSessionTicker()
			tickerMu.Lock()
			tickers = append(tickers, tk)
			tickerMu.Unlock()
			return tk
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	mgr.EnsureSession(context.Background(), guild1, voiceCh, parent1)
	mgr.Notify(guild1)
	waitThreadUntil(t, 2*time.Second, func() bool {
		tickerMu.Lock()
		defer tickerMu.Unlock()
		return len(tickers) == 1
	}, "expected periodic ticker started while Playing")

	// Periodic tick triggers UpdateMessage, which blocks inside onUpdateMsg.
	tickerMu.Lock()
	tk1 := tickers[0]
	tickerMu.Unlock()
	tk1.ch <- time.Now()
	<-updateEntered

	// While guild1's REST update is blocked, guild2 must still progress independently!
	mgr.EnsureSession(context.Background(), guild2, voiceCh, parent2)
	mgr.Notify(guild2)
	waitThreadUntil(t, 2*time.Second, func() bool {
		return mgr.ThreadID(guild2) != 0
	}, "expected guild2 to create thread without being blocked by guild1")

	// Also send multiple coalesced notifications to guild1 while its REST call is in-flight,
	// ending with PlaybackPaused.
	snapMu.Lock()
	s1 := snaps[guild1]
	s1.State = PlaybackPaused
	snaps[guild1] = s1
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventSkip})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventPause})

	close(releaseUpdate)

	// After unblocking, guild1 processes the coalesced Pause update and stops its ticker.
	waitThreadUntil(t, 2*time.Second, func() bool {
		return tk1.stopped.Load()
	}, "expected ticker stopped when playback paused")

	// Resuming restarts a fresh periodic ticker.
	snapMu.Lock()
	s1 = snaps[guild1]
	s1.State = PlaybackPlaying
	snaps[guild1] = s1
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventResume})
	waitThreadUntil(t, 2*time.Second, func() bool {
		tickerMu.Lock()
		defer tickerMu.Unlock()
		return len(tickers) >= 3 // guild1 initial, guild2, guild1 resumed
	}, "expected ticker restarted upon Resume")

	// ArchiveSession stops worker and archives thread.
	t1 := mgr.ThreadID(guild1)
	if err := mgr.ArchiveSession(context.Background(), guild1); err != nil {
		t.Fatalf("ArchiveSession error: %v", err)
	}
	r.mu.Lock()
	archived := len(r.archivedThreads) == 1 && r.archivedThreads[0] == t1
	r.mu.Unlock()
	if !archived {
		t.Fatalf("expected thread %d archived, got %+v", t1, r.archivedThreads)
	}
}

func TestSessionThreadManagerConcurrentMoveAndShutdownRaceFree(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(105)
		parentCh = snowflake.ID(305)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:           r,
		DrainTimeout: 25 * time.Millisecond,
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			return PlaybackSnapshot{
				GuildID: gID,
				State:   PlaybackPlaying,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Race Track"}},
			}
		},
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelName: "vc"}
		},
	})

	// 1. Multiple concurrent EnsureSession calls for the same guild & voice channel
	//    plus voice-channel moves and Shutdown must be race-free with zero duplicate archives.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			vc := snowflake.ID(210 + (idx % 3))
			mgr.EnsureSession(context.Background(), guildID, vc, parentCh)
			mgr.Notify(guildID)
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = mgr.Shutdown(context.Background())
	}()
	wg.Wait()
	mgr.wg.Wait()

	// Verify no duplicate ArchiveThread calls for the same thread ID.
	r.mu.Lock()
	seen := make(map[snowflake.ID]int, len(r.archivedThreads))
	for _, id := range r.archivedThreads {
		seen[id]++
		if seen[id] > 1 {
			t.Fatalf("duplicate ArchiveThread call for thread %d: %+v", id, r.archivedThreads)
		}
	}
	r.mu.Unlock()
}

func TestSessionThreadManagerTeardownWaitsForWorkerEvenOnLifecycleCancel(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(106)
		voice1   = snowflake.ID(220)
		voice2   = snowflake.ID(221)
		parentCh = snowflake.ID(306)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	updateEntered := make(chan struct{})
	releaseUpdate := make(chan struct{})
	var blockOnce sync.Once
	r.onUpdateMsg = func(chID, _ snowflake.ID, _ disgodiscord.MessageUpdate) {
		blockOnce.Do(func() {
			close(updateEntered)
			<-releaseUpdate
		})
	}

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:           r,
		DrainTimeout: 25 * time.Millisecond,
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			return PlaybackSnapshot{
				GuildID: gID,
				State:   PlaybackPlaying,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Blocked Track"}},
			}
		},
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelName: "vc"}
		},
	})

	mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		return mgr.ThreadID(guildID) != 0
	}, "expected thread created for voice1")

	// Trigger UpdateMessage which blocks inside onUpdateMsg.
	mgr.Notify(guildID)
	<-updateEntered

	// Move to voice2 while worker1 is still blocked in REST.
	mgr.EnsureSession(context.Background(), guildID, voice2, parentCh)

	// Cancel lifecycleCtx via Shutdown with a short deadline while worker1 is still blocked.
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := mgr.Shutdown(shortCtx); err == nil {
		close(releaseUpdate)
		t.Fatal("expected Shutdown timeout while detached worker is blocked in REST")
	}

	// ArchiveThread must not have been called while worker1 is still running.
	r.mu.Lock()
	archivedWhileBlocked := len(r.archivedThreads)
	r.mu.Unlock()
	if archivedWhileBlocked != 0 {
		close(releaseUpdate)
		t.Fatalf("expected 0 archives while worker1 still blocked, got %d", archivedWhileBlocked)
	}

	// Unblock worker1; teardownDetachedSession and all workers must now exit cleanly.
	close(releaseUpdate)
	mgr.wg.Wait()
}

func TestSessionThreadManagerShutdownIndependentDrainAndExpiredCallerContext(t *testing.T) {
	t.Run("expired_caller_ctx_still_drains_context_aware_worker_and_archives", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		const (
			guildID  = snowflake.ID(107)
			voice1   = snowflake.ID(230)
			parentCh = snowflake.ID(307)
		)
		r.channels[parentCh] = mustTextChannel(t, parentCh)

		inCreate := make(chan struct{})
		releaseCreate := make(chan struct{})
		var createOnce sync.Once
		r.onUpdateMsg = func(_ snowflake.ID, _ snowflake.ID, _ disgodiscord.MessageUpdate) {
			createOnce.Do(func() {
				close(inCreate)
				<-releaseCreate
			})
		}

		mgr := NewSessionThreadManager(SessionThreadOptions{
				REST:           r,
			DrainTimeout:   2 * time.Second,
			ArchiveTimeout: time.Second,
			SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
				return PlaybackSnapshot{
					GuildID: gID,
					State:   PlaybackPlaying,
					Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track"}},
				}
			},
			ContextFn: func(gID snowflake.ID) PlaybackContext {
				return PlaybackContext{GuildID: gID, ChannelName: "vc"}
			},
		})

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.Notify(guildID)
		waitThreadUntil(t, 2*time.Second, func() bool {
			return mgr.ThreadID(guildID) != 0
		}, "expected thread created")
		threadID := mgr.ThreadID(guildID)

		mgr.Notify(guildID)
		<-inCreate

		// Release the REST call shortly after Shutdown starts, while caller ctx is ALREADY expired.
		expiredCtx, cancel := context.WithCancel(context.Background())
		cancel()

		shutDone := make(chan error, 1)
		go func() {
			shutDone <- mgr.Shutdown(expiredCtx)
		}()
		// Unblock worker REST call; independent drainCtx must wait for it and archive threadID.
		close(releaseCreate)

		if err := <-shutDone; err != nil {
			t.Fatalf("Shutdown(expiredCtx) error: %v", err)
		}
		r.mu.Lock()
		archived := len(r.archivedThreads) == 1 && r.archivedThreads[0] == threadID
		r.mu.Unlock()
		if !archived {
			t.Fatalf("expected thread %d archived despite expired caller ctx, got %+v", threadID, r.archivedThreads)
		}
	})

	t.Run("non_canceling_rest_returns_deadline_exceeded_within_drain_timeout", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		const (
			guildID  = snowflake.ID(108)
			voice1   = snowflake.ID(231)
			parentCh = snowflake.ID(308)
		)
		r.channels[parentCh] = mustTextChannel(t, parentCh)

		inUpdate := make(chan struct{})
		releaseUpdate := make(chan struct{})
		var once sync.Once
		r.onUpdateMsg = func(snowflake.ID, snowflake.ID, disgodiscord.MessageUpdate) {
			once.Do(func() {
				close(inUpdate)
				<-releaseUpdate
			})
		}

		mgr := NewSessionThreadManager(SessionThreadOptions{
			REST:           r,
			DrainTimeout: 25 * time.Millisecond,
			SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
				return PlaybackSnapshot{
					GuildID: gID,
					State:   PlaybackPlaying,
					Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track"}},
				}
			},
			ContextFn: func(gID snowflake.ID) PlaybackContext {
				return PlaybackContext{GuildID: gID, ChannelName: "vc"}
			},
		})

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.Notify(guildID)
		waitThreadUntil(t, 2*time.Second, func() bool {
			return mgr.ThreadID(guildID) != 0
		}, "expected thread created")

		mgr.Notify(guildID)
		<-inUpdate

		err := mgr.Shutdown(context.Background())
		close(releaseUpdate)
		mgr.wg.Wait()

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown(non-canceling REST) = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestSessionThreadManagerTrackByTrackLifecycle(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(109)
		voiceCh  = snowflake.ID(240)
		parentCh = snowflake.ID(309)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	var (
		snapMu sync.Mutex
		snap   = PlaybackSnapshot{
			GuildID: guildID,
			State:   PlaybackPlaying,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track 1", Metadata: audio.TrackMetadata{Duration: 60 * time.Second}}},
			Elapsed: 0,
		}
		tickerMu sync.Mutex
		tickers  []*fakeSessionTicker
		failNext atomic.Bool
	)
	r.createMsgErrFn = func(chID snowflake.ID, _ disgodiscord.MessageCreate, _ int) error {
		if chID != parentCh && failNext.CompareAndSwap(true, false) {
			return errors.New("transient create failure")
		}
		return nil
	}

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:       r,
		SnapshotFn: func(snowflake.ID) PlaybackSnapshot {
			snapMu.Lock()
			defer snapMu.Unlock()
			return snap
		},
		ContextFn: func(snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: guildID, ChannelName: "vc"}
		},
		NewTicker: func(time.Duration) SessionTicker {
			tk := newFakeSessionTicker()
			tickerMu.Lock()
			tickers = append(tickers, tk)
			tickerMu.Unlock()
			return tk
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	// 1. Track 1 creates parent notice + msg1.
	mgr.EnsureSession(context.Background(), guildID, voiceCh, parentCh)
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 2
	}, "expected parent notice + msg1 for Track 1")
	thID := mgr.ThreadID(guildID)

	// Multiple notifications for Track 1 + periodic tick must edit msg1 in place (no duplicate CreateMessage).
	snapMu.Lock()
	snap.State = PlaybackPaused
	snap.Elapsed = 10 * time.Second
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackStarted})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPause})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) >= 1
	}, "expected msg1 edited on Pause")

	snapMu.Lock()
	snap.State = PlaybackPlaying
	snap.Elapsed = 15 * time.Second
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventResume})
	waitThreadUntil(t, 2*time.Second, func() bool {
		tickerMu.Lock()
		defer tickerMu.Unlock()
		return len(tickers) >= 2
	}, "expected ticker restarted on Resume")
	tickerMu.Lock()
	tk := tickers[len(tickers)-1]
	tickerMu.Unlock()
	r.mu.Lock()
	updatesBeforeTick := len(r.msgUpdates)
	r.mu.Unlock()
	tk.ch <- time.Now()
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) >= updatesBeforeTick+1
	}, "expected msg1 edited on periodic tick")

	r.mu.Lock()
	if len(r.msgCreates) != 2 {
		t.Fatalf("expected no duplicate CreateMessage for Track 1, got %d", len(r.msgCreates))
	}
	msg1ID := r.msgUpdates[0].messageID
	updatesBeforeTrack2 := len(r.msgUpdates)
	r.mu.Unlock()

	// 2. Track 2 starts on natural completion -> finalizes msg1 to Completed once, then creates msg2.
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 2, Spec: TrackSpec{DisplayName: "Track 2", Metadata: audio.TrackMetadata{Duration: 90 * time.Second}}}
	snap.Elapsed = 0
	snapMu.Unlock()
	tk.ch <- time.Now() // Simulate ticker firing right as Track 2 starts!
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 3 && len(r.msgUpdates) == updatesBeforeTrack2+1
	}, "expected msg1 finalized to Completed and msg2 created for Track 2")

	// Subsequent tick edits msg2, never msg1.
	snapMu.Lock()
	snap.Elapsed = 15 * time.Second
	snapMu.Unlock()
	tk.ch <- time.Now()
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) >= updatesBeforeTrack2+2
	}, "expected msg2 edited on Track 2 tick")

	r.mu.Lock()
	for _, u := range r.msgUpdates[updatesBeforeTrack2+1:] {
		if u.messageID == msg1ID {
			t.Fatalf("msg1 (%d) must not be edited on Track 2 tick", msg1ID)
		}
	}
	r.mu.Unlock()

	// 3. !stop edits msg2 to Playback Stopped without archiving, and Track 3 creates fresh msg3.
	snapMu.Lock()
	snap.Current = nil
	snap.State = PlaybackIdle
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventStop})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) >= updatesBeforeTrack2+3
	}, "expected msg2 edited on !stop")

	r.mu.Lock()
	if len(r.archivedThreads) != 0 || mgr.ThreadID(guildID) != thID {
		t.Fatalf("!stop must keep thread %d open, archived=%+v", thID, r.archivedThreads)
	}
	r.mu.Unlock()

	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 3, Spec: TrackSpec{DisplayName: "Track 3", Metadata: audio.TrackMetadata{Duration: 180 * time.Second}}}
	snap.State = PlaybackPlaying
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 4
	}, "expected fresh msg3 after !stop + !play")

	// 4. Natural queue completion edits msg3 once to Completed / 100%, stops ticker, and keeps thread open.
	r.mu.Lock()
	updatesBeforeEOF := len(r.msgUpdates)
	createsBeforeEOF := len(r.msgCreates)
	r.mu.Unlock()
	tickerMu.Lock()
	tk3 := tickers[len(tickers)-1]
	tickerMu.Unlock()

	snapMu.Lock()
	snap.Current = nil
	snap.State = PlaybackIdle
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackEnded})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return tk3.stopped.Load() && len(r.msgUpdates) == updatesBeforeEOF+1
	}, "expected msg3 edited once to Completed and ticker stopped on natural queue completion")
	r.mu.Lock()
	if len(r.msgCreates) != createsBeforeEOF {
		t.Fatalf("expected no new message on natural queue completion, got %d extra creates", len(r.msgCreates)-createsBeforeEOF)
	}
	if len(r.archivedThreads) != 0 || mgr.ThreadID(guildID) != thID {
		t.Fatalf("natural completion must keep thread %d open, archived=%+v", thID, r.archivedThreads)
	}
	eofUpdate := r.msgUpdates[updatesBeforeEOF]
	eofBody, _ := json.Marshal(eofUpdate.msg)
	if !strings.Contains(string(eofBody), "Completed") || !strings.Contains(string(eofBody), "03:00 / 03:00") || !strings.Contains(string(eofBody), "100%") || !strings.Contains(string(eofBody), "-00:00") {
		t.Fatalf("expected Completed 100%% update on msg3, got %s", string(eofBody))
	}
	r.mu.Unlock()

	// 5. Transient CreateMessage failure on Track 4 retries cleanly without editing msg3.
	failNext.Store(true)
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 4, Spec: TrackSpec{DisplayName: "Track 4"}}
	snap.State = PlaybackPlaying
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		return !failNext.Load()
	}, "expected first CreateMessage attempt for Track 4 to fail")
	mgr.Notify(guildID)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 5
	}, "expected retry CreateMessage for Track 4 to succeed")
	r.mu.Lock()
	if len(r.msgUpdates) != updatesBeforeEOF+1 {
		t.Fatalf("expected msg3 untouched during Track 4 retry, got %d extra updates", len(r.msgUpdates)-(updatesBeforeEOF+1))
	}
	r.mu.Unlock()
}

func TestSessionThreadManagerNaturalCompletionEdgeCases(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(111)
		voice1   = snowflake.ID(235)
		parentCh = snowflake.ID(311)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	var (
		failCreate atomic.Bool
		failUpdate atomic.Bool
	)
	r.createMsgErrFn = func(snowflake.ID, disgodiscord.MessageCreate, int) error {
		if failCreate.Swap(false) {
			return errors.New("transient create error")
		}
		return nil
	}
	r.updateMsgErrFn = func(snowflake.ID, snowflake.ID, disgodiscord.MessageUpdate, int) error {
		if failUpdate.Swap(false) {
			return errors.New("transient update error")
		}
		return nil
	}

	var (
		snapMu sync.Mutex
		snap   = PlaybackSnapshot{
			GuildID: guildID,
			State:   PlaybackPlaying,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track 1", Metadata: audio.TrackMetadata{Duration: 60 * time.Second}}},
		}
	)

	var (
		tickerMu sync.Mutex
		tickers  []*fakeSessionTicker
	)

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:       r,
		NewTicker: func(time.Duration) SessionTicker {
			tk := &fakeSessionTicker{ch: make(chan time.Time, 4)}
			tickerMu.Lock()
			tickers = append(tickers, tk)
			tickerMu.Unlock()
			return tk
		},
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			snapMu.Lock()
			defer snapMu.Unlock()
			return snap
		},
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelName: "vc"}
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)

	var (
		createsAtCompletedUpdate int
		sawCompletedUpdate       bool
	)
	r.onUpdateMsg = func(snowflake.ID, snowflake.ID, disgodiscord.MessageUpdate) {
		r.mu.Lock()
		if !sawCompletedUpdate {
			sawCompletedUpdate = true
			createsAtCompletedUpdate = len(r.msgCreates)
		}
		r.mu.Unlock()
	}

	// 1. Queued next-track transition finalizes msg1 to Completed (100%, 01:00 / 01:00, -00:00)
	//    before creating msg2, and subsequent ticks only edit msg2.
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 2
	}, "expected msg1 created")

	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 2, Spec: TrackSpec{DisplayName: "Track 2", Metadata: audio.TrackMetadata{Duration: 120 * time.Second}}}
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackEnded})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 3 && len(r.msgUpdates) == 1
	}, "expected msg1 finalized to Completed and msg2 created on queued transition")
	r.mu.Lock()
	if !sawCompletedUpdate || createsAtCompletedUpdate != 2 {
		t.Fatalf("expected msg1 finalized before msg2 creation (createsAtUpdate=%d, saw=%v)", createsAtCompletedUpdate, sawCompletedUpdate)
	}
	msg1ID := r.msgUpdates[0].messageID
	uBody, _ := json.Marshal(r.msgUpdates[0].msg)
	if !strings.Contains(string(uBody), "Completed") || !strings.Contains(string(uBody), "01:00 / 01:00") || !strings.Contains(string(uBody), "100%") || !strings.Contains(string(uBody), "-00:00") {
		t.Fatalf("expected Completed 100%% update on msg1, got %s", string(uBody))
	}
	r.mu.Unlock()

	// Ticker update on Track 2 edits msg2, never msg1.
	tickerMu.Lock()
	tk2 := tickers[len(tickers)-1]
	tickerMu.Unlock()
	snapMu.Lock()
	snap.Elapsed = 15 * time.Second
	snapMu.Unlock()
	tk2.ch <- time.Now()
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) == 2
	}, "expected msg2 edited on Track 2 tick")
	r.mu.Lock()
	if r.msgUpdates[1].messageID == msg1ID {
		t.Fatalf("Track 2 tick edited old msg1 (%d)", msg1ID)
	}
	r.mu.Unlock()

	// 1b. Failed Completed UpdateMessage on queued transition detaches msg2 and still creates Track 2b.
	failUpdate.Store(true)
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 20, Spec: TrackSpec{DisplayName: "Track 2b", Metadata: audio.TrackMetadata{Duration: 90 * time.Second}}}
	snap.Elapsed = 0
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackEnded})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return !failUpdate.Load() && len(r.msgCreates) == 4
	}, "expected Track 2b created despite failed Completed UpdateMessage on msg2")

	// 2. Final Completed UpdateMessage failure detaches state cleanly and subsequent Track 3 creates msg3.
	failUpdate.Store(true)
	snapMu.Lock()
	snap.Current = nil
	snap.State = PlaybackIdle
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackEnded})
	waitThreadUntil(t, 2*time.Second, func() bool {
		return !failUpdate.Load()
	}, "expected final Completed UpdateMessage attempt")

	// Extra Notify while idle must not retry Completed UpdateMessage.
	mgr.Notify(guildID)
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 3, Spec: TrackSpec{DisplayName: "Track 3"}}
	snap.State = PlaybackPlaying
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 5
	}, "expected fresh msg3 after failed Completed UpdateMessage")

	// 3. Failed CreateMessage for Track 4 followed by natural completion does not create or edit a message.
	failCreate.Store(true)
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 4, Spec: TrackSpec{DisplayName: "Track 4"}}
	snap.State = PlaybackPlaying
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		return !failCreate.Load()
	}, "expected Track 4 CreateMessage to fail")

	r.mu.Lock()
	createsBeforeEmptyEOF := len(r.msgCreates)
	updatesBeforeEmptyEOF := len(r.msgUpdates)
	r.mu.Unlock()
	tickerMu.Lock()
	tk3 := tickers[len(tickers)-1]
	tickerMu.Unlock()

	snapMu.Lock()
	snap.Current = nil
	snap.State = PlaybackIdle
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventTrackEnded})
	waitThreadUntil(t, 2*time.Second, func() bool {
		return tk3.stopped.Load()
	}, "expected ticker stopped on natural completion after failed CreateMessage")

	// Subsequent Track 5 creates a fresh message cleanly.
	snapMu.Lock()
	snap.Current = &QueueTrack{ID: 5, Spec: TrackSpec{DisplayName: "Track 5"}}
	snap.State = PlaybackPlaying
	snapMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == createsBeforeEmptyEOF+1
	}, "expected Track 5 message created cleanly")
	r.mu.Lock()
	if len(r.msgUpdates) != updatesBeforeEmptyEOF {
		t.Fatalf("expected no UpdateMessage after failed CreateMessage + natural completion, got %d", len(r.msgUpdates)-updatesBeforeEmptyEOF)
	}
	r.mu.Unlock()
}

func TestSessionThreadManagerSkippedPresentation(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guild1   = snowflake.ID(120)
		guild2   = snowflake.ID(121)
		voice1   = snowflake.ID(240)
		voice2   = snowflake.ID(241)
		parent1  = snowflake.ID(320)
		parent2  = snowflake.ID(321)
	)
	r.channels[parent1] = mustTextChannel(t, parent1)
	r.channels[parent2] = mustTextChannel(t, parent2)

	var failUpdate atomic.Bool
	r.updateMsgErrFn = func(snowflake.ID, snowflake.ID, disgodiscord.MessageUpdate, int) error {
		if failUpdate.Swap(false) {
			return &rest.Error{Response: &http.Response{StatusCode: http.StatusNotFound}, Code: rest.JSONErrorCodeUnknownMessage}
		}
		return nil
	}

	type guildState struct {
		snap PlaybackSnapshot
	}
	var (
		stateMu sync.Mutex
		states  = map[snowflake.ID]*guildState{
			guild1: {snap: PlaybackSnapshot{
				GuildID: guild1,
				State:   PlaybackPlaying,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track 1", Metadata: audio.TrackMetadata{Title: "Track 1", Duration: 180 * time.Second}}},
				Elapsed: 45 * time.Second,
			}},
			guild2: {snap: PlaybackSnapshot{
				GuildID: guild2,
				State:   PlaybackPlaying,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "G2 Track 1", Metadata: audio.TrackMetadata{Title: "G2 Track 1", Duration: 120 * time.Second}}},
				Elapsed: 30 * time.Second,
			}},
		}
	)

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:       r,
		NewTicker: func(time.Duration) SessionTicker {
			return &fakeSessionTicker{ch: make(chan time.Time, 8)}
		},
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			stateMu.Lock()
			defer stateMu.Unlock()
			st := states[gID]
			if st == nil {
				return PlaybackSnapshot{GuildID: gID, State: PlaybackIdle}
			}
			cp := st.snap
			if len(st.snap.PendingSkips) > 0 {
				cp.PendingSkips = append([]SkippedTrackRecord(nil), st.snap.PendingSkips...)
			}
			return cp
		},
		AckSkipsFn: func(gID snowflake.ID, upTo uint64) {
			stateMu.Lock()
			if st := states[gID]; st != nil && len(st.snap.PendingSkips) > 0 {
				n := 0
				for _, rec := range st.snap.PendingSkips {
					if rec.TrackID > upTo {
						st.snap.PendingSkips[n] = rec
						n++
					}
				}
				st.snap.PendingSkips = st.snap.PendingSkips[:n]
			}
			stateMu.Unlock()
		},
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelName: "vc"}
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	mgr.EnsureSession(context.Background(), guild1, voice1, parent1)
	mgr.EnsureSession(context.Background(), guild2, voice2, parent2)

	// 1. Create msg1 for guild1 Track 1 and msgG2 for guild2 Track 1.
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventPlay, TrackID: 1})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild2, Kind: PlaybackEventPlay, TrackID: 1})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) >= 4 // 2 parent notices + 2 track messages
	}, "expected initial messages for guild1 and guild2")

	// 2. Rapid >32 consecutive skips on guild1 (Track 1 -> Track 36) before worker wakes; guild2 also skips concurrently.
	stateMu.Lock()
	for id := uint64(1); id <= 35; id++ {
		if len(states[guild1].snap.PendingSkips) < maxPendingSkipsPerGuild {
			states[guild1].snap.PendingSkips = append(states[guild1].snap.PendingSkips, SkippedTrackRecord{
				TrackID: id,
				Elapsed: time.Duration(45+id) * time.Second,
			})
		}
	}
	states[guild1].snap.Current = &QueueTrack{ID: 36, Spec: TrackSpec{DisplayName: "Track 36", Metadata: audio.TrackMetadata{Title: "Track 36", Duration: 200 * time.Second}}}
	states[guild1].snap.Elapsed = 0

	states[guild2].snap.PendingSkips = append(states[guild2].snap.PendingSkips, SkippedTrackRecord{TrackID: 1, Elapsed: 30 * time.Second})
	states[guild2].snap.Current = nil
	states[guild2].snap.State = PlaybackIdle
	stateMu.Unlock()

	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventSkip, TrackID: 36})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild2, Kind: PlaybackEventSkip})

	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgUpdates) >= 2 && len(r.msgCreates) >= 5
	}, "expected Skipped updates for guild1 & guild2 and Track 36 creation")

	r.mu.Lock()
	var sawG1Skipped, sawG2Skipped bool
	for _, u := range r.msgUpdates {
		b, _ := json.Marshal(u.msg)
		s := string(b)
		if strings.Contains(s, "Track 1") && !strings.Contains(s, "G2 Track 1") && strings.Contains(s, "Skipped") && strings.Contains(s, "00:46 / 03:00") {
			sawG1Skipped = true
		}
		if strings.Contains(s, "G2 Track 1") && strings.Contains(s, "Skipped") && strings.Contains(s, "00:30 / 02:00") {
			sawG2Skipped = true
		}
		if strings.Contains(s, "100%") || strings.Contains(s, "-00:00") {
			t.Fatalf("Skipped update must not contain 100%% or -00:00: %s", s)
		}
	}
	if !sawG1Skipped || !sawG2Skipped {
		t.Fatalf("missing Skipped updates: g1=%v g2=%v", sawG1Skipped, sawG2Skipped)
	}
	if len(r.msgCreates) != 5 {
		t.Fatalf("expected exactly 5 CreateMessages (no retroactive 2..35), got %d", len(r.msgCreates))
	}
	r.mu.Unlock()

	stateMu.Lock()
	if len(states[guild1].snap.PendingSkips) != 0 || len(states[guild2].snap.PendingSkips) != 0 {
		t.Fatalf("expected PendingSkips acknowledged for both guilds, got g1=%+v g2=%+v", states[guild1].snap.PendingSkips, states[guild2].snap.PendingSkips)
	}
	stateMu.Unlock()

	// 3. 404 Unknown Message on Skipped update detaches Track 36 and still creates Track 37.
	failUpdate.Store(true)
	stateMu.Lock()
	states[guild1].snap.PendingSkips = append(states[guild1].snap.PendingSkips, SkippedTrackRecord{TrackID: 36, Elapsed: 15 * time.Second})
	states[guild1].snap.Current = &QueueTrack{ID: 37, Spec: TrackSpec{DisplayName: "Track 37"}}
	stateMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventSkip, TrackID: 37})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 6 && !failUpdate.Load()
	}, "expected Track 37 created after 404 on Track 36 Skipped update")

	// Verify AckSkips ran before/with Track 37 and cleared Track 36.
	stateMu.Lock()
	if len(states[guild1].snap.PendingSkips) != 0 {
		t.Fatalf("expected Track 36 skip acknowledged after 404, got %+v", states[guild1].snap.PendingSkips)
	}
	stateMu.Unlock()

	// 4. Final-track skip on guild1 (empty queue) updates Track 37 to Skipped and leaves thread open.
	stateMu.Lock()
	states[guild1].snap.PendingSkips = append(states[guild1].snap.PendingSkips, SkippedTrackRecord{TrackID: 37, Elapsed: 12 * time.Second})
	states[guild1].snap.Current = nil
	states[guild1].snap.State = PlaybackIdle
	stateMu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guild1, Kind: PlaybackEventSkip})
	waitThreadUntil(t, 2*time.Second, func() bool {
		stateMu.Lock()
		defer stateMu.Unlock()
		return len(states[guild1].snap.PendingSkips) == 0
	}, "expected final-track skip acknowledged")
	if mgr.ThreadID(guild1) == 0 {
		t.Fatal("expected guild1 thread to remain open after final-track skip")
	}
}

func TestSessionThreadManagerCoalescedStopPlayIntegration(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(8801)
		voiceCh  = snowflake.ID(8802)
		parentCh = snowflake.ID(8803)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	vt := &fakeThreadIntegrationVoiceTarget{}
	var (
		pb           *PlaybackManager
		mgr          *SessionThreadManager
		blockNextObs atomic.Bool
		inObserverCh = make(chan struct{}, 4)
		releaseObsCh = make(chan struct{})
	)

	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		OnStateChanged: func(ev PlaybackStateEvent) {
			if blockNextObs.CompareAndSwap(true, false) {
				inObserverCh <- struct{}{}
				<-releaseObsCh
			}
			if mgr != nil {
				mgr.NotifyEvent(ev)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()

	mgr = NewSessionThreadManager(SessionThreadOptions{
		REST:           r,
		SnapshotFn:     pb.Snapshot,
		AckSkipsFn:     pb.AckSkips,
		AckStopsFn:     pb.AckStops,
		UpdateInterval: time.Hour,
		ContextFn: func(gID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: gID, ChannelID: voiceCh, ChannelName: "music-vc"}
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	ctx := context.Background()
	mgr.EnsureSession(ctx, guildID, voiceCh, parentCh)

	// 1. Play Track 1 and wait for its Now Playing message (msgCreates[1], after parent notice).
	res1, err := pb.Play(ctx, guildID, TrackSpec{
		Source:      "track1.mp3",
		DisplayName: "Track 1",
		Metadata:    audio.TrackMetadata{Title: "Track 1", Artist: "Artist 1", Duration: 180 * time.Second},
	})
	if err != nil {
		t.Fatalf("Play Track 1 error: %v", err)
	}
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 2
	}, "expected Track 1 Now Playing message")

	// Gate PlaybackManager.runObserver deterministically on Pause so Stop -> Play coalesce in latestEvents.
	blockNextObs.Store(true)
	if _, err := pb.Pause(ctx, guildID); err != nil {
		t.Fatalf("Pause error: %v", err)
	}
	<-inObserverCh

	if err := pb.Stop(ctx, guildID); err != nil {
		t.Fatalf("Stop error: %v", err)
	}
	if _, err := pb.Play(ctx, guildID, TrackSpec{
		Source:      "track2.mp3",
		DisplayName: "Track 2",
		Metadata:    audio.TrackMetadata{Title: "Track 2", Duration: 200 * time.Second},
	}); err != nil {
		t.Fatalf("Play Track 2 error: %v", err)
	}
	close(releaseObsCh)

	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 3 && len(r.msgUpdates) >= 1
	}, "expected Track 1 finalized and Track 2 created after coalesced Stop -> Play")

	lastUpdateWithTitle := func(title string) string {
		r.mu.Lock()
		defer r.mu.Unlock()
		for i := len(r.msgUpdates) - 1; i >= 0; i-- {
			b, _ := json.Marshal(r.msgUpdates[i].msg)
			s := string(b)
			if strings.Contains(s, title) {
				return s
			}
		}
		return ""
	}

	stopBody := lastUpdateWithTitle("Track 1")
	if !strings.Contains(stopBody, "Track 1") || !strings.Contains(stopBody, "Stopped") {
		t.Fatalf("expected Track 1 finalized as Stopped, got %s", stopBody)
	}
	if strings.Contains(stopBody, "Completed") || strings.Contains(stopBody, "100%") {
		t.Fatalf("stopped Track 1 must not show Completed or 100%%, got %s", stopBody)
	}
	if snap := pb.Snapshot(guildID); len(snap.PendingStops) != 0 {
		t.Fatalf("expected PendingStops acknowledged after Track 2 start, got %+v", snap.PendingStops)
	}
	_ = res1

	// 2. ForceResetGuild -> Play must NOT classify Track 2 as explicit Stop.
	if err := pb.ForceResetGuild(ctx, guildID); err != nil {
		t.Fatalf("ForceResetGuild error: %v", err)
	}
	if _, err := pb.Play(ctx, guildID, TrackSpec{
		Source:      "track3.mp3",
		DisplayName: "Track 3",
		Metadata:    audio.TrackMetadata{Title: "Track 3", Duration: 120 * time.Second},
	}); err != nil {
		t.Fatalf("Play Track 3 error: %v", err)
	}
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 4
	}, "expected Track 3 created after ForceResetGuild -> Play")

	forceBody := lastUpdateWithTitle("Track 2")
	if strings.Contains(forceBody, "Stopped") || !strings.Contains(forceBody, "Completed") {
		t.Fatalf("ForceResetGuild -> Play should not classify Track 2 as Stopped, got %s", forceBody)
	}

	// 3. Natural completion -> Track 4, and Explicit Skip -> Track 5.
	if _, err := pb.Play(ctx, guildID, TrackSpec{
		Source:      "track4.mp3",
		DisplayName: "Track 4",
		Metadata:    audio.TrackMetadata{Title: "Track 4", Duration: 90 * time.Second},
	}); err != nil {
		t.Fatalf("Play Track 4 error: %v", err)
	}
	if _, err := pb.Play(ctx, guildID, TrackSpec{
		Source:      "track5.mp3",
		DisplayName: "Track 5",
		Metadata:    audio.TrackMetadata{Title: "Track 5", Duration: 90 * time.Second},
	}); err != nil {
		t.Fatalf("Play Track 5 error: %v", err)
	}
	snap3 := pb.Snapshot(guildID)
	pb.OnTrackEnded(guildID, snap3.Current.ID, 0, nil)
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 5
	}, "expected Track 4 created after natural completion")

	natBody := lastUpdateWithTitle("Track 3")
	if !strings.Contains(natBody, "Track 3") || !strings.Contains(natBody, "Completed") {
		t.Fatalf("expected Track 3 finalized as Completed, got %s", natBody)
	}

	if _, _, err := pb.Skip(ctx, guildID); err != nil {
		t.Fatalf("Skip error: %v", err)
	}
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 6
	}, "expected Track 5 created after Skip")

	skipBody := lastUpdateWithTitle("Track 4")
	if !strings.Contains(skipBody, "Track 4") || !strings.Contains(skipBody, "Skipped") {
		t.Fatalf("expected Track 4 finalized as Skipped, got %s", skipBody)
	}
}

func TestSessionThreadManagerStopCoalescingAndFailureModes(t *testing.T) {
	r := newFakeSessionThreadREST()
	const (
		guildID  = snowflake.ID(8901)
		voiceCh  = snowflake.ID(8902)
		parentCh = snowflake.ID(8903)
	)
	r.channels[parentCh] = mustTextChannel(t, parentCh)

	var (
		mu         sync.Mutex
		snap       = PlaybackSnapshot{GuildID: guildID, State: PlaybackIdle}
		failUpdate atomic.Bool
		gateUpdate atomic.Bool
		inUpdateCh = make(chan struct{}, 2)
		relUpdate  = make(chan struct{})
	)
	r.onUpdateMsg = func(_, _ snowflake.ID, _ disgodiscord.MessageUpdate) {
		if gateUpdate.CompareAndSwap(true, false) {
			inUpdateCh <- struct{}{}
			<-relUpdate
		}
	}
	r.updateMsgErrFn = func(_, _ snowflake.ID, _ disgodiscord.MessageUpdate, _ int) error {
		if failUpdate.CompareAndSwap(true, false) {
			return errors.New("transient 500")
		}
		return nil
	}

	mgr := NewSessionThreadManager(SessionThreadOptions{
		REST:           r,
		UpdateInterval: time.Hour,
		SnapshotFn: func(gID snowflake.ID) PlaybackSnapshot {
			mu.Lock()
			defer mu.Unlock()
			cp := snap
			cp.PendingSkips = append([]SkippedTrackRecord(nil), snap.PendingSkips...)
			cp.PendingStops = append([]StoppedTrackRecord(nil), snap.PendingStops...)
			return cp
		},
		AckSkipsFn: func(_ snowflake.ID, upTo uint64) {
			mu.Lock()
			defer mu.Unlock()
			n := 0
			for _, rec := range snap.PendingSkips {
				if rec.TrackID > upTo {
					snap.PendingSkips[n] = rec
					n++
				}
			}
			snap.PendingSkips = snap.PendingSkips[:n]
		},
		AckStopsFn: func(_ snowflake.ID, upTo uint64) {
			mu.Lock()
			defer mu.Unlock()
			n := 0
			for _, rec := range snap.PendingStops {
				if rec.TrackID > upTo {
					snap.PendingStops[n] = rec
					n++
				}
			}
			snap.PendingStops = snap.PendingStops[:n]
		},
	})
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	mgr.EnsureSession(context.Background(), guildID, voiceCh, parentCh)

	// 1. Track 1 starts.
	mu.Lock()
	snap.State = PlaybackPlaying
	snap.Current = &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Track 1", Metadata: audio.TrackMetadata{Title: "Track 1", Duration: 180 * time.Second}}}
	mu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 2
	}, "expected Track 1 message created")

	// 2. Coalesced Stop -> Play before session worker wakes (Layer 2).
	gateUpdate.Store(true)
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPause})
	<-inUpdateCh

	mu.Lock()
	snap.Current = &QueueTrack{ID: 2, Spec: TrackSpec{DisplayName: "Track 2", Metadata: audio.TrackMetadata{Title: "Track 2", Duration: 200 * time.Second}}}
	snap.PendingStops = append(snap.PendingStops, StoppedTrackRecord{TrackID: 1, Elapsed: 45 * time.Second})
	mu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventStop})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 2})
	close(relUpdate)

	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 3 && len(r.msgUpdates) == 2
	}, "expected Track 1 finalized as Stopped and Track 2 created")

	r.mu.Lock()
	uBody, _ := json.Marshal(r.msgUpdates[1].msg)
	r.mu.Unlock()
	if !strings.Contains(string(uBody), "Track 1") || !strings.Contains(string(uBody), "Stopped") || !strings.Contains(string(uBody), "00:45 / 03:00") {
		t.Fatalf("expected Track 1 Stopped at 00:45 / 03:00, got %s", string(uBody))
	}
	if strings.Contains(string(uBody), "Completed") || strings.Contains(string(uBody), "100%") {
		t.Fatalf("stopped Track 1 must not show Completed or 100%%, got %s", string(uBody))
	}

	// 3. Multiple coalesced transitions (Stop -> Play -> Skip -> Play) + message-edit failure on Track 2.
	failUpdate.Store(true)
	mu.Lock()
	snap.PendingStops = append(snap.PendingStops, StoppedTrackRecord{TrackID: 2, Elapsed: 20 * time.Second})
	snap.PendingSkips = append(snap.PendingSkips, SkippedTrackRecord{TrackID: 3, Elapsed: 5 * time.Second})
	snap.Current = &QueueTrack{ID: 4, Spec: TrackSpec{DisplayName: "Track 4"}}
	mu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventStop})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 3})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventSkip, TrackID: 4})
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 4})

	waitThreadUntil(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.msgCreates) == 4 && !failUpdate.Load()
	}, "expected Track 4 created even when Track 2 Stopped update failed")

	mu.Lock()
	if len(snap.PendingStops) != 0 || len(snap.PendingSkips) != 0 {
		t.Fatalf("expected PendingStops and PendingSkips acknowledged after Track 4, got stops=%+v skips=%+v", snap.PendingStops, snap.PendingSkips)
	}
	mu.Unlock()

	// 4. Stop with no subsequent Play retains Track 4 metadata and acknowledges PendingStops.
	mu.Lock()
	snap.PendingStops = append(snap.PendingStops, StoppedTrackRecord{TrackID: 4, Elapsed: 10 * time.Second})
	snap.Current = nil
	snap.State = PlaybackIdle
	mu.Unlock()
	mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventStop})
	waitThreadUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(snap.PendingStops) == 0
	}, "expected final-track stop acknowledged")

	r.mu.Lock()
	idleStopBody, _ := json.Marshal(r.msgUpdates[len(r.msgUpdates)-1].msg)
	r.mu.Unlock()
	if !strings.Contains(string(idleStopBody), "Track 4") || !strings.Contains(string(idleStopBody), "Stopped") {
		t.Fatalf("expected idle stop to retain Track 4 and show Stopped, got %s", string(idleStopBody))
	}
}

type fakeThreadIntegrationVoiceTarget struct{}

func (f *fakeThreadIntegrationVoiceTarget) SetSourceWithID(context.Context, snowflake.ID, uint64, audio.TrackSource) error {
	return nil
}

func (f *fakeThreadIntegrationVoiceTarget) ClearSource(context.Context, snowflake.ID) error {
	return nil
}

func (f *fakeThreadIntegrationVoiceTarget) SetPlaybackPaused(context.Context, snowflake.ID, bool) error {
	return nil
}

func TestSessionThreadManagerFinalizeBeforeArchival(t *testing.T) {
	const (
		guildID  = snowflake.ID(9401)
		voice1   = snowflake.ID(9402)
		voice2   = snowflake.ID(9403)
		parentCh = snowflake.ID(9404)
	)

	// 1. ArchiveSession (manual !leave / disconnect) updates active message to Session ended before archiving,
	// preserves track title and elapsed progress, avoids Completed/100%, and repeated calls are idempotent.
	t.Run("ArchiveSessionAndIdempotency", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)

		var (
			mu   sync.Mutex
			snap = PlaybackSnapshot{
				GuildID: guildID,
				State:   PlaybackPlaying,
				Elapsed: 45 * time.Second,
				Current: &QueueTrack{
					ID: 1,
					Spec: TrackSpec{
						DisplayName: "Active Track",
						Metadata: audio.TrackMetadata{
							Title:      "Active Track",
							Duration:   180 * time.Second,
							ArtworkURL: "https://cdn.example.com/a.png",
						},
					},
				},
			}
		)

		mgr := NewSessionThreadManager(SessionThreadOptions{
			REST:           r,
			UpdateInterval: time.Hour,
			SnapshotFn: func(snowflake.ID) PlaybackSnapshot {
				mu.Lock()
				defer mu.Unlock()
				return snap
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgCreates) == 2
		}, "expected initial Now Playing message")

		updatesBefore := 0
		r.mu.Lock()
		updatesBefore = len(r.msgUpdates)
		r.mu.Unlock()

		if err := mgr.ArchiveSession(context.Background(), guildID); err != nil {
			t.Fatalf("ArchiveSession error: %v", err)
		}
		if err := mgr.ArchiveSession(context.Background(), guildID); err != nil {
			t.Fatalf("repeated ArchiveSession error: %v", err)
		}

		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.archivedThreads) != 1 {
			t.Fatalf("archivedThreads = %d, want 1", len(r.archivedThreads))
		}
		if len(r.msgUpdates) != updatesBefore+1 {
			t.Fatalf("msgUpdates = %d, want %d", len(r.msgUpdates), updatesBefore+1)
		}
		body, _ := json.Marshal(r.msgUpdates[updatesBefore].msg)
		s := string(body)
		if !strings.Contains(s, "Active Track") || !strings.Contains(s, "Session ended") || !strings.Contains(s, "00:45 / 03:00") {
			t.Fatalf("expected Session ended with preserved title/elapsed, got %s", s)
		}
		if strings.Contains(s, "Completed") || strings.Contains(s, "100%") {
			t.Fatalf("Session ended must not show Completed or 100%%, got %s", s)
		}
	})

	// 2. Voice-channel move (teardownDetachedSession) finalizes old session message before archiving old thread.
	t.Run("VoiceChannelMove", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)
		snap := PlaybackSnapshot{
			GuildID: guildID,
			State:   PlaybackPlaying,
			Elapsed: 20 * time.Second,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Move Track", Metadata: audio.TrackMetadata{Title: "Move Track", Duration: 100 * time.Second}}},
		}
		mgr := NewSessionThreadManager(SessionThreadOptions{
			REST:           r,
			UpdateInterval: time.Hour,
			SnapshotFn:     func(snowflake.ID) PlaybackSnapshot { return snap },
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgCreates) == 2
		}, "expected Move Track message created")
		th1 := mgr.ThreadID(guildID)

		mgr.EnsureSession(context.Background(), guildID, voice2, parentCh)
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.archivedThreads) == 1 && len(r.msgUpdates) == 1
		}, "expected old thread finalized and archived on channel move")

		r.mu.Lock()
		defer r.mu.Unlock()
		if r.archivedThreads[0] != th1 {
			t.Fatalf("archived thread = %d, want %d", r.archivedThreads[0], th1)
		}
		body, _ := json.Marshal(r.msgUpdates[0].msg)
		if !strings.Contains(string(body), "Move Track") || !strings.Contains(string(body), "Session ended") {
			t.Fatalf("expected Move Track finalized as Session ended, got %s", string(body))
		}
	})

	// 3. Shutdown with expired caller context still finalizes and archives active threads.
	t.Run("ShutdownExpiredCallerContext", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)
		snap := PlaybackSnapshot{
			GuildID: guildID,
			State:   PlaybackPlaying,
			Elapsed: 30 * time.Second,
			Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Shutdown Track", Metadata: audio.TrackMetadata{Title: "Shutdown Track", Duration: 120 * time.Second}}},
		}
		mgr := NewSessionThreadManager(SessionThreadOptions{
			REST:           r,
			UpdateInterval: time.Hour,
			ArchiveTimeout: time.Second,
			SnapshotFn:     func(snowflake.ID) PlaybackSnapshot { return snap },
		})

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgCreates) == 2
		}, "expected Shutdown Track message created")

		expiredCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.Shutdown(expiredCtx); err != nil {
			t.Fatalf("Shutdown(expired) error: %v", err)
		}

		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.archivedThreads) != 1 || len(r.msgUpdates) != 1 {
			t.Fatalf("expected 1 finalized update and 1 archive on expired Shutdown, got updates=%d archives=%d", len(r.msgUpdates), len(r.archivedThreads))
		}
		body, _ := json.Marshal(r.msgUpdates[0].msg)
		if !strings.Contains(string(body), "Shutdown Track") || !strings.Contains(string(body), "Session ended") {
			t.Fatalf("expected Shutdown Track finalized as Session ended, got %s", string(body))
		}
	})

	// 4. Discord 404, 403, and transient 500 during final UpdateMessage must still archive the thread.
	t.Run("FinalUpdateRESTFailuresStillArchive", func(t *testing.T) {
		errs := []error{
			&rest.Error{Response: &http.Response{StatusCode: http.StatusNotFound}, Code: rest.JSONErrorCodeUnknownMessage},
			&rest.Error{Response: &http.Response{StatusCode: http.StatusForbidden}, Code: rest.JSONErrorCodeMissingAccess},
			errors.New("transient 500"),
		}
		for i, simErr := range errs {
			r := newFakeSessionThreadREST()
			r.channels[parentCh] = mustTextChannel(t, parentCh)
			r.updateMsgErrFn = func(_, _ snowflake.ID, _ disgodiscord.MessageUpdate, _ int) error {
				return simErr
			}
			snap := PlaybackSnapshot{
				GuildID: guildID,
				State:   PlaybackPlaying,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Err Track"}},
			}
			mgr := NewSessionThreadManager(SessionThreadOptions{
				REST:           r,
				UpdateInterval: time.Hour,
				SnapshotFn:     func(snowflake.ID) PlaybackSnapshot { return snap },
			})
			mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
			mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
			waitThreadUntil(t, 2*time.Second, func() bool {
				r.mu.Lock()
				defer r.mu.Unlock()
				return len(r.msgCreates) == 2
			}, "expected message created")

			if err := mgr.ArchiveSession(context.Background(), guildID); err != nil {
				t.Fatalf("case %d: ArchiveSession returned unexpected error: %v", i, err)
			}
			r.mu.Lock()
			archived := len(r.archivedThreads)
			r.mu.Unlock()
			if archived != 1 {
				t.Fatalf("case %d: expected ArchiveThread even when UpdateMessage failed, got %d", i, archived)
			}
			_ = mgr.Shutdown(context.Background())
		}
	})

	// 5. Concurrent termination & track transition must not edit a newer session's message.
	t.Run("ConcurrentTerminationAndNewSessionIsolation", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)

		var (
			gateUpdate atomic.Bool
			inUpdateCh = make(chan struct{}, 2)
			relUpdate  = make(chan struct{})
			mu         sync.Mutex
			snap       = PlaybackSnapshot{
				GuildID: guildID,
				State:   PlaybackPlaying,
				Elapsed: 10 * time.Second,
				Current: &QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Old Track", Metadata: audio.TrackMetadata{Title: "Old Track", Duration: 100 * time.Second}}},
			}
		)
		r.onUpdateMsg = func(_, _ snowflake.ID, _ disgodiscord.MessageUpdate) {
			if gateUpdate.CompareAndSwap(true, false) {
				inUpdateCh <- struct{}{}
				<-relUpdate
			}
		}

		mgr := NewSessionThreadManager(SessionThreadOptions{
			REST:           r,
			UpdateInterval: time.Hour,
			SnapshotFn: func(snowflake.ID) PlaybackSnapshot {
				mu.Lock()
				defer mu.Unlock()
				return snap
			},
		})
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		mgr.EnsureSession(context.Background(), guildID, voice1, parentCh)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 1})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgCreates) == 2
		}, "expected Old Track created")

		// Block worker inside UpdateMessage, then start ArchiveSession concurrently.
		gateUpdate.Store(true)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPause})
		<-inUpdateCh

		archDone := make(chan error, 1)
		go func() {
			archDone <- mgr.ArchiveSession(context.Background(), guildID)
		}()
		waitThreadUntil(t, 2*time.Second, func() bool {
			return mgr.ThreadID(guildID) == 0
		}, "expected ArchiveSession to detach old session")

		// Start a newer session concurrently while ArchiveSession is waiting on the old worker.
		mu.Lock()
		snap.Current = &QueueTrack{ID: 2, Spec: TrackSpec{DisplayName: "New Track", Metadata: audio.TrackMetadata{Title: "New Track", Duration: 100 * time.Second}}}
		mu.Unlock()
		mgr.EnsureSession(context.Background(), guildID, voice2, parentCh)
		mgr.NotifyEvent(PlaybackStateEvent{GuildID: guildID, Kind: PlaybackEventPlay, TrackID: 2})

		close(relUpdate)
		if err := <-archDone; err != nil {
			t.Fatalf("ArchiveSession error: %v", err)
		}

		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.msgCreates) == 4 // 2 sessions * (parent notice + Now Playing)
		}, "expected New Track created in new session")

		r.mu.Lock()
		defer r.mu.Unlock()
		for _, u := range r.msgUpdates {
			b, _ := json.Marshal(u.msg)
			if strings.Contains(string(b), "New Track") && strings.Contains(string(b), "Session ended") {
				t.Fatalf("ArchiveSession must never finalize New Track's message: %s", string(b))
			}
		}
	})
}
