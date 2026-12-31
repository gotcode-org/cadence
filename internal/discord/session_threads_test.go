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
		IdentityID: "primary",
		REST:       r,
		SnapshotFn: func(snowflake.ID) PlaybackSnapshot {
			snapMu.Lock()
			defer snapMu.Unlock()
			return snap
		},
		ContextFn: func(snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: guildID, ChannelName: "lounge", IdentityID: "primary"}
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
		IdentityID: "primary",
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
		IdentityID: "primary",
		REST:       r,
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
		IdentityID: "primary",
		REST:       r,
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
		IdentityID: "primary",
		REST:       r,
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
