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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/observe"
	"gotcode.org/gotcode/cadence/internal/voice"
)

func makeReadyRegistry(t *testing.T, mediaRoot string, ids ...string) (*BotRegistry, []*stubGateway) {
	t.Helper()
	gws := make([]*stubGateway, len(ids))
	specs := make([]IdentitySpec, len(ids))
	for i, id := range ids {
		gw := newStubGateway()
		gw.SetLatency(time.Duration(i+1) * 10 * time.Millisecond)
		gws[i] = gw
		specs[i] = IdentitySpec{
			ID:      id,
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic." + id),
			Gateway: gw,
		}
	}

	metrics := observe.NewMetrics("6.0.4-test")
	reg, err := NewBotRegistry(RegistryOptions{
		Identities:   specs,
		Metrics:      metrics,
		MediaRootDir: mediaRoot,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}

	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("reg.Open() error: %v", err)
	}
	for i, bi := range reg.Identities() {
		bi.Client.Raw().EventManager.HandleGatewayEvent(gws[i], gateway.EventTypeReady, 1, gateway.EventReady{
			User: disgodiscord.OAuth2User{ID: snowflake.ID(1000 + i)},
		})
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := reg.WaitReady(waitCtx); err != nil {
		t.Fatalf("reg.WaitReady() error: %v", err)
	}
	return reg, gws
}

func TestBotRegistryLifecycleAndAggregateReadiness(t *testing.T) {
	reg, gws := makeReadyRegistry(t, "", "primary", "secondary")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	if !reg.IsReady() {
		ready, reason := reg.ReadyStatus()
		t.Fatalf("ReadyStatus() = (%v, %q), want (true, ready)", ready, reason)
	}
	if lat := reg.Latency(); lat != 20*time.Millisecond {
		t.Fatalf("Latency() = %s, want 20ms", lat)
	}

	// One identity reconnecting makes aggregate readiness false.
	gws[1].SetStatus(gateway.StatusResuming)
	if ready, reason := reg.ReadyStatus(); ready || !strings.Contains(reason, "secondary") {
		t.Fatalf("ReadyStatus(reconnecting) = (%v, %q), want (false, contains secondary)", ready, reason)
	}
	gws[1].SetStatus(gateway.StatusReady)
	if !reg.IsReady() {
		t.Fatalf("expected IsReady() == true after recovery")
	}

	if err := reg.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown(1) error: %v", err)
	}
	if err := reg.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown(2) error: %v", err)
	}
	if ready, reason := reg.ReadyStatus(); ready || reason != "shutting down" {
		t.Fatalf("ReadyStatus(after shutdown) = (%v, %q), want (false, shutting down)", ready, reason)
	}
}

func TestBotRegistryStartupFailureCleansUpStartedIdentities(t *testing.T) {
	gw1 := newStubGateway()
	gw2 := newStubGateway()
	gw2.openFn = func(context.Context) error {
		return errors.New("gateway 2 failed")
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "bot1", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.b1"), Gateway: gw1},
			{ID: "bot2", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.b2"), Gateway: gw2},
		},
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}

	if err := reg.Open(context.Background()); err == nil {
		t.Fatal("expected Open() error when bot2 fails")
	}
	if err := reg.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() after partial startup error: %v", err)
	}
	if gw1.Status() != gateway.StatusDisconnected {
		t.Fatalf("bot1 gateway status = %v, want disconnected", gw1.Status())
	}
}

func TestIdentityAllocatorConcurrentMultiChannelAndMultiGuild(t *testing.T) {
	reg, gws := makeReadyRegistry(t, "", "bot1", "bot2")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	alloc := reg.Allocator()
	cands := reg.Identities()

	// Concurrent reservations for two channels in guild 10 must yield distinct identities.
	type res struct {
		ch  snowflake.ID
		id  *BotIdentity
		err error
	}
	resCh := make(chan res, 2)
	var wg sync.WaitGroup
	for _, chID := range []snowflake.ID{101, 102} {
		wg.Add(1)
		go func(ch snowflake.ID) {
			defer wg.Done()
			id, _, err := alloc.Reserve(10, ch, cands)
			resCh <- res{ch: ch, id: id, err: err}
		}(chID)
	}
	wg.Wait()
	close(resCh)

	assignedByID := make(map[string]snowflake.ID)
	assignedByCh := make(map[snowflake.ID]string)
	for r := range resCh {
		if r.err != nil {
			t.Fatalf("concurrent Reserve() error: %v", r.err)
		}
		if _, dup := assignedByID[r.id.ID]; dup {
			t.Fatalf("identity %q allocated twice in same guild", r.id.ID)
		}
		assignedByID[r.id.ID] = r.ch
		assignedByCh[r.ch] = r.id.ID
		if err := alloc.Confirm(10, r.ch, r.id.ID); err != nil {
			t.Fatalf("Confirm(%d, %s) error: %v", r.ch, r.id.ID, err)
		}
	}

	// Third channel in guild 10 must fail with ErrNoAvailableIdentity.
	if _, _, err := alloc.Reserve(10, 103, cands); !errors.Is(err, ErrNoAvailableIdentity) {
		t.Fatalf("Reserve(exhausted) = %v, want ErrNoAvailableIdentity", err)
	}

	// Same identities remain available in guild 20.
	idG2, _, err := alloc.Reserve(20, 201, cands)
	if err != nil {
		t.Fatalf("Reserve(guild 20) error: %v", err)
	}
	if err := alloc.Confirm(20, 201, idG2.ID); err != nil {
		t.Fatalf("Confirm(201) error: %v", err)
	}

	// Releasing the identity in channel 101 frees it for channel 103 while channel 102 stays busy.
	releasedID := assignedByCh[101]
	releasedIdx := 0
	if releasedID == "bot2" {
		releasedIdx = 1
	}
	alloc.Release(10, releasedID)
	// Make released identity unready briefly; unready identity must not be allocated.
	gws[releasedIdx].SetStatus(gateway.StatusResuming)
	if _, _, err := alloc.Reserve(10, 103, cands); !errors.Is(err, ErrNoAvailableIdentity) {
		t.Fatalf("Reserve(unready %s) = %v, want ErrNoAvailableIdentity", releasedID, err)
	}
	gws[releasedIdx].SetStatus(gateway.StatusReady)

	id103, _, err := alloc.Reserve(10, 103, cands)
	if err != nil || id103.ID != releasedID {
		t.Fatalf("Reserve(103) = (%v, %v), want %s", id103, err, releasedID)
	}
}

func TestCommandRouterDeduplicationRoutingAndIsolation(t *testing.T) {
	root := t.TempDir()
	f1 := filepath.Join(root, "alpha.wav")
	f2 := filepath.Join(root, "beta.wav")
	for _, p := range []string{f1, f2} {
		if err := os.WriteFile(p, []byte("stub"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}

	reg, _ := makeReadyRegistry(t, root, "bot1", "bot2")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	router := reg.router
	router.playbackFn = func(*BotIdentity) *PlaybackManager { return nil }
	var mu sync.Mutex
	userCh := map[snowflake.ID]snowflake.ID{
		11: 1001, // User 11 in Voice Channel A
		22: 1002, // User 22 in Voice Channel B
	}
	router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		mu.Lock()
		ch, ok := userCh[userID]
		mu.Unlock()
		if !ok {
			return disgodiscord.VoiceState{}, false
		}
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &ch}, true
	}

	replies := make(chan string, 16)
	router.replyFn = func(_ *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- content
	}
	router.replyPresFn = func(_ *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- RenderPlainText(p)
	}

	var joinCalls atomic.Int32
	var joinFail atomic.Bool
	joinedByID := make(map[string]snowflake.ID)
	router.joinFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID, chID snowflake.ID) error {
		joinCalls.Add(1)
		if joinFail.Load() {
			return errors.New("join failed")
		}
		mu.Lock()
		joinedByID[id.ID] = chID
		mu.Unlock()
		return nil
	}
	router.leaveFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID) error {
		mu.Lock()
		delete(joinedByID, id.ID)
		mu.Unlock()
		return nil
	}
	router.sessionStateFn = func(id *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		mu.Lock()
		ch, ok := joinedByID[id.ID]
		mu.Unlock()
		if !ok {
			return voice.StateIdle, 0, false
		}
		return voice.StateConnected, ch, true
	}

	srcsByID := make(map[string]*stubPCMFrameSource)
	activeTrackByID := make(map[string]audio.TrackSource)
	router.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return &stubPCMFrameSource{}, nil
	}
	router.setSourceFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		mu.Lock()
		if old := activeTrackByID[id.ID]; old != nil {
			_ = old.Close()
		}
		activeTrackByID[id.ID] = src
		if s, ok := srcsByID[id.ID]; ok && s != nil {
			_ = s
		}
		mu.Unlock()
		return nil
	}
	router.clearSrcFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID) error {
		mu.Lock()
		defer mu.Unlock()
		cur := activeTrackByID[id.ID]
		if cur == nil {
			return voice.ErrSessionNotFound
		}
		delete(activeTrackByID, id.ID)
		return cur.Close()
	}

	bot1, _ := reg.Identity("bot1")
	bot2, _ := reg.Identity("bot2")

	// Both bots receive the exact same MessageID for User 11's !join; it must execute once.
	evJoinA := newTestMessageEvent(500, 900, 11, false, false, "!join")
	evJoinA.MessageID = 70001
	bot1.Client.onGuildMessageCreate(evJoinA)
	bot2.Client.onGuildMessageCreate(evJoinA)

	r := <-replies
	if !strings.Contains(r, "[bot1] Joined voice channel.") {
		t.Fatalf("join A reply = %q, want bot1", r)
	}
	if joinCalls.Load() != 1 {
		t.Fatalf("joinCalls after deduplicated event = %d, want 1", joinCalls.Load())
	}

	// User 22 in Channel B issues !join -> allocates bot2.
	evJoinB := newTestMessageEvent(500, 900, 22, false, false, "!join")
	evJoinB.MessageID = 70002
	bot1.Client.onGuildMessageCreate(evJoinB)
	if r = <-replies; !strings.Contains(r, "[bot2] Joined voice channel.") {
		t.Fatalf("join B reply = %q, want bot2", r)
	}

	// Both channels play independently.
	evPlayA := newTestMessageEvent(500, 900, 11, false, false, "!play alpha.wav")
	evPlayA.MessageID = 70003
	bot2.Client.onGuildMessageCreate(evPlayA)
	if r = <-replies; !strings.Contains(r, "[bot1] Playback queued: alpha.wav") {
		t.Fatalf("play A reply = %q", r)
	}

	evPlayB := newTestMessageEvent(500, 900, 22, false, false, "!play beta.wav")
	evPlayB.MessageID = 70004
	bot1.Client.onGuildMessageCreate(evPlayB)
	if r = <-replies; !strings.Contains(r, "[bot2] Playback queued: beta.wav") {
		t.Fatalf("play B reply = %q", r)
	}

	// !stop in Channel A stops only bot1; bot2 remains active.
	evStopA := newTestMessageEvent(500, 900, 11, false, false, "!stop")
	evStopA.MessageID = 70005
	bot1.Client.onGuildMessageCreate(evStopA)
	if r = <-replies; !strings.Contains(r, "[bot1] Playback stopped.") {
		t.Fatalf("stop A reply = %q", r)
	}
	mu.Lock()
	bot2StillPlaying := activeTrackByID["bot2"] != nil
	mu.Unlock()
	if !bot2StillPlaying {
		t.Fatal("stopping channel A unexpectedly stopped channel B")
	}

	// !leave in Channel A releases bot1 while bot2 remains connected in Channel B.
	evLeaveA := newTestMessageEvent(500, 900, 11, false, false, "!leave")
	evLeaveA.MessageID = 70006
	bot1.Client.onGuildMessageCreate(evLeaveA)
	if r = <-replies; !strings.Contains(r, "[bot1] Left voice channel.") {
		t.Fatalf("leave A reply = %q", r)
	}
	if _, busy := reg.Allocator().LookupIdentity(500, "bot1"); busy {
		t.Fatal("bot1 was not released after !leave")
	}
	if chB, busy := reg.Allocator().LookupIdentity(500, "bot2"); !busy || chB != 1002 {
		t.Fatalf("bot2 allocation = (%v, %v), want (1002, true)", chB, busy)
	}

	// Failed !join in Channel C (user 33) must release the reservation.
	mu.Lock()
	userCh[33] = 1003
	mu.Unlock()
	joinFail.Store(true)
	evJoinFail := newTestMessageEvent(500, 900, 33, false, false, "!join")
	evJoinFail.MessageID = 70007
	bot1.Client.onGuildMessageCreate(evJoinFail)
	if r = <-replies; !strings.Contains(r, "join failed") || !strings.Contains(r, "(bot1)") {
		t.Fatalf("failed join reply = %q", r)
	}
	if _, busy := reg.Allocator().LookupIdentity(500, "bot1"); busy {
		t.Fatal("failed !join leaked reservation for bot1")
	}

	// External disconnect of bot2 in guild 500 releases its allocation.
	reg.Allocator().Release(500, "bot2")
	if _, busy := reg.Allocator().LookupIdentity(500, "bot2"); busy {
		t.Fatal("Release did not clear bot2")
	}
}

func TestIdentityAllocatorConfirmAfterReleaseAndMismatch(t *testing.T) {
	reg, _ := makeReadyRegistry(t, "", "bot1", "bot2")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	alloc := reg.Allocator()
	cands := reg.Identities()

	// Reserve -> Release -> Confirm must return ErrReservationLost and not recreate.
	id, existing, err := alloc.Reserve(10, 101, cands)
	if err != nil || existing {
		t.Fatalf("Reserve(101) = (%v, %v, %v), want bot1/false/nil", id, existing, err)
	}
	alloc.Release(10, id.ID)
	if err := alloc.Confirm(10, 101, id.ID); !errors.Is(err, ErrReservationLost) {
		t.Fatalf("Confirm after Release = %v, want ErrReservationLost", err)
	}
	if _, ok := alloc.LookupChannel(10, 101); ok {
		t.Fatal("Confirm recreated released channel allocation")
	}
	if _, ok := alloc.LookupIdentity(10, id.ID); ok {
		t.Fatal("Confirm recreated released identity allocation")
	}

	// Subsequent reservation and confirmation must succeed cleanly.
	id2, existing, err := alloc.Reserve(10, 101, cands)
	if err != nil || existing || id2.ID != id.ID {
		t.Fatalf("re-Reserve(101) = (%v, %v, %v), want %s/false/nil", id2, existing, err, id.ID)
	}
	if err := alloc.Confirm(10, 101, id2.ID); err != nil {
		t.Fatalf("Confirm(101) error: %v", err)
	}

	// Mismatched channel Confirm must fail without corrupting the valid reservation.
	idB, _, err := alloc.Reserve(10, 102, cands)
	if err != nil {
		t.Fatalf("Reserve(102) error: %v", err)
	}
	if err := alloc.Confirm(10, 999, idB.ID); !errors.Is(err, ErrReservationLost) {
		t.Fatalf("Confirm(mismatched channel) = %v, want ErrReservationLost", err)
	}
	if ch, ok := alloc.LookupIdentity(10, idB.ID); !ok || ch != 102 {
		t.Fatalf("mismatched Confirm altered allocation: (%d, %v), want (102, true)", ch, ok)
	}
	if err := alloc.Confirm(10, 102, idB.ID); err != nil {
		t.Fatalf("Confirm(102) after mismatch error: %v", err)
	}
}

func TestCommandRouterConfirmRaceAndStaleAllocationRecovery(t *testing.T) {
	root := t.TempDir()
	trackPath := filepath.Join(root, "track.wav")
	if err := os.WriteFile(trackPath, []byte("stub"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	reg, _ := makeReadyRegistry(t, root, "bot1")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	router := reg.router
	router.playbackFn = func(*BotIdentity) *PlaybackManager { return nil }
	chA := snowflake.ID(2001)
	router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chA}, true
	}

	replies := make(chan string, 8)
	router.replyFn = func(_ *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- content
	}
	router.replyPresFn = func(_ *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- RenderPlainText(p)
	}

	var srcClosed atomic.Int32
	router.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return &stubPCMFrameSource{}, nil
	}

	// Simulate an external disconnect releasing the reservation right after Join returns, before Confirm.
	bot1, _ := reg.Identity("bot1")
	router.joinFn = func(id *BotIdentity, _ context.Context, guildID, _ snowflake.ID) error {
		reg.Allocator().Release(guildID, id.ID)
		return nil
	}
	router.leaveFn = func(*BotIdentity, context.Context, snowflake.ID) error {
		return nil
	}
	router.setSourceFn = func(*BotIdentity, context.Context, snowflake.ID, audio.TrackSource) error {
		t.Fatal("SetSource must not be called when Confirm fails")
		return nil
	}

	ev := newTestMessageEvent(600, 900, 11, false, false, "!play track.wav")
	ev.MessageID = 80001
	bot1.Client.onGuildMessageCreate(ev)

	if r := <-replies; !strings.Contains(r, "Voice connection was interrupted") || !strings.Contains(r, "confirmation") {
		t.Fatalf("reply on lost reservation = %q", r)
	}
	if _, busy := reg.Allocator().LookupIdentity(600, "bot1"); busy {
		t.Fatal("allocator still held bot1 after Confirm failed")
	}

	// Simulate an existing confirmed allocation whose GuildSession became disconnected.
	if _, _, err := reg.Allocator().Reserve(600, chA, reg.Identities()); err != nil {
		t.Fatalf("Reserve(stale setup) error: %v", err)
	}
	if err := reg.Allocator().Confirm(600, chA, "bot1"); err != nil {
		t.Fatalf("Confirm(stale setup) error: %v", err)
	}

	var connected atomic.Bool
	var rejoinCount atomic.Int32
	router.sessionStateFn = func(*BotIdentity, snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		if connected.Load() {
			return voice.StateConnected, chA, true
		}
		return voice.StateDisconnected, 0, true
	}
	router.joinFn = func(*BotIdentity, context.Context, snowflake.ID, snowflake.ID) error {
		rejoinCount.Add(1)
		connected.Store(true)
		return nil
	}
	router.setSourceFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		_ = src.Close()
		srcClosed.Add(1)
		return nil
	}

	ev2 := newTestMessageEvent(600, 900, 11, false, false, "!play track.wav")
	ev2.MessageID = 80002
	bot1.Client.onGuildMessageCreate(ev2)

	if r := <-replies; !strings.Contains(r, "[bot1] Playback queued: track.wav") {
		t.Fatalf("reply on stale-session recovery = %q", r)
	}
	if rejoinCount.Load() != 1 || srcClosed.Load() != 1 {
		t.Fatalf("rejoinCount=%d srcClosed=%d, want 1/1", rejoinCount.Load(), srcClosed.Load())
	}
}

func TestCommandRouterReplyAttributionToAssignedIdentity(t *testing.T) {
	mediaDir := t.TempDir()
	trackPath := filepath.Join(mediaDir, "song.mp3")
	if err := os.WriteFile(trackPath, []byte("stub"), 0o600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	reg, _ := makeReadyRegistry(t, mediaDir, "bot1", "bot2", "bot3")
	defer func() { _ = reg.Shutdown(context.Background()) }()
	bot1, _ := reg.Identity("bot1")
	bot2, _ := reg.Identity("bot2")
	bot3, _ := reg.Identity("bot3")

	type attributedReply struct {
		client  *Client
		content string
	}
	replies := make(chan attributedReply, 8)
	router := reg.router
	router.playbackFn = func(*BotIdentity) *PlaybackManager { return nil }
	router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		ch := snowflake.ID(101)
		return disgodiscord.VoiceState{ChannelID: &ch}, true
	}
	router.replyFn = func(client *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- attributedReply{client: client, content: content}
	}
	router.replyPresFn = func(client *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- attributedReply{client: client, content: RenderPlainText(p)}
	}
	router.newPCMFn = func(context.Context, string, audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return &stubPCMFrameSource{}, nil
	}
	router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		return nil
	}
	router.leaveFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error {
		return nil
	}
	router.setSourceFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		return src.Close()
	}
	router.clearSrcFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error {
		return nil
	}
	router.sessionStateFn = func(_ *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		return voice.StateConnected, 101, true
	}

	dispatchFromBot3First := func(msgID snowflake.ID, text string) attributedReply {
		t.Helper()
		ev := newTestMessageEvent(10, 555, 777, false, false, text)
		ev.MessageID = msgID
		// bot3 wins deduplication, while bot1 is the allocated identity.
		router.HandleMessage(bot3.Client, ev)
		router.HandleMessage(bot1.Client, ev)
		router.HandleMessage(bot2.Client, ev)
		return <-replies
	}

	for _, tc := range []struct {
		msgID snowflake.ID
		cmd   string
		want  string
	}{
		{msgID: 1, cmd: "!join", want: "[bot1] Joined voice channel."},
		{msgID: 2, cmd: "!play song.mp3", want: "[bot1] Playback queued: song.mp3"},
		{msgID: 3, cmd: "!stop", want: "[bot1] Playback stopped."},
		{msgID: 4, cmd: "!leave", want: "[bot1] Left voice channel."},
	} {
		got := dispatchFromBot3First(tc.msgID, tc.cmd)
		if got.client != bot1.Client {
			t.Fatalf("%s reply sent by %p (bot3=%p), want bot1=%p", tc.cmd, got.client, bot3.Client, bot1.Client)
		}
		if !strings.Contains(got.content, tc.want) {
			t.Fatalf("%s reply content = %q, want substring %q", tc.cmd, got.content, tc.want)
		}
	}
}

func makeTestSlashInteraction(t *testing.T, guildID, channelID, userID snowflake.ID, name string, optName, optVal string) *events.ApplicationCommandInteractionCreate {
	t.Helper()
	optionsJSON := "[]"
	if optName != "" {
		b, err := json.Marshal([]map[string]any{
			{"name": optName, "type": 3, "value": optVal},
		})
		if err != nil {
			t.Fatalf("marshal options: %v", err)
		}
		optionsJSON = string(b)
	}
	payload := fmt.Sprintf(`{
		"id": "1234567890",
		"application_id": "999999",
		"type": 2,
		"token": "tok",
		"version": 1,
		"guild_id": "%d",
		"channel": {"id": "%d", "type": 0},
		"member": {"user": {"id": "%d", "username": "tester", "discriminator": "0001"}},
		"data": {"id": "111", "name": "%s", "type": 1, "options": %s}
	}`, guildID, channelID, userID, name, optionsJSON)

	var inter disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal([]byte(payload), &inter); err != nil {
		t.Fatalf("unmarshal ApplicationCommandInteraction: %v", err)
	}
	return &events.ApplicationCommandInteractionCreate{
		ApplicationCommandInteraction: inter,
	}
}

func TestCommandRouterMultiIdentityQueueSlashAndPrefix(t *testing.T) {
	mediaDir := t.TempDir()
	for _, f := range []string{"a.mp3", "b.mp3", "c.mp3"} {
		if err := os.WriteFile(filepath.Join(mediaDir, f), []byte("stub"), 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", f, err)
		}
	}

	reg, _ := makeReadyRegistry(t, mediaDir, "bot1", "bot2")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	bot1, _ := reg.Identity("bot1")
	bot2, _ := reg.Identity("bot2")
	for _, bi := range []*BotIdentity{bot1, bot2} {
		bi.Client.playback.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.DisplayName}, nil
		}
		bi.Client.playback.voice = newFakeVoiceTarget()
	}

	router := reg.router
	userCh := map[snowflake.ID]snowflake.ID{11: 1001, 22: 1002}
	router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		ch := userCh[userID]
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &ch}, true
	}
	router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }
	router.leaveFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error { return nil }
	router.sessionStateFn = func(_ *BotIdentity, _ snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
		return voice.StateConnected, 1001, true
	}

	type prefixMsg struct {
		client *Client
		text   string
	}
	prefixCh := make(chan prefixMsg, 16)
	router.replyFn = func(c *Client, _ context.Context, _ snowflake.ID, content string) {
		prefixCh <- prefixMsg{client: c, text: content}
	}
	router.replyPresFn = func(c *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		prefixCh <- prefixMsg{client: c, text: RenderPlainText(p)}
	}

	type slashMsg struct {
		source    *Client
		text      string
		ephemeral bool
		deferred  bool
	}
	slashCh := make(chan slashMsg, 16)
	router.respondFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error {
		slashCh <- slashMsg{source: c, text: content, ephemeral: ephemeral, deferred: false}
		return nil
	}
	router.respondPresFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation, ephemeral bool) error {
		slashCh <- slashMsg{source: c, text: RenderPlainText(p), ephemeral: ephemeral, deferred: false}
		return nil
	}
	router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error {
		return nil
	}
	router.updateRespFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, content string) error {
		slashCh <- slashMsg{source: c, text: content, deferred: true}
		return nil
	}
	router.updatePresFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
		slashCh <- slashMsg{source: c, text: RenderPlainText(p), deferred: true}
		return nil
	}

	// Prefix !play on Channel A -> bot1 plays a.mp3, queues b.mp3.
	router.HandleMessage(bot2.Client, newTestMessageEvent(10, 500, 11, false, false, "!play a.mp3"))
	if m := <-prefixCh; m.client != bot1.Client || !strings.Contains(m.text, "[bot1]") || !strings.Contains(m.text, "Now Playing") || !strings.Contains(m.text, "a.mp3") {
		t.Fatalf("!play a.mp3 = %+v", m)
	}
	router.HandleMessage(bot2.Client, newTestMessageEvent(10, 500, 11, false, false, "!play b.mp3"))
	if m := <-prefixCh; m.client != bot1.Client || !strings.Contains(m.text, "[bot1] Queued #1") || !strings.Contains(m.text, "b.mp3") {
		t.Fatalf("!play b.mp3 = %+v", m)
	}

	// Slash /play on Channel B invoked on bot2 -> bot2 owns Channel B and responds via bot2.
	router.HandleInteraction(bot2.Client, makeTestSlashInteraction(t, 10, 500, 22, "play", "file", "c.mp3"))
	if s := <-slashCh; s.source != bot2.Client || !s.deferred || !strings.Contains(s.text, "[bot2]") || !strings.Contains(s.text, "Now Playing") || !strings.Contains(s.text, "c.mp3") {
		t.Fatalf("/play c.mp3 = %+v", s)
	}

	// Slash /nowplaying on Channel A invoked on bot2 -> responds via bot2 (interaction owner), reports bot1's track.
	router.HandleInteraction(bot2.Client, makeTestSlashInteraction(t, 10, 500, 11, "nowplaying", "", ""))
	if s := <-slashCh; s.source != bot2.Client || s.deferred || !strings.Contains(s.text, "[bot1]") || !strings.Contains(s.text, "Now Playing") {
		t.Fatalf("/nowplaying = %+v", s)
	}

	// Slash /help unknown topic -> immediate ephemeral response.
	router.HandleInteraction(bot1.Client, makeTestSlashInteraction(t, 10, 500, 11, "help", "topic", "bogus"))
	if s := <-slashCh; s.source != bot1.Client || !s.ephemeral || !strings.Contains(s.text, "Unknown help topic") {
		t.Fatalf("/help bogus = %+v", s)
	}

	// Prefix !pause, !resume, !skip, !clear, !stop, !leave on Channel A leave bot2 on Channel B intact.
	for _, tc := range []struct {
		cmd  string
		want string
	}{
		{"!pause", "[bot1] Playback paused."},
		{"!resume", "[bot1] Playback resumed."},
		{"!skip", "Now playing: b.mp3"},
		{"!clear", "[bot1] Playback queue is already empty."},
		{"!stop", "[bot1] Playback stopped."},
		{"!leave", "[bot1] Left voice channel."},
	} {
		router.HandleMessage(bot2.Client, newTestMessageEvent(10, 500, 11, false, false, tc.cmd))
		if m := <-prefixCh; m.client != bot1.Client || !strings.Contains(m.text, tc.want) {
			t.Fatalf("%s = %+v, want %q", tc.cmd, m, tc.want)
		}
	}

	if snap := bot2.Client.playback.Snapshot(10); snap.State != PlaybackPlaying || snap.Current.Spec.DisplayName != "c.mp3" {
		t.Fatalf("bot2 playback affected by bot1 operations: %+v", snap)
	}
}

func TestIdentityAllocatorCleanupPendingQuarantine(t *testing.T) {
	alloc := NewIdentityAllocator()
	reg, _ := makeReadyRegistry(t, t.TempDir(), "bot1", "bot2")
	defer func() { _ = reg.Shutdown(context.Background()) }()
	bot1, _ := reg.Identity("bot1")
	bot2, _ := reg.Identity("bot2")

	cands := []*BotIdentity{bot1, bot2}
	alloc.MarkCleanupPending(10, "bot1")

	if _, ok := alloc.LookupChannel(10, 0); ok {
		t.Fatal("cleanup-pending entry must not match LookupChannel")
	}
	picked, existing, err := alloc.Reserve(10, 1001, cands)
	if err != nil || existing || picked.ID != "bot2" {
		t.Fatalf("Reserve with bot1 quarantined = (%v, %v, %v), want bot2", picked, existing, err)
	}
	alloc.Release(10, "bot1")
	picked2, _, err := alloc.Reserve(10, 1002, cands)
	if err != nil || picked2.ID != "bot1" {
		t.Fatalf("Reserve after bot1 released = (%v, %v), want bot1", picked2, err)
	}
}

func TestCommandRouterDeferFailureAbortsExecution(t *testing.T) {
	mediaDir := t.TempDir()
	reg, _ := makeReadyRegistry(t, mediaDir, "bot1")
	defer func() { _ = reg.Shutdown(context.Background()) }()

	bot1, _ := reg.Identity("bot1")
	router := reg.router
	ch := snowflake.ID(1001)
	router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &ch}, true
	}
	// Pre-populate channel assignment so prevalidateSlash passes for /skip.
	_, _, _ = reg.allocator.Reserve(10, ch, reg.Identities())
	_ = reg.allocator.Confirm(10, ch, "bot1")

	var updated atomic.Bool
	router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error {
		return errors.New("interaction expired")
	}
	router.updateRespFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, _ string) error {
		updated.Store(true)
		return nil
	}
	router.updatePresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, _ ResponsePresentation) error {
		updated.Store(true)
		return nil
	}

	router.HandleInteraction(bot1.Client, makeTestSlashInteraction(t, 10, 500, 11, "skip", "", ""))
	if updated.Load() {
		t.Fatal("updateRespFn must not be called when deferFn fails")
	}
}

func TestCommandRouterVersionDeduplicationWithoutVoice(t *testing.T) {
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "bot1", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
			{ID: "bot2", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
			{ID: "bot3", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token3"), Gateway: newStubGateway()},
		},
		Version:      "v0.1.0",
		MediaRootDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()

	bot1, _ := reg.Identity("bot1")
	bot2, _ := reg.Identity("bot2")
	bot3, _ := reg.Identity("bot3")

	type verReply struct {
		client  *Client
		content string
	}
	replies := make(chan verReply, 4)
	reg.router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{}, false // User is NOT in a voice channel.
	}
	reg.router.replyFn = func(c *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- verReply{client: c, content: content}
	}
	reg.router.replyPresFn = func(c *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- verReply{client: c, content: RenderPlainText(p)}
	}

	ev := newTestMessageEvent(10, 500, 99, false, false, "!version")
	ev.MessageID = 90001
	reg.router.HandleMessage(bot2.Client, ev)
	reg.router.HandleMessage(bot1.Client, ev)
	reg.router.HandleMessage(bot3.Client, ev)

	select {
	case got := <-replies:
		if got.client != bot2.Client {
			t.Fatalf("!version reply client = %p, want claiming client bot2=%p", got.client, bot2.Client)
		}
		if !strings.Contains(got.content, "Cadence v0.1.0") || !strings.Contains(got.content, "Go Runtime:") {
			t.Fatalf("unexpected !version reply:\n%s", got.content)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for !version reply")
	}

	time.Sleep(20 * time.Millisecond)
	select {
	case extra := <-replies:
		t.Fatalf("unexpected duplicate !version reply: %+v", extra)
	default:
	}
}

func TestSettingsCommandShowUpdatePermissionsAndValidation(t *testing.T) {
	store := newFakeGuildSettingsStore()
	vol := 70
	store.records["10"] = GuildSettings{
		DefaultVolume: &vol,
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
			{ID: "secondary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
		},
		Version:                 "v0.1.0",
		MediaRootDir:            t.TempDir(),
		GuildSettings:           store,
		EmptyChannelGracePeriod: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	bot1, _ := reg.Identity("primary")

	var replies []ResponsePresentation
	var mu sync.Mutex
	reg.router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{}, false // Not in voice; !settings must still work.
	}
	reg.router.replyPresFn = func(_ *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		mu.Lock()
		replies = append(replies, p)
		mu.Unlock()
	}

	canManage := false
	reg.router.canManageGuildFn = func(_ *Client, _, _ snowflake.ID, _ *disgodiscord.Member) bool {
		return canManage
	}

	// 1. Regular member can view !settings.
	out := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:       "settings",
		Arg:           "show",
		GuildID:       10,
		TextChannelID: 500,
		AuthorID:      99,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneInfo || !strings.Contains(RenderPlainText(*out.Presentation), "30s (global default)") {
		t.Fatalf("show outcome = %+v", out.Presentation)
	}

	// 2. Regular member without Manage Server cannot update.
	out = reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:        "settings",
		Arg:            "empty-channel-grace 45s",
		GuildID:        10,
		TextChannelID:  500,
		AuthorID:       99,
		CanManageGuild: false,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneError || !out.Ephemeral {
		t.Fatalf("unauthorized update outcome = %+v", out)
	}

	// 3. Manager updates to 45s -> persisted and DefaultVolume preserved.
	out = reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:        "settings",
		Arg:            "empty-channel-grace 45s",
		GuildID:        10,
		TextChannelID:  500,
		AuthorID:       99,
		CanManageGuild: true,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("authorized update outcome = %+v", out.Presentation)
	}
	gs, found, err := store.GetGuildSettings(context.Background(), "10")
	if err != nil || !found || gs.EmptyChannelGraceMs == nil || *gs.EmptyChannelGraceMs != 45000 {
		t.Fatalf("persisted guild settings = (%+v, %v, %v), want 45000ms", gs, found, err)
	}
	if gs.DefaultVolume == nil || *gs.DefaultVolume != 70 {
		t.Fatalf("DefaultVolume = %v, want 70 preserved", gs.DefaultVolume)
	}

	// 4. Invalid/negative/excessive durations rejected.
	for _, bad := range []string{"-5s", "notaduration", "48h", "500us", ""} {
		badOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
			Command:        "settings",
			Arg:            "empty-channel-grace " + bad,
			GuildID:        10,
			TextChannelID:  500,
			AuthorID:       99,
			CanManageGuild: true,
		})
		if badOut.Presentation == nil || badOut.Presentation.Tone != ToneError {
			t.Fatalf("bad duration %q outcome = %+v, want ToneError", bad, badOut.Presentation)
		}
	}

	// 5. "0s" disables, "default" clears back to nil.
	out = reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:        "settings",
		Arg:            "empty-channel-grace 0s",
		GuildID:        10,
		CanManageGuild: true,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("0s update outcome = %+v", out.Presentation)
	}
	gs, _, _ = store.GetGuildSettings(context.Background(), "10")
	if gs.EmptyChannelGraceMs == nil || *gs.EmptyChannelGraceMs != 0 {
		t.Fatalf("0s persisted = %v, want 0", gs.EmptyChannelGraceMs)
	}

	out = reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:        "settings",
		Arg:            "empty-channel-grace default",
		GuildID:        10,
		CanManageGuild: true,
	})
	if out.Presentation == nil || out.Presentation.Tone != ToneSuccess {
		t.Fatalf("default reset outcome = %+v", out.Presentation)
	}
	gs, _, _ = store.GetGuildSettings(context.Background(), "10")
	if gs.EmptyChannelGraceMs != nil {
		t.Fatalf("default reset persisted = %v, want nil", gs.EmptyChannelGraceMs)
	}

	// 6. Storage disabled allows show and rejects updates cleanly.
	reg.router.guildSettings = nil
	showNoStorage := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command: "settings",
		Arg:     "show",
		GuildID: 10,
	})
	if showNoStorage.Presentation == nil || showNoStorage.Presentation.Tone != ToneInfo {
		t.Fatalf("show without storage = %+v", showNoStorage.Presentation)
	}
	updateNoStorage := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:        "settings",
		Arg:            "empty-channel-grace 15s",
		GuildID:        10,
		CanManageGuild: true,
	})
	if updateNoStorage.Presentation == nil || updateNoStorage.Presentation.Tone != ToneWarning {
		t.Fatalf("update without storage = %+v", updateNoStorage.Presentation)
	}

	// 7. Fail-closed defaultCanManageGuild when caches are unavailable.
	if defaultCanManageGuild(bot1.Client, 10, 99, nil) {
		t.Fatal("defaultCanManageGuild must fail closed when cache is unavailable")
	}
}
