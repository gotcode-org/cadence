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
	if !strings.Contains(r, "Joined voice channel.") || strings.Contains(r, "[bot1]") {
		t.Fatalf("join A reply = %q, want Joined voice channel. without [bot1]", r)
	}
	if joinCalls.Load() != 1 {
		t.Fatalf("joinCalls after deduplicated event = %d, want 1", joinCalls.Load())
	}

	// User 22 in Channel B issues !join -> allocates bot2.
	evJoinB := newTestMessageEvent(500, 900, 22, false, false, "!join")
	evJoinB.MessageID = 70002
	bot1.Client.onGuildMessageCreate(evJoinB)
	if r = <-replies; !strings.Contains(r, "Joined voice channel.") || strings.Contains(r, "[bot2]") {
		t.Fatalf("join B reply = %q, want Joined voice channel. without [bot2]", r)
	}

	// Both channels play independently.
	evPlayA := newTestMessageEvent(500, 900, 11, false, false, "!play alpha.wav")
	evPlayA.MessageID = 70003
	bot2.Client.onGuildMessageCreate(evPlayA)
	if r = <-replies; !strings.Contains(r, "Playback queued: alpha.wav") || strings.Contains(r, "[bot1]") {
		t.Fatalf("play A reply = %q", r)
	}

	evPlayB := newTestMessageEvent(500, 900, 22, false, false, "!play beta.wav")
	evPlayB.MessageID = 70004
	bot1.Client.onGuildMessageCreate(evPlayB)
	if r = <-replies; !strings.Contains(r, "Playback queued: beta.wav") || strings.Contains(r, "[bot2]") {
		t.Fatalf("play B reply = %q", r)
	}

	// !stop in Channel A stops only bot1; bot2 remains active.
	evStopA := newTestMessageEvent(500, 900, 11, false, false, "!stop")
	evStopA.MessageID = 70005
	bot1.Client.onGuildMessageCreate(evStopA)
	if r = <-replies; !strings.Contains(r, "Playback stopped.") || strings.Contains(r, "[bot1]") {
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
	if r = <-replies; !strings.Contains(r, "Left voice channel.") || strings.Contains(r, "[bot1]") {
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

	if r := <-replies; !strings.Contains(r, "Playback queued: track.wav") || strings.Contains(r, "[bot1]") {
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
		{msgID: 1, cmd: "!join", want: "Joined voice channel."},
		{msgID: 2, cmd: "!play song.mp3", want: "Playback queued: song.mp3"},
		{msgID: 3, cmd: "!stop", want: "Playback stopped."},
		{msgID: 4, cmd: "!leave", want: "Left voice channel."},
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
	if m := <-prefixCh; m.client != bot1.Client || strings.Contains(m.text, "[bot1]") || !strings.Contains(m.text, "Now Playing") || !strings.Contains(m.text, "a.mp3") {
		t.Fatalf("!play a.mp3 = %+v", m)
	}
	router.HandleMessage(bot2.Client, newTestMessageEvent(10, 500, 11, false, false, "!play b.mp3"))
	if m := <-prefixCh; m.client != bot1.Client || strings.Contains(m.text, "[bot1]") || !strings.Contains(m.text, "Queued #1") || !strings.Contains(m.text, "b.mp3") {
		t.Fatalf("!play b.mp3 = %+v", m)
	}

	// Slash /play on Channel B invoked on bot2 -> bot2 owns Channel B and responds via bot2.
	router.HandleInteraction(bot2.Client, makeTestSlashInteraction(t, 10, 500, 22, "play", "file", "c.mp3"))
	if s := <-slashCh; s.source != bot2.Client || !s.deferred || strings.Contains(s.text, "[bot2]") || !strings.Contains(s.text, "Now Playing") || !strings.Contains(s.text, "c.mp3") {
		t.Fatalf("/play c.mp3 = %+v", s)
	}

	// Slash /nowplaying on Channel A invoked on bot2 -> rejected ephemerally via bot2 with neutral ownership wording.
	router.HandleInteraction(bot2.Client, makeTestSlashInteraction(t, 10, 500, 11, "nowplaying", "", ""))
	if s := <-slashCh; s.source != bot2.Client || !s.ephemeral || s.deferred || !strings.Contains(strings.Join(strings.Fields(s.text), " "), "This voice channel is currently handled by another Cadence bot") || strings.Contains(s.text, "[bot1]") {
		t.Fatalf("/nowplaying wrong-identity = %+v", s)
	}

	// Slash /nowplaying on Channel A invoked on bot1 -> responds via bot1, reports bot1's track.
	router.HandleInteraction(bot1.Client, makeTestSlashInteraction(t, 10, 500, 11, "nowplaying", "", ""))
	if s := <-slashCh; s.source != bot1.Client || s.deferred || strings.Contains(s.text, "[bot1]") || !strings.Contains(s.text, "Now Playing") {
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
		{"!pause", "Playback paused."},
		{"!resume", "Playback resumed."},
		{"!skip", "Now playing: b.mp3"},
		{"!clear", "Playback queue is already empty."},
		{"!stop", "Playback stopped."},
		{"!leave", "Left voice channel."},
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
		if got.client != bot1.Client {
			t.Fatalf("!version reply client = %p, want primary/first client bot1=%p (claiming bot2=%p)", got.client, bot1.Client, bot2.Client)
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
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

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
	if len(out.Presentation.Fields) == 0 || out.Presentation.Fields[0].Value != "45s" {
		t.Fatalf("expected 45s formatted grace duration, got %+v", out.Presentation.Fields)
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
	if len(out.Presentation.Fields) == 0 || out.Presentation.Fields[0].Value != "disabled (0s)" {
		t.Fatalf("expected disabled (0s) formatted grace duration, got %+v", out.Presentation.Fields)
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

type testMediaCatalogue struct {
	mu      sync.Mutex
	entries []audio.MediaCatalogueEntry
}

func (c *testMediaCatalogue) ListMediaTracks(_ context.Context) ([]audio.MediaCatalogueEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]audio.MediaCatalogueEntry, len(c.entries))
	copy(out, c.entries)
	return out, nil
}

func (c *testMediaCatalogue) SyncMediaTracks(_ context.Context, entries []audio.MediaCatalogueEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make([]audio.MediaCatalogueEntry, len(entries))
	copy(c.entries, entries)
	return nil
}

func (c *testMediaCatalogue) UpsertMediaTracks(_ context.Context, entries []audio.MediaCatalogueEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	byPath := make(map[string]audio.MediaCatalogueEntry, len(c.entries)+len(entries))
	for _, e := range c.entries {
		byPath[e.RelPath] = e
	}
	for _, e := range entries {
		byPath[e.RelPath] = e
	}
	out := make([]audio.MediaCatalogueEntry, 0, len(byPath))
	for _, e := range byPath {
		out = append(out, e)
	}
	c.entries = out
	return nil
}

func (c *testMediaCatalogue) DeleteMediaTrack(_ context.Context, relPath string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.entries[:0]
	for _, e := range c.entries {
		if e.RelPath != relPath {
			out = append(out, e)
		}
	}
	c.entries = out
	return nil
}

func TestPlayCommandLocalSearchAmbiguityAndExactPathCompatibility(t *testing.T) {
	mediaDir := t.TempDir()
	daftDir := filepath.Join(mediaDir, "Daft Punk")
	if err := os.MkdirAll(daftDir, 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	aroundFile := filepath.Join(daftDir, "07 - Around the World.flac")
	oneMoreFile := filepath.Join(daftDir, "01 - One More Time.flac")
	if err := os.WriteFile(aroundFile, []byte("a"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	if err := os.WriteFile(oneMoreFile, []byte("b"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	stA, _ := os.Stat(aroundFile)
	stB, _ := os.Stat(oneMoreFile)

	cat := &testMediaCatalogue{
		entries: []audio.MediaCatalogueEntry{
			{
				RelPath:  "Daft Punk/07 - Around the World.flac",
				Filename: "07 - Around the World",
				Metadata: audio.TrackMetadata{
					Title:    "Around the World",
					Artist:   "Daft Punk",
					Album:    "Homework",
					Duration: 429 * time.Second,
					Provider: "local",
				},
				Size:      stA.Size(),
				ModTimeNs: stA.ModTime().UTC().UnixNano(),
			},
			{
				RelPath:  "Daft Punk/01 - One More Time.flac",
				Filename: "01 - One More Time",
				Metadata: audio.TrackMetadata{
					Title:    "One More Time",
					Artist:   "Daft Punk",
					Album:    "Discovery",
					Duration: 320 * time.Second,
					Provider: "local",
				},
				Size:      stB.Size(),
				ModTimeNs: stB.ModTime().UTC().UnixNano(),
			},
		},
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version:        "v0.1.0",
		MediaRootDir:   mediaDir,
		MediaCatalogue: cat,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	chID := snowflake.ID(200)
	reg.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}

	var joinCalls int
	var playedPaths []string
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		joinCalls++
		return nil
	}
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return nil }
	reg.router.newPCMFn = func(_ context.Context, path string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		playedPaths = append(playedPaths, path)
		return &stubPCMFrameSource{}, nil
	}
	reg.router.setSourceFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		_ = src.Close()
		return nil
	}

	// 1. Ambiguous track query ("Daft Punk") returns Multiple Local Matches and does NOT join voice or enqueue.
	ambOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:  "play",
		Arg:      "Daft Punk",
		GuildID:  10,
		AuthorID: 99,
	})
	if ambOut.Presentation == nil || ambOut.Presentation.Tone != ToneWarning || !strings.Contains(ambOut.Presentation.Title, "Multiple Local Matches") {
		t.Fatalf("ambiguous outcome = %+v", ambOut.Presentation)
	}
	if joinCalls != 0 || len(playedPaths) != 0 {
		t.Fatalf("ambiguous match must not join or play: joinCalls=%d played=%v", joinCalls, playedPaths)
	}

	// 2. No-match query does NOT join voice or enqueue.
	noneOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:  "play",
		Arg:      "nonexistent track title",
		GuildID:  10,
		AuthorID: 99,
	})
	if noneOut.Presentation == nil || noneOut.Presentation.Tone != ToneError {
		t.Fatalf("no-match outcome = %+v", noneOut.Presentation)
	}
	if joinCalls != 0 || len(playedPaths) != 0 {
		t.Fatalf("no-match must not join or play: joinCalls=%d played=%v", joinCalls, playedPaths)
	}

	// 3. Name-based track search ("Around the World") resolves and plays Around the World.
	nameOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:  "play",
		Arg:      "Around the World",
		GuildID:  10,
		AuthorID: 99,
		IsSlash:  true,
	})
	if nameOut.Presentation == nil || nameOut.Presentation.Tone != ToneSuccess {
		t.Fatalf("name search outcome = %+v", nameOut.Presentation)
	}
	if len(playedPaths) != 1 || filepath.Base(playedPaths[0]) != "07 - Around the World.flac" {
		t.Fatalf("playedPaths = %v, want Around the World", playedPaths)
	}

	// 4. Exact relative path and file: prefix remain compatible.
	exactOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:  "play",
		Arg:      "file:Daft Punk/01 - One More Time.flac",
		GuildID:  10,
		AuthorID: 99,
	})
	if exactOut.Presentation == nil || exactOut.Presentation.Tone != ToneSuccess {
		t.Fatalf("exact file: outcome = %+v", exactOut.Presentation)
	}
	if len(playedPaths) != 2 || filepath.Base(playedPaths[1]) != "01 - One More Time.flac" {
		t.Fatalf("playedPaths = %v, want One More Time", playedPaths)
	}

	// 5. Deleted-after-index file fails cleanly during revalidation without joining.
	_ = os.Remove(aroundFile)
	prevJoins := joinCalls
	delOut := reg.router.executeCommand(context.Background(), bot1.Client, commandRequest{
		Command:  "play",
		Arg:      "Around the World",
		GuildID:  10,
		AuthorID: 99,
	})
	if delOut.Presentation == nil || delOut.Presentation.Tone != ToneError || joinCalls != prevJoins {
		t.Fatalf("deleted-after-index outcome = %+v, joinCalls=%d/%d", delOut.Presentation, joinCalls, prevJoins)
	}
}

func TestPrefixResponseOwnershipDeterministicRouting(t *testing.T) {
	mediaDir := t.TempDir()
	daftDir := filepath.Join(mediaDir, "Daft Punk")
	if err := os.MkdirAll(daftDir, 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	f1 := filepath.Join(daftDir, "01 - Track A.mp3")
	f2 := filepath.Join(daftDir, "02 - Track B.mp3")
	_ = os.WriteFile(f1, []byte("a"), 0o600)
	_ = os.WriteFile(f2, []byte("b"), 0o600)

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
			{ID: "secondary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
			{ID: "tertiary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token3"), Gateway: newStubGateway()},
		},
		Version:      "v0.1.0",
		MediaRootDir: mediaDir,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	primary, _ := reg.Identity("primary")
	secondary, _ := reg.Identity("secondary")
	tertiary, _ := reg.Identity("tertiary")
	primary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9001}})
	secondary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9002}})
	tertiary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9003}})

	const guildID = snowflake.ID(42)
	const ch1 = snowflake.ID(201)
	const ch2 = snowflake.ID(202)
	const user1 = snowflake.ID(1001)
	const user2 = snowflake.ID(1002)
	const userNoVoice = snowflake.ID(1003)

	reg.router.voiceStateFn = func(_ *Client, gid, uid snowflake.ID) (disgodiscord.VoiceState, bool) {
		if gid != guildID {
			return disgodiscord.VoiceState{}, false
		}
		switch uid {
		case user1:
			c := ch1
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		case user2:
			c := ch2
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		default:
			return disgodiscord.VoiceState{}, false
		}
	}

	type reply struct {
		client *Client
		text   string
	}
	replies := make(chan reply, 8)
	reg.router.replyFn = func(c *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- reply{client: c, text: content}
	}
	reg.router.replyPresFn = func(c *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- reply{client: c, text: RenderPlainText(p)}
	}

	expectReplyFrom := func(want *Client, label string) {
		t.Helper()
		select {
		case got := <-replies:
			if got.client != want {
				t.Fatalf("%s: reply client = %s (%p), want %s (%p)", label, got.client.identityID, got.client, want.identityID, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out waiting for reply", label)
		}
	}

	// Reserve primary for ch1 and secondary for ch2.
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch1, "primary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch1) error: %v", err)
	}
	if err := reg.allocator.Confirm(guildID, ch1, "primary"); err != nil {
		t.Fatalf("Confirm(ch1) error: %v", err)
	}
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch2, "secondary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch2) error: %v", err)
	}
	if err := reg.allocator.Confirm(guildID, ch2, "secondary"); err != nil {
		t.Fatalf("Confirm(ch2) error: %v", err)
	}

	// 1. Tertiary wins deduplication for user1 in ch1 (primary assigned) on out.Target == nil outcomes.
	for i, content := range []string{"!play Daft Punk", "!play nonexistent", "!help", "!settings"} {
		ev := newTestMessageEvent(guildID, 500, user1, false, false, content)
		ev.MessageID = snowflake.ID(91000 + i)
		reg.router.HandleMessage(tertiary.Client, ev)
		reg.router.HandleMessage(secondary.Client, ev)
		reg.router.HandleMessage(primary.Client, ev)
		expectReplyFrom(primary.Client, fmt.Sprintf("ch1 %s", content))
	}

	// 2. User without an assigned voice channel falls back to primary even when tertiary wins dedupe.
	for i, content := range []string{"!help", "!version", "!settings"} {
		ev := newTestMessageEvent(guildID, 500, userNoVoice, false, false, content)
		ev.MessageID = snowflake.ID(92000 + i)
		reg.router.HandleMessage(tertiary.Client, ev)
		reg.router.HandleMessage(secondary.Client, ev)
		reg.router.HandleMessage(primary.Client, ev)
		expectReplyFrom(primary.Client, fmt.Sprintf("no-voice %s", content))
	}

	// 3. Concurrent/two-channel routing: ch2 (secondary assigned) routes to secondary even when tertiary wins dedupe.
	evCh2 := newTestMessageEvent(guildID, 500, user2, false, false, "!play nonexistent")
	evCh2.MessageID = 93001
	reg.router.HandleMessage(tertiary.Client, evCh2)
	reg.router.HandleMessage(primary.Client, evCh2)
	reg.router.HandleMessage(secondary.Client, evCh2)
	expectReplyFrom(secondary.Client, "ch2 !play nonexistent")

	// 4. Explicit out.Target (e.g. !stop in ch2) continues to reply as secondary.
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return nil }
	reg.router.clearSrcFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error { return nil }
	evStop := newTestMessageEvent(guildID, 500, user2, false, false, "!stop")
	evStop.MessageID = 93002
	reg.router.HandleMessage(tertiary.Client, evStop)
	reg.router.HandleMessage(primary.Client, evStop)
	reg.router.HandleMessage(secondary.Client, evStop)
	expectReplyFrom(secondary.Client, "ch2 !stop explicit Target")
}

func TestSlashCommandOwnershipEnforcement(t *testing.T) {
	mediaDir := t.TempDir()
	trackPath := filepath.Join(mediaDir, "demo.mp3")
	if err := os.WriteFile(trackPath, []byte("audio"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
			{ID: "secondary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
			{ID: "tertiary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token3"), Gateway: newStubGateway()},
		},
		Version:      "v0.1.0",
		MediaRootDir: mediaDir,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	primary, _ := reg.Identity("primary")
	secondary, _ := reg.Identity("secondary")
	tertiary, _ := reg.Identity("tertiary")
	primary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9101}})
	secondary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9102}})
	tertiary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9103}})

	const guildID = snowflake.ID(77)
	const ch1 = snowflake.ID(301)
	const ch2 = snowflake.ID(302)
	const ch3 = snowflake.ID(303)
	const user1 = snowflake.ID(2001)
	const user2 = snowflake.ID(2002)
	const user3 = snowflake.ID(2003)

	reg.router.voiceStateFn = func(_ *Client, gid, uid snowflake.ID) (disgodiscord.VoiceState, bool) {
		if gid != guildID {
			return disgodiscord.VoiceState{}, false
		}
		switch uid {
		case user1:
			c := ch1
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		case user2:
			c := ch2
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		case user3:
			c := ch3
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		default:
			return disgodiscord.VoiceState{}, false
		}
	}

	var mu sync.Mutex
	var mutatingOps int
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return nil }
	reg.router.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		mu.Lock()
		mutatingOps++
		mu.Unlock()
		return &stubPCMFrameSource{}, nil
	}
	reg.router.setSourceFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		_ = src.Close()
		return nil
	}
	reg.router.clearSrcFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error {
		mu.Lock()
		mutatingOps++
		mu.Unlock()
		return nil
	}
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		return nil
	}
	reg.router.leaveFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID) error {
		mu.Lock()
		mutatingOps++
		mu.Unlock()
		return nil
	}

	type slashReply struct {
		client    *Client
		pres      ResponsePresentation
		ephemeral bool
		deferred  bool
	}
	replies := make(chan slashReply, 16)
	reg.router.respondPresFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation, ephemeral bool) error {
		replies <- slashReply{client: c, pres: p, ephemeral: ephemeral}
		return nil
	}
	reg.router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error {
		return nil
	}
	reg.router.updatePresFn = func(c *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
		replies <- slashReply{client: c, pres: p, deferred: true}
		return nil
	}

	// Reserve primary for ch1 and secondary for ch2.
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch1, "primary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch1) error: %v", err)
	}
	_ = reg.allocator.Confirm(guildID, ch1, "primary")
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch2, "secondary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch2) error: %v", err)
	}
	_ = reg.allocator.Confirm(guildID, ch2, "secondary")

	// 1-5. Wrong identity (tertiary) invoking any voice/playback slash command in ch1 is rejected
	// ephemerally via tertiary's interaction token, names [primary], and performs zero operations.
	for _, tc := range []struct {
		cmd     string
		optName string
		optVal  string
	}{
		{"play", "query", "demo.mp3"},
		{"skip", "", ""},
		{"stop", "", ""},
		{"pause", "", ""},
		{"resume", "", ""},
		{"clear", "", ""},
		{"nowplaying", "", ""},
		{"queue", "", ""},
		{"leave", "", ""},
	} {
		ev := makeTestSlashInteraction(t, guildID, 500, user1, tc.cmd, tc.optName, tc.optVal)
		reg.router.HandleInteraction(tertiary.Client, ev)
		select {
		case got := <-replies:
			if got.client != tertiary.Client {
				t.Fatalf("/%s rejection client = %s, want invoking tertiary", tc.cmd, got.client.identityID)
			}
			if !got.ephemeral || got.deferred {
				t.Fatalf("/%s rejection expected immediate ephemeral response, got %+v", tc.cmd, got)
			}
			text := RenderPlainText(got.pres)
			norm := strings.Join(strings.Fields(text), " ")
			if !strings.Contains(norm, "This voice channel is currently handled by another Cadence bot") || strings.Contains(text, "[primary]") || strings.Contains(text, "[tertiary]") {
				t.Fatalf("/%s rejection should use neutral ownership wording without identity prefix, got:\n%s", tc.cmd, text)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("/%s timed out waiting for rejection", tc.cmd)
		}
	}
	mu.Lock()
	if mutatingOps != 0 {
		t.Fatalf("rejected slash commands triggered %d operations, want 0", mutatingOps)
	}
	mu.Unlock()

	// 6. Owning identities in ch1 (primary) and ch2 (secondary) succeed independently.
	reg.router.HandleInteraction(primary.Client, makeTestSlashInteraction(t, guildID, 500, user1, "play", "query", "demo.mp3"))
	select {
	case got := <-replies:
		if got.client != primary.Client || got.pres.Tone != ToneSuccess {
			t.Fatalf("primary /play in ch1 = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("primary /play timed out")
	}

	reg.router.HandleInteraction(secondary.Client, makeTestSlashInteraction(t, guildID, 500, user2, "play", "query", "demo.mp3"))
	select {
	case got := <-replies:
		if got.client != secondary.Client || got.pres.Tone != ToneSuccess {
			t.Fatalf("secondary /play in ch2 = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("secondary /play timed out")
	}

	// 7. Unassigned ch3 preserves existing ReservePreferring allocation via tertiary.
	reg.router.HandleInteraction(tertiary.Client, makeTestSlashInteraction(t, guildID, 500, user3, "play", "query", "demo.mp3"))
	select {
	case got := <-replies:
		if got.client != tertiary.Client || got.pres.Tone != ToneSuccess {
			t.Fatalf("tertiary /play in unassigned ch3 = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tertiary /play in ch3 timed out")
	}
	if assignedID, ok := reg.allocator.LookupChannel(guildID, ch3); !ok || assignedID != "tertiary" {
		t.Fatalf("LookupChannel(ch3) = (%q, %v), want (tertiary, true)", assignedID, ok)
	}

	// 8. Deferred executeCommand defense-in-depth also rejects wrong identity under guild lock.
	raceOut := reg.router.executeCommand(context.Background(), tertiary.Client, commandRequest{
		Command:  "play",
		Arg:      "demo.mp3",
		GuildID:  guildID,
		AuthorID: user1,
		IsSlash:  true,
	})
	if raceOut.Presentation == nil || raceOut.Presentation.Tone != ToneError || !strings.Contains(strings.Join(strings.Fields(RenderPlainText(*raceOut.Presentation)), " "), "This voice channel is currently handled by another Cadence bot") || strings.Contains(RenderPlainText(*raceOut.Presentation), "[primary]") {
		t.Fatalf("executeCommand wrong-identity slash = %+v", raceOut.Presentation)
	}
}

func TestPrefixPooledRoutingAcrossDedupeWinnersAndConcurrentChannels(t *testing.T) {
	mediaDir := t.TempDir()
	trackPath := filepath.Join(mediaDir, "demo.mp3")
	if err := os.WriteFile(trackPath, []byte("audio"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
			{ID: "secondary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
			{ID: "tertiary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token3"), Gateway: newStubGateway()},
		},
		Version:      "v0.1.0",
		MediaRootDir: mediaDir,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	primary, _ := reg.Identity("primary")
	secondary, _ := reg.Identity("secondary")
	tertiary, _ := reg.Identity("tertiary")
	primary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9201}})
	secondary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9202}})
	tertiary.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 9203}})

	const guildID = snowflake.ID(88)
	const ch1 = snowflake.ID(401)
	const ch2 = snowflake.ID(402)
	const ch3 = snowflake.ID(403)
	const user1 = snowflake.ID(3001)
	const user2 = snowflake.ID(3002)
	const user3 = snowflake.ID(3003)
	const userNoVoice = snowflake.ID(3004)

	reg.router.voiceStateFn = func(_ *Client, gid, uid snowflake.ID) (disgodiscord.VoiceState, bool) {
		if gid != guildID {
			return disgodiscord.VoiceState{}, false
		}
		switch uid {
		case user1:
			c := ch1
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		case user2:
			c := ch2
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		case user3:
			c := ch3
			return disgodiscord.VoiceState{GuildID: gid, UserID: uid, ChannelID: &c}, true
		default:
			return disgodiscord.VoiceState{}, false
		}
	}

	var execMu sync.Mutex
	var execIDs []string
	var pbIDs []string
	reg.router.playbackFn = func(id *BotIdentity) *PlaybackManager {
		execMu.Lock()
		pbIDs = append(pbIDs, id.ID)
		execMu.Unlock()
		return nil
	}
	reg.router.newPCMFn = func(_ context.Context, _ string, _ audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return &stubPCMFrameSource{}, nil
	}
	reg.router.setSourceFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID, src audio.TrackSource) error {
		execMu.Lock()
		execIDs = append(execIDs, id.ID)
		execMu.Unlock()
		_ = src.Close()
		return nil
	}
	reg.router.clearSrcFn = func(id *BotIdentity, _ context.Context, _ snowflake.ID) error {
		execMu.Lock()
		execIDs = append(execIDs, id.ID)
		execMu.Unlock()
		return nil
	}
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		return nil
	}

	type reply struct {
		client *Client
		text   string
	}
	replies := make(chan reply, 32)
	reg.router.replyFn = func(c *Client, _ context.Context, _ snowflake.ID, content string) {
		replies <- reply{client: c, text: content}
	}
	reg.router.replyPresFn = func(c *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		replies <- reply{client: c, text: RenderPlainText(p)}
	}

	// Reserve primary for ch1 and secondary for ch2.
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch1, "primary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch1) error: %v", err)
	}
	_ = reg.allocator.Confirm(guildID, ch1, "primary")
	if _, _, err := reg.allocator.ReservePreferring(guildID, ch2, "secondary", reg.Identities()); err != nil {
		t.Fatalf("Reserve(ch2) error: %v", err)
	}
	_ = reg.allocator.Confirm(guildID, ch2, "secondary")

	bots := []*BotIdentity{primary, secondary, tertiary}
	var msgSeq snowflake.ID = 95000

	// 1-4. Regardless of whether primary, secondary, or tertiary wins dedupe,
	// ch1 executes & responds on primary, and ch2 executes & responds on secondary.
	for _, winner := range bots {
		// ch1 (!play demo.mp3)
		msgSeq++
		ev1 := newTestMessageEvent(guildID, 500, user1, false, false, "!play demo.mp3")
		ev1.MessageID = msgSeq
		reg.router.HandleMessage(winner.Client, ev1)
		for _, other := range bots {
			if other != winner {
				reg.router.HandleMessage(other.Client, ev1)
			}
		}
		select {
		case got := <-replies:
			if got.client != primary.Client {
				t.Fatalf("ch1 winner=%s reply=%s, want primary", winner.ID, got.client.identityID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("ch1 winner=%s timed out", winner.ID)
		}

		// ch2 (!stop)
		msgSeq++
		ev2 := newTestMessageEvent(guildID, 500, user2, false, false, "!stop")
		ev2.MessageID = msgSeq
		reg.router.HandleMessage(winner.Client, ev2)
		for _, other := range bots {
			if other != winner {
				reg.router.HandleMessage(other.Client, ev2)
			}
		}
		select {
		case got := <-replies:
			if got.client != secondary.Client {
				t.Fatalf("ch2 winner=%s reply=%s, want secondary", winner.ID, got.client.identityID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("ch2 winner=%s timed out", winner.ID)
		}
	}

	execMu.Lock()
	for i := 0; i < 3; i++ {
		if pbIDs[i*2] != "primary" || pbIDs[i*2+1] != "secondary" {
			t.Fatalf("unexpected PlaybackManager routing sequence: %v", pbIDs)
		}
		if execIDs[i*2] != "primary" || execIDs[i*2+1] != "secondary" {
			t.Fatalf("unexpected voice execution routing sequence: %v", execIDs)
		}
	}
	execMu.Unlock()

	// 5. Concurrent message delivery across ch1 and ch2 simultaneously.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			uid := user1
			if n%2 == 1 {
				uid = user2
			}
			ev := newTestMessageEvent(guildID, 500, uid, false, false, "!stop")
			ev.MessageID = snowflake.ID(96000 + n)
			winner := bots[n%len(bots)]
			reg.router.HandleMessage(winner.Client, ev)
			for _, other := range bots {
				if other != winner {
					reg.router.HandleMessage(other.Client, ev)
				}
			}
		}(i)
	}
	wg.Wait()
	for range 6 {
		select {
		case got := <-replies:
			if got.client != primary.Client && got.client != secondary.Client {
				t.Fatalf("concurrent reply routed to non-owning client %s", got.client.identityID)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent replies timed out")
		}
	}

	// 6. Unassigned ch3 preserves existing allocation (allocates tertiary, the remaining free bot).
	ev3 := newTestMessageEvent(guildID, 500, user3, false, false, "!play demo.mp3")
	ev3.MessageID = 97001
	reg.router.HandleMessage(primary.Client, ev3)
	reg.router.HandleMessage(secondary.Client, ev3)
	reg.router.HandleMessage(tertiary.Client, ev3)
	select {
	case got := <-replies:
		if got.client != tertiary.Client {
			t.Fatalf("unassigned ch3 allocated %s, want tertiary", got.client.identityID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unassigned ch3 timed out")
	}

	// 7. !help and !version remain usable without voice-channel ownership.
	for i, cmd := range []string{"!help", "!version"} {
		ev := newTestMessageEvent(guildID, 500, userNoVoice, false, false, cmd)
		ev.MessageID = snowflake.ID(98000 + i)
		reg.router.HandleMessage(tertiary.Client, ev)
		select {
		case got := <-replies:
			if got.client != primary.Client {
				t.Fatalf("%s without voice replied as %s, want primary", cmd, got.client.identityID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s timed out", cmd)
		}
	}
}
