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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type ctxWaitTrack struct{}

func (ctxWaitTrack) NextFrame(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (ctxWaitTrack) Close() error { return nil }

func newEmptyChannelTestClient(t *testing.T, botID snowflake.ID, grace time.Duration, onRelease func(snowflake.ID)) *Client {
	t.Helper()
	c, err := NewClient(ClientOptions{
		IdentityID:              "primary",
		Token:                   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:                 newStubGateway(),
		MediaRootDir:            t.TempDir(),
		EmptyChannelGracePeriod: grace,
		VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
			return &integrationVoiceConn{tr: integrationTransport{}}, nil
		},
		OnExternalDisconnect: onRelease,
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	c.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: botID}})
	c.playback.openTrack = func(context.Context, TrackSpec) (audio.TrackSource, error) {
		return ctxWaitTrack{}, nil
	}
	return c
}

func simVoiceStateEvent(c *Client, guildID, userID snowflake.ID, channelID *snowflake.ID, isBot bool) {
	if channelID == nil {
		c.raw.Caches.RemoveVoiceState(guildID, userID)
	} else {
		c.raw.Caches.AddVoiceState(disgodiscord.VoiceState{
			GuildID:   guildID,
			UserID:    userID,
			ChannelID: channelID,
		})
	}
	c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
		GenericGuildVoiceState: &events.GenericGuildVoiceState{
			VoiceState: disgodiscord.VoiceState{
				GuildID:   guildID,
				UserID:    userID,
				ChannelID: channelID,
			},
			Member: disgodiscord.Member{
				GuildID: guildID,
				User: disgodiscord.User{
					ID:  userID,
					Bot: isBot,
				},
			},
		},
	})
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestEmptyChannelAutoDisconnect(t *testing.T) {
	const (
		botID   = snowflake.ID(1000)
		humanID = snowflake.ID(2001)
		otherID = snowflake.ID(2002)
		guildID = snowflake.ID(3001)
		ch1     = snowflake.ID(4001)
		ch2     = snowflake.ID(4002)
	)

	t.Run("LastHumanLeavesAndGracePeriodExpires", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		c1 := ch1
		simVoiceStateEvent(c, guildID, humanID, &c1, false)
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		if _, err := c.playback.Play(context.Background(), guildID, TrackSpec{Source: "a.mp3"}); err != nil {
			t.Fatalf("Play(a) error: %v", err)
		}
		if _, err := c.playback.Play(context.Background(), guildID, TrackSpec{Source: "b.mp3"}); err != nil {
			t.Fatalf("Play(b) error: %v", err)
		}

		// Last human leaves.
		simVoiceStateEvent(c, guildID, humanID, nil, false)

		select {
		case g := <-released:
			if g != guildID {
				t.Fatalf("released guild = %d, want %d", g, guildID)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for auto-disconnect release")
		}

		sess, ok := c.sessions.Get(guildID)
		if !ok || sess.State() != voice.StateIdle {
			t.Fatalf("session state = %v (ok=%v), want StateIdle", sess.State(), ok)
		}
		snap := c.playback.Snapshot(guildID)
		if snap.State != PlaybackIdle || snap.Current != nil || len(snap.Queue) != 0 {
			t.Fatalf("playback snapshot after auto-leave = %+v, want idle with empty queue", snap)
		}
	})

	t.Run("AnotherBotRemainsNoHumans", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		c1 := ch1
		simVoiceStateEvent(c, guildID, humanID, &c1, false)
		simVoiceStateEvent(c, guildID, otherID, &c1, true)
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		// Human leaves, other bot remains.
		simVoiceStateEvent(c, guildID, humanID, nil, false)

		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("expected auto-disconnect when only another bot remains")
		}
	})

	t.Run("HumanReturnsDuringGracePeriod", func(t *testing.T) {
		var releaseCount atomic.Int32
		c := newEmptyChannelTestClient(t, botID, 80*time.Millisecond, func(snowflake.ID) {
			releaseCount.Add(1)
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		c1 := ch1
		simVoiceStateEvent(c, guildID, humanID, &c1, false)
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)
		if _, err := c.playback.Play(context.Background(), guildID, TrackSpec{Source: "a.mp3"}); err != nil {
			t.Fatalf("Play() error: %v", err)
		}

		// Human leaves, then returns before 80ms expires.
		simVoiceStateEvent(c, guildID, humanID, nil, false)
		time.Sleep(20 * time.Millisecond)
		simVoiceStateEvent(c, guildID, humanID, &c1, false)

		time.Sleep(110 * time.Millisecond)
		if releaseCount.Load() != 0 {
			t.Fatalf("releaseCount = %d, want 0 when human returned", releaseCount.Load())
		}
		sess, ok := c.sessions.Get(guildID)
		if !ok || sess.State() != voice.StateConnected {
			t.Fatalf("session state = %v, want StateConnected", sess.State())
		}
		if snap := c.playback.Snapshot(guildID); snap.State != PlaybackPlaying {
			t.Fatalf("playback state = %s, want playing", snap.State)
		}
	})

	t.Run("BotMovesBetweenChannels", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 60*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		// Join empty ch1 -> timer starts.
		c1 := ch1
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		// Move to ch2 where human is present -> timer must be canceled.
		time.Sleep(20 * time.Millisecond)
		c2 := ch2
		simVoiceStateEvent(c, guildID, humanID, &c2, false)
		if err := c.Move(context.Background(), guildID, ch2); err != nil {
			t.Fatalf("Move(ch2) error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c2, true)

		time.Sleep(80 * time.Millisecond)
		select {
		case <-released:
			t.Fatal("unexpected auto-disconnect after moving to occupied channel")
		default:
		}

		// Human leaves ch2 -> new timer starts and disconnects.
		simVoiceStateEvent(c, guildID, humanID, nil, false)
		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for disconnect after ch2 became empty")
		}
	})

	t.Run("BotJoinsEmptyChannel", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for auto-disconnect from empty channel")
		}
	})

	t.Run("MultipleGuildsIndependent", func(t *testing.T) {
		const guildB = snowflake.ID(3002)
		released := make(chan snowflake.ID, 2)
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		c1 := ch1
		c2 := ch2
		simVoiceStateEvent(c, guildID, humanID, &c1, false)
		simVoiceStateEvent(c, guildB, humanID, &c2, false)
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join(guildA) error: %v", err)
		}
		if err := c.Join(context.Background(), guildB, ch2); err != nil {
			t.Fatalf("Join(guildB) error: %v", err)
		}

		// Guild A becomes empty; guild B keeps its human.
		simVoiceStateEvent(c, guildID, humanID, nil, false)
		select {
		case g := <-released:
			if g != guildID {
				t.Fatalf("released guild = %d, want %d", g, guildID)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for guildA disconnect")
		}

		time.Sleep(60 * time.Millisecond)
		sessB, ok := c.sessions.Get(guildB)
		if !ok || sessB.State() != voice.StateConnected {
			t.Fatalf("guildB session state = %v, want StateConnected", sessB.State())
		}
	})

	t.Run("ExternalDisconnectDuringPendingTimer", func(t *testing.T) {
		released := make(chan snowflake.ID, 2)
		c := newEmptyChannelTestClient(t, botID, 80*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		c1 := ch1
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		// External disconnect arrives before 80ms timer expires.
		simVoiceStateEvent(c, guildID, botID, nil, true)
		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for external disconnect release")
		}
		time.Sleep(100 * time.Millisecond)
		select {
		case g := <-released:
			t.Fatalf("unexpected duplicate release for guild %d", g)
		default:
		}
	})

	t.Run("ShutdownWhileTimersPendingOrFiring", func(t *testing.T) {
		c := newEmptyChannelTestClient(t, botID, 15*time.Millisecond, nil)
		for i := range 5 {
			g := guildID + snowflake.ID(i)
			ch := ch1 + snowflake.ID(i)
			if err := c.Join(context.Background(), g, ch); err != nil {
				t.Fatalf("Join(%d) error: %v", g, err)
			}
		}
		time.Sleep(12 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := c.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown() error: %v", err)
		}
	})

	t.Run("UnknownUsersRESTLookupAndFailSafe", func(t *testing.T) {
		// Case 1: REST lookup fails -> treat as human (fail safe, no disconnect).
		var releaseCount atomic.Int32
		cFail := newEmptyChannelTestClient(t, botID, 30*time.Millisecond, func(snowflake.ID) {
			releaseCount.Add(1)
		})
		defer func() { _ = cFail.Shutdown(context.Background()) }()

		cFail.lookupMemberBotFn = func(context.Context, snowflake.ID, snowflake.ID) (bool, error) {
			return false, errors.New("rest unavailable")
		}
		c1 := ch1
		// Pre-populate VoiceStates directly without GuildVoiceStateUpdate Member info.
		cFail.raw.Caches.AddVoiceState(disgodiscord.VoiceState{
			GuildID:   guildID,
			UserID:    otherID,
			ChannelID: &c1,
		})
		if err := cFail.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		time.Sleep(80 * time.Millisecond)
		if releaseCount.Load() != 0 {
			t.Fatalf("releaseCount = %d, want 0 when REST lookup fails", releaseCount.Load())
		}

		// Case 2: REST lookup resolves unknown user as bot -> timer starts and disconnects.
		released := make(chan snowflake.ID, 1)
		cBot := newEmptyChannelTestClient(t, botID, 30*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = cBot.Shutdown(context.Background()) }()

		cBot.lookupMemberBotFn = func(context.Context, snowflake.ID, snowflake.ID) (bool, error) {
			return true, nil
		}
		cBot.raw.Caches.AddVoiceState(disgodiscord.VoiceState{
			GuildID:   guildID,
			UserID:    otherID,
			ChannelID: &c1,
		})
		if err := cBot.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for disconnect after REST resolved unknown user as bot")
		}
	})

	t.Run("ZeroGracePeriodDisabled", func(t *testing.T) {
		var releaseCount atomic.Int32
		c := newEmptyChannelTestClient(t, botID, 0, func(snowflake.ID) {
			releaseCount.Add(1)
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		time.Sleep(60 * time.Millisecond)
		if releaseCount.Load() != 0 {
			t.Fatalf("releaseCount = %d, want 0 when grace period is 0", releaseCount.Load())
		}
	})

	t.Run("ModeratorMoveToOccupiedChannelPreventsDeparture", func(t *testing.T) {
		var releaseCount atomic.Int32
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(snowflake.ID) {
			releaseCount.Add(1)
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		// Bot joins empty ch1 -> timer starts for ch1.
		c1 := ch1
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join(ch1) error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		// Human is in ch2; moderator drags bot from ch1 to ch2 (Client.Move NOT called).
		c2 := ch2
		simVoiceStateEvent(c, guildID, humanID, &c2, false)
		simVoiceStateEvent(c, guildID, botID, &c2, true)

		time.Sleep(80 * time.Millisecond)
		if releaseCount.Load() != 0 {
			t.Fatalf("releaseCount = %d, want 0 when moderator moved bot to occupied ch2", releaseCount.Load())
		}
		sess, ok := c.sessions.Get(guildID)
		if !ok || sess.State() != voice.StateConnected {
			t.Fatalf("session state = %v (ok=%v), want StateConnected", sess.State(), ok)
		}
	})

	t.Run("ModeratorMoveToEmptyChannelStartsGracePeriod", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 40*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		// Bot joins ch1 with human present.
		c1 := ch1
		simVoiceStateEvent(c, guildID, humanID, &c1, false)
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join(ch1) error: %v", err)
		}
		simVoiceStateEvent(c, guildID, botID, &c1, true)

		// Moderator drags bot from ch1 to empty ch2 (Client.Move NOT called).
		c2 := ch2
		simVoiceStateEvent(c, guildID, botID, &c2, true)

		select {
		case g := <-released:
			if g != guildID {
				t.Fatalf("released guild = %d, want %d", g, guildID)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for auto-disconnect after moderator moved bot to empty ch2")
		}
	})

	t.Run("BurstyUnknownMemberLookupsCoalesced", func(t *testing.T) {
		released := make(chan snowflake.ID, 1)
		c := newEmptyChannelTestClient(t, botID, 30*time.Millisecond, func(g snowflake.ID) {
			released <- g
		})
		defer func() { _ = c.Shutdown(context.Background()) }()

		var lookupCalls atomic.Int32
		lookupEntered := make(chan struct{}, 1)
		releaseLookup := make(chan struct{})
		c.lookupMemberBotFn = func(context.Context, snowflake.ID, snowflake.ID) (bool, error) {
			lookupCalls.Add(1)
			select {
			case lookupEntered <- struct{}{}:
			default:
			}
			<-releaseLookup
			return true, nil
		}

		c1 := ch1
		c.raw.Caches.AddVoiceState(disgodiscord.VoiceState{
			GuildID:   guildID,
			UserID:    otherID,
			ChannelID: &c1,
		})
		if err := c.Join(context.Background(), guildID, ch1); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		<-lookupEntered

		// Burst of concurrent evaluations while lookup is in flight.
		var wg sync.WaitGroup
		for range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.evaluateEmptyChannel(guildID)
			}()
		}
		wg.Wait()

		if got := lookupCalls.Load(); got != 1 {
			t.Fatalf("lookupCalls while in-flight = %d, want 1 (coalesced)", got)
		}
		close(releaseLookup)

		select {
		case <-released:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for disconnect after coalesced lookup resolved bot")
		}
	})
}

func TestMultipleBotIdentitiesEmptyChannelIndependent(t *testing.T) {
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{
				ID:      "primary",
				Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"),
				Gateway: newStubGateway(),
				VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
					return &integrationVoiceConn{tr: integrationTransport{}}, nil
				},
			},
			{
				ID:      "secondary",
				Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"),
				Gateway: newStubGateway(),
				VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
					return &integrationVoiceConn{tr: integrationTransport{}}, nil
				},
			},
		},
		MediaRootDir:            t.TempDir(),
		EmptyChannelGracePeriod: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()

	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("reg.Open() error: %v", err)
	}
	ids := reg.Identities()
	p := ids[0].Client
	s := ids[1].Client
	p.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})
	s.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1002}})

	const (
		guildA = snowflake.ID(5001)
		guildB = snowflake.ID(5002)
		chA    = snowflake.ID(6001)
		chB    = snowflake.ID(6002)
		human  = snowflake.ID(7001)
	)

	if _, _, err := reg.allocator.Reserve(guildA, chA, []*BotIdentity{ids[0]}); err != nil {
		t.Fatalf("Reserve(primary) error: %v", err)
	}
	if _, _, err := reg.allocator.Reserve(guildB, chB, []*BotIdentity{ids[1]}); err != nil {
		t.Fatalf("Reserve(secondary) error: %v", err)
	}
	if err := reg.allocator.Confirm(guildA, chA, "primary"); err != nil {
		t.Fatalf("Confirm(primary) error: %v", err)
	}
	if err := reg.allocator.Confirm(guildB, chB, "secondary"); err != nil {
		t.Fatalf("Confirm(secondary) error: %v", err)
	}

	chBVal := chB
	simVoiceStateEvent(s, guildB, human, &chBVal, false)
	if err := p.Join(context.Background(), guildA, chA); err != nil {
		t.Fatalf("primary Join() error: %v", err)
	}
	if err := s.Join(context.Background(), guildB, chB); err != nil {
		t.Fatalf("secondary Join() error: %v", err)
	}

	waitUntil(t, time.Second, "primary allocator released in guildA", func() bool {
		_, ok := reg.allocator.LookupChannel(guildA, chA)
		return !ok
	})

	if id, ok := reg.allocator.LookupChannel(guildB, chB); !ok || id != "secondary" {
		t.Fatalf("secondary allocator in guildB = (%q, %v), want (secondary, true)", id, ok)
	}
}

func TestConcurrentPlayJoinLeaveAndEmptyTimer(t *testing.T) {
	c := newEmptyChannelTestClient(t, 1000, 15*time.Millisecond, nil)
	defer func() { _ = c.Shutdown(context.Background()) }()

	const (
		guildID = snowflake.ID(8001)
		ch1     = snowflake.ID(9001)
		humanID = snowflake.ID(2001)
	)

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			unlock := c.guildLock(guildID)
			_ = c.Join(ctx, guildID, ch1)
			_, _ = c.playback.Play(ctx, guildID, TrackSpec{Source: fmt.Sprintf("t%d.mp3", idx)})
			unlock()

			c1 := ch1
			if idx%2 == 0 {
				simVoiceStateEvent(c, guildID, humanID, &c1, false)
			} else {
				simVoiceStateEvent(c, guildID, humanID, nil, false)
			}
			time.Sleep(10 * time.Millisecond)

			unlock2 := c.guildLock(guildID)
			_ = c.playback.HandleLeave(ctx, guildID)
			_ = c.Leave(ctx, guildID)
			unlock2()
		}(i)
	}
	wg.Wait()
}

func TestBotUserCacheBoundedEviction(t *testing.T) {
	cache := newBotUserCache(3)
	cache.Set(1, true)
	cache.Set(2, false)
	cache.Set(3, true)
	cache.Set(4, false) // evicts 1

	if _, ok := cache.Get(1); ok {
		t.Fatal("expected user 1 to be evicted")
	}
	for _, tc := range []struct {
		id  snowflake.ID
		bot bool
	}{
		{2, false},
		{3, true},
		{4, false},
	} {
		got, ok := cache.Get(tc.id)
		if !ok || got != tc.bot {
			t.Fatalf("Get(%d) = (%v, %v), want (%v, true)", tc.id, got, ok, tc.bot)
		}
	}
}

type fakeGuildSettingsStore struct {
	mu      sync.Mutex
	records map[string]GuildSettings
	getErr  error
	setErr  error
}

func newFakeGuildSettingsStore() *fakeGuildSettingsStore {
	return &fakeGuildSettingsStore{
		records: make(map[string]GuildSettings),
	}
}

func (f *fakeGuildSettingsStore) GetGuildSettings(_ context.Context, guildID string) (GuildSettings, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return GuildSettings{}, false, f.getErr
	}
	gs, ok := f.records[guildID]
	if !ok {
		return GuildSettings{}, false, nil
	}
	return gs, true, nil
}

func (f *fakeGuildSettingsStore) SetEmptyChannelGraceMs(_ context.Context, guildID string, graceMs *int64) (GuildSettings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.setErr != nil {
		return GuildSettings{}, f.setErr
	}
	gs := f.records[guildID]
	if graceMs == nil {
		gs.EmptyChannelGraceMs = nil
	} else {
		v := *graceMs
		gs.EmptyChannelGraceMs = &v
	}
	gs.UpdatedAt = time.Now().UTC()
	f.records[guildID] = gs
	return gs, nil
}

func TestEmptyChannelGracePeriodPerGuildOverrideAndFallback(t *testing.T) {
	const (
		guildID snowflake.ID = 77701
		botID   snowflake.ID = 99901
	)
	channelID := snowflake.ID(88801)
	store := newFakeGuildSettingsStore()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))

	released := make(chan snowflake.ID, 1)
	c := newEmptyChannelTestClient(t, botID, 60*time.Millisecond, func(g snowflake.ID) {
		released <- g
	})
	defer func() { _ = c.Shutdown(context.Background()) }()
	c.logger = logger
	c.guildSettings = store

	if err := c.Join(context.Background(), guildID, channelID); err != nil {
		t.Fatalf("Join() error: %v", err)
	}
	simVoiceStateEvent(c, guildID, botID, &channelID, true)

	// 1. Explicitly stored 0 disables auto-leave.
	zero := int64(0)
	_, _ = store.SetEmptyChannelGraceMs(context.Background(), guildID.String(), &zero)
	c.evaluateEmptyChannel(guildID)
	select {
	case g := <-released:
		t.Fatalf("unexpected release %d when guild empty_channel_grace_ms=0", g)
	case <-time.After(110 * time.Millisecond):
	}

	// 2. Database error falls back to global default and rate-limits warning logs.
	store.mu.Lock()
	store.getErr = errors.New("sqlite busy")
	store.mu.Unlock()
	c.logGuildSettingsLookupError(guildID, errors.New("sqlite busy"))
	c.logGuildSettingsLookupError(guildID, errors.New("sqlite busy"))
	if count := strings.Count(logBuf.String(), "failed to load guild settings"); count != 1 {
		t.Fatalf("rate-limited log count = %d, want 1\nlogs:\n%s", count, logBuf.String())
	}

	// 3. Clearing error and setting 25ms override triggers departure quickly.
	store.mu.Lock()
	store.getErr = nil
	store.mu.Unlock()
	shortMs := int64(25)
	_, _ = store.SetEmptyChannelGraceMs(context.Background(), guildID.String(), &shortMs)
	c.evaluateEmptyChannel(guildID)

	select {
	case g := <-released:
		if g != guildID {
			t.Fatalf("released guild = %d, want %d", g, guildID)
		}
	case <-time.After(time.Second):
		t.Fatal("expected session to disconnect after per-guild 25ms grace period")
	}
}

func TestEmptyChannelTimerReevaluationCancelsOnZero(t *testing.T) {
	const (
		guildID snowflake.ID = 77702
		botID   snowflake.ID = 99902
	)
	channelID := snowflake.ID(88802)
	store := newFakeGuildSettingsStore()
	c := newEmptyChannelTestClient(t, botID, 120*time.Millisecond, nil)
	defer func() { _ = c.Shutdown(context.Background()) }()
	c.guildSettings = store

	if err := c.Join(context.Background(), guildID, channelID); err != nil {
		t.Fatalf("Join() error: %v", err)
	}
	simVoiceStateEvent(c, guildID, botID, &channelID, true)

	// Timer should now be scheduled at 120ms. Update to 0 and re-evaluate immediately.
	zero := int64(0)
	_, _ = store.SetEmptyChannelGraceMs(context.Background(), guildID.String(), &zero)
	c.evaluateEmptyChannel(guildID)

	c.mu.Lock()
	_, hasTimer := c.emptyTimers[guildID]
	c.mu.Unlock()
	if hasTimer {
		t.Fatal("expected active empty-channel timer to be cancelled after setting grace to 0")
	}
}
