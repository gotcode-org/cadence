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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/observe"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type fakeIntegrationVoiceConn struct {
	mu         sync.Mutex
	guildID    snowflake.ID
	channelID  *snowflake.ID
	openFn     func(ctx context.Context, channelID snowflake.ID) error
	closeFn    func(ctx context.Context) error
	closeCount atomic.Int32
}

func (c *fakeIntegrationVoiceConn) Open(ctx context.Context, channelID snowflake.ID, _, _ bool) error {
	c.mu.Lock()
	fn := c.openFn
	c.mu.Unlock()
	if fn != nil {
		if err := fn(ctx, channelID); err != nil {
			return err
		}
	}
	c.mu.Lock()
	id := channelID
	c.channelID = &id
	c.mu.Unlock()
	return nil
}

func (c *fakeIntegrationVoiceConn) Close(ctx context.Context) error {
	c.closeCount.Add(1)
	c.mu.Lock()
	fn := c.closeFn
	c.channelID = nil
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (c *fakeIntegrationVoiceConn) ChannelID() *snowflake.ID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.channelID
}

func scrapeMetricsText(t *testing.T, m *observe.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("ReadAll metrics: %v", err)
	}
	return string(body)
}

func dispatchReadyAndOpen(t *testing.T, c *Client, stub *stubGateway, botID snowflake.ID) {
	t.Helper()
	stub.SetStatus(gateway.StatusReady)
	if err := c.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
		User: disgodiscord.OAuth2User{ID: botID},
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady() error: %v", err)
	}
}

// ======================================================================================
// TestDiscordVoiceRoutingMultiGuildAndMetrics
// ======================================================================================
// TestDiscordVoiceRoutingMultiGuildAndMetrics verifies voice-state/server routing,
// bot-only disconnect filtering, multi-guild isolation, no duplicate metrics, and
// ordered shutdown.
func TestDiscordVoiceRoutingMultiGuildAndMetrics(t *testing.T) {
	stub := newStubGateway()
	metrics := observe.NewMetrics("6.0.1c2-test")
	botID := snowflake.ID(999000111)
	guildA := snowflake.ID(1001)
	guildB := snowflake.ID(1002)

	var (
		mu    sync.Mutex
		conns = make(map[snowflake.ID][]*fakeIntegrationVoiceConn)
	)
	c, err := NewClient(ClientOptions{
		Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Metrics: metrics,
		Gateway: stub,
		VoiceConnFactory: func(guildID snowflake.ID) (voice.VoiceConn, error) {
			fc := &fakeIntegrationVoiceConn{guildID: guildID}
			mu.Lock()
			conns[guildID] = append(conns[guildID], fc)
			mu.Unlock()
			return fc, nil
		},
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	// Join before Ready returns ErrClientNotReady.
	if err := c.Join(context.Background(), guildA, 5001); !errors.Is(err, ErrClientNotReady) {
		t.Fatalf("pre-Ready Join() = %v, want ErrClientNotReady", err)
	}

	dispatchReadyAndOpen(t, c, stub, botID)

	if err := c.Join(context.Background(), guildA, 5001); err != nil {
		t.Fatalf("Join(guildA) error: %v", err)
	}
	if err := c.Join(context.Background(), guildB, 6001); err != nil {
		t.Fatalf("Join(guildB) error: %v", err)
	}

	// Route VoiceServerUpdate to Guild A only.
	ep := "voice-a.discord.media"
	c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeVoiceServerUpdate, 2, gateway.EventVoiceServerUpdate{
		GuildID:  guildA,
		Endpoint: &ep,
	})

	// Non-bot VoiceStateUpdate(nil) must be ignored.
	c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeVoiceStateUpdate, 3, gateway.EventVoiceStateUpdate{
		VoiceState: disgodiscord.VoiceState{
			GuildID:   guildA,
			UserID:    snowflake.ID(424242),
			ChannelID: nil,
		},
	})

	// Guild A Move succeeds; Guild B stays connected independently.
	if err := c.Move(context.Background(), guildA, 5002); err != nil {
		t.Fatalf("Move(guildA) error: %v", err)
	}

	// External disconnect on Guild B only disconnects Guild B.
	c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeVoiceStateUpdate, 4, gateway.EventVoiceStateUpdate{
		VoiceState: disgodiscord.VoiceState{
			GuildID:   guildB,
			UserID:    botID,
			ChannelID: nil,
		},
	})

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		sessB, ok := c.Sessions().Get(guildB)
		if ok && sessB.State() == voice.StateDisconnected {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	sessB, _ := c.Sessions().Get(guildB)
	if sessB.State() != voice.StateDisconnected {
		t.Fatalf("guildB state = %s, want disconnected after external voice-state nil", sessB.State())
	}

	// Explicit Leave on Guild A, then repeated Leave (must not double-count explicit disconnect).
	if err := c.Leave(context.Background(), guildA); err != nil {
		t.Fatalf("Leave(guildA) error: %v", err)
	}
	if err := c.Leave(context.Background(), guildA); err != nil {
		t.Fatalf("repeated Leave(guildA) error: %v", err)
	}

	// Rejoin Guild B so Shutdown tears down 1 active session.
	if err := c.Join(context.Background(), guildB, 6002); err != nil {
		t.Fatalf("rejoin Guild B error: %v", err)
	}

	mText := scrapeMetricsText(t, metrics)
	for _, want := range []string{
		`cadence_voice_sessions_active 1`,
		`cadence_voice_operations_total{op="join",result="error"} 1`,
		`cadence_voice_operations_total{op="join",result="ok"} 3`,
		`cadence_voice_operations_total{op="move",result="ok"} 1`,
		`cadence_voice_operations_total{op="leave",result="ok"} 2`,
		`cadence_voice_disconnects_total{reason="move"} 1`,
		`cadence_voice_disconnects_total{reason="explicit"} 1`,
		`cadence_voice_disconnects_total{reason="external"} 1`,
	} {
		if !strings.Contains(mText, want) {
			t.Fatalf("metrics missing %q:\n%s", want, mText)
		}
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := c.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}

	mTextAfter := scrapeMetricsText(t, metrics)
	for _, want := range []string{
		`cadence_voice_sessions_active 0`,
		`cadence_voice_disconnects_total{reason="shutdown"} 1`,
	} {
		if !strings.Contains(mTextAfter, want) {
			t.Fatalf("post-shutdown metrics missing %q:\n%s", want, mTextAfter)
		}
	}

	snaps := c.Sessions().Status()
	if len(snaps) != 0 {
		t.Fatalf("expected SessionManager drained after Shutdown, got %d", len(snaps))
	}
	sessAView := conns[guildA]
	if len(sessAView) != 2 || sessAView[0].closeCount.Load() != 1 || sessAView[1].closeCount.Load() != 1 {
		t.Fatalf("unexpected guildA conn close counts: %+v", sessAView)
	}
}

// ======================================================================================
// TestDiscordVoiceConcurrentEventsAndShutdown
// ======================================================================================
// TestDiscordVoiceConcurrentEventsAndShutdown verifies concurrent voice event
// delivery, multi-guild Join/Move/Leave, and Shutdown canceling in-flight Join.
func TestDiscordVoiceConcurrentEventsAndShutdown(t *testing.T) {
	stub := newStubGateway()
	c, err := NewClient(ClientOptions{
		Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway: stub,
		VoiceConnFactory: func(guildID snowflake.ID) (voice.VoiceConn, error) {
			fc := &fakeIntegrationVoiceConn{guildID: guildID}
			if guildID == 9001 {
				fc.openFn = func(ctx context.Context, _ snowflake.ID) error {
					<-ctx.Done()
					return ctx.Err()
				}
			}
			return fc, nil
		},
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	dispatchReadyAndOpen(t, c, stub, snowflake.ID(888000111))

	blockedJoinErr := make(chan error, 1)
	go func() {
		blockedJoinErr <- c.Join(context.Background(), 9001, 10)
	}()

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			gid := snowflake.ID(7000 + idx)
			_ = c.Join(context.Background(), gid, snowflake.ID(100+idx))
			ep := "voice.discord.media"
			c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeVoiceServerUpdate, idx+10, gateway.EventVoiceServerUpdate{
				GuildID:  gid,
				Endpoint: &ep,
			})
			_ = c.Leave(context.Background(), gid)
		}(i)
	}
	wg.Wait()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := c.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	if err := <-blockedJoinErr; !errors.Is(err, ErrClientClosed) {
		t.Fatalf("in-flight Join during Shutdown = %v, want ErrClientClosed", err)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("DAVE TrackedCount() = %d, want 0 after Shutdown", c.DAVEFactory().TrackedCount())
	}
}
