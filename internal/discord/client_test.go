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
	"io"
	"log/slog"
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

type stubGateway struct {
	mu      sync.Mutex
	status  gateway.Status
	latency time.Duration
	intents gateway.Intents
	openFn  func(context.Context) error
	closeFn func(context.Context)
}

func newStubGateway() *stubGateway {
	return &stubGateway{
		status:  gateway.StatusUnconnected,
		intents: RequiredIntents,
	}
}

func (g *stubGateway) ShardID() int               { return 0 }
func (g *stubGateway) ShardCount() int            { return 1 }
func (g *stubGateway) SessionID() *string         { return nil }
func (g *stubGateway) LastSequenceReceived() *int { return nil }
func (g *stubGateway) ResumeURL() *string         { return nil }
func (g *stubGateway) Intents() gateway.Intents   { return g.intents }
func (g *stubGateway) Presence() *gateway.MessageDataPresenceUpdate {
	return nil
}

func (g *stubGateway) SetStatus(s gateway.Status) {
	g.mu.Lock()
	g.status = s
	g.mu.Unlock()
}

func (g *stubGateway) Status() gateway.Status {
	g.mu.Lock()
	s := g.status
	g.mu.Unlock()
	return s
}

func (g *stubGateway) SetLatency(d time.Duration) {
	g.mu.Lock()
	g.latency = d
	g.mu.Unlock()
}

func (g *stubGateway) Latency() time.Duration {
	g.mu.Lock()
	d := g.latency
	g.mu.Unlock()
	return d
}

func (g *stubGateway) Open(ctx context.Context) error {
	g.mu.Lock()
	fn := g.openFn
	g.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	g.SetStatus(gateway.StatusReady)
	return nil
}

func (g *stubGateway) Close(ctx context.Context) {
	g.SetStatus(gateway.StatusDisconnected)
	g.mu.Lock()
	fn := g.closeFn
	g.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

func (g *stubGateway) CloseWithCode(ctx context.Context, _ int, _ string) {
	g.Close(ctx)
}

func (g *stubGateway) Send(_ context.Context, _ gateway.Opcode, _ gateway.MessageData) error {
	return nil
}

// ======================================================================================
// TestNewClientValidationAndLogging
// ======================================================================================
// TestNewClientValidationAndLogging verifies empty token rejection, minimal
// intents, Info-clamped DisGo logging, and token redaction.
func TestNewClientValidationAndLogging(t *testing.T) {
	if _, err := NewClient(ClientOptions{}); !errors.Is(err, ErrEmptyToken) {
		t.Fatalf("NewClient(empty) = %v, want ErrEmptyToken", err)
	}

	var buf bytes.Buffer
	secret := "MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.secret"
	baseLogger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	stub := newStubGateway()
	c, err := NewClient(ClientOptions{
		Token:   config.Secret(secret),
		Logger:  baseLogger,
		Gateway: stub,
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	if c.Intents() != RequiredIntents || c.Intents() != (gateway.IntentGuilds|gateway.IntentGuildVoiceStates) {
		t.Fatalf("Intents() = %v, want IntentGuilds|IntentGuildVoiceStates", c.Intents())
	}

	c.Raw().Logger.Debug("disgo debug secret payload", slog.String("token", secret))
	c.Raw().Logger.Info("disgo info message", slog.String("token", secret))

	out := buf.String()
	if strings.Contains(out, "disgo debug secret payload") {
		t.Fatalf("DisGo debug log was not clamped at Info: %s", out)
	}
	if !strings.Contains(out, "disgo info message") {
		t.Fatalf("DisGo info log missing: %s", out)
	}
	if strings.Contains(out, secret) {
		t.Fatalf("token leaked in DisGo logger output: %s", out)
	}
}

// ======================================================================================
// TestOpenWaitReadyAndReconnectTransitions
// ======================================================================================
// TestOpenWaitReadyAndReconnectTransitions verifies Open, WaitReady, BotUserID,
// and Ready -> Disconnected/Resuming -> Ready readiness transitions.
func TestOpenWaitReadyAndReconnectTransitions(t *testing.T) {
	stub := newStubGateway()
	stub.SetLatency(25 * time.Millisecond)

	metrics := observe.NewMetrics("6.0.1b-test")
	var c *Client
	stub.openFn = func(_ context.Context) error {
		stub.SetStatus(gateway.StatusReady)
		return nil
	}

	var err error
	c, err = NewClient(ClientOptions{
		Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Metrics: metrics,
		Gateway: stub,
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	if ready, reason := c.ReadyStatus(); ready || reason != "connecting to discord" {
		t.Fatalf("initial ReadyStatus() = (%v, %q), want (false, connecting to discord)", ready, reason)
	}

	if err := c.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	// Simulate Ready listener arriving asynchronously after OpenGateway returns.
	botID := snowflake.ID(987654321)
	go func() {
		time.Sleep(10 * time.Millisecond)
		c.onReady(&events.Ready{
			EventReady: gateway.EventReady{
				User: disgodiscord.OAuth2User{ID: botID},
			},
		})
	}()

	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.WaitReady(waitCtx); err != nil {
		t.Fatalf("WaitReady() error: %v", err)
	}
	if got := c.BotUserID(); got != botID {
		t.Fatalf("BotUserID() = %d, want %d", got, botID)
	}
	if ready, reason := c.ReadyStatus(); !ready || reason != "ready" {
		t.Fatalf("ReadyStatus() after Ready = (%v, %q), want (true, ready)", ready, reason)
	}
	if c.Latency() != 25*time.Millisecond {
		t.Fatalf("Latency() = %s, want 25ms", c.Latency())
	}

	// Simulate transient disconnect and resume cycle.
	stub.SetStatus(gateway.StatusDisconnected)
	if ready, reason := c.ReadyStatus(); ready || reason != "gateway reconnecting" {
		t.Fatalf("ReadyStatus() during disconnect = (%v, %q), want (false, gateway reconnecting)", ready, reason)
	}
	stub.SetStatus(gateway.StatusResuming)
	if ready, reason := c.ReadyStatus(); ready || reason != "gateway reconnecting" {
		t.Fatalf("ReadyStatus() during resume = (%v, %q), want (false, gateway reconnecting)", ready, reason)
	}
	stub.SetStatus(gateway.StatusReady)
	c.onResumed(&events.Resumed{})
	if ready, reason := c.ReadyStatus(); !ready || reason != "ready" {
		t.Fatalf("ReadyStatus() after Resumed = (%v, %q), want (true, ready)", ready, reason)
	}
}

// ======================================================================================
// TestStartupTimeoutAndFatalClose
// ======================================================================================
// TestStartupTimeoutAndFatalClose verifies WaitReady timeout and fatal gateway
// closure unblocking WaitReady and marking readiness false.
func TestStartupTimeoutAndFatalClose(t *testing.T) {
	t.Run("WaitReadyTimeout", func(t *testing.T) {
		stub := newStubGateway()
		c, err := NewClient(ClientOptions{
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway: stub,
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer func() { _ = c.Shutdown(context.Background()) }()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := c.WaitReady(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitReady() = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("FatalGatewayClose", func(t *testing.T) {
		stub := newStubGateway()
		c, err := NewClient(ClientOptions{
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway: stub,
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer func() { _ = c.Shutdown(context.Background()) }()

		fatalErr := errors.New("4004 authentication failed")
		go func() {
			time.Sleep(10 * time.Millisecond)
			c.onGatewayClosed(stub, fatalErr)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := c.WaitReady(ctx); !errors.Is(err, ErrGatewayClosed) {
			t.Fatalf("WaitReady() = %v, want ErrGatewayClosed", err)
		}
		if ready, reason := c.ReadyStatus(); ready || reason != "gateway closed" {
			t.Fatalf("ReadyStatus() after fatal close = (%v, %q), want (false, gateway closed)", ready, reason)
		}
	})
}

// ======================================================================================
// TestShutdownCancelsInFlightOpenAndIsIdempotent
// ======================================================================================
// TestShutdownCancelsInFlightOpenAndIsIdempotent verifies that Shutdown cancels an
// in-flight Open, respects bounded timeouts when Close stalls, and is idempotent
// across concurrent callers.
func TestShutdownCancelsInFlightOpenAndIsIdempotent(t *testing.T) {
	t.Run("CancelsInFlightOpenAndConcurrentShutdown", func(t *testing.T) {
		stub := newStubGateway()
		openStarted := make(chan struct{})
		stub.openFn = func(ctx context.Context) error {
			close(openStarted)
			<-ctx.Done()
			return ctx.Err()
		}

		c, err := NewClient(ClientOptions{
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway: stub,
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}

		openErrCh := make(chan error, 1)
		go func() {
			openErrCh <- c.Open(context.Background())
		}()
		<-openStarted

		var wg sync.WaitGroup
		errs := make([]error, 4)
		for i := range errs {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				errs[idx] = c.Shutdown(ctx)
			}(i)
		}
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("Shutdown[%d] error: %v", i, err)
			}
		}
		if err := <-openErrCh; !errors.Is(err, ErrClientClosed) {
			t.Fatalf("Open() after Shutdown = %v, want ErrClientClosed", err)
		}
		if ready, reason := c.ReadyStatus(); ready || reason != "shutting down" {
			t.Fatalf("ReadyStatus() after Shutdown = (%v, %q), want (false, shutting down)", ready, reason)
		}
		if err := c.Open(context.Background()); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("post-Shutdown Open() = %v, want ErrClientClosed", err)
		}
	})

	t.Run("BoundedShutdownOnStalledClose", func(t *testing.T) {
		stub := newStubGateway()
		releaseClose := make(chan struct{})
		stub.closeFn = func(_ context.Context) {
			<-releaseClose
		}

		c, err := NewClient(ClientOptions{
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway: stub,
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer close(releaseClose)

		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		if err := c.Shutdown(ctx); !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Shutdown(stalled) = %v, want ErrShutdownTimeout", err)
		}
	})
}

// ======================================================================================
// TestClientCommandIntentsAndSourceHelpers
// ======================================================================================
// TestClientCommandIntentsAndSourceHelpers verifies conditional command intents and
// Client.SetSource / ClearSource error handling when no session exists or after Shutdown.
func TestClientCommandIntentsAndSourceHelpers(t *testing.T) {
	c, err := NewClient(ClientOptions{
		Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:      newStubGateway(),
		MediaRootDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	if c.Intents() != CommandIntents {
		t.Fatalf("Intents() = %v, want CommandIntents (%v)", c.Intents(), CommandIntents)
	}

	tone, err := audio.NewToneSource(audio.ToneOptions{MaxFrames: 1})
	if err != nil {
		t.Fatalf("NewToneSource() error: %v", err)
	}
	enc, err := audio.NewPCMEncoderSource(tone, audio.PCMEncoderOptions{})
	if err != nil {
		_ = tone.Close()
		t.Fatalf("NewPCMEncoderSource() error: %v", err)
	}
	defer func() { _ = enc.Close() }()

	if err := c.SetSource(context.Background(), 42, enc); !errors.Is(err, voice.ErrSessionNotFound) {
		t.Fatalf("SetSource(missing) = %v, want ErrSessionNotFound", err)
	}
	if err := c.ClearSource(context.Background(), 42); !errors.Is(err, voice.ErrSessionNotFound) {
		t.Fatalf("ClearSource(missing) = %v, want ErrSessionNotFound", err)
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	if err := c.SetSource(context.Background(), 42, enc); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("SetSource(closed) = %v, want ErrClientClosed", err)
	}
	if err := c.ClearSource(context.Background(), 42); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("ClearSource(closed) = %v, want ErrClientClosed", err)
	}
}

func TestClientIdentityOptionsAndExternalDisconnectHook(t *testing.T) {
	stub := newStubGateway()
	metrics := observe.NewMetrics("6.0.4-test")
	var sentinelCalled atomic.Bool
	metrics.SetGatewayStatusChecks(func() bool {
		sentinelCalled.Store(true)
		return true
	}, nil)

	discCh := make(chan snowflake.ID, 1)
	c, err := NewClient(ClientOptions{
		IdentityID:              "primary",
		Token:                   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:                 stub,
		Metrics:                 metrics,
		DisableMetricsCallbacks: true,
		OnExternalDisconnect: func(guildID snowflake.ID) {
			discCh <- guildID
		},
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	if c.IdentityID() != "primary" {
		t.Fatalf("IdentityID() = %q, want primary", c.IdentityID())
	}
	// DisableMetricsCallbacks must not overwrite the existing gateway callback on metrics.
	if err := c.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	c.mu.Lock()
	c.readyUserID = 999
	c.mu.Unlock()
	c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
		GenericGuildVoiceState: &events.GenericGuildVoiceState{
			VoiceState: disgodiscord.VoiceState{
				GuildID: 777,
				UserID:  999,
			},
		},
	})
	select {
	case gid := <-discCh:
		if gid != 777 {
			t.Fatalf("OnExternalDisconnect guildID = %d, want 777", gid)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OnExternalDisconnect")
	}
}

func TestClientPlaybackOwnershipExternalDisconnectAndRegistration(t *testing.T) {
	t.Run("PlaybackInitializedWithoutMediaRootAndWithMediaRoot", func(t *testing.T) {
		cNoMedia, err := NewClient(ClientOptions{
			Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway: newStubGateway(),
		})
		if err != nil {
			t.Fatalf("NewClient(no media) error: %v", err)
		}
		defer func() { _ = cNoMedia.Shutdown(context.Background()) }()
		if cNoMedia.playback == nil {
			t.Fatal("expected cNoMedia.playback != nil when MediaRootDir is empty")
		}

		cMedia, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewClient(media) error: %v", err)
		}
		defer func() { _ = cMedia.Shutdown(context.Background()) }()
		if cMedia.playback == nil {
			t.Fatal("expected cMedia.playback != nil when MediaRootDir is set")
		}
	})

	t.Run("SlashRegistrationOnceOnFirstReadyOnly", func(t *testing.T) {
		var regCalls atomic.Int32
		regDone := make(chan struct{}, 2)
		c, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
			InteractionHandler: func(*Client, *events.ApplicationCommandInteractionCreate) {
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer func() { _ = c.Shutdown(context.Background()) }()

		c.registerCommandsFn = func(context.Context) error {
			regCalls.Add(1)
			regDone <- struct{}{}
			return errors.New("simulated transient reg error")
		}

		// First Ready triggers registration once; failure does not break readiness.
		c.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 12345}})
		select {
		case <-regDone:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for first-ready slash command registration")
		}
		// Subsequent reconnect Ready must NOT re-register.
		c.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 12345}})
		time.Sleep(20 * time.Millisecond)
		if got := regCalls.Load(); got != 1 {
			t.Fatalf("registerCommandsFn called %d times, want 1", got)
		}
	})

	t.Run("PlaybackTimeoutDuringShutdownStillShutsDownSessions", func(t *testing.T) {
		c, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}

		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		c.playback.openTrack = func(context.Context, TrackSpec) (audio.TrackSource, error) {
			close(openStarted)
			<-releaseOpen
			return &fakePlaybackTrack{name: "late.mp3"}, nil
		}

		playErr := make(chan error, 1)
		go func() {
			_, err := c.playback.Play(context.Background(), 808, TrackSpec{Source: "late.mp3"})
			playErr <- err
		}()
		<-openStarted

		shutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err = c.Shutdown(shutCtx)
		if !errors.Is(err, ErrPlaybackTimeout) {
			t.Fatalf("Client.Shutdown() = %v, want ErrPlaybackTimeout", err)
		}
		close(releaseOpen)
		if err := <-playErr; !errors.Is(err, ErrPlaybackClosed) {
			t.Fatalf("Play after Shutdown = %v, want ErrPlaybackClosed", err)
		}
		if joinErr := c.sessions.Join(context.Background(), 808, 1); !errors.Is(joinErr, voice.ErrManagerClosed) {
			t.Fatalf("sessions.Join after Client.Shutdown = %v, want ErrManagerClosed", joinErr)
		}
	})

	t.Run("ExternalDisconnectClearsPlaybackBeforeRelease", func(t *testing.T) {
		discCh := make(chan snowflake.ID, 1)
		c, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
			VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
				return &integrationVoiceConn{tr: integrationTransport{}}, nil
			},
			OnExternalDisconnect: func(guildID snowflake.ID) {
				discCh <- guildID
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer func() { _ = c.Shutdown(context.Background()) }()

		c.playback.openTrack = func(context.Context, TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: "song.mp3"}, nil
		}
		if err := c.sessions.Join(context.Background(), 909, 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		if _, err := c.playback.Play(context.Background(), 909, TrackSpec{Source: "song.mp3"}); err != nil {
			t.Fatalf("Play() error: %v", err)
		}

		c.mu.Lock()
		c.readySeen = true
		c.readyUserID = 999
		c.mu.Unlock()
		c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
			GenericGuildVoiceState: &events.GenericGuildVoiceState{
				VoiceState: disgodiscord.VoiceState{GuildID: 909, UserID: 999},
			},
		})

		select {
		case gid := <-discCh:
			if gid != 909 {
				t.Fatalf("OnExternalDisconnect = %d, want 909", gid)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for OnExternalDisconnect")
		}
		if snap := c.playback.Snapshot(909); snap.State != PlaybackIdle || snap.Current != nil {
			t.Fatalf("playback state after external disconnect = %+v, want PlaybackIdle/nil", snap)
		}
	})
}

type blockingNextTrack struct {
	started    chan struct{}
	release    chan struct{}
	once       sync.Once
	closeCount atomic.Int32
}

func (b *blockingNextTrack) NextFrame(context.Context) ([]byte, error) {
	return nil, io.EOF
}

func (b *blockingNextTrack) Close() error {
	b.closeCount.Add(1)
	b.once.Do(func() { close(b.started) })
	<-b.release
	return nil
}

func TestClientOrphanSenderCleanupOnWedgedRemove(t *testing.T) {
	t.Run("ConcurrentRemoveAlreadyTimedOutStillQuarantinesUntilSenderDone", func(t *testing.T) {
		c, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
			VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
				return &integrationVoiceConn{tr: integrationTransport{}}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		defer func() { _ = c.Shutdown(context.Background()) }()

		src := &blockingNextTrack{
			started: make(chan struct{}),
			release: make(chan struct{}),
		}
		c.playback.openTrack = func(context.Context, TrackSpec) (audio.TrackSource, error) {
			return src, nil
		}

		const g = snowflake.ID(951)
		if err := c.sessions.Join(context.Background(), g, 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		sess, ok := c.sessions.Get(g)
		if !ok {
			t.Fatal("expected GuildSession")
		}
		if _, err := c.playback.Play(context.Background(), g, TrackSpec{Source: "wedged.mp3"}); err != nil {
			t.Fatalf("Play() error: %v", err)
		}

		// Simulate an earlier Remove timing out while AudioSender is blocked closing its TrackSource.
		remCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		remErr := c.sessions.Remove(remCtx, g)
		cancel()
		<-src.started
		if !errors.Is(remErr, voice.ErrSenderShutdownTimeout) && !errors.Is(remErr, context.DeadlineExceeded) {
			t.Fatalf("initial Remove() = %v, want timeout", remErr)
		}

		// Subsequent Remove returns nil because g is gone from m.sessions, but SenderDone is still open.
		if removeAndConfirmSenderDone(c.sessions, g, sess, 50*time.Millisecond) {
			t.Fatal("removeAndConfirmSenderDone() = true while SenderDone is still open")
		}

		clearedCh := make(chan struct{}, 1)
		if !c.scheduleGuildCleanup(g, sess, func() { clearedCh <- struct{}{} }) {
			t.Fatal("scheduleGuildCleanup() = false, want true")
		}
		// Duplicate schedule for the same guild must be rejected.
		if c.scheduleGuildCleanup(g, sess, func() {}) {
			t.Fatal("duplicate scheduleGuildCleanup() = true, want false")
		}

		select {
		case <-clearedCh:
			t.Fatal("onCleared ran before SenderDone closed")
		default:
		}

		// Unblock NextFrame -> SenderDone closes -> ForceResetGuild runs -> onCleared runs.
		close(src.release)
		select {
		case <-clearedCh:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for onCleared after SenderDone closed")
		}
		if snap := c.playback.Snapshot(g); snap.State != PlaybackIdle || snap.Current != nil {
			t.Fatalf("playback state after cleanup = %+v, want PlaybackIdle/nil", snap)
		}
		if src.closeCount.Load() != 1 {
			t.Fatalf("src closeCount = %d, want 1", src.closeCount.Load())
		}
	})

	t.Run("ShutdownDuringOrphanSenderSkipsReleaseAndDrains", func(t *testing.T) {
		c, err := NewClient(ClientOptions{
			Token:        config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:      newStubGateway(),
			MediaRootDir: t.TempDir(),
			VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
				return &integrationVoiceConn{tr: integrationTransport{}}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}

		src := &blockingNextTrack{
			started: make(chan struct{}),
			release: make(chan struct{}),
		}
		c.playback.openTrack = func(context.Context, TrackSpec) (audio.TrackSource, error) {
			return src, nil
		}

		const g = snowflake.ID(952)
		_ = c.sessions.Join(context.Background(), g, 10)
		sess, _ := c.sessions.Get(g)
		_, _ = c.playback.Play(context.Background(), g, TrackSpec{Source: "wedged.mp3"})

		remCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_ = c.sessions.Remove(remCtx, g)
		cancel()
		<-src.started

		var cleared atomic.Bool
		if !c.scheduleGuildCleanup(g, sess, func() { cleared.Store(true) }) {
			t.Fatal("scheduleGuildCleanup() = false, want true")
		}

		shutDone := make(chan error, 1)
		go func() {
			shutCtx, shutCancel := context.WithTimeout(context.Background(), time.Second)
			defer shutCancel()
			shutDone <- c.Shutdown(shutCtx)
		}()

		<-c.closingCh
		close(src.release)
		if err := <-shutDone; err != nil {
			t.Fatalf("Client.Shutdown() error: %v", err)
		}
		if cleared.Load() {
			t.Fatal("onCleared must not be called after Client.Shutdown began")
		}
	})
}

func TestClientSessionThreadsLifecycleAndMoveRaces(t *testing.T) {
	newClientForThreadTest := func(t *testing.T, r *fakeSessionThreadREST) *Client {
		t.Helper()
		c, err := NewClient(ClientOptions{
			IdentityID:        "primary",
			Token:             config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
			Gateway:           newStubGateway(),
			SessionThreadREST: r,
			VoiceConnFactory: func(snowflake.ID) (voice.VoiceConn, error) {
				return &integrationVoiceConn{tr: integrationTransport{}}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		c.playback.openTrack = func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		}
		if err := c.Open(context.Background()); err != nil {
			t.Fatalf("Open() error: %v", err)
		}
		c.mu.Lock()
		c.readySeen = true
		c.readyUserID = 999
		c.mu.Unlock()
		return c
	}

	const (
		guildID  = snowflake.ID(701)
		voiceCh1 = snowflake.ID(801)
		voiceCh2 = snowflake.ID(802)
		voiceCh3 = snowflake.ID(803)
		parentCh = snowflake.ID(901)
	)

	t.Run("observer_leave_external_move_and_move_echo_archive_once", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)
		c := newClientForThreadTest(t, r)
		defer func() { _ = c.Shutdown(context.Background()) }()

		ctx := context.Background()
		if err := c.Join(ctx, guildID, voiceCh1); err != nil {
			t.Fatalf("Join(1) error: %v", err)
		}
		c.sessionThreads.EnsureSession(ctx, guildID, voiceCh1, parentCh)
		if _, err := c.playback.Play(ctx, guildID, TrackSpec{Source: "a.mp3"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			return c.sessionThreads.ThreadID(guildID) != 0
		}, "expected session thread created via PlaybackManager.OnStateChanged")
		th1 := c.sessionThreads.ThreadID(guildID)

		// 1. Explicit Leave archives th1 once.
		if err := c.Leave(ctx, guildID); err != nil {
			t.Fatalf("Leave error: %v", err)
		}
		r.mu.Lock()
		if len(r.archivedThreads) != 1 || r.archivedThreads[0] != th1 {
			t.Fatalf("expected [%d] archived on Leave, got %+v", th1, r.archivedThreads)
		}
		r.mu.Unlock()

		// 2. Rejoin + Move racing with onGuildVoiceStateUpdate disconnect echo and target update.
		if err := c.Join(ctx, guildID, voiceCh1); err != nil {
			t.Fatalf("Join(2) error: %v", err)
		}
		c.sessionThreads.EnsureSession(ctx, guildID, voiceCh1, parentCh)
		if _, err := c.playback.Play(ctx, guildID, TrackSpec{Source: "b.mp3"}); err != nil {
			t.Fatalf("Play(2) error: %v", err)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			return c.sessionThreads.ThreadID(guildID) != 0
		}, "expected second session thread created")
		th2 := c.sessionThreads.ThreadID(guildID)

		if err := c.Move(ctx, guildID, voiceCh2); err != nil {
			t.Fatalf("Move error: %v", err)
		}
		// Simulate gateway voice state update for the target channel after Move.
		targetID := voiceCh2
		c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
			GenericGuildVoiceState: &events.GenericGuildVoiceState{
				VoiceState: disgodiscord.VoiceState{GuildID: guildID, UserID: 999, ChannelID: &targetID},
			},
		})

		r.mu.Lock()
		if len(r.archivedThreads) != 2 || r.archivedThreads[1] != th2 {
			t.Fatalf("expected th2 (%d) archived once on Move, got %+v", th2, r.archivedThreads)
		}
		r.mu.Unlock()
		if c.sessionThreads.ThreadID(guildID) != 0 {
			t.Fatalf("expected no active thread recreated after Move echo, got %d", c.sessionThreads.ThreadID(guildID))
		}

		// 3. External admin move in onGuildVoiceStateUpdate archives active thread once.
		c.sessionThreads.EnsureSession(ctx, guildID, voiceCh2, parentCh)
		if _, err := c.playback.Play(ctx, guildID, TrackSpec{Source: "c.mp3"}); err != nil {
			t.Fatalf("Play(3) error: %v", err)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			return c.sessionThreads.ThreadID(guildID) != 0
		}, "expected third session thread created")
		th3 := c.sessionThreads.ThreadID(guildID)

		extTarget := voiceCh3
		c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
			GenericGuildVoiceState: &events.GenericGuildVoiceState{
				VoiceState: disgodiscord.VoiceState{GuildID: guildID, UserID: 999, ChannelID: &extTarget},
			},
		})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.archivedThreads) == 3 && r.archivedThreads[2] == th3
		}, "expected external voice move to archive th3")

		// 4. External disconnect (ChannelID == nil) archives active session thread once.
		c.sessionThreads.EnsureSession(ctx, guildID, voiceCh3, parentCh)
		if _, err := c.playback.Play(ctx, guildID, TrackSpec{Source: "extdisc.mp3"}); err != nil {
			t.Fatalf("Play(4) error: %v", err)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			return c.sessionThreads.ThreadID(guildID) != 0
		}, "expected fourth session thread created")
		th4 := c.sessionThreads.ThreadID(guildID)

		c.onGuildVoiceStateUpdate(&events.GuildVoiceStateUpdate{
			GenericGuildVoiceState: &events.GenericGuildVoiceState{
				VoiceState: disgodiscord.VoiceState{GuildID: guildID, UserID: 999, ChannelID: nil},
			},
		})
		waitThreadUntil(t, 2*time.Second, func() bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.archivedThreads) == 4 && r.archivedThreads[3] == th4
		}, "expected external disconnect (ChannelID == nil) to archive th4")
	})

	t.Run("shutdown_archives_active_session_thread_before_returning", func(t *testing.T) {
		r := newFakeSessionThreadREST()
		r.channels[parentCh] = mustTextChannel(t, parentCh)
		c := newClientForThreadTest(t, r)

		ctx := context.Background()
		if err := c.Join(ctx, guildID, voiceCh1); err != nil {
			t.Fatalf("Join error: %v", err)
		}
		c.sessionThreads.EnsureSession(ctx, guildID, voiceCh1, parentCh)
		if _, err := c.playback.Play(ctx, guildID, TrackSpec{Source: "d.mp3"}); err != nil {
			t.Fatalf("Play error: %v", err)
		}
		waitThreadUntil(t, 2*time.Second, func() bool {
			return c.sessionThreads.ThreadID(guildID) != 0
		}, "expected active thread before Shutdown")
		th := c.sessionThreads.ThreadID(guildID)

		if err := c.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
		r.mu.Lock()
		archived := len(r.archivedThreads) == 1 && r.archivedThreads[0] == th
		r.mu.Unlock()
		if !archived {
			t.Fatalf("expected thread %d archived during Shutdown, got %+v", th, r.archivedThreads)
		}
	})
}
