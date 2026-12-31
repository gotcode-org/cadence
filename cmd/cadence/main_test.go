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

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/dave"
	"gotcode.org/gotcode/cadence/internal/discord"
	"gotcode.org/gotcode/cadence/internal/storage"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type stubGateway struct {
	mu      sync.Mutex
	status  gateway.Status
	openFn  func(context.Context) error
	closeFn func(context.Context)
}

func (g *stubGateway) ShardID() int                                 { return 0 }
func (g *stubGateway) ShardCount() int                              { return 1 }
func (g *stubGateway) SessionID() *string                           { return nil }
func (g *stubGateway) LastSequenceReceived() *int                   { return nil }
func (g *stubGateway) ResumeURL() *string                           { return nil }
func (g *stubGateway) Intents() gateway.Intents                     { return discord.RequiredIntents }
func (g *stubGateway) Presence() *gateway.MessageDataPresenceUpdate { return nil }
func (g *stubGateway) Latency() time.Duration                       { return 15 * time.Millisecond }
func (g *stubGateway) Send(_ context.Context, _ gateway.Opcode, _ gateway.MessageData) error {
	return nil
}

func (g *stubGateway) Status() gateway.Status {
	g.mu.Lock()
	s := g.status
	g.mu.Unlock()
	return s
}

func (g *stubGateway) Open(ctx context.Context) error {
	g.mu.Lock()
	fn := g.openFn
	g.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	g.mu.Lock()
	g.status = gateway.StatusReady
	g.mu.Unlock()
	return nil
}

func (g *stubGateway) Close(ctx context.Context) {
	g.mu.Lock()
	g.status = gateway.StatusDisconnected
	fn := g.closeFn
	g.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

func (g *stubGateway) CloseWithCode(ctx context.Context, _ int, _ string) {
	g.Close(ctx)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// ======================================================================================
// syncBuffer.Write
// ======================================================================================
// Write appends p safely across concurrent log writes and test assertions.
func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	return n, err
}

// ======================================================================================
// syncBuffer.String
// ======================================================================================
// String returns a snapshot of the buffered log output.
func (b *syncBuffer) String() string {
	b.mu.Lock()
	s := b.buf.String()
	b.mu.Unlock()
	return s
}

// ======================================================================================
// TestRunInvalidConfigFailsWithoutSecretLeak
// ======================================================================================
// TestRunInvalidConfigFailsWithoutSecretLeak verifies run exits 1 on invalid config
// without emitting any supplied secret literal.
func TestRunInvalidConfigFailsWithoutSecretLeak(t *testing.T) {
	var stderr syncBuffer
	secret := "cadence-test-secret-do-not-leak"
	env := map[string]string{
		"CADENCE_DISCORD_TOKEN": secret,
		"CADENCE_LOG_LEVEL":     "invalid-level",
	}

	code := run(context.Background(), nil, func(k string) string { return env[k] }, &stderr, nil)
	if code != 1 {
		t.Fatalf("run() exit code = %d, want 1", code)
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatalf("stderr leaked secret value: %s", stderr.String())
	}
}

// ======================================================================================
// TestRunLifecycleHealthMetricsAndBoundedShutdown
// ======================================================================================
// TestRunLifecycleHealthMetricsAndBoundedShutdown verifies startup, readiness,
// Prometheus /metrics serving, secret redaction in startup logs, and clean shutdown.
func TestRunLifecycleHealthMetricsAndBoundedShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secret := "MTIzNDU2Nzg5MDEyMzQ1Njc4.cadence.synthetic"
	env := map[string]string{
		"CADENCE_DISCORD_TOKEN":                 secret,
		"CADENCE_OBS_LISTEN_ADDR":               "127.0.0.1:0",
		"CADENCE_SHUTDOWN_TIMEOUT":              "2s",
		"CADENCE_VOICE_CLOSE_TIMEOUT":           "4s",
		"CADENCE_VOICE_DETACH_TIMEOUT":          "350ms",
		"CADENCE_VOICE_MOVE_DISCONNECT_TIMEOUT": "5s",
		"CADENCE_VOICE_DAVE_READY_TIMEOUT":      "12s",
		"CADENCE_VOICE_DAVE_RECOVERY_TIMEOUT":   "7s",
	}

	var stderr syncBuffer
	readyCh := make(chan string, 1)
	codeCh := make(chan int, 1)

	var (
		capturedDAVEOpts    dave.FactoryOptions
		capturedClientOpts  discord.ClientOptions
		gwClosed            atomic.Bool
		voiceClosedBeforeGW atomic.Bool
	)
	daveBuilder := func(opts dave.FactoryOptions) (*dave.Factory, error) {
		capturedDAVEOpts = opts
		return dave.NewFactory(opts)
	}

	stub := &stubGateway{
		status: gateway.StatusUnconnected,
		closeFn: func(_ context.Context) {
			gwClosed.Store(true)
		},
	}
	var clientRef *discord.Client
	factory := func(opts discord.ClientOptions) (*discord.Client, error) {
		capturedClientOpts = opts
		opts.Gateway = stub
		opts.VoiceConnFactory = func(snowflake.ID) (voice.VoiceConn, error) {
			return &fakeCmdVoiceConn{
				onClose: func() {
					voiceClosedBeforeGW.Store(!gwClosed.Load())
				},
			}, nil
		}
		c, err := discord.NewClient(opts)
		if err != nil {
			return nil, err
		}
		clientRef = c
		stub.openFn = func(_ context.Context) error {
			stub.mu.Lock()
			stub.status = gateway.StatusReady
			stub.mu.Unlock()
			go func() {
				c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
					User: disgodiscord.OAuth2User{ID: snowflake.ID(555)},
				})
			}()
			return nil
		}
		return c, nil
	}

	go func() {
		codeCh <- runWithFactories(ctx, nil, func(k string) string { return env[k] }, &stderr, func(addr string) {
			readyCh <- addr
		}, daveBuilder, factory)
	}()

	var addr string
	select {
	case addr = <-readyCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for cadence readiness; logs:\n%s", stderr.String())
	}

	client := &http.Client{Timeout: 2 * time.Second}
	for _, tc := range []struct {
		path string
		want string
	}{
		{path: "/healthz", want: `"status":"ok"`},
		{path: "/readyz", want: `"status":"ready"`},
		{path: "/metrics", want: `cadence_app_ready 1`},
	} {
		resp, err := client.Get("http://" + addr + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll(%s): %v", tc.path, err)
		}
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), tc.want) {
			t.Fatalf("GET %s = (%d, %q), want 200 containing %q", tc.path, resp.StatusCode, string(body), tc.want)
		}
	}

	if capturedDAVEOpts.Provider != dave.ProviderDAVEGo ||
		capturedDAVEOpts.CloseTimeout != 4*time.Second ||
		capturedDAVEOpts.ReadyTimeout != 12*time.Second ||
		capturedDAVEOpts.RecoveryTimeout != 7*time.Second {
		t.Fatalf("unexpected DAVE FactoryOptions propagated: %+v", capturedDAVEOpts)
	}
	if capturedClientOpts.Voice.Session.CloseTimeout != 4*time.Second ||
		capturedClientOpts.Voice.Session.MoveDisconnectTimeout != 5*time.Second ||
		capturedClientOpts.Voice.Session.DetachTimeout != 350*time.Millisecond ||
		capturedClientOpts.EmptyChannelGracePeriod != 30*time.Second ||
		capturedClientOpts.TrackOpenTimeout != 10*time.Second ||
		capturedClientOpts.YouTubeTrackOpenTimeout != 25*time.Second {
		t.Fatalf("unexpected Voice/Media options propagated: session=%+v grace=%s open=%s yt_open=%s", capturedClientOpts.Voice.Session, capturedClientOpts.EmptyChannelGracePeriod, capturedClientOpts.TrackOpenTimeout, capturedClientOpts.YouTubeTrackOpenTimeout)
	}

	// Join an active voice session and verify voice metrics + gateway disconnect readiness.
	if err := clientRef.Join(context.Background(), 7001, 8001); err != nil {
		t.Fatalf("Join() error: %v", err)
	}
	resp, err := client.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics (voice): %v", err)
	}
	vBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(vBody), "cadence_voice_sessions_active 1") {
		t.Fatalf("expected cadence_voice_sessions_active 1, got:\n%s", string(vBody))
	}

	// Gateway disconnect makes /readyz return 503 while /healthz stays 200.
	stub.mu.Lock()
	stub.status = gateway.StatusDisconnected
	stub.mu.Unlock()
	resp, err = client.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (disconnected): %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz while disconnected = %d, want 503", resp.StatusCode)
	}
	stub.mu.Lock()
	stub.status = gateway.StatusReady
	stub.mu.Unlock()

	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("run() exit code = %d, want 0; logs:\n%s", code, stderr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for clean shutdown; logs:\n%s", stderr.String())
	}

	if !voiceClosedBeforeGW.Load() {
		t.Fatal("expected active voice session to be closed before gateway Close")
	}
	if clientRef.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("DAVE TrackedCount() = %d, want 0", clientRef.DAVEFactory().TrackedCount())
	}

	logs := stderr.String()
	if strings.Contains(logs, secret) {
		t.Fatalf("startup/shutdown logs leaked secret:\n%s", logs)
	}
	if !strings.Contains(logs, "cadence started") || !strings.Contains(logs, "cadence stopped") {
		t.Fatalf("expected startup and stop log messages, got:\n%s", logs)
	}
	if clientRef == nil {
		t.Fatal("expected discord client to be constructed")
	}
	if ready, reason := clientRef.ReadyStatus(); ready || reason != "shutting down" {
		t.Fatalf("ReadyStatus() after run exit = (%v, %q), want (false, shutting down)", ready, reason)
	}
}

// ======================================================================================
// TestRunStartupTimeoutCleansUpAndRedactsSecret
// ======================================================================================
// TestRunStartupTimeoutCleansUpAndRedactsSecret verifies that when Discord gateway
// readiness times out within ConnectTimeout, run exits 1, shuts down cleanly, and
// never leaks the configured bot token.
func TestRunStartupTimeoutCleansUpAndRedactsSecret(t *testing.T) {
	secret := "MTIzNDU2Nzg5MDEyMzQ1Njc4.timeout.secret"
	env := map[string]string{
		"CADENCE_DISCORD_TOKEN":           secret,
		"CADENCE_DISCORD_CONNECT_TIMEOUT": "30ms",
		"CADENCE_OBS_LISTEN_ADDR":         "127.0.0.1:0",
		"CADENCE_SHUTDOWN_TIMEOUT":        "1s",
	}

	var stderr syncBuffer
	closeCalled := make(chan struct{}, 1)
	stub := &stubGateway{
		status: gateway.StatusUnconnected,
		closeFn: func(_ context.Context) {
			select {
			case closeCalled <- struct{}{}:
			default:
			}
		},
	}
	factory := func(opts discord.ClientOptions) (*discord.Client, error) {
		opts.Gateway = stub
		return discord.NewClient(opts)
	}

	code := runWithFactories(context.Background(), nil, func(k string) string { return env[k] }, &stderr, nil, nil, factory)
	if code != 1 {
		t.Fatalf("run() exit code = %d, want 1 on connect timeout", code)
	}
	select {
	case <-closeCalled:
	case <-time.After(time.Second):
		t.Fatal("expected gateway Close to be called during startup-failure cleanup")
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatalf("startup failure logs leaked secret:\n%s", stderr.String())
	}
}

type fakeCmdVoiceConn struct {
	onClose func()
}

func (c *fakeCmdVoiceConn) Open(context.Context, snowflake.ID, bool, bool) error { return nil }
func (c *fakeCmdVoiceConn) ChannelID() *snowflake.ID                             { return nil }
func (c *fakeCmdVoiceConn) Close(context.Context) error {
	if c.onClose != nil {
		c.onClose()
	}
	return nil
}

// ======================================================================================
// TestRunStartupFailuresAndShutdownTimeoutPropagation
// ======================================================================================
// TestRunStartupFailuresAndShutdownTimeoutPropagation verifies clean unwinding on
// DAVE/client/Open startup failures and nonzero exit when Shutdown times out.
func TestRunStartupFailuresAndShutdownTimeoutPropagation(t *testing.T) {
	baseEnv := func() map[string]string {
		return map[string]string{
			"CADENCE_DISCORD_TOKEN":    "MTIzNDU2Nzg5MDEyMzQ1Njc4.cadence.synthetic",
			"CADENCE_OBS_LISTEN_ADDR":  "127.0.0.1:0",
			"CADENCE_SHUTDOWN_TIMEOUT": "40ms",
		}
	}

	t.Run("DAVEFactoryInitFailure", func(t *testing.T) {
		env := baseEnv()
		var stderr syncBuffer
		code := runWithFactories(
			context.Background(),
			nil,
			func(k string) string { return env[k] },
			&stderr,
			nil,
			func(dave.FactoryOptions) (*dave.Factory, error) {
				return nil, errors.New("dave init failed")
			},
			nil,
		)
		if code != 1 {
			t.Fatalf("run() = %d, want 1 on DAVE init failure", code)
		}
	})

	t.Run("DiscordClientInitFailure", func(t *testing.T) {
		env := baseEnv()
		var stderr syncBuffer
		code := runWithFactories(
			context.Background(),
			nil,
			func(k string) string { return env[k] },
			&stderr,
			nil,
			nil,
			func(discord.ClientOptions) (*discord.Client, error) {
				return nil, errors.New("client init failed")
			},
		)
		if code != 1 {
			t.Fatalf("run() = %d, want 1 on client init failure", code)
		}
	})

	t.Run("GatewayOpenFailure", func(t *testing.T) {
		env := baseEnv()
		var stderr syncBuffer
		stub := &stubGateway{
			status: gateway.StatusUnconnected,
			openFn: func(context.Context) error { return errors.New("open failed") },
		}
		code := runWithFactories(
			context.Background(),
			nil,
			func(k string) string { return env[k] },
			&stderr,
			nil,
			nil,
			func(opts discord.ClientOptions) (*discord.Client, error) {
				opts.Gateway = stub
				return discord.NewClient(opts)
			},
		)
		if code != 1 {
			t.Fatalf("run() = %d, want 1 on Open failure", code)
		}
	})

	t.Run("ShutdownTimeoutReturnsNonzero", func(t *testing.T) {
		env := baseEnv()
		var stderr syncBuffer
		releaseClose := make(chan struct{})
		defer close(releaseClose)

		stub := &stubGateway{
			status: gateway.StatusUnconnected,
			closeFn: func(context.Context) {
				<-releaseClose
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		readyCh := make(chan string, 1)
		codeCh := make(chan int, 1)
		go func() {
			codeCh <- runWithFactories(
				ctx,
				nil,
				func(k string) string { return env[k] },
				&stderr,
				func(addr string) { readyCh <- addr },
				nil,
				func(opts discord.ClientOptions) (*discord.Client, error) {
					opts.Gateway = stub
					c, err := discord.NewClient(opts)
					if err != nil {
						return nil, err
					}
					stub.openFn = func(context.Context) error {
						stub.mu.Lock()
						stub.status = gateway.StatusReady
						stub.mu.Unlock()
						go func() {
							c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
								User: disgodiscord.OAuth2User{ID: snowflake.ID(555)},
							})
						}()
						return nil
					}
					return c, nil
				},
			)
		}()

		<-readyCh
		cancel()

		select {
		case code := <-codeCh:
			if code != 1 {
				t.Fatalf("run() exit code = %d, want 1 on shutdown timeout", code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for bounded shutdown failure")
		}
	})

	t.Run("WiresMediaConfigToDiscordClient", func(t *testing.T) {
		mediaDir := t.TempDir()
		env := baseEnv()
		env["CADENCE_MEDIA_ROOT_DIR"] = mediaDir
		env["CADENCE_MEDIA_FFMPEG_PATH"] = "/usr/local/bin/ffmpeg"

		var gotRoot, gotFFmpeg string
		var stderr syncBuffer
		stub := &stubGateway{status: gateway.StatusUnconnected}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		readyCh := make(chan string, 1)
		codeCh := make(chan int, 1)
		go func() {
			codeCh <- runWithFactories(
				ctx,
				nil,
				func(k string) string { return env[k] },
				&stderr,
				func(addr string) { readyCh <- addr },
				nil,
				func(opts discord.ClientOptions) (*discord.Client, error) {
					gotRoot = opts.MediaRootDir
					gotFFmpeg = opts.FFmpegPath
					opts.Gateway = stub
					c, err := discord.NewClient(opts)
					if err != nil {
						return nil, err
					}
					stub.openFn = func(context.Context) error {
						stub.mu.Lock()
						stub.status = gateway.StatusReady
						stub.mu.Unlock()
						go func() {
							c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
								User: disgodiscord.OAuth2User{ID: snowflake.ID(555)},
							})
						}()
						return nil
					}
					return c, nil
				},
			)
		}()

		<-readyCh
		cancel()
		if code := <-codeCh; code != 0 {
			t.Fatalf("run() exit code = %d, want 0", code)
		}
		if gotRoot != mediaDir || gotFFmpeg != "/usr/local/bin/ffmpeg" {
			t.Fatalf("wired media opts = (%q, %q), want (%q, /usr/local/bin/ffmpeg)", gotRoot, gotFFmpeg, mediaDir)
		}
	})

	t.Run("MultiIdentityLifecycleAndSecretRedaction", func(t *testing.T) {
		env := baseEnv()
		delete(env, "CADENCE_DISCORD_TOKEN")
		env["CADENCE_DISCORD_IDENTITIES"] = "primary,secondary"
		env["CADENCE_DISCORD_IDENTITIES_PRIMARY_TOKEN"] = "MTIzNDU2Nzg5MDEyMzQ1Njc4.multi.primarySecret"
		env["CADENCE_DISCORD_IDENTITIES_SECONDARY_TOKEN"] = "MTIzNDU2Nzg5MDEyMzQ1Njc4.multi.secondarySecret"

		var stderr syncBuffer
		var mu sync.Mutex
		seenIDs := make([]string, 0, 2)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		readyCh := make(chan string, 1)
		codeCh := make(chan int, 1)
		go func() {
			codeCh <- runWithFactories(
				ctx,
				nil,
				func(k string) string { return env[k] },
				&stderr,
				func(addr string) { readyCh <- addr },
				nil,
				func(opts discord.ClientOptions) (*discord.Client, error) {
					mu.Lock()
					seenIDs = append(seenIDs, opts.IdentityID)
					mu.Unlock()
					stub := &stubGateway{status: gateway.StatusUnconnected}
					opts.Gateway = stub
					c, err := discord.NewClient(opts)
					if err != nil {
						return nil, err
					}
					stub.openFn = func(context.Context) error {
						stub.mu.Lock()
						stub.status = gateway.StatusReady
						stub.mu.Unlock()
						go func() {
							c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
								User: disgodiscord.OAuth2User{ID: snowflake.ID(600)},
							})
						}()
						return nil
					}
					return c, nil
				},
			)
		}()

		<-readyCh
		cancel()
		if code := <-codeCh; code != 0 {
			t.Fatalf("run() exit code = %d, want 0", code)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seenIDs) != 2 {
			t.Fatalf("initialized %d identities, want 2 (%v)", len(seenIDs), seenIDs)
		}
		logs := stderr.String()
		for _, secret := range []string{"primarySecret", "secondarySecret"} {
			if strings.Contains(logs, secret) {
				t.Fatalf("logs leaked secret %q", secret)
			}
		}
	})

	t.Run("StorageLifecycleInitializedAndClosedCleanly", func(t *testing.T) {
		dataDir := t.TempDir()
		env := baseEnv()
		env["CADENCE_STORAGE_DATA_DIR"] = dataDir

		var stderr syncBuffer
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		readyCh := make(chan string, 1)
		codeCh := make(chan int, 1)
		go func() {
			codeCh <- runWithFactories(
				ctx,
				nil,
				func(k string) string { return env[k] },
				&stderr,
				func(addr string) { readyCh <- addr },
				nil,
				func(opts discord.ClientOptions) (*discord.Client, error) {
					stub := &stubGateway{status: gateway.StatusUnconnected}
					opts.Gateway = stub
					c, err := discord.NewClient(opts)
					if err != nil {
						return nil, err
					}
					stub.openFn = func(context.Context) error {
						stub.mu.Lock()
						stub.status = gateway.StatusReady
						stub.mu.Unlock()
						go func() {
							c.Raw().EventManager.HandleGatewayEvent(stub, gateway.EventTypeReady, 1, gateway.EventReady{
								User: disgodiscord.OAuth2User{ID: snowflake.ID(700)},
							})
						}()
						return nil
					}
					return c, nil
				},
			)
		}()

		<-readyCh
		cancel()
		if code := <-codeCh; code != 0 {
			t.Fatalf("run() exit code = %d, want 0", code)
		}

		dbPath := filepath.Join(dataDir, "cadence.db")
		if _, err := os.Stat(dbPath); err != nil {
			t.Fatalf("expected database at %q: %v", dbPath, err)
		}
	})

	t.Run("StorageClosedOnObservabilityStartFailure", func(t *testing.T) {
		dataDir := t.TempDir()
		env := baseEnv()
		env["CADENCE_STORAGE_DATA_DIR"] = dataDir
		// Passes net.SplitHostPort in config.Validate, fails in srv.Start (invalid port).
		env["CADENCE_OBSERVABILITY_LISTEN_ADDR"] = "127.0.0.1:99999"

		var stderr syncBuffer
		code := runWithFactories(
			context.Background(),
			nil,
			func(k string) string { return env[k] },
			&stderr,
			nil,
			nil,
			nil,
		)
		if code != 1 {
			t.Fatalf("run() exit code = %d, want 1", code)
		}
		dbPath := filepath.Join(dataDir, "cadence.db")
		if _, err := os.Stat(dbPath); err != nil {
			t.Fatalf("expected database at %q to have been opened: %v", dbPath, err)
		}
		if walInfo, err := os.Stat(dbPath + "-wal"); err == nil && walInfo.Size() != 0 {
			t.Fatalf("expected WAL file to be checkpointed/truncated on cleanup, got size %d", walInfo.Size())
		}
		// Verify DB reopens cleanly after failed startup cleanup.
		s, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
		if err != nil {
			t.Fatalf("reopen after failed startup: %v", err)
		}
		_ = s.Close()
	})

	t.Run("StorageClosedOnBotRegistryFailure", func(t *testing.T) {
		dataDir := t.TempDir()
		env := baseEnv()
		env["CADENCE_STORAGE_DATA_DIR"] = dataDir

		var stderr syncBuffer
		code := runWithFactories(
			context.Background(),
			nil,
			func(k string) string { return env[k] },
			&stderr,
			nil,
			nil,
			func(discord.ClientOptions) (*discord.Client, error) {
				return nil, errors.New("client init failed")
			},
		)
		if code != 1 {
			t.Fatalf("run() exit code = %d, want 1", code)
		}
		dbPath := filepath.Join(dataDir, "cadence.db")
		if _, err := os.Stat(dbPath); err != nil {
			t.Fatalf("expected database at %q to have been opened: %v", dbPath, err)
		}
		if walInfo, err := os.Stat(dbPath + "-wal"); err == nil && walInfo.Size() != 0 {
			t.Fatalf("expected WAL file to be checkpointed/truncated on cleanup, got size %d", walInfo.Size())
		}
		s, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
		if err != nil {
			t.Fatalf("reopen after BotRegistry failure: %v", err)
		}
		_ = s.Close()
	})

	t.Run("MaintenanceBackupAndRestoreCLI", func(t *testing.T) {
		dataDir := t.TempDir()
		env := baseEnv()
		env["CADENCE_STORAGE_DATA_DIR"] = dataDir
		env["CADENCE_STORAGE_BACKUP_RETENTION"] = "1"

		// Help output works without starting Discord or HTTP.
		var helpOut syncBuffer
		if code := run(context.Background(), []string{"-h"}, func(k string) string { return env[k] }, &helpOut, nil); code != 0 {
			t.Fatalf("run(-h) = %d, want 0", code)
		}
		if !strings.Contains(helpOut.String(), "cadence backup") || !strings.Contains(helpOut.String(), "cadence restore -backup") {
			t.Fatalf("help output missing maintenance commands: %q", helpOut.String())
		}

		// Seed initial data.
		dbPath := filepath.Join(dataDir, "cadence.db")
		s, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		vol := 65
		if _, err := s.UpsertGuildSettings(context.Background(), storage.GuildSettings{GuildID: "555", DefaultVolume: &vol}); err != nil {
			t.Fatalf("Upsert failed: %v", err)
		}
		_ = s.Close()

		// Run cadence backup twice (retention=1 prunes the first).
		var bOut syncBuffer
		if code := run(context.Background(), []string{"backup"}, func(k string) string { return env[k] }, &bOut, nil); code != 0 {
			t.Fatalf("run(backup #1) = %d (%s), want 0", code, bOut.String())
		}
		if code := run(context.Background(), []string{"backup"}, func(k string) string { return env[k] }, &bOut, nil); code != 0 {
			t.Fatalf("run(backup #2) = %d (%s), want 0", code, bOut.String())
		}

		backups, err := filepath.Glob(filepath.Join(dataDir, "backups", "cadence-*.db"))
		if err != nil || len(backups) != 1 {
			t.Fatalf("backups = (%v, %v), want 1 retained backup", backups, err)
		}

		// Mutate DB then restore from the retained backup via CLI.
		s2, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
		if err != nil {
			t.Fatalf("Open(s2) failed: %v", err)
		}
		newVol := 10
		_, _ = s2.UpsertGuildSettings(context.Background(), storage.GuildSettings{GuildID: "555", DefaultVolume: &newVol})
		_ = s2.Close()

		var rOut syncBuffer
		if code := run(context.Background(), []string{"restore", "-backup", backups[0]}, func(k string) string { return env[k] }, &rOut, nil); code != 0 {
			t.Fatalf("run(restore) = %d (%s), want 0", code, rOut.String())
		}

		s3, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
		if err != nil {
			t.Fatalf("Open(s3) failed: %v", err)
		}
		defer func() { _ = s3.Close() }()
		got, err := s3.GetGuildSettings(context.Background(), "555")
		if err != nil || got.DefaultVolume == nil || *got.DefaultVolume != 65 {
			t.Fatalf("restored volume = (%+v, %v), want 65", got, err)
		}

		// Missing -backup flag fails cleanly.
		var errOut syncBuffer
		if code := run(context.Background(), []string{"restore"}, func(k string) string { return env[k] }, &errOut, nil); code != 1 {
			t.Fatalf("run(restore missing -backup) = %d, want 1", code)
		}
	})
}

func TestMakeReadinessCheckStorageStates(t *testing.T) {
	// 1. Storage disabled (nil store): ready.
	checkDisabled := makeReadinessCheck(nil, nil, nil)
	if ok, reason := checkDisabled(); !ok || reason != "ready" {
		t.Fatalf("disabled check = (%v, %q), want (true, ready)", ok, reason)
	}

	// 2. Enabled healthy storage: ready; closed storage: not ready with sanitized reason.
	dbPath := filepath.Join(t.TempDir(), "ready.db")
	s, err := storage.Open(context.Background(), storage.Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	checkEnabled := makeReadinessCheck(nil, s, nil)
	if ok, reason := checkEnabled(); !ok || reason != "ready" {
		t.Fatalf("healthy check = (%v, %q), want (true, ready)", ok, reason)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	ok, reason := checkEnabled()
	if ok || reason != "storage unavailable" || strings.Contains(reason, dbPath) {
		t.Fatalf("closed check = (%v, %q), want (false, \"storage unavailable\") without dbPath leak", ok, reason)
	}
}
