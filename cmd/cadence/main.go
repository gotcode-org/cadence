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

// Command cadence runs the Cadence Discord music bot process.
//
// Description:
//
// In 6.0.0, cadence establishes the production module entrypoint, typed
// configuration loading, redacted structured logging, Prometheus metrics,
// HTTP health/readiness endpoints, and signal-driven bounded shutdown.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/dave"
	"gotcode.org/gotcode/cadence/internal/discord"
	"gotcode.org/gotcode/cadence/internal/observe"
	"gotcode.org/gotcode/cadence/internal/storage"
	"gotcode.org/gotcode/cadence/internal/voice"
)

var version = "dev"

// ======================================================================================
// main
// ======================================================================================
// main invokes the signal-aware application runner and exits with its status code.
func main() {
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(sigCtx, os.Args[1:], os.Getenv, os.Stderr, nil)
	stop()
	os.Exit(code)
}

// ======================================================================================
// run
// ======================================================================================
// run loads configuration, initializes redacted logging and observability endpoints,
// waits for ctx cancellation, and executes a bounded graceful shutdown.
//
// Inputs:
//
//   - ctx: Lifecycle context (typically signal-driven).
//   - args: CLI arguments excluding program name.
//   - getenv: Environment lookup function.
//   - stderr: Diagnostic and log output writer.
//   - onReady: Optional callback invoked once the process is ready (receives bound addr).
//
// Outputs:
//
//   - int: Process exit code (0 on clean shutdown, 1 on startup or shutdown error).
func run(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stderr io.Writer,
	onReady func(addr string),
) int {
	return runWithFactories(ctx, args, getenv, stderr, onReady, nil, nil)
}

type (
	daveFactoryBuilder   func(dave.FactoryOptions) (*dave.Factory, error)
	discordClientFactory func(discord.ClientOptions) (*discord.Client, error)
)

func runWithFactories(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stderr io.Writer,
	onReady func(addr string),
	newDAVE daveFactoryBuilder,
	newClient discordClientFactory,
) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if newDAVE == nil {
		newDAVE = dave.NewFactory
	}
	if newClient == nil {
		newClient = discord.NewClient
	}

	cfg, err := config.Load(args, getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence configuration error: %v\n", err)
		return 1
	}

	level, err := cfg.Logging.SlogLevel()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence logging error: %v\n", err)
		return 1
	}

	identities := cfg.Discord.ResolvedIdentities()
	secrets := make([]string, 0, len(identities))
	for _, id := range identities {
		secrets = append(secrets, id.Token.Value())
	}

	logger := observe.NewLogger(
		stderr,
		level,
		cfg.Logging.Format,
		observe.WithSecretValues(secrets...),
	)

	var store *storage.Store
	if cfg.Storage.Enabled() {
		store, err = storage.Open(ctx, storage.Options{
			DBPath:      cfg.Storage.DBPath,
			BusyTimeout: cfg.Storage.BusyTimeout,
		})
		if err != nil {
			logger.Error("failed to initialize storage", slog.Any("err", err))
			return 1
		}
		logger.Info("storage initialized", slog.String("db_path", store.DBPath()))
	}

	metrics := observe.NewMetrics(version)
	readiness := observe.NewReadiness(metrics)
	readiness.SetReady(false, "connecting to discord")

	var srv *observe.Server
	var boundAddr string
	if cfg.Observability.Enabled {
		srv, err = observe.NewServer(observe.ServerConfig{
			ListenAddr:        cfg.Observability.ListenAddr,
			HealthPath:        cfg.Observability.HealthPath,
			ReadyPath:         cfg.Observability.ReadyPath,
			MetricsPath:       cfg.Observability.MetricsPath,
			ReadHeaderTimeout: cfg.Observability.ReadHeaderTimeout,
		}, logger, metrics, readiness)
		if err != nil {
			logger.Error("failed to initialize observability server", slog.Any("err", err))
			shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, nil, nil, store)
			return 1
		}
		if err := srv.Start(ctx); err != nil {
			logger.Error("failed to start observability server", slog.Any("err", err))
			shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, nil, nil, store)
			return 1
		}
		if addr := srv.Addr(); addr != nil {
			boundAddr = addr.String()
		}
	}

	specs := make([]discord.IdentitySpec, 0, len(identities))
	for _, id := range identities {
		specs = append(specs, discord.IdentitySpec{
			ID:    id.ID,
			Token: id.Token,
		})
	}

	registry, err := discord.NewBotRegistry(discord.RegistryOptions{
		Identities: specs,
		Version:    version,
		Logger:     logger,
		Metrics:    metrics,
		DAVE: dave.FactoryOptions{
			Provider:        dave.ProviderDAVEGo,
			RecoveryTimeout: cfg.Voice.DAVERecoveryTimeout,
			ReadyTimeout:    cfg.Voice.DAVEReadyTimeout,
			CloseTimeout:    cfg.Voice.CloseTimeout,
			Logger:          logger,
		},
		Voice: voice.ManagerOptions{
			Session: voice.SessionOptions{
				CloseTimeout:          cfg.Voice.CloseTimeout,
				MoveDisconnectTimeout: cfg.Voice.MoveDisconnectTimeout,
				DetachTimeout:         cfg.Voice.DetachTimeout,
				Logger:                logger,
			},
		},
		MediaRootDir:            cfg.Media.RootDir,
		FFmpegPath:              cfg.Media.FFmpegPath,
		FFprobePath:             cfg.Media.FFprobePath,
		EmptyChannelGracePeriod: cfg.Voice.EmptyChannelGracePeriod,
		TrackOpenTimeout:        cfg.Voice.TrackOpenTimeout,
		ClientFactory:           newClient,
		DAVEFactory:             newDAVE,
	})
	if err != nil {
		logger.Error("failed to initialize discord bot registry", slog.Any("err", err))
		shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, nil, srv, store)
		return 1
	}

	connectCtx, connectCancel := context.WithTimeout(ctx, cfg.Discord.ConnectTimeout)
	if err := registry.Open(connectCtx); err != nil {
		connectCancel()
		logger.Error("failed to open discord gateways", slog.Any("err", err))
		shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, registry, srv, store)
		return 1
	}
	if err := registry.WaitReady(connectCtx); err != nil {
		connectCancel()
		logger.Error("discord gateways did not become ready", slog.Any("err", err))
		shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, registry, srv, store)
		return 1
	}
	connectCancel()

	readiness.SetCheck(registry.ReadyStatus)
	readiness.SetReady(true, "ready")
	logger.Info("cadence started",
		slog.String("version", version),
		slog.String("observability_addr", boundAddr),
		slog.Int("identities", len(identities)),
		slog.Any("config", cfg),
	)
	if onReady != nil {
		onReady(boundAddr)
	}

	<-ctx.Done()
	logger.Info("cadence shutting down")

	exitCode := shutdownResources(logger, cfg.App.ShutdownTimeout, readiness, registry, srv, store)
	logger.Info("cadence stopped")
	return exitCode
}

func shutdownResources(
	logger *slog.Logger,
	timeout time.Duration,
	readiness *observe.Readiness,
	registry *discord.BotRegistry,
	srv *observe.Server,
	store *storage.Store,
) int {
	if readiness != nil {
		readiness.SetReady(false, "shutting down")
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	exitCode := 0
	if registry != nil {
		if err := registry.Shutdown(shutCtx); err != nil {
			logger.Error("discord registry shutdown error", slog.Any("err", err))
			exitCode = 1
		}
	}
	if srv != nil {
		if err := srv.Shutdown(shutCtx); err != nil {
			logger.Error("observability server shutdown error", slog.Any("err", err))
			exitCode = 1
		}
	}
	if store != nil {
		if err := store.Close(); err != nil {
			logger.Error("storage close error", slog.Any("err", err))
			exitCode = 1
		}
	}
	return exitCode
}
