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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"gotcode.org/gotcode/cadence/internal/audio"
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
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			printUsage(stderr)
			return 0
		case "backup":
			return runBackupCommand(ctx, args[1:], getenv, stderr)
		case "restore":
			return runRestoreCommand(ctx, args[1:], getenv, stderr)
		}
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
	if store != nil {
		metrics.SetStorageCheck(true, func(probeCtx context.Context) (bool, int) {
			if err := store.HealthCheck(probeCtx); err != nil {
				return false, 0
			}
			ver, err := store.SchemaVersion(probeCtx)
			if err != nil {
				return false, 0
			}
			return true, ver
		})
	} else {
		metrics.SetStorageCheck(false, nil)
	}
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
		YTDLPPath:               cfg.Media.YTDLPPath,
		EmptyChannelGracePeriod: cfg.Voice.EmptyChannelGracePeriod,
		TrackOpenTimeout:        cfg.Voice.TrackOpenTimeout,
		YouTubeTrackOpenTimeout: cfg.Media.YouTubeTrackOpenTimeout,
		GuildSettings:           newGuildSettingsAdapter(store),
		MediaCatalogue:          newMediaCatalogueAdapter(store),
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

	readiness.SetCheck(makeReadinessCheck(registry, store, logger))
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

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  cadence [flags]
  cadence backup [flags]
  cadence restore -backup <path> [flags]

Maintenance Commands:
  backup    Create a verified SQLite backup and apply configured retention.
  restore   Perform an offline crash-safe restore from a verified backup file.

Common Flags:
  -config <path>          Path to YAML configuration file
  -listen-addr <addr>     Observability HTTP listen address
  -log-level <level>      Log level (debug, info, warn, error)
  -log-format <format>    Log format (json, text)
  -shutdown-timeout <d>   Graceful shutdown timeout

Restore Flags:
  -backup <path>          Path to the SQLite backup file to restore
`)
}

func splitMaintenanceFlags(args []string, wantBackup bool) (backupPath string, configArgs []string, showHelp bool, err error) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-h" || arg == "--help" || arg == "help" {
			return "", nil, true, nil
		}
		if wantBackup && (arg == "-backup" || arg == "--backup") {
			if i+1 >= len(args) {
				return "", nil, false, fmt.Errorf("missing value for %s", arg)
			}
			i++
			backupPath = strings.TrimSpace(args[i])
			continue
		}
		if wantBackup && (strings.HasPrefix(arg, "-backup=") || strings.HasPrefix(arg, "--backup=")) {
			_, val, _ := strings.Cut(arg, "=")
			backupPath = strings.TrimSpace(val)
			continue
		}
		configArgs = append(configArgs, arg)
	}
	return backupPath, configArgs, false, nil
}

func runBackupCommand(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	_, configArgs, showHelp, err := splitMaintenanceFlags(args, false)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence backup error: %v\n", err)
		return 1
	}
	if showHelp {
		_, _ = fmt.Fprintln(stderr, "Usage: cadence backup [-config <path>]")
		return 0
	}

	cfg, err := config.Load(configArgs, getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence configuration error: %v\n", err)
		return 1
	}
	if !cfg.Storage.Enabled() {
		_, _ = fmt.Fprintln(stderr, "cadence backup error: persistent storage is disabled (configure storage.data_dir or storage.db_path)")
		return 1
	}
	if strings.TrimSpace(cfg.Storage.BackupDir) == "" {
		_, _ = fmt.Fprintln(stderr, "cadence backup error: storage.backup_dir is required for backup")
		return 1
	}

	store, err := storage.Open(ctx, storage.Options{
		DBPath:      cfg.Storage.DBPath,
		BusyTimeout: cfg.Storage.BusyTimeout,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence backup error: %v\n", err)
		return 1
	}

	res, backupErr := store.Backup(ctx, cfg.Storage.BackupDir)
	closeErr := store.Close()
	if backupErr != nil {
		_, _ = fmt.Fprintf(stderr, "cadence backup error: %v\n", backupErr)
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "cadence backup warning: store close error: %v\n", closeErr)
		return 1
	}

	_, _ = fmt.Fprintf(stderr, "backup created: %s (size=%d schema_version=%d)\n", res.Path, res.Size, res.SchemaVersion)
	if pruneRes, pruneErr := storage.PruneBackups(cfg.Storage.BackupDir, cfg.Storage.BackupRetention); pruneErr != nil {
		_, _ = fmt.Fprintf(stderr, "cadence backup warning: retention cleanup error: %v\n", pruneErr)
	} else if len(pruneRes.Deleted) > 0 {
		_, _ = fmt.Fprintf(stderr, "backup retention pruned %d old backup(s), kept %d\n", len(pruneRes.Deleted), pruneRes.Kept)
	}
	return 0
}

func runRestoreCommand(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	backupPath, configArgs, showHelp, err := splitMaintenanceFlags(args, true)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence restore error: %v\n", err)
		return 1
	}
	if showHelp {
		_, _ = fmt.Fprintln(stderr, "Usage: cadence restore -backup <path> [-config <path>]")
		return 0
	}
	if backupPath == "" {
		_, _ = fmt.Fprintln(stderr, "cadence restore error: -backup <path> is required")
		return 1
	}

	cfg, err := config.Load(configArgs, getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence configuration error: %v\n", err)
		return 1
	}
	if !cfg.Storage.Enabled() {
		_, _ = fmt.Fprintln(stderr, "cadence restore error: persistent storage is disabled (configure storage.data_dir or storage.db_path)")
		return 1
	}

	res, err := storage.Restore(ctx, storage.RestoreOptions{
		DBPath:      cfg.Storage.DBPath,
		BackupPath:  backupPath,
		BusyTimeout: cfg.Storage.BusyTimeout,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cadence restore error: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stderr, "restore completed: %s (from=%s schema_version=%d recovered_interrupted=%t)\n",
		res.DBPath, res.BackupPath, res.SchemaVersion, res.RecoveredInterrupted)
	return 0
}

const readinessStorageTimeout = time.Second

func makeReadinessCheck(registry *discord.BotRegistry, store *storage.Store, logger *slog.Logger) func() (bool, string) {
	var (
		mu             sync.Mutex
		lastStorageErr time.Time
	)
	return func() (bool, string) {
		if registry != nil {
			if ready, reason := registry.ReadyStatus(); !ready {
				return false, reason
			}
		}
		if store != nil {
			ctx, cancel := context.WithTimeout(context.Background(), readinessStorageTimeout)
			err := store.HealthCheck(ctx)
			cancel()
			if err != nil {
				if logger != nil {
					now := time.Now()
					mu.Lock()
					shouldLog := lastStorageErr.IsZero() || now.Sub(lastStorageErr) >= 30*time.Second
					if shouldLog {
						lastStorageErr = now
					}
					mu.Unlock()
					if shouldLog {
						logger.Warn("storage readiness check failed", slog.Any("err", err))
					}
				}
				return false, "storage unavailable"
			}
		}
		return true, "ready"
	}
}

type guildSettingsStoreAdapter struct {
	store *storage.Store
}

func newGuildSettingsAdapter(store *storage.Store) discord.GuildSettingsStore {
	if store == nil {
		return nil
	}
	return &guildSettingsStoreAdapter{store: store}
}

func (a *guildSettingsStoreAdapter) GetGuildSettings(ctx context.Context, guildID string) (discord.GuildSettings, bool, error) {
	s, err := a.store.GetGuildSettings(ctx, guildID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return discord.GuildSettings{}, false, nil
		}
		return discord.GuildSettings{}, false, err
	}
	return toDiscordGuildSettings(s), true, nil
}

func (a *guildSettingsStoreAdapter) SetEmptyChannelGraceMs(ctx context.Context, guildID string, graceMs *int64) (discord.GuildSettings, error) {
	s, err := a.store.SetEmptyChannelGraceMs(ctx, guildID, graceMs)
	if err != nil {
		return discord.GuildSettings{}, err
	}
	return toDiscordGuildSettings(s), nil
}

func toDiscordGuildSettings(s storage.GuildSettings) discord.GuildSettings {
	return discord.GuildSettings{
		DefaultVolume:       s.DefaultVolume,
		EmptyChannelGraceMs: s.EmptyChannelGraceMs,
		UpdatedAt:           s.UpdatedAt,
	}
}

type mediaCatalogueAdapter struct {
	store *storage.Store
}

func newMediaCatalogueAdapter(store *storage.Store) audio.MediaCatalogueStore {
	if store == nil {
		return nil
	}
	return &mediaCatalogueAdapter{store: store}
}

func (a *mediaCatalogueAdapter) ListMediaTracks(ctx context.Context) ([]audio.MediaCatalogueEntry, error) {
	rows, err := a.store.ListMediaTracks(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]audio.MediaCatalogueEntry, 0, len(rows))
	for _, r := range rows {
		out = append(out, audio.MediaCatalogueEntry{
			ID:       r.ID,
			RelPath:  r.RelPath,
			Filename: r.Filename,
			Metadata: audio.TrackMetadata{
				Title:       r.Title,
				Artist:      r.Artist,
				AlbumArtist: r.AlbumArtist,
				Album:       r.Album,
				TrackNumber: r.TrackNumber,
				DiscNumber:  r.DiscNumber,
				Duration:    time.Duration(r.DurationMs) * time.Millisecond,
				Provider:    "local",
			},
			Size:      r.SizeBytes,
			ModTimeNs: r.ModTimeNs,
			IndexedAt: r.IndexedAt,
		})
	}
	return out, nil
}

func (a *mediaCatalogueAdapter) UpsertMediaTracks(ctx context.Context, entries []audio.MediaCatalogueEntry) error {
	rows := make([]storage.MediaTrackRecord, 0, len(entries))
	for _, e := range entries {
		rows = append(rows, toStorageMediaTrack(e))
	}
	return a.store.UpsertMediaTracks(ctx, rows)
}

func (a *mediaCatalogueAdapter) SyncMediaTracks(ctx context.Context, entries []audio.MediaCatalogueEntry) error {
	rows := make([]storage.MediaTrackRecord, 0, len(entries))
	for _, e := range entries {
		rows = append(rows, toStorageMediaTrack(e))
	}
	return a.store.SyncMediaTracks(ctx, rows)
}

func toStorageMediaTrack(e audio.MediaCatalogueEntry) storage.MediaTrackRecord {
	return storage.MediaTrackRecord{
		ID:          e.ID,
		RelPath:     e.RelPath,
		Filename:    e.Filename,
		Title:       e.Metadata.Title,
		Artist:      e.Metadata.Artist,
		AlbumArtist: e.Metadata.AlbumArtist,
		Album:       e.Metadata.Album,
		TrackNumber: e.Metadata.TrackNumber,
		DiscNumber:  e.Metadata.DiscNumber,
		DurationMs:  e.Metadata.Duration.Milliseconds(),
		SizeBytes:   e.Size,
		ModTimeNs:   e.ModTimeNs,
		IndexedAt:   e.IndexedAt,
	}
}

func (a *mediaCatalogueAdapter) DeleteMediaTrack(ctx context.Context, relPath string) error {
	return a.store.DeleteMediaTrack(ctx, relPath)
}
