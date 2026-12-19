// Command voicepoc runs the interactive/scripted Discord voice POC console.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/control"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/discord"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

const (
	defaultConnectTimeout = 15 * time.Second
	defaultCommandTimeout = 20 * time.Second
)

type clientController struct {
	client *discord.Client
}

func (a *clientController) Join(ctx context.Context, guildID, channelID snowflake.ID) error {
	return a.client.Join(ctx, guildID, channelID)
}

func (a *clientController) Move(ctx context.Context, guildID, channelID snowflake.ID) error {
	return a.client.Sessions().Move(ctx, guildID, channelID)
}

func (a *clientController) Skip(guildID snowflake.ID, freqHz float64) error {
	return a.client.Sessions().Skip(guildID, freqHz)
}

func (a *clientController) Pause(guildID snowflake.ID) error {
	return a.client.Sessions().Pause(guildID)
}

func (a *clientController) Resume(guildID snowflake.ID) error {
	return a.client.Sessions().Resume(guildID)
}

func (a *clientController) Leave(ctx context.Context, guildID snowflake.ID) error {
	return a.client.Sessions().Leave(ctx, guildID)
}

func (a *clientController) Status() []voice.SessionSnapshot {
	return a.client.Sessions().Status()
}

func (a *clientController) EpochCode(ctx context.Context, guildID snowflake.ID) (string, error) {
	return a.client.Sessions().EpochCode(ctx, guildID)
}

func (a *clientController) WaitDAVEReady(ctx context.Context, guildID snowflake.ID) (time.Duration, error) {
	return a.client.Sessions().WaitDAVEReady(ctx, guildID)
}

func (a *clientController) RuntimeSnapshot(forceGC bool) observe.RuntimeSnapshot {
	return observe.CollectRuntimeSnapshot(forceGC, a.client.Sessions().SenderStats())
}

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := config.Load(os.Args[1:], os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		return 1
	}

	logger := observe.NewLogger(os.Stderr, cfg.LogLevel, observe.WithSecretValues(cfg.Token.Value()))
	logger.Info("voicepoc starting", slog.Any("config", cfg))

	client, err := discord.NewClient(discord.ClientOptions{
		Token:  cfg.Token,
		Logger: logger,
		Manager: voice.ManagerOptions{
			Session: voice.SessionOptions{
				MoveStrategy: cfg.MoveStrategy,
				Tone: audio.ToneOptions{
					FrequencyHz:  cfg.Tone.DefaultFreqHz,
					BeepInterval: cfg.Tone.BeepInterval,
					BitrateBps:   cfg.Tone.BitrateBps,
					VBR:          cfg.Tone.VBR,
				},
				CloseTimeout: cfg.ShutdownTimeout,
			},
		},
	})
	if err != nil {
		logger.Error("failed to construct discord client", slog.Any("err", err))
		return 1
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	openCtx, cancelOpen := context.WithTimeout(sigCtx, defaultConnectTimeout)
	err = client.Open(openCtx)
	cancelOpen()
	if err != nil {
		logger.Error("failed to open discord gateway", slog.Any("err", err))
		_ = shutdownClient(client, cfg.ShutdownTimeout, logger)
		return 1
	}

	readyCtx, cancelReady := context.WithTimeout(sigCtx, defaultConnectTimeout)
	err = client.WaitReady(readyCtx)
	cancelReady()
	if err != nil {
		logger.Error("failed waiting for discord Ready event", slog.Any("err", err))
		_ = shutdownClient(client, cfg.ShutdownTimeout, logger)
		return 1
	}
	logger.Info("discord client ready", slog.Int64("bot_user_id", int64(client.BotUserID())))

	statsCtx, cancelStats := context.WithCancel(context.Background())
	var statsWG sync.WaitGroup
	statsWG.Add(1)
	go func() {
		defer statsWG.Done()
		runStatsReporter(statsCtx, cfg.StatsInterval, client, logger)
	}()

	console, err := control.NewConsole(os.Stdin, os.Stdout, &clientController{client: client}, control.Options{
		Presets:          cfg.Presets,
		DefaultAltFreqHz: cfg.Tone.AltFreqHz,
		CommandTimeout:   defaultCommandTimeout,
		Prompt:           "voicepoc> ",
		Logger:           logger,
	})
	if err != nil {
		logger.Error("failed to create console", slog.Any("err", err))
		cancelStats()
		statsWG.Wait()
		_ = shutdownClient(client, cfg.ShutdownTimeout, logger)
		return 1
	}

	consoleCtx, cancelConsole := context.WithCancel(sigCtx)
	consoleDone := make(chan error, 1)
	go func() {
		consoleDone <- console.Run(consoleCtx)
	}()

	var runErr error
	select {
	case runErr = <-consoleDone:
		cancelConsole()
	case <-sigCtx.Done():
		logger.Info("signal received, shutting down")
		cancelConsole()
		// Close stdin-blocking loops naturally on shutdown without blocking indefinitely.
		select {
		case runErr = <-consoleDone:
			if errors.Is(runErr, context.Canceled) {
				runErr = nil
			}
		case <-time.After(100 * time.Millisecond):
		}
	}

	cancelStats()
	statsWG.Wait()

	shutErr := shutdownClient(client, cfg.ShutdownTimeout, logger)
	if runErr != nil || shutErr != nil {
		return 1
	}
	return 0
}

func runStatsReporter(ctx context.Context, interval time.Duration, client *discord.Client, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snap := observe.CollectRuntimeSnapshot(false, client.Sessions().SenderStats())
			attrs := make([]any, 0, len(snap.LogAttrs())+1)
			for _, a := range snap.LogAttrs() {
				attrs = append(attrs, a)
			}
			attrs = append(attrs, slog.Int("dave_tracked", client.DAVEFactory().TrackedCount()))
			logger.Info("runtime snapshot", attrs...)
		}
	}
}

func shutdownClient(client *discord.Client, timeout time.Duration, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	err := client.Shutdown(ctx)
	snap := observe.CollectRuntimeSnapshot(false, nil)
	attrs := make([]any, 0, len(snap.LogAttrs())+2)
	for _, a := range snap.LogAttrs() {
		attrs = append(attrs, a)
	}
	attrs = append(attrs,
		slog.Int("dave_tracked", client.DAVEFactory().TrackedCount()),
		slog.Any("err", err),
	)
	if err != nil {
		logger.Error("shutdown finished with errors", attrs...)
	} else {
		logger.Info("shutdown finished cleanly", attrs...)
	}
	return err
}
