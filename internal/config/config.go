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

// Package config loads, validates, and redacts Cadence application configuration.
//
// Description:
//
// Configuration is resolved deterministically in ascending precedence:
// built-in defaults, optional YAML file, CADENCE_* environment variables,
// and non-secret command-line flags. Sensitive credentials use Secret so
// tokens are never emitted in formatting, logs, or error messages.
package config

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"gotcode.org/gotcode/cadence/internal/audio"
)

// Redacted is the placeholder emitted whenever a non-empty Secret is formatted or logged.
const Redacted = "[REDACTED]"

const (
	defaultShutdownTimeout              = 10 * time.Second
	defaultDiscordConnectTimeout        = 15 * time.Second
	defaultVoiceCloseTimeout            = 3 * time.Second
	defaultVoiceDetachTimeout           = 250 * time.Millisecond
	defaultVoiceMoveDisconnectTimeout   = 3 * time.Second
	defaultVoiceDAVEReadyTimeout        = 15 * time.Second
	defaultVoiceDAVERecoveryTimeout     = 10 * time.Second
	defaultVoiceEmptyChannelGracePeriod = 30 * time.Second
	defaultVoiceTrackOpenTimeout        = 10 * time.Second
	defaultLogLevel                     = "info"
	defaultLogFormat                    = "json"
	defaultObsListenAddr                = "127.0.0.1:9090"
	defaultObsHealthPath                = "/healthz"
	defaultObsReadyPath                 = "/readyz"
	defaultObsMetricsPath               = "/metrics"
	defaultReadHeaderTimeout            = 5 * time.Second
	defaultMediaFFmpegPath              = "ffmpeg"
	defaultStorageBackupRetention       = 7
	defaultStorageBusyTimeout           = 5 * time.Second
)

// ErrInvalidConfig indicates that configuration loading or validation failed.
var ErrInvalidConfig = errors.New("invalid configuration")

var identityIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// Secret wraps a sensitive credential string and redacts it across formatting,
// text marshaling, and structured logging.
type Secret string

// ======================================================================================
// Secret.Value
// ======================================================================================
// Value returns the underlying secret string for runtime authentication only.
func (s Secret) Value() string {
	return string(s)
}

// ======================================================================================
// Secret.IsEmpty
// ======================================================================================
// IsEmpty reports whether the secret is empty or whitespace-only.
func (s Secret) IsEmpty() bool {
	return strings.TrimSpace(string(s)) == ""
}

// ======================================================================================
// Secret.String
// ======================================================================================
// String implements fmt.Stringer without exposing the underlying secret.
func (s Secret) String() string {
	if s.IsEmpty() {
		return ""
	}
	return Redacted
}

// ======================================================================================
// Secret.GoString
// ======================================================================================
// GoString implements fmt.GoStringer without exposing the underlying secret.
func (s Secret) GoString() string {
	if s.IsEmpty() {
		return `config.Secret("")`
	}
	return `config.Secret("` + Redacted + `")`
}

// ======================================================================================
// Secret.LogValue
// ======================================================================================
// LogValue implements slog.LogValuer without exposing the underlying secret.
func (s Secret) LogValue() slog.Value {
	if s.IsEmpty() {
		return slog.StringValue("")
	}
	return slog.StringValue(Redacted)
}

// ======================================================================================
// Secret.MarshalText
// ======================================================================================
// MarshalText implements encoding.TextMarshaler without exposing the secret.
func (s Secret) MarshalText() ([]byte, error) {
	if s.IsEmpty() {
		return nil, nil
	}
	return []byte(Redacted), nil
}

// AppConfig holds process-level application lifecycle settings.
type AppConfig struct {
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}

// IdentityConfig holds one independently authenticated Discord bot identity.
type IdentityConfig struct {
	ID    string `yaml:"id"`
	Token Secret `yaml:"token"`
}

// DiscordConfig holds Discord authentication and connection settings.
type DiscordConfig struct {
	Token          Secret           `yaml:"token"`
	Identities     []IdentityConfig `yaml:"identities"`
	ConnectTimeout time.Duration    `yaml:"connect_timeout"`
}

// ResolvedIdentities returns the effective bot identities for runtime startup.
func (c DiscordConfig) ResolvedIdentities() []IdentityConfig {
	if len(c.Identities) > 0 {
		out := make([]IdentityConfig, len(c.Identities))
		copy(out, c.Identities)
		return out
	}
	if !c.Token.IsEmpty() {
		return []IdentityConfig{{ID: "default", Token: c.Token}}
	}
	return nil
}

// ======================================================================================
// VoiceConfig
// ======================================================================================
// VoiceConfig holds Discord voice session and DAVE lifecycle timeout settings.
type VoiceConfig struct {
	CloseTimeout            time.Duration `yaml:"close_timeout"`
	DetachTimeout           time.Duration `yaml:"detach_timeout"`
	MoveDisconnectTimeout   time.Duration `yaml:"move_disconnect_timeout"`
	DAVEReadyTimeout        time.Duration `yaml:"dave_ready_timeout"`
	DAVERecoveryTimeout     time.Duration `yaml:"dave_recovery_timeout"`
	EmptyChannelGracePeriod time.Duration `yaml:"empty_channel_grace_period"`
	TrackOpenTimeout        time.Duration `yaml:"track_open_timeout"`
}

// LoggingConfig holds structured logging configuration.
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// ======================================================================================
// LoggingConfig.SlogLevel
// ======================================================================================
// SlogLevel parses LoggingConfig.Level into a slog.Level value.
func (c LoggingConfig) SlogLevel() (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(c.Level)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("%w: logging.level %q must be one of debug, info, warn, error", ErrInvalidConfig, c.Level)
	}
}

// ObservabilityConfig holds HTTP health, readiness, and Prometheus metrics settings.
type ObservabilityConfig struct {
	Enabled           bool          `yaml:"enabled"`
	ListenAddr        string        `yaml:"listen_addr"`
	HealthPath        string        `yaml:"health_path"`
	ReadyPath         string        `yaml:"ready_path"`
	MetricsPath       string        `yaml:"metrics_path"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
}

// MediaConfig holds local media directory and external FFmpeg/FFprobe/yt-dlp settings.
type MediaConfig struct {
	RootDir                 string        `yaml:"root_dir"`
	FFmpegPath              string        `yaml:"ffmpeg_path"`
	FFprobePath             string        `yaml:"ffprobe_path"`
	YTDLPPath               string        `yaml:"ytdlp_path"`
	YouTubeTrackOpenTimeout time.Duration `yaml:"youtube_track_open_timeout"`
}

// StorageConfig holds SQLite persistence and backup configuration.
//
// When both DataDir and DBPath are empty, persistence is disabled. Configuring
// either DataDir or DBPath enables persistence. Relative paths are resolved
// relative to the process working directory.
type StorageConfig struct {
	DataDir         string        `yaml:"data_dir"`
	DBPath          string        `yaml:"db_path"`
	BackupDir       string        `yaml:"backup_dir"`
	BackupRetention int           `yaml:"backup_retention"`
	BusyTimeout     time.Duration `yaml:"busy_timeout"`
}

// Enabled reports whether persistent storage is configured.
func (c StorageConfig) Enabled() bool {
	return strings.TrimSpace(c.DataDir) != "" || strings.TrimSpace(c.DBPath) != ""
}

// Config is the validated top-level Cadence application configuration.
type Config struct {
	App           AppConfig           `yaml:"app"`
	Discord       DiscordConfig       `yaml:"discord"`
	Voice         VoiceConfig         `yaml:"voice"`
	Logging       LoggingConfig       `yaml:"logging"`
	Observability ObservabilityConfig `yaml:"observability"`
	Media         MediaConfig         `yaml:"media"`
	Storage       StorageConfig       `yaml:"storage"`
}

// ======================================================================================
// Default
// ======================================================================================
// Default returns a Config populated with safe built-in default values.
//
// Description:
//
// Built-in defaults leave Discord.Token empty so callers must supply a valid
// credential via environment variable or configuration file before Validate succeeds.
func Default() Config {
	return Config{
		App: AppConfig{
			ShutdownTimeout: defaultShutdownTimeout,
		},
		Discord: DiscordConfig{
			ConnectTimeout: defaultDiscordConnectTimeout,
		},
		Voice: VoiceConfig{
			CloseTimeout:            defaultVoiceCloseTimeout,
			DetachTimeout:           defaultVoiceDetachTimeout,
			MoveDisconnectTimeout:   defaultVoiceMoveDisconnectTimeout,
			DAVEReadyTimeout:        defaultVoiceDAVEReadyTimeout,
			DAVERecoveryTimeout:     defaultVoiceDAVERecoveryTimeout,
			EmptyChannelGracePeriod: defaultVoiceEmptyChannelGracePeriod,
			TrackOpenTimeout:        defaultVoiceTrackOpenTimeout,
		},
		Logging: LoggingConfig{
			Level:  defaultLogLevel,
			Format: defaultLogFormat,
		},
		Observability: ObservabilityConfig{
			Enabled:           true,
			ListenAddr:        defaultObsListenAddr,
			HealthPath:        defaultObsHealthPath,
			ReadyPath:         defaultObsReadyPath,
			MetricsPath:       defaultObsMetricsPath,
			ReadHeaderTimeout: defaultReadHeaderTimeout,
		},
		Media: MediaConfig{
			FFmpegPath:              defaultMediaFFmpegPath,
			YouTubeTrackOpenTimeout: audio.DefaultYouTubeTrackOpenTimeout,
		},
		Storage: StorageConfig{
			BackupRetention: defaultStorageBackupRetention,
			BusyTimeout:     defaultStorageBusyTimeout,
		},
	}
}

// ======================================================================================
// Config.LogValue
// ======================================================================================
// LogValue implements slog.LogValuer with Discord.Token redacted.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Group("app",
			slog.Duration("shutdown_timeout", c.App.ShutdownTimeout),
		),
		slog.Group("discord",
			slog.Any("token", c.Discord.Token),
			slog.Int("identities_count", len(c.Discord.ResolvedIdentities())),
			slog.Duration("connect_timeout", c.Discord.ConnectTimeout),
		),
		slog.Group("voice",
			slog.Duration("close_timeout", c.Voice.CloseTimeout),
			slog.Duration("detach_timeout", c.Voice.DetachTimeout),
			slog.Duration("move_disconnect_timeout", c.Voice.MoveDisconnectTimeout),
			slog.Duration("dave_ready_timeout", c.Voice.DAVEReadyTimeout),
			slog.Duration("dave_recovery_timeout", c.Voice.DAVERecoveryTimeout),
			slog.Duration("empty_channel_grace_period", c.Voice.EmptyChannelGracePeriod),
			slog.Duration("track_open_timeout", c.Voice.TrackOpenTimeout),
		),
		slog.Group("logging",
			slog.String("level", strings.ToLower(strings.TrimSpace(c.Logging.Level))),
			slog.String("format", strings.ToLower(strings.TrimSpace(c.Logging.Format))),
		),
		slog.Group("observability",
			slog.Bool("enabled", c.Observability.Enabled),
			slog.String("listen_addr", c.Observability.ListenAddr),
			slog.String("health_path", c.Observability.HealthPath),
			slog.String("ready_path", c.Observability.ReadyPath),
			slog.String("metrics_path", c.Observability.MetricsPath),
			slog.Duration("read_header_timeout", c.Observability.ReadHeaderTimeout),
		),
		slog.Group("media",
			slog.String("root_dir", strings.TrimSpace(c.Media.RootDir)),
			slog.String("ffmpeg_path", strings.TrimSpace(c.Media.FFmpegPath)),
			slog.String("ffprobe_path", strings.TrimSpace(c.Media.FFprobePath)),
			slog.Duration("youtube_track_open_timeout", c.Media.YouTubeTrackOpenTimeout),
		),
		slog.Group("storage",
			slog.Bool("enabled", c.Storage.Enabled()),
			slog.String("data_dir", strings.TrimSpace(c.Storage.DataDir)),
			slog.String("db_path", strings.TrimSpace(c.Storage.DBPath)),
			slog.String("backup_dir", strings.TrimSpace(c.Storage.BackupDir)),
			slog.Int("backup_retention", c.Storage.BackupRetention),
			slog.Duration("busy_timeout", c.Storage.BusyTimeout),
		),
	)
}

// ======================================================================================
// Load
// ======================================================================================
// Load resolves Config using precedence: flags > CADENCE_* env > YAML > defaults.
//
// Description:
//
// Non-secret CLI flags are parsed from args without mutating os.Args. Environment
// lookups use getenv (defaulting to os.Getenv when nil). Secrets are never accepted
// on the command line so credentials do not leak via process arguments.
//
// Inputs:
//
//   - args: CLI argument slice (typically os.Args[1:]).
//   - getenv: Environment lookup function (defaults to os.Getenv when nil).
//
// Outputs:
//
//   - Config: Validated configuration snapshot.
//   - error: Wrapped ErrInvalidConfig or flag parse error if loading fails.
func Load(args []string, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}

	fs := flag.NewFlagSet("cadence", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		configPath      string
		listenAddr      string
		logLevel        string
		logFormat       string
		shutdownTimeout time.Duration
	)
	fs.StringVar(&configPath, "config", "", "path to YAML configuration file")
	fs.StringVar(&listenAddr, "listen-addr", "", "observability HTTP listen address")
	fs.StringVar(&logLevel, "log-level", "", "log level (debug, info, warn, error)")
	fs.StringVar(&logFormat, "log-format", "", "log format (json, text)")
	fs.DurationVar(&shutdownTimeout, "shutdown-timeout", 0, "graceful shutdown timeout")

	if err := fs.Parse(args); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("%w: unexpected positional arguments: %v", ErrInvalidConfig, fs.Args())
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	cfg := Default()

	resolvedPath := strings.TrimSpace(getenv("CADENCE_CONFIG"))
	if visited["config"] {
		resolvedPath = strings.TrimSpace(configPath)
	}
	if resolvedPath != "" {
		data, err := readConfigFile(resolvedPath)
		if err != nil {
			return Config{}, err
		}
		if err := decodeYAML(data, &cfg); err != nil {
			return Config{}, err
		}
	}

	if err := applyEnv(&cfg, getenv); err != nil {
		return Config{}, err
	}

	if visited["listen-addr"] {
		cfg.Observability.ListenAddr = listenAddr
	}
	if visited["log-level"] {
		cfg.Logging.Level = logLevel
	}
	if visited["log-format"] {
		cfg.Logging.Format = logFormat
	}
	if visited["shutdown-timeout"] {
		cfg.App.ShutdownTimeout = shutdownTimeout
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func readConfigFile(resolvedPath string) ([]byte, error) {
	realPath, err := filepath.EvalSymlinks(resolvedPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read config file %q: %w", ErrInvalidConfig, resolvedPath, err)
	}
	root, err := os.OpenRoot(filepath.Dir(realPath))
	if err != nil {
		return nil, fmt.Errorf("%w: read config file %q: %w", ErrInvalidConfig, resolvedPath, err)
	}
	data, readErr := root.ReadFile(filepath.Base(realPath))
	closeErr := root.Close()
	if readErr != nil {
		return nil, fmt.Errorf("%w: read config file %q: %w", ErrInvalidConfig, resolvedPath, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("%w: close config root %q: %w", ErrInvalidConfig, resolvedPath, closeErr)
	}
	return data, nil
}

// ======================================================================================
// decodeYAML
// ======================================================================================
// decodeYAML decodes strict YAML bytes into cfg, rejecting unknown keys or trailing docs.
func decodeYAML(data []byte, cfg *Config) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return fmt.Errorf("%w: parse yaml: %w", ErrInvalidConfig, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: multiple YAML documents are not supported", ErrInvalidConfig)
	}
	return nil
}

// ======================================================================================
// applyEnv
// ======================================================================================
// applyEnv applies CADENCE_* environment variable overrides onto cfg.
func applyEnv(cfg *Config, getenv func(string) string) error {
	if v := getenv("CADENCE_DISCORD_TOKEN"); v != "" {
		cfg.Discord.Token = Secret(strings.TrimSpace(v))
	}
	if v := getenv("CADENCE_DISCORD_IDENTITIES"); v != "" {
		for _, rawID := range strings.Split(v, ",") {
			id := strings.ToLower(strings.TrimSpace(rawID))
			if id == "" {
				continue
			}
			found := false
			for _, existing := range cfg.Discord.Identities {
				if strings.ToLower(strings.TrimSpace(existing.ID)) == id {
					found = true
					break
				}
			}
			if !found {
				cfg.Discord.Identities = append(cfg.Discord.Identities, IdentityConfig{ID: id})
			}
		}
	}
	for i := range cfg.Discord.Identities {
		id := strings.ToLower(strings.TrimSpace(cfg.Discord.Identities[i].ID))
		if id == "" {
			continue
		}
		envKey := "CADENCE_DISCORD_IDENTITIES_" + strings.ReplaceAll(strings.ToUpper(id), "-", "_") + "_TOKEN"
		if v := getenv(envKey); v != "" {
			cfg.Discord.Identities[i].Token = Secret(strings.TrimSpace(v))
		}
	}
	if v := getenv("CADENCE_SHUTDOWN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_SHUTDOWN_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.App.ShutdownTimeout = d
	}
	if v := getenv("CADENCE_LOG_LEVEL"); v != "" {
		cfg.Logging.Level = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_LOG_FORMAT"); v != "" {
		cfg.Logging.Format = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_OBS_ENABLED"); v != "" {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_OBS_ENABLED: %w", ErrInvalidConfig, err)
		}
		cfg.Observability.Enabled = b
	}
	if v := getenv("CADENCE_OBS_LISTEN_ADDR"); v != "" {
		cfg.Observability.ListenAddr = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_OBS_HEALTH_PATH"); v != "" {
		cfg.Observability.HealthPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_OBS_READY_PATH"); v != "" {
		cfg.Observability.ReadyPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_OBS_METRICS_PATH"); v != "" {
		cfg.Observability.MetricsPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_OBS_READ_HEADER_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_OBS_READ_HEADER_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Observability.ReadHeaderTimeout = d
	}
	if v := getenv("CADENCE_DISCORD_CONNECT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_DISCORD_CONNECT_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Discord.ConnectTimeout = d
	}
	if v := getenv("CADENCE_VOICE_CLOSE_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_CLOSE_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.CloseTimeout = d
	}
	if v := getenv("CADENCE_VOICE_DETACH_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_DETACH_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.DetachTimeout = d
	}
	if v := getenv("CADENCE_VOICE_MOVE_DISCONNECT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_MOVE_DISCONNECT_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.MoveDisconnectTimeout = d
	}
	if v := getenv("CADENCE_VOICE_DAVE_READY_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_DAVE_READY_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.DAVEReadyTimeout = d
	}
	if v := getenv("CADENCE_VOICE_DAVE_RECOVERY_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_DAVE_RECOVERY_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.DAVERecoveryTimeout = d
	}
	if v := getenv("CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.EmptyChannelGracePeriod = d
	}
	if v := getenv("CADENCE_VOICE_TRACK_OPEN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_VOICE_TRACK_OPEN_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Voice.TrackOpenTimeout = d
	}
	if v := getenv("CADENCE_MEDIA_ROOT_DIR"); v != "" {
		cfg.Media.RootDir = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_MEDIA_FFMPEG_PATH"); v != "" {
		cfg.Media.FFmpegPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_MEDIA_FFPROBE_PATH"); v != "" {
		cfg.Media.FFprobePath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_MEDIA_YTDLP_PATH"); v != "" {
		cfg.Media.YTDLPPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Media.YouTubeTrackOpenTimeout = d
	}
	if v := getenv("CADENCE_STORAGE_DATA_DIR"); v != "" {
		cfg.Storage.DataDir = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_STORAGE_DB_PATH"); v != "" {
		cfg.Storage.DBPath = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_STORAGE_BACKUP_DIR"); v != "" {
		cfg.Storage.BackupDir = strings.TrimSpace(v)
	}
	if v := getenv("CADENCE_STORAGE_BACKUP_RETENTION"); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_STORAGE_BACKUP_RETENTION: %w", ErrInvalidConfig, err)
		}
		cfg.Storage.BackupRetention = n
	}
	if v := getenv("CADENCE_STORAGE_BUSY_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%w: CADENCE_STORAGE_BUSY_TIMEOUT: %w", ErrInvalidConfig, err)
		}
		cfg.Storage.BusyTimeout = d
	}
	return nil
}

// ======================================================================================
// Config.Validate
// ======================================================================================
// Validate checks all configuration invariants and normalizes canonical field values.
//
// Outputs:
//
//   - error: Wrapped ErrInvalidConfig if any setting is missing or malformed.
func (c *Config) Validate() error {
	if c.App.ShutdownTimeout <= 0 {
		return fmt.Errorf("%w: app.shutdown_timeout must be positive, got %s", ErrInvalidConfig, c.App.ShutdownTimeout)
	}
	if len(c.Discord.Identities) > 0 {
		if !c.Discord.Token.IsEmpty() {
			return fmt.Errorf("%w: cannot set both discord.token and discord.identities", ErrInvalidConfig)
		}
		seen := make(map[string]struct{}, len(c.Discord.Identities))
		for i := range c.Discord.Identities {
			id := strings.ToLower(strings.TrimSpace(c.Discord.Identities[i].ID))
			if !identityIDPattern.MatchString(id) {
				return fmt.Errorf("%w: discord.identities[%d].id %q must match ^[a-z0-9][a-z0-9_-]{0,31}$", ErrInvalidConfig, i, c.Discord.Identities[i].ID)
			}
			if _, dup := seen[id]; dup {
				return fmt.Errorf("%w: duplicate discord identity id %q", ErrInvalidConfig, id)
			}
			seen[id] = struct{}{}
			if c.Discord.Identities[i].Token.IsEmpty() {
				return fmt.Errorf("%w: discord.identities[%d] (%q) token is required", ErrInvalidConfig, i, id)
			}
			c.Discord.Identities[i].ID = id
			c.Discord.Identities[i].Token = Secret(strings.TrimSpace(c.Discord.Identities[i].Token.Value()))
		}
	} else {
		if c.Discord.Token.IsEmpty() {
			return fmt.Errorf("%w: discord.token is required", ErrInvalidConfig)
		}
		c.Discord.Token = Secret(strings.TrimSpace(c.Discord.Token.Value()))
	}
	if c.Discord.ConnectTimeout <= 0 {
		return fmt.Errorf("%w: discord.connect_timeout must be positive, got %s", ErrInvalidConfig, c.Discord.ConnectTimeout)
	}
	if c.Voice.CloseTimeout <= 0 {
		return fmt.Errorf("%w: voice.close_timeout must be positive, got %s", ErrInvalidConfig, c.Voice.CloseTimeout)
	}
	if c.Voice.DetachTimeout <= 0 {
		return fmt.Errorf("%w: voice.detach_timeout must be positive, got %s", ErrInvalidConfig, c.Voice.DetachTimeout)
	}
	if c.Voice.MoveDisconnectTimeout <= 0 {
		return fmt.Errorf("%w: voice.move_disconnect_timeout must be positive, got %s", ErrInvalidConfig, c.Voice.MoveDisconnectTimeout)
	}
	if c.Voice.DAVEReadyTimeout <= 0 {
		return fmt.Errorf("%w: voice.dave_ready_timeout must be positive, got %s", ErrInvalidConfig, c.Voice.DAVEReadyTimeout)
	}
	if c.Voice.DAVERecoveryTimeout < 0 {
		return fmt.Errorf("%w: voice.dave_recovery_timeout must be non-negative, got %s", ErrInvalidConfig, c.Voice.DAVERecoveryTimeout)
	}
	if c.Voice.EmptyChannelGracePeriod < 0 {
		return fmt.Errorf("%w: voice.empty_channel_grace_period must be non-negative, got %s", ErrInvalidConfig, c.Voice.EmptyChannelGracePeriod)
	}
	if c.Voice.TrackOpenTimeout <= 0 {
		return fmt.Errorf("%w: voice.track_open_timeout must be positive, got %s", ErrInvalidConfig, c.Voice.TrackOpenTimeout)
	}
	if c.Media.YouTubeTrackOpenTimeout <= 0 {
		return fmt.Errorf("%w: media.youtube_track_open_timeout must be positive, got %s", ErrInvalidConfig, c.Media.YouTubeTrackOpenTimeout)
	}

	if _, err := c.Logging.SlogLevel(); err != nil {
		return err
	}
	c.Logging.Level = strings.ToLower(strings.TrimSpace(c.Logging.Level))
	c.Logging.Format = strings.ToLower(strings.TrimSpace(c.Logging.Format))
	if c.Logging.Format != "json" && c.Logging.Format != "text" {
		return fmt.Errorf("%w: logging.format %q must be json or text", ErrInvalidConfig, c.Logging.Format)
	}

	if c.Observability.Enabled {
		if strings.TrimSpace(c.Observability.ListenAddr) == "" {
			return fmt.Errorf("%w: observability.listen_addr is required when observability is enabled", ErrInvalidConfig)
		}
		if _, _, err := net.SplitHostPort(c.Observability.ListenAddr); err != nil {
			return fmt.Errorf("%w: observability.listen_addr %q: %w", ErrInvalidConfig, c.Observability.ListenAddr, err)
		}
		if c.Observability.ReadHeaderTimeout <= 0 {
			return fmt.Errorf("%w: observability.read_header_timeout must be positive, got %s", ErrInvalidConfig, c.Observability.ReadHeaderTimeout)
		}
		for _, p := range []struct {
			name string
			val  string
		}{
			{"health_path", c.Observability.HealthPath},
			{"ready_path", c.Observability.ReadyPath},
			{"metrics_path", c.Observability.MetricsPath},
		} {
			if !strings.HasPrefix(p.val, "/") {
				return fmt.Errorf("%w: observability.%s %q must start with '/'", ErrInvalidConfig, p.name, p.val)
			}
		}
		if c.Observability.HealthPath == c.Observability.ReadyPath ||
			c.Observability.HealthPath == c.Observability.MetricsPath ||
			c.Observability.ReadyPath == c.Observability.MetricsPath {
			return fmt.Errorf("%w: observability endpoint paths must be distinct", ErrInvalidConfig)
		}
	}

	c.Media.RootDir = strings.TrimSpace(c.Media.RootDir)
	c.Media.FFmpegPath = strings.TrimSpace(c.Media.FFmpegPath)
	c.Media.FFprobePath = strings.TrimSpace(c.Media.FFprobePath)
	if c.Media.RootDir != "" {
		if strings.ContainsRune(c.Media.RootDir, '\x00') {
			return fmt.Errorf("%w: media.root_dir contains null byte", ErrInvalidConfig)
		}
		info, err := os.Stat(c.Media.RootDir)
		if err != nil {
			return fmt.Errorf("%w: media.root_dir %q: %w", ErrInvalidConfig, c.Media.RootDir, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: media.root_dir %q is not a directory", ErrInvalidConfig, c.Media.RootDir)
		}
		if c.Media.FFmpegPath == "" {
			return fmt.Errorf("%w: media.ffmpeg_path must not be empty when media.root_dir is set", ErrInvalidConfig)
		}
	}

	c.Storage.DataDir = strings.TrimSpace(c.Storage.DataDir)
	c.Storage.DBPath = strings.TrimSpace(c.Storage.DBPath)
	c.Storage.BackupDir = strings.TrimSpace(c.Storage.BackupDir)
	for _, p := range []struct {
		name string
		val  string
	}{
		{"data_dir", c.Storage.DataDir},
		{"db_path", c.Storage.DBPath},
		{"backup_dir", c.Storage.BackupDir},
	} {
		if strings.ContainsRune(p.val, '\x00') {
			return fmt.Errorf("%w: storage.%s contains null byte", ErrInvalidConfig, p.name)
		}
	}
	if c.Storage.BackupRetention < 0 {
		return fmt.Errorf("%w: storage.backup_retention must be non-negative, got %d", ErrInvalidConfig, c.Storage.BackupRetention)
	}
	if c.Storage.BusyTimeout <= 0 {
		return fmt.Errorf("%w: storage.busy_timeout must be positive, got %s", ErrInvalidConfig, c.Storage.BusyTimeout)
	}
	if !c.Storage.Enabled() {
		if c.Storage.BackupDir != "" {
			return fmt.Errorf("%w: storage.backup_dir requires storage.data_dir or storage.db_path", ErrInvalidConfig)
		}
	} else {
		if c.Storage.DataDir != "" {
			c.Storage.DataDir = filepath.Clean(c.Storage.DataDir)
		}
		if c.Storage.DBPath != "" {
			c.Storage.DBPath = filepath.Clean(c.Storage.DBPath)
		} else {
			c.Storage.DBPath = filepath.Join(c.Storage.DataDir, "cadence.db")
		}
		if c.Storage.BackupDir != "" {
			c.Storage.BackupDir = filepath.Clean(c.Storage.BackupDir)
		} else if c.Storage.DataDir != "" {
			c.Storage.BackupDir = filepath.Join(c.Storage.DataDir, "backups")
		}
	}
	return nil
}
