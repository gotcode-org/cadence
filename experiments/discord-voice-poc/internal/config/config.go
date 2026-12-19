package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/disgoorg/snowflake/v2"
)

// Redacted is the placeholder emitted whenever a secret value is formatted or logged.
const Redacted = "[REDACTED]"

const (
	minFreqHz     = 20.0
	maxFreqHz     = 20000.0
	minBitrateBps = 6000
	maxBitrateBps = 510000

	defaultToneHz          = 440.0
	defaultAltToneHz       = 550.0
	defaultGuildBToneHz    = 660.0
	defaultGuildBSkipHz    = 770.0
	defaultBeepInterval    = 1 * time.Second
	defaultBitrateBps      = 96000
	defaultStatsInterval   = 30 * time.Second
	defaultShutdownTimeout = 5 * time.Second
)

// Secret wraps a sensitive credential string and redacts it across formatting,
// text marshaling, and structured logging.
type Secret string

// Value returns the underlying secret string for runtime authentication only.
func (s Secret) Value() string {
	return string(s)
}

// IsEmpty reports whether the secret is empty or whitespace-only.
func (s Secret) IsEmpty() bool {
	return strings.TrimSpace(string(s)) == ""
}

// String implements fmt.Stringer without exposing the secret.
func (s Secret) String() string {
	if s.IsEmpty() {
		return ""
	}
	return Redacted
}

// GoString implements fmt.GoStringer without exposing the secret.
func (s Secret) GoString() string {
	if s.IsEmpty() {
		return `config.Secret("")`
	}
	return `config.Secret("` + Redacted + `")`
}

// LogValue implements slog.LogValuer without exposing the secret.
func (s Secret) LogValue() slog.Value {
	if s.IsEmpty() {
		return slog.StringValue("")
	}
	return slog.StringValue(Redacted)
}

// MarshalText implements encoding.TextMarshaler without exposing the secret.
func (s Secret) MarshalText() ([]byte, error) {
	if s.IsEmpty() {
		return nil, nil
	}
	return []byte(Redacted), nil
}

// MoveStrategy selects how a guild voice session transitions between channels.
type MoveStrategy string

const (
	// MoveStrategyRejoin closes the existing connection and opens a fresh one in the target channel.
	MoveStrategyRejoin MoveStrategy = "rejoin"
	// MoveStrategyInPlace calls Conn.Open on the existing voice connection for the target channel.
	MoveStrategyInPlace MoveStrategy = "inplace"
)

// GuildPreset defines optional guild and channel IDs plus tone defaults for a test guild.
type GuildPreset struct {
	Label      string
	GuildID    snowflake.ID
	Channels   []snowflake.ID
	ToneHz     float64
	SkipToneHz float64
}

// ToneConfig controls deterministic audio generation and Opus encoding.
type ToneConfig struct {
	DefaultFreqHz float64
	AltFreqHz     float64
	BeepInterval  time.Duration
	BitrateBps    int
	VBR           bool
}

// Config holds the runtime settings for the Discord voice POC.
type Config struct {
	Token           Secret
	LogLevel        slog.Level
	MoveStrategy    MoveStrategy
	Tone            ToneConfig
	Presets         []GuildPreset
	StatsInterval   time.Duration
	ShutdownTimeout time.Duration
}

// Load parses configuration from environment variables and CLI flags.
// DISCORD_TOKEN is read exclusively from getenv("DISCORD_TOKEN") and cannot be set via CLI flags.
func Load(args []string, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}

	cfg := Config{
		Token:        Secret(strings.TrimSpace(getenv("DISCORD_TOKEN"))),
		LogLevel:     slog.LevelInfo,
		MoveStrategy: MoveStrategyRejoin,
		Tone: ToneConfig{
			DefaultFreqHz: defaultToneHz,
			AltFreqHz:     defaultAltToneHz,
			BeepInterval:  defaultBeepInterval,
			BitrateBps:    defaultBitrateBps,
			VBR:           false,
		},
		StatsInterval:   defaultStatsInterval,
		ShutdownTimeout: defaultShutdownTimeout,
	}

	logLevelStr := "info"
	if v := strings.TrimSpace(getenv("POC_LOG_LEVEL")); v != "" {
		logLevelStr = v
	}

	moveStrategyStr := string(cfg.MoveStrategy)
	if v := strings.TrimSpace(getenv("POC_MOVE_STRATEGY")); v != "" {
		moveStrategyStr = v
	}

	var err error
	if cfg.Tone.DefaultFreqHz, err = envFloat(getenv, "POC_TONE_HZ", cfg.Tone.DefaultFreqHz); err != nil {
		return Config{}, err
	}
	if cfg.Tone.AltFreqHz, err = envFloat(getenv, "POC_ALT_TONE_HZ", cfg.Tone.AltFreqHz); err != nil {
		return Config{}, err
	}
	if cfg.Tone.BeepInterval, err = envDuration(getenv, "POC_BEEP_INTERVAL", cfg.Tone.BeepInterval); err != nil {
		return Config{}, err
	}
	if cfg.Tone.BitrateBps, err = envInt(getenv, "POC_BITRATE_BPS", cfg.Tone.BitrateBps); err != nil {
		return Config{}, err
	}
	if cfg.Tone.VBR, err = envBool(getenv, "POC_VBR", cfg.Tone.VBR); err != nil {
		return Config{}, err
	}
	if cfg.StatsInterval, err = envDuration(getenv, "POC_STATS_INTERVAL", cfg.StatsInterval); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = envDuration(getenv, "POC_SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}

	guildAStr := strings.TrimSpace(getenv("POC_GUILD_A_ID"))
	chanA1Str := strings.TrimSpace(getenv("POC_CHANNEL_A1_ID"))
	chanA2Str := strings.TrimSpace(getenv("POC_CHANNEL_A2_ID"))
	guildBStr := strings.TrimSpace(getenv("POC_GUILD_B_ID"))
	chanB1Str := strings.TrimSpace(getenv("POC_CHANNEL_B1_ID"))
	chanB2Str := strings.TrimSpace(getenv("POC_CHANNEL_B2_ID"))

	fs := flag.NewFlagSet("voicepoc", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.StringVar(&logLevelStr, "log-level", logLevelStr, "log level (debug, info, warn, error)")
	fs.StringVar(&moveStrategyStr, "move-strategy", moveStrategyStr, "channel move strategy (rejoin, inplace)")
	fs.Float64Var(&cfg.Tone.DefaultFreqHz, "tone-hz", cfg.Tone.DefaultFreqHz, "default tone frequency in Hz")
	fs.Float64Var(&cfg.Tone.AltFreqHz, "alt-tone-hz", cfg.Tone.AltFreqHz, "alternate tone frequency in Hz for skip")
	fs.DurationVar(&cfg.Tone.BeepInterval, "beep-interval", cfg.Tone.BeepInterval, "interval between cadence beep markers")
	fs.IntVar(&cfg.Tone.BitrateBps, "bitrate", cfg.Tone.BitrateBps, "Opus target bitrate in bps")
	fs.BoolVar(&cfg.Tone.VBR, "vbr", cfg.Tone.VBR, "enable Opus VBR encoding")
	fs.DurationVar(&cfg.StatsInterval, "stats-interval", cfg.StatsInterval, "runtime stats snapshot interval")
	fs.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "graceful shutdown deadline")
	fs.StringVar(&guildAStr, "guild-a", guildAStr, "optional guild A snowflake ID")
	fs.StringVar(&chanA1Str, "channel-a1", chanA1Str, "optional guild A channel 1 snowflake ID")
	fs.StringVar(&chanA2Str, "channel-a2", chanA2Str, "optional guild A channel 2 snowflake ID")
	fs.StringVar(&guildBStr, "guild-b", guildBStr, "optional guild B snowflake ID")
	fs.StringVar(&chanB1Str, "channel-b1", chanB1Str, "optional guild B channel 1 snowflake ID")
	fs.StringVar(&chanB2Str, "channel-b2", chanB2Str, "optional guild B channel 2 snowflake ID")

	if err := fs.Parse(args); err != nil {
		return Config{}, fmt.Errorf("parse flags: %w", err)
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %q", fs.Args())
	}

	lvl, err := parseLogLevel(logLevelStr)
	if err != nil {
		return Config{}, err
	}
	cfg.LogLevel = lvl
	cfg.MoveStrategy = MoveStrategy(strings.ToLower(strings.TrimSpace(moveStrategyStr)))

	if presetA, ok, err := buildPreset("A", guildAStr, []string{chanA1Str, chanA2Str}, cfg.Tone.DefaultFreqHz, cfg.Tone.AltFreqHz); err != nil {
		return Config{}, err
	} else if ok {
		cfg.Presets = append(cfg.Presets, presetA)
	}

	if presetB, ok, err := buildPreset("B", guildBStr, []string{chanB1Str, chanB2Str}, defaultGuildBToneHz, defaultGuildBSkipHz); err != nil {
		return Config{}, err
	} else if ok {
		cfg.Presets = append(cfg.Presets, presetB)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks that all configuration values are present and within supported bounds.
func (c Config) Validate() error {
	if c.Token.IsEmpty() {
		return errors.New("DISCORD_TOKEN environment variable is required")
	}

	switch c.MoveStrategy {
	case MoveStrategyRejoin, MoveStrategyInPlace:
	default:
		return fmt.Errorf("invalid move strategy %q: must be %q or %q", c.MoveStrategy, MoveStrategyRejoin, MoveStrategyInPlace)
	}

	if err := validateFreq("default tone frequency", c.Tone.DefaultFreqHz); err != nil {
		return err
	}
	if err := validateFreq("alternate tone frequency", c.Tone.AltFreqHz); err != nil {
		return err
	}
	if c.Tone.BeepInterval < 0 {
		return fmt.Errorf("beep interval must be non-negative, got %s", c.Tone.BeepInterval)
	}
	if c.Tone.BitrateBps < minBitrateBps || c.Tone.BitrateBps > maxBitrateBps {
		return fmt.Errorf("bitrate must be between %d and %d bps, got %d", minBitrateBps, maxBitrateBps, c.Tone.BitrateBps)
	}
	if c.StatsInterval <= 0 {
		return fmt.Errorf("stats interval must be positive, got %s", c.StatsInterval)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("shutdown timeout must be positive, got %s", c.ShutdownTimeout)
	}

	seenGuilds := make(map[snowflake.ID]string, len(c.Presets))
	for _, p := range c.Presets {
		if p.GuildID == 0 {
			return fmt.Errorf("preset %s has zero guild ID", p.Label)
		}
		if prev, dup := seenGuilds[p.GuildID]; dup {
			return fmt.Errorf("duplicate guild ID %s in preset %s and %s", p.GuildID, prev, p.Label)
		}
		seenGuilds[p.GuildID] = p.Label

		seenChans := make(map[snowflake.ID]struct{}, len(p.Channels))
		for _, ch := range p.Channels {
			if ch == 0 {
				return fmt.Errorf("preset %s contains zero channel ID", p.Label)
			}
			if _, dup := seenChans[ch]; dup {
				return fmt.Errorf("preset %s contains duplicate channel ID %s", p.Label, ch)
			}
			seenChans[ch] = struct{}{}
		}
		if err := validateFreq(fmt.Sprintf("preset %s tone frequency", p.Label), p.ToneHz); err != nil {
			return err
		}
		if err := validateFreq(fmt.Sprintf("preset %s skip tone frequency", p.Label), p.SkipToneHz); err != nil {
			return err
		}
	}

	return nil
}

// String implements fmt.Stringer with credentials redacted.
func (c Config) String() string {
	return fmt.Sprintf(
		"Config{Token:%s, LogLevel:%s, MoveStrategy:%s, ToneHz:%.1f, AltToneHz:%.1f, BeepInterval:%s, BitrateBps:%d, VBR:%t, Presets:%d, StatsInterval:%s, ShutdownTimeout:%s}",
		c.Token.String(),
		c.LogLevel.String(),
		c.MoveStrategy,
		c.Tone.DefaultFreqHz,
		c.Tone.AltFreqHz,
		c.Tone.BeepInterval,
		c.Tone.BitrateBps,
		c.Tone.VBR,
		len(c.Presets),
		c.StatsInterval,
		c.ShutdownTimeout,
	)
}

// GoString implements fmt.GoStringer with credentials redacted.
func (c Config) GoString() string {
	return c.String()
}

// LogValue implements slog.LogValuer with credentials redacted.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("token", c.Token),
		slog.String("log_level", c.LogLevel.String()),
		slog.String("move_strategy", string(c.MoveStrategy)),
		slog.Float64("tone_hz", c.Tone.DefaultFreqHz),
		slog.Float64("alt_tone_hz", c.Tone.AltFreqHz),
		slog.Duration("beep_interval", c.Tone.BeepInterval),
		slog.Int("bitrate_bps", c.Tone.BitrateBps),
		slog.Bool("vbr", c.Tone.VBR),
		slog.Int("preset_count", len(c.Presets)),
		slog.Duration("stats_interval", c.StatsInterval),
		slog.Duration("shutdown_timeout", c.ShutdownTimeout),
	)
}

func buildPreset(label, guildStr string, chanStrs []string, toneHz, skipHz float64) (GuildPreset, bool, error) {
	hasChannel := false
	for _, s := range chanStrs {
		if strings.TrimSpace(s) != "" {
			hasChannel = true
			break
		}
	}

	guildStr = strings.TrimSpace(guildStr)
	if guildStr == "" {
		if hasChannel {
			return GuildPreset{}, false, fmt.Errorf("preset %s channel ID set without guild ID", label)
		}
		return GuildPreset{}, false, nil
	}

	guildID, err := parsePositiveSnowflake(fmt.Sprintf("guild %s", label), guildStr)
	if err != nil {
		return GuildPreset{}, false, err
	}

	channels := make([]snowflake.ID, 0, len(chanStrs))
	for i, chStr := range chanStrs {
		chStr = strings.TrimSpace(chStr)
		if chStr == "" {
			continue
		}
		chID, err := parsePositiveSnowflake(fmt.Sprintf("channel %s%d", label, i+1), chStr)
		if err != nil {
			return GuildPreset{}, false, err
		}
		channels = append(channels, chID)
	}

	return GuildPreset{
		Label:      label,
		GuildID:    guildID,
		Channels:   channels,
		ToneHz:     toneHz,
		SkipToneHz: skipHz,
	}, true, nil
}

func parsePositiveSnowflake(name, raw string) (snowflake.ID, error) {
	id, err := snowflake.Parse(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s snowflake %q: %w", name, raw, err)
	}
	if id == 0 {
		return 0, fmt.Errorf("%s snowflake must be positive", name)
	}
	return id, nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q: must be debug, info, warn, or error", raw)
	}
}

func validateFreq(name string, hz float64) error {
	if math.IsNaN(hz) || math.IsInf(hz, 0) || hz < minFreqHz || hz > maxFreqHz {
		return fmt.Errorf("%s must be between %.0f and %.0f Hz, got %v", name, minFreqHz, maxFreqHz, hz)
	}
	return nil
}

func envFloat(getenv func(string) string, key string, fallback float64) (float64, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", key, raw, err)
	}
	return v, nil
}

func envInt(getenv func(string) string, key string, fallback int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", key, raw, err)
	}
	return v, nil
}

func envBool(getenv func(string) string, key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s value %q: %w", key, raw, err)
	}
	return v, nil
}

func envDuration(getenv func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", key, raw, err)
	}
	return v, nil
}
