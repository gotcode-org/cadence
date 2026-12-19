package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"
)

const testSentinelToken = "TEST_SENTINEL_DISCORD_TOKEN_DO_NOT_LEAK"

func mapEnv(m map[string]string) func(string) string {
	return func(k string) string {
		return m[k]
	}
}

func TestLoadMinimalDefaults(t *testing.T) {
	cfg, err := Load(nil, mapEnv(map[string]string{
		"DISCORD_TOKEN": testSentinelToken,
	}))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Token.Value() != testSentinelToken {
		t.Fatalf("Token.Value() mismatch")
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if cfg.MoveStrategy != MoveStrategyRejoin {
		t.Fatalf("MoveStrategy = %q, want %q", cfg.MoveStrategy, MoveStrategyRejoin)
	}
	if cfg.Tone.DefaultFreqHz != 440.0 || cfg.Tone.AltFreqHz != 550.0 {
		t.Fatalf("unexpected tone defaults: %+v", cfg.Tone)
	}
	if cfg.Tone.BeepInterval != time.Second || cfg.Tone.BitrateBps != 96000 || cfg.Tone.VBR {
		t.Fatalf("unexpected audio defaults: %+v", cfg.Tone)
	}
	if cfg.StatsInterval != 30*time.Second || cfg.ShutdownTimeout != 5*time.Second {
		t.Fatalf("unexpected timing defaults: stats=%v shutdown=%v", cfg.StatsInterval, cfg.ShutdownTimeout)
	}
	if len(cfg.Presets) != 0 {
		t.Fatalf("Presets = %d, want 0", len(cfg.Presets))
	}
}

func TestLoadRequiresTokenFromEnvOnly(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		args []string
	}{
		{name: "missing", env: map[string]string{}},
		{name: "whitespace", env: map[string]string{"DISCORD_TOKEN": "   \t\n "}},
		{
			name: "rejects token cli flag",
			env:  map[string]string{"DISCORD_TOKEN": testSentinelToken},
			args: []string{"-token", testSentinelToken},
		},
		{
			name: "rejects positional arg",
			env:  map[string]string{"DISCORD_TOKEN": testSentinelToken},
			args: []string{"extra-arg"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(tc.args, mapEnv(tc.env))
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if strings.Contains(err.Error(), testSentinelToken) {
				t.Fatalf("error exposed token: %v", err)
			}
		})
	}
}

func TestLoadPresetsAndOverrides(t *testing.T) {
	env := map[string]string{
		"DISCORD_TOKEN":     testSentinelToken,
		"POC_LOG_LEVEL":     "warn",
		"POC_MOVE_STRATEGY": "rejoin",
		"POC_TONE_HZ":       "480",
		"POC_BITRATE_BPS":   "64000",
		"POC_GUILD_A_ID":    "111111111111111111",
		"POC_CHANNEL_A1_ID": "222222222222222222",
	}
	args := []string{
		"-move-strategy", "inplace",
		"-bitrate", "128000",
		"-vbr",
		"-beep-interval", "0s",
		"-channel-a2", "333333333333333333",
		"-guild-b", "444444444444444444",
		"-channel-b1", "555555555555555555",
		"-channel-b2", "666666666666666666",
	}

	cfg, err := Load(args, mapEnv(env))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.LogLevel != slog.LevelWarn {
		t.Fatalf("LogLevel = %v, want warn", cfg.LogLevel)
	}
	if cfg.MoveStrategy != MoveStrategyInPlace {
		t.Fatalf("MoveStrategy = %q, want inplace", cfg.MoveStrategy)
	}
	if cfg.Tone.DefaultFreqHz != 480 || cfg.Tone.BitrateBps != 128000 || !cfg.Tone.VBR || cfg.Tone.BeepInterval != 0 {
		t.Fatalf("unexpected tone config: %+v", cfg.Tone)
	}
	if len(cfg.Presets) != 2 {
		t.Fatalf("Presets = %d, want 2", len(cfg.Presets))
	}
	if cfg.Presets[0].GuildID != 111111111111111111 || len(cfg.Presets[0].Channels) != 2 {
		t.Fatalf("unexpected preset A: %+v", cfg.Presets[0])
	}
	if cfg.Presets[1].GuildID != 444444444444444444 || len(cfg.Presets[1].Channels) != 2 {
		t.Fatalf("unexpected preset B: %+v", cfg.Presets[1])
	}
	if cfg.Presets[1].ToneHz != 660.0 || cfg.Presets[1].SkipToneHz != 770.0 {
		t.Fatalf("unexpected preset B frequencies: %+v", cfg.Presets[1])
	}
}

func TestLoadValidationErrors(t *testing.T) {
	baseEnv := func(extra map[string]string) map[string]string {
		out := map[string]string{"DISCORD_TOKEN": testSentinelToken}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}

	cases := []struct {
		name string
		env  map[string]string
		args []string
	}{
		{name: "bitrate too low", env: baseEnv(nil), args: []string{"-bitrate", "5999"}},
		{name: "bitrate too high", env: baseEnv(nil), args: []string{"-bitrate", "510001"}},
		{name: "tone too low", env: baseEnv(nil), args: []string{"-tone-hz", "19"}},
		{name: "tone too high", env: baseEnv(nil), args: []string{"-alt-tone-hz", "20001"}},
		{name: "negative beep", env: baseEnv(nil), args: []string{"-beep-interval", "-1ms"}},
		{name: "invalid move strategy", env: baseEnv(nil), args: []string{"-move-strategy", "teleport"}},
		{name: "invalid log level", env: baseEnv(nil), args: []string{"-log-level", "trace"}},
		{name: "zero stats interval", env: baseEnv(nil), args: []string{"-stats-interval", "0s"}},
		{name: "zero shutdown timeout", env: baseEnv(nil), args: []string{"-shutdown-timeout", "0s"}},
		{name: "channel without guild", env: baseEnv(nil), args: []string{"-channel-a1", "123456"}},
		{name: "invalid snowflake", env: baseEnv(nil), args: []string{"-guild-a", "not-a-snowflake"}},
		{name: "zero snowflake", env: baseEnv(nil), args: []string{"-guild-a", "0"}},
		{
			name: "duplicate guild ID",
			env:  baseEnv(nil),
			args: []string{"-guild-a", "123456", "-guild-b", "123456"},
		},
		{
			name: "duplicate channel ID",
			env:  baseEnv(nil),
			args: []string{"-guild-a", "123456", "-channel-a1", "999", "-channel-a2", "999"},
		},
		{name: "invalid env int", env: baseEnv(map[string]string{"POC_BITRATE_BPS": "bad"})},
		{name: "invalid env float", env: baseEnv(map[string]string{"POC_TONE_HZ": "bad"})},
		{name: "invalid env bool", env: baseEnv(map[string]string{"POC_VBR": "maybe"})},
		{name: "invalid env duration", env: baseEnv(map[string]string{"POC_STATS_INTERVAL": "soon"})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Load(tc.args, mapEnv(tc.env)); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	t.Run("NaN and Inf frequencies", func(t *testing.T) {
		for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			cfg := Config{
				Token:           Secret(testSentinelToken),
				MoveStrategy:    MoveStrategyRejoin,
				Tone:            ToneConfig{DefaultFreqHz: bad, AltFreqHz: 550, BitrateBps: 96000},
				StatsInterval:   time.Second,
				ShutdownTimeout: time.Second,
			}
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected error for frequency %v", bad)
			}
		}
	})
}

func TestConfigRedactsCredentialsEverywhere(t *testing.T) {
	cfg, err := Load(nil, mapEnv(map[string]string{
		"DISCORD_TOKEN": testSentinelToken,
	}))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}

	jsonBytes, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal(cfg) failed: %v", err)
	}

	var slogJSON bytes.Buffer
	jLogger := slog.New(slog.NewJSONHandler(&slogJSON, nil))
	jLogger.Info("config loaded", slog.Any("cfg", cfg), slog.Any("token", cfg.Token))

	var slogText bytes.Buffer
	tLogger := slog.New(slog.NewTextHandler(&slogText, nil))
	tLogger.Info("config loaded", slog.Any("cfg", cfg), slog.Any("token", cfg.Token))

	surfaces := map[string]string{
		"cfg.String":        cfg.String(),
		"cfg.GoString":      cfg.GoString(),
		"fmt.Sprint":        fmt.Sprint(cfg),
		"fmt.%+v":           fmt.Sprintf("%+v", cfg),
		"fmt.%#v":           fmt.Sprintf("%#v", cfg),
		"cfg.Token.String":  cfg.Token.String(),
		"cfg.Token.%#v":     fmt.Sprintf("%#v", cfg.Token),
		"json.Marshal(cfg)": string(jsonBytes),
		"slog.JSON":         slogJSON.String(),
		"slog.Text":         slogText.String(),
	}

	for name, out := range surfaces {
		if strings.Contains(out, testSentinelToken) {
			t.Fatalf("%s leaked token: %s", name, out)
		}
		if !strings.Contains(out, Redacted) {
			t.Fatalf("%s missing %s placeholder: %s", name, Redacted, out)
		}
	}
}
