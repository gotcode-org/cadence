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

package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const syntheticSecretValue = "synthetic-secret-value-for-redaction-tests"

// ======================================================================================
// TestSecretRedaction
// ======================================================================================
// TestSecretRedaction verifies that Secret never exposes its raw value through
// fmt formatting, GoString, TextMarshaler, or slog logging.
func TestSecretRedaction(t *testing.T) {
	sec := Secret(syntheticSecretValue)

	if sec.Value() != syntheticSecretValue {
		t.Fatalf("Value() mismatch")
	}
	for _, out := range []string{
		fmt.Sprint(sec),
		fmt.Sprintf("%v", sec),
		fmt.Sprintf("%#v", sec),
	} {
		if strings.Contains(out, syntheticSecretValue) || !strings.Contains(out, Redacted) {
			t.Fatalf("formatted Secret leaked raw value or missed %q: %q", Redacted, out)
		}
	}

	marshaled, err := sec.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText() error: %v", err)
	}
	if string(marshaled) != Redacted {
		t.Fatalf("MarshalText() = %q, want %q", string(marshaled), Redacted)
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	cfg := Default()
	cfg.Discord.Token = sec
	logger.Info("config check", slog.Any("config", cfg))

	logged := buf.String()
	if strings.Contains(logged, syntheticSecretValue) {
		t.Fatalf("slog output leaked raw token: %s", logged)
	}
	if !strings.Contains(logged, Redacted) {
		t.Fatalf("slog output missing redacted placeholder: %s", logged)
	}
}

// ======================================================================================
// TestLoadPrecedence
// ======================================================================================
// TestLoadPrecedence verifies deterministic configuration precedence:
// CLI flags > CADENCE_* environment variables > YAML file > built-in defaults.
func TestLoadPrecedence(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "cadence.yaml")
	yamlBody := `
app:
  shutdown_timeout: 15s
discord:
  token: "yaml-synthetic-token"
logging:
  level: warn
  format: text
observability:
  listen_addr: 127.0.0.1:9191
`
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	env := map[string]string{
		"CADENCE_CONFIG":           yamlPath,
		"CADENCE_DISCORD_TOKEN":    "env-synthetic-token",
		"CADENCE_LOG_LEVEL":        "error",
		"CADENCE_OBS_LISTEN_ADDR":  "127.0.0.1:9292",
		"CADENCE_SHUTDOWN_TIMEOUT": "20s",
	}
	getenv := func(k string) string { return env[k] }

	// Env overrides YAML; flags override env.
	cfg, err := Load([]string{"-log-level=debug", "-listen-addr=127.0.0.1:9393"}, getenv)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	if cfg.Discord.Token.Value() != "env-synthetic-token" {
		t.Fatalf("Token = %q, want env override", cfg.Discord.Token.Value())
	}
	if cfg.Logging.Level != "debug" {
		t.Fatalf("Logging.Level = %q, want flag override debug", cfg.Logging.Level)
	}
	if cfg.Logging.Format != "text" {
		t.Fatalf("Logging.Format = %q, want yaml value text", cfg.Logging.Format)
	}
	if cfg.Observability.ListenAddr != "127.0.0.1:9393" {
		t.Fatalf("ListenAddr = %q, want flag override 127.0.0.1:9393", cfg.Observability.ListenAddr)
	}
	if cfg.App.ShutdownTimeout != 20*time.Second {
		t.Fatalf("ShutdownTimeout = %s, want env override 20s", cfg.App.ShutdownTimeout)
	}

	// -config flag overrides CADENCE_CONFIG.
	altPath := filepath.Join(dir, "alt.yaml")
	if err := os.WriteFile(altPath, []byte("logging:\n  format: json\n"), 0o600); err != nil {
		t.Fatalf("WriteFile(alt): %v", err)
	}
	cfgAlt, err := Load([]string{"-config=" + altPath}, getenv)
	if err != nil {
		t.Fatalf("Load(-config) error: %v", err)
	}
	if cfgAlt.Logging.Format != "json" {
		t.Fatalf("Logging.Format with -config override = %q, want json", cfgAlt.Logging.Format)
	}
}

// ======================================================================================
// TestLoadValidationErrors
// ======================================================================================
// TestLoadValidationErrors verifies strict YAML unknown-field rejection and
// validation of required or bounded configuration fields.
func TestLoadValidationErrors(t *testing.T) {
	dir := t.TempDir()
	unknownPath := filepath.Join(dir, "unknown.yaml")
	if err := os.WriteFile(unknownPath, []byte("unknown_section:\n  foo: bar\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{
			name: "MissingToken",
			env:  map[string]string{},
		},
		{
			name: "UnknownYAMLField",
			args: []string{"-config=" + unknownPath},
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok"},
		},
		{
			name: "InvalidLogLevel",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_LOG_LEVEL": "verbose"},
		},
		{
			name: "InvalidLogFormat",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_LOG_FORMAT": "xml"},
		},
		{
			name: "NonPositiveShutdownTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_SHUTDOWN_TIMEOUT": "-1s"},
		},
		{
			name: "InvalidListenAddr",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_OBS_LISTEN_ADDR": "not-a-host-port"},
		},
		{
			name: "CollidingObsPaths",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_OBS_READY_PATH": "/healthz"},
		},
		{
			name: "PathWithoutLeadingSlash",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_OBS_HEALTH_PATH": "healthz"},
		},
		{
			name: "UnexpectedPositionalArg",
			args: []string{"extra-arg"},
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok"},
		},
		{
			name: "RejectedTokenFlag",
			args: []string{"-token=should-not-exist"},
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			getenv := func(k string) string { return tc.env[k] }
			_, err := Load(tc.args, getenv)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Load() err = %v, want ErrInvalidConfig", err)
			}
		})
	}
}
