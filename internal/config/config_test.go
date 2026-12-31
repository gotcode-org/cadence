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
	mediaDir := filepath.Join(dir, "media")
	if err := os.MkdirAll(mediaDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(media): %v", err)
	}
	yamlPath := filepath.Join(dir, "cadence.yaml")
	yamlBody := `
app:
  shutdown_timeout: 15s
discord:
  token: "yaml-synthetic-token"
  connect_timeout: 12s
voice:
  close_timeout: 4s
  detach_timeout: 300ms
  move_disconnect_timeout: 5s
  dave_ready_timeout: 12s
  dave_recovery_timeout: 8s
logging:
  level: warn
  format: text
observability:
  listen_addr: 127.0.0.1:9191
media:
  root_dir: "` + mediaDir + `"
  ffmpeg_path: /usr/bin/ffmpeg
  youtube_track_open_timeout: 30s
`
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	env := map[string]string{
		"CADENCE_CONFIG":                           yamlPath,
		"CADENCE_DISCORD_TOKEN":                    "env-synthetic-token",
		"CADENCE_LOG_LEVEL":                        "error",
		"CADENCE_OBS_LISTEN_ADDR":                  "127.0.0.1:9292",
		"CADENCE_SHUTDOWN_TIMEOUT":                 "20s",
		"CADENCE_VOICE_CLOSE_TIMEOUT":              "6s",
		"CADENCE_VOICE_DAVE_READY_TIMEOUT":         "18s",
		"CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD": "45s",
		"CADENCE_VOICE_TRACK_OPEN_TIMEOUT":         "12s",
		"CADENCE_MEDIA_FFMPEG_PATH":                "/opt/bin/ffmpeg",
		"CADENCE_MEDIA_FFPROBE_PATH":               "/opt/bin/ffprobe",
		"CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT": "35s",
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
	if cfg.Discord.ConnectTimeout != 12*time.Second {
		t.Fatalf("Discord.ConnectTimeout = %s, want yaml value 12s", cfg.Discord.ConnectTimeout)
	}
	if cfg.Voice.CloseTimeout != 6*time.Second {
		t.Fatalf("Voice.CloseTimeout = %s, want env override 6s", cfg.Voice.CloseTimeout)
	}
	if cfg.Voice.DetachTimeout != 300*time.Millisecond {
		t.Fatalf("Voice.DetachTimeout = %s, want yaml value 300ms", cfg.Voice.DetachTimeout)
	}
	if cfg.Voice.MoveDisconnectTimeout != 5*time.Second {
		t.Fatalf("Voice.MoveDisconnectTimeout = %s, want yaml value 5s", cfg.Voice.MoveDisconnectTimeout)
	}
	if cfg.Voice.DAVEReadyTimeout != 18*time.Second {
		t.Fatalf("Voice.DAVEReadyTimeout = %s, want env override 18s", cfg.Voice.DAVEReadyTimeout)
	}
	if cfg.Voice.DAVERecoveryTimeout != 8*time.Second {
		t.Fatalf("Voice.DAVERecoveryTimeout = %s, want yaml value 8s", cfg.Voice.DAVERecoveryTimeout)
	}
	if cfg.Voice.EmptyChannelGracePeriod != 45*time.Second {
		t.Fatalf("Voice.EmptyChannelGracePeriod = %s, want env override 45s", cfg.Voice.EmptyChannelGracePeriod)
	}
	if cfg.Voice.TrackOpenTimeout != 12*time.Second {
		t.Fatalf("Voice.TrackOpenTimeout = %s, want env override 12s", cfg.Voice.TrackOpenTimeout)
	}
	if cfg.Media.RootDir != mediaDir {
		t.Fatalf("Media.RootDir = %q, want %q", cfg.Media.RootDir, mediaDir)
	}
	if cfg.Media.FFmpegPath != "/opt/bin/ffmpeg" {
		t.Fatalf("Media.FFmpegPath = %q, want env override /opt/bin/ffmpeg", cfg.Media.FFmpegPath)
	}
	if cfg.Media.FFprobePath != "/opt/bin/ffprobe" {
		t.Fatalf("Media.FFprobePath = %q, want env override /opt/bin/ffprobe", cfg.Media.FFprobePath)
	}
	if cfg.Media.YouTubeTrackOpenTimeout != 35*time.Second {
		t.Fatalf("Media.YouTubeTrackOpenTimeout = %s, want env override 35s", cfg.Media.YouTubeTrackOpenTimeout)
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
		{
			name: "NonPositiveDiscordConnectTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_DISCORD_CONNECT_TIMEOUT": "0s"},
		},
		{
			name: "NonPositiveVoiceCloseTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_CLOSE_TIMEOUT": "-1s"},
		},
		{
			name: "NonPositiveVoiceDetachTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_DETACH_TIMEOUT": "0s"},
		},
		{
			name: "NonPositiveVoiceMoveDisconnectTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_MOVE_DISCONNECT_TIMEOUT": "-500ms"},
		},
		{
			name: "NonPositiveVoiceDAVEReadyTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_DAVE_READY_TIMEOUT": "0s"},
		},
		{
			name: "NegativeVoiceDAVERecoveryTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_DAVE_RECOVERY_TIMEOUT": "-1s"},
		},
		{
			name: "NegativeVoiceEmptyChannelGracePeriod",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD": "-1s"},
		},
		{
			name: "InvalidEmptyChannelGracePeriodEnv",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD": "not-a-duration"},
		},
		{
			name: "NonPositiveVoiceTrackOpenTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_TRACK_OPEN_TIMEOUT": "0s"},
		},
		{
			name: "NegativeVoiceTrackOpenTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_TRACK_OPEN_TIMEOUT": "-1s"},
		},
		{
			name: "InvalidTrackOpenTimeoutEnv",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_TRACK_OPEN_TIMEOUT": "not-a-duration"},
		},
		{
			name: "NonPositiveYouTubeTrackOpenTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT": "0s"},
		},
		{
			name: "NegativeYouTubeTrackOpenTimeout",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT": "-1s"},
		},
		{
			name: "InvalidYouTubeTrackOpenTimeoutEnv",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_MEDIA_YOUTUBE_TRACK_OPEN_TIMEOUT": "not-a-duration"},
		},
		{
			name: "InvalidDurationEnv",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_VOICE_DAVE_READY_TIMEOUT": "not-a-duration"},
		},
		{
			name: "MissingMediaRootDir",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_MEDIA_ROOT_DIR": filepath.Join(dir, "does-not-exist")},
		},
		{
			name: "NonDirMediaRoot",
			env:  map[string]string{"CADENCE_DISCORD_TOKEN": "tok", "CADENCE_MEDIA_ROOT_DIR": unknownPath},
		},
		{
			name: "MixedSingleAndMultiIdentity",
			env: map[string]string{
				"CADENCE_DISCORD_TOKEN":                    "tok",
				"CADENCE_DISCORD_IDENTITIES":               "primary",
				"CADENCE_DISCORD_IDENTITIES_PRIMARY_TOKEN": "tok1",
			},
		},
		{
			name: "InvalidIdentityID",
			env: map[string]string{
				"CADENCE_DISCORD_IDENTITIES": "bad id!",
			},
		},
		{
			name: "MissingIdentityToken",
			env: map[string]string{
				"CADENCE_DISCORD_IDENTITIES": "primary",
			},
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

func TestMultiIdentityConfigAndRedaction(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "multi.yaml")
	yamlBody := `
discord:
  identities:
    - id: primary
      token: "yaml-tok-1"
    - id: secondary
`
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	env := map[string]string{
		"CADENCE_CONFIG": yamlPath,
		"CADENCE_DISCORD_IDENTITIES_PRIMARY_TOKEN":   "env-secret-alpha",
		"CADENCE_DISCORD_IDENTITIES_SECONDARY_TOKEN": "env-secret-beta",
	}
	cfg, err := Load(nil, func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("Load(multi) error: %v", err)
	}
	ids := cfg.Discord.ResolvedIdentities()
	if len(ids) != 2 {
		t.Fatalf("len(ResolvedIdentities) = %d, want 2", len(ids))
	}
	if ids[0].ID != "primary" || ids[0].Token.Value() != "env-secret-alpha" {
		t.Fatalf("identity[0] = (%q, redacted), want primary/env-secret-alpha", ids[0].ID)
	}
	if ids[1].ID != "secondary" || ids[1].Token.Value() != "env-secret-beta" {
		t.Fatalf("identity[1] = (%q, redacted), want secondary/env-secret-beta", ids[1].ID)
	}

	// Duplicate identity IDs in YAML must be rejected.
	dupPath := filepath.Join(dir, "dup.yaml")
	if err := os.WriteFile(dupPath, []byte("discord:\n  identities:\n    - id: bot1\n      token: t1\n    - id: bot1\n      token: t2\n"), 0o600); err != nil {
		t.Fatalf("WriteFile(dup): %v", err)
	}
	if _, err := Load([]string{"-config=" + dupPath}, func(string) string { return "" }); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Load(dup) = %v, want ErrInvalidConfig", err)
	}

	// Verify slog redacts all identity tokens.
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("multi config", slog.Any("config", cfg), slog.Any("identities", cfg.Discord.ResolvedIdentities()))
	logged := buf.String()
	for _, secret := range []string{"env-secret-alpha", "env-secret-beta"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("slog output leaked identity token: %s", logged)
		}
	}
}

func TestConfigFilePathAndSymlinkCompatibility(t *testing.T) {
	const yamlBody = `
discord:
  token: file-secret-token
observability:
  listen_addr: "127.0.0.1:9191"
`
	rootDir := t.TempDir()
	origDir := filepath.Join(rootDir, "orig")
	extDir := filepath.Join(rootDir, "external")
	if err := os.MkdirAll(origDir, 0o750); err != nil {
		t.Fatalf("MkdirAll(origDir) error: %v", err)
	}
	if err := os.MkdirAll(extDir, 0o750); err != nil {
		t.Fatalf("MkdirAll(extDir) error: %v", err)
	}

	normalPath := filepath.Join(origDir, "normal.yaml")
	if err := os.WriteFile(normalPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile(normalPath) error: %v", err)
	}
	extTarget := filepath.Join(extDir, "store-config.yaml")
	if err := os.WriteFile(extTarget, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile(extTarget) error: %v", err)
	}

	sameDirLink := filepath.Join(origDir, "same-dir-link.yaml")
	if err := os.Symlink("normal.yaml", sameDirLink); err != nil {
		t.Fatalf("Symlink(sameDirLink) error: %v", err)
	}
	extLink := filepath.Join(origDir, "external-link.yaml")
	if err := os.Symlink(extTarget, extLink); err != nil {
		t.Fatalf("Symlink(extLink) error: %v", err)
	}

	// Kubernetes ConfigMap-style ..data symlink layout.
	k8sDir := filepath.Join(rootDir, "k8s")
	k8sSnapshot := filepath.Join(k8sDir, "..2026_12_29")
	if err := os.MkdirAll(k8sSnapshot, 0o750); err != nil {
		t.Fatalf("MkdirAll(k8sSnapshot) error: %v", err)
	}
	if err := os.WriteFile(filepath.Join(k8sSnapshot, "cadence.yaml"), []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("WriteFile(k8s cadence.yaml) error: %v", err)
	}
	if err := os.Symlink("..2026_12_29", filepath.Join(k8sDir, "..data")); err != nil {
		t.Fatalf("Symlink(..data) error: %v", err)
	}
	k8sLink := filepath.Join(k8sDir, "cadence.yaml")
	if err := os.Symlink(filepath.Join("..data", "cadence.yaml"), k8sLink); err != nil {
		t.Fatalf("Symlink(k8s cadence.yaml) error: %v", err)
	}

	brokenLink := filepath.Join(origDir, "broken.yaml")
	if err := os.Symlink(filepath.Join(extDir, "does-not-exist.yaml"), brokenLink); err != nil {
		t.Fatalf("Symlink(brokenLink) error: %v", err)
	}

	assertLoaded := func(t *testing.T, args []string, env map[string]string) {
		t.Helper()
		cfg, err := Load(args, func(k string) string { return env[k] })
		if err != nil {
			t.Fatalf("Load(%v, %v) unexpected error: %v", args, env, err)
		}
		if cfg.Discord.Token.Value() != "file-secret-token" || cfg.Observability.ListenAddr != "127.0.0.1:9191" {
			t.Fatalf("unexpected loaded config: token=%q listen=%q", cfg.Discord.Token.Value(), cfg.Observability.ListenAddr)
		}
	}

	t.Run("AbsoluteNormalFile", func(t *testing.T) {
		assertLoaded(t, nil, map[string]string{"CADENCE_CONFIG": normalPath})
	})

	t.Run("RelativePath", func(t *testing.T) {
		t.Chdir(origDir)
		assertLoaded(t, []string{"-config", "normal.yaml"}, nil)
	})

	t.Run("SymlinkSameDirectory", func(t *testing.T) {
		assertLoaded(t, []string{"-config", sameDirLink}, nil)
	})

	t.Run("SymlinkExternalDirectory", func(t *testing.T) {
		assertLoaded(t, nil, map[string]string{"CADENCE_CONFIG": extLink})
	})

	t.Run("KubernetesConfigMapSymlinkLayout", func(t *testing.T) {
		assertLoaded(t, []string{"-config", k8sLink}, nil)
	})

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "BrokenSymlink", path: brokenLink},
		{name: "MissingFile", path: filepath.Join(origDir, "missing.yaml")},
		{name: "DirectoryPath", path: origDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load([]string{"-config", tc.path}, nil)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Load(-config %s) err = %v, want ErrInvalidConfig", tc.path, err)
			}
			if !strings.Contains(err.Error(), tc.path) {
				t.Fatalf("error %q did not preserve original path %q", err.Error(), tc.path)
			}
		})
	}
}

func TestEmptyChannelGracePeriodDefaultAndZero(t *testing.T) {
	def := Default()
	if def.Voice.EmptyChannelGracePeriod != 30*time.Second {
		t.Fatalf("Default().Voice.EmptyChannelGracePeriod = %s, want 30s", def.Voice.EmptyChannelGracePeriod)
	}
	if def.Voice.TrackOpenTimeout != 10*time.Second {
		t.Fatalf("Default().Voice.TrackOpenTimeout = %s, want 10s", def.Voice.TrackOpenTimeout)
	}
	if def.Media.YouTubeTrackOpenTimeout != 25*time.Second {
		t.Fatalf("Default().Media.YouTubeTrackOpenTimeout = %s, want 25s", def.Media.YouTubeTrackOpenTimeout)
	}

	cfg, err := Load(nil, func(k string) string {
		switch k {
		case "CADENCE_DISCORD_TOKEN":
			return "tok"
		case "CADENCE_VOICE_EMPTY_CHANNEL_GRACE_PERIOD":
			return "0s"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("Load() with 0s grace period failed: %v", err)
	}
	if cfg.Voice.EmptyChannelGracePeriod != 0 {
		t.Fatalf("Voice.EmptyChannelGracePeriod = %s, want 0", cfg.Voice.EmptyChannelGracePeriod)
	}
}

func TestStorageConfigDefaultsValidationAndRelativePaths(t *testing.T) {
	def := Default()
	if def.Storage.Enabled() {
		t.Fatal("Default().Storage.Enabled() = true, want false")
	}
	if def.Storage.BackupRetention != 7 {
		t.Fatalf("Default().Storage.BackupRetention = %d, want 7", def.Storage.BackupRetention)
	}
	if def.Storage.BusyTimeout != 5*time.Second {
		t.Fatalf("Default().Storage.BusyTimeout = %s, want 5s", def.Storage.BusyTimeout)
	}

	// DataDir derives DBPath and BackupDir without mutating relative paths.
	cfg, err := Load(nil, func(k string) string {
		switch k {
		case "CADENCE_DISCORD_TOKEN":
			return "tok"
		case "CADENCE_STORAGE_DATA_DIR":
			return "./var/cadence/"
		case "CADENCE_STORAGE_BACKUP_RETENTION":
			return "14"
		case "CADENCE_STORAGE_BUSY_TIMEOUT":
			return "3s"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("Load(DataDir) failed: %v", err)
	}
	if !cfg.Storage.Enabled() {
		t.Fatal("Storage.Enabled() = false, want true")
	}
	if cfg.Storage.DataDir != filepath.Clean("./var/cadence/") {
		t.Fatalf("Storage.DataDir = %q, want %q", cfg.Storage.DataDir, filepath.Clean("./var/cadence/"))
	}
	if cfg.Storage.DBPath != filepath.Join("var", "cadence", "cadence.db") {
		t.Fatalf("Storage.DBPath = %q, want %q", cfg.Storage.DBPath, filepath.Join("var", "cadence", "cadence.db"))
	}
	if cfg.Storage.BackupDir != filepath.Join("var", "cadence", "backups") {
		t.Fatalf("Storage.BackupDir = %q, want %q", cfg.Storage.BackupDir, filepath.Join("var", "cadence", "backups"))
	}
	if cfg.Storage.BackupRetention != 14 || cfg.Storage.BusyTimeout != 3*time.Second {
		t.Fatalf("Storage retention/timeout = (%d, %s), want (14, 3s)", cfg.Storage.BackupRetention, cfg.Storage.BusyTimeout)
	}

	// DBPath alone enables storage without requiring DataDir.
	cfgDBOnly, err := Load(nil, func(k string) string {
		switch k {
		case "CADENCE_DISCORD_TOKEN":
			return "tok"
		case "CADENCE_STORAGE_DB_PATH":
			return "./state/custom.db"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("Load(DBPath only) failed: %v", err)
	}
	if !cfgDBOnly.Storage.Enabled() || cfgDBOnly.Storage.DBPath != filepath.Join("state", "custom.db") {
		t.Fatalf("Storage(DBPath only) = %+v", cfgDBOnly.Storage)
	}

	// Invalid cases.
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{name: "BackupDirWithoutStorage", env: map[string]string{"CADENCE_STORAGE_BACKUP_DIR": "/tmp/backups"}},
		{name: "NegativeBackupRetention", env: map[string]string{"CADENCE_STORAGE_DATA_DIR": "/tmp/d", "CADENCE_STORAGE_BACKUP_RETENTION": "-1"}},
		{name: "NonPositiveBusyTimeout", env: map[string]string{"CADENCE_STORAGE_DATA_DIR": "/tmp/d", "CADENCE_STORAGE_BUSY_TIMEOUT": "0s"}},
		{name: "InvalidRetentionEnv", env: map[string]string{"CADENCE_STORAGE_BACKUP_RETENTION": "abc"}},
		{name: "InvalidBusyTimeoutEnv", env: map[string]string{"CADENCE_STORAGE_BUSY_TIMEOUT": "bad"}},
		{name: "NullByteInDBPath", env: map[string]string{"CADENCE_STORAGE_DB_PATH": "bad\x00.db"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(nil, func(k string) string {
				if k == "CADENCE_DISCORD_TOKEN" {
					return "tok"
				}
				return tc.env[k]
			})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Load(%s) = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}
