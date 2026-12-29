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

package observe

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

type customSecretValuer struct {
	token string
}

// ======================================================================================
// customSecretValuer.LogValue
// ======================================================================================
// LogValue returns an slog group containing a sensitive token key for redaction testing.
func (v customSecretValuer) LogValue() slog.Value {
	return slog.GroupValue(slog.String("discord_token", v.token))
}

// ======================================================================================
// TestRedactingHandlerScrubsSecrets
// ======================================================================================
// TestRedactingHandlerScrubsSecrets verifies redaction of literal secrets, sensitive
// keys, nested groups, LogValuer outputs, auth headers, and token-shaped strings.
func TestRedactingHandlerScrubsSecrets(t *testing.T) {
	literalSecret := "cadence-literal-secret-98765"
	tokenShaped := strings.Join([]string{
		strings.Repeat("A", 24),
		strings.Repeat("B", 6),
		strings.Repeat("C", 27),
	}, ".")

	var buf bytes.Buffer
	logger := NewLogger(&buf, slog.LevelInfo, "json", WithSecretValues(literalSecret))

	logger.Info("connecting with "+literalSecret+" and Bot syntheticAuthHeader123",
		slog.String("token", "attr-secret"),
		slog.String("payload", `{"voice_token":"vt-secret","ok":true}`),
		slog.Any("valuer", customSecretValuer{token: "valuer-secret"}),
		slog.Any("err", errors.New("failed auth with "+tokenShaped)),
	)

	logger.WithGroup("secret_bundle").Info("grouped", slog.String("value", "grouped-secret"))

	out := buf.String()
	for _, forbidden := range []string{
		literalSecret,
		"syntheticAuthHeader123",
		"attr-secret",
		"vt-secret",
		"valuer-secret",
		tokenShaped,
		"grouped-secret",
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("redacted log leaked %q:\n%s", forbidden, out)
		}
	}
	if !strings.Contains(out, RedactedValue) {
		t.Fatalf("expected %q in log output:\n%s", RedactedValue, out)
	}
}

// ======================================================================================
// TestLoggerMinLevelAndTextFormat
// ======================================================================================
// TestLoggerMinLevelAndTextFormat verifies WithMinLevel floor enforcement and
// text log formatting.
func TestLoggerMinLevelAndTextFormat(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, slog.LevelDebug, "text", WithMinLevel(slog.LevelWarn))

	logger.Debug("debug ignored")
	logger.Info("info ignored")
	if buf.Len() != 0 {
		t.Fatalf("expected logs below WithMinLevel floor to be dropped, got: %s", buf.String())
	}

	logger.Warn("warn emitted", slog.String("component", "test"))
	out := buf.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "warn emitted") {
		t.Fatalf("unexpected text log output: %s", out)
	}
	if logger.Enabled(context.Background(), slog.LevelInfo) {
		t.Fatalf("expected Enabled(Info) == false under Warn floor")
	}
}
