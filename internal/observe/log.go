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

// Package observe provides redacted structured logging, Prometheus metrics,
// and HTTP health/readiness endpoints for Cadence.
//
// Description:
//
// RedactingHandler wraps slog.Handler to scrub secret attributes, groups,
// LogValuer results, auth headers, and literal secret values before output.
// Metrics and Server use an isolated Prometheus registry and explicit
// readiness state without global mutable registration.
package observe

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
)

// RedactedValue replaces sensitive attribute values and matched secret patterns in logs.
const RedactedValue = "[REDACTED]"

const maxResolveDepth = 8

var (
	authHeaderPattern = regexp.MustCompile(`(?i)\b(Bot|Bearer)\s+[A-Za-z0-9._\-]{8,}`)
	discordTokenShape = regexp.MustCompile(`\b[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{20,}\b`)
	jsonSecretStr     = regexp.MustCompile(`(?i)"(token|discord_token|voice_token|session_id|secret_key|authorization|password|secret)"\s*:\s*"[^"]*"`)
	jsonSecretArr     = regexp.MustCompile(`(?i)"(secret_key)"\s*:\s*\[[^\]]*\]`)
)

// LogOption configures a RedactingHandler.
type LogOption func(*RedactingHandler)

// ======================================================================================
// WithMinLevel
// ======================================================================================
// WithMinLevel enforces a minimum slog.Level floor regardless of the inner handler's level.
func WithMinLevel(level slog.Level) LogOption {
	return func(h *RedactingHandler) {
		lvl := level
		h.minLevel = &lvl
	}
}

// ======================================================================================
// WithSecretValues
// ======================================================================================
// WithSecretValues registers exact literal secret strings to scrub from messages and attrs.
func WithSecretValues(secrets ...string) LogOption {
	return func(h *RedactingHandler) {
		for _, s := range secrets {
			if s != "" && !slices.Contains(h.secrets, s) {
				h.secrets = append(h.secrets, s)
			}
		}
	}
}

// RedactingHandler wraps an slog.Handler and recursively redacts sensitive keys,
// groups, LogValuer outputs, and secret patterns.
type RedactingHandler struct {
	inner            slog.Handler
	minLevel         *slog.Level
	secrets          []string
	inSensitiveGroup bool
}

// ======================================================================================
// NewRedactingHandler
// ======================================================================================
// NewRedactingHandler wraps inner with recursive secret redaction.
func NewRedactingHandler(inner slog.Handler, opts ...LogOption) *RedactingHandler {
	if inner == nil {
		inner = slog.DiscardHandler
	}
	h := &RedactingHandler{inner: inner}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return h
}

// ======================================================================================
// NewLogger
// ======================================================================================
// NewLogger constructs an slog.Logger protected by RedactingHandler.
//
// Inputs:
//
//   - w: Destination writer (defaults to io.Discard when nil).
//   - level: Minimum enabled slog.Level.
//   - format: Output format ("text" or "json"; defaults to JSON).
//   - opts: Optional RedactingHandler configuration.
func NewLogger(w io.Writer, level slog.Level, format string, opts ...LogOption) *slog.Logger {
	if w == nil {
		w = io.Discard
	}
	handlerOpts := &slog.HandlerOptions{Level: level}
	var inner slog.Handler
	if strings.EqualFold(strings.TrimSpace(format), "text") {
		inner = slog.NewTextHandler(w, handlerOpts)
	} else {
		inner = slog.NewJSONHandler(w, handlerOpts)
	}
	return slog.New(NewRedactingHandler(inner, opts...))
}

// ======================================================================================
// RedactingHandler.Enabled
// ======================================================================================
// Enabled reports whether level is enabled by both the minimum level floor and inner handler.
func (h *RedactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if h.minLevel != nil && level < *h.minLevel {
		return false
	}
	return h.inner.Enabled(ctx, level)
}

// ======================================================================================
// RedactingHandler.Handle
// ======================================================================================
// Handle clones r with sanitized message and attributes before forwarding to inner.
func (h *RedactingHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.minLevel != nil && r.Level < *h.minLevel {
		return nil
	}
	clean := slog.NewRecord(r.Time, r.Level, h.sanitizeString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(h.sanitizeAttr(a, h.inSensitiveGroup, 0))
		return true
	})
	return h.inner.Handle(ctx, clean)
}

// ======================================================================================
// RedactingHandler.WithAttrs
// ======================================================================================
// WithAttrs returns a new handler with sanitized attributes attached.
func (h *RedactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	clean := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		clean[i] = h.sanitizeAttr(a, h.inSensitiveGroup, 0)
	}
	return &RedactingHandler{
		inner:            h.inner.WithAttrs(clean),
		minLevel:         h.minLevel,
		secrets:          h.secrets,
		inSensitiveGroup: h.inSensitiveGroup,
	}
}

// ======================================================================================
// RedactingHandler.WithGroup
// ======================================================================================
// WithGroup returns a new handler scoped to name, marking nested attributes sensitive
// when name itself is a sensitive key.
func (h *RedactingHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &RedactingHandler{
		inner:            h.inner.WithGroup(name),
		minLevel:         h.minLevel,
		secrets:          h.secrets,
		inSensitiveGroup: h.inSensitiveGroup || isSensitiveKey(name),
	}
}

func (h *RedactingHandler) sanitizeAttr(a slog.Attr, sensitiveParent bool, depth int) slog.Attr {
	if a.Equal(slog.Attr{}) {
		return a
	}
	sensitive := sensitiveParent || isSensitiveKey(a.Key)
	return slog.Attr{
		Key:   a.Key,
		Value: h.sanitizeValue(a.Value, sensitive, depth),
	}
}

func (h *RedactingHandler) sanitizeValue(v slog.Value, sensitive bool, depth int) slog.Value {
	if depth >= maxResolveDepth {
		if sensitive {
			return slog.StringValue(RedactedValue)
		}
		return slog.StringValue(h.sanitizeString(v.String()))
	}

	switch v.Kind() {
	case slog.KindGroup:
		attrs := v.Group()
		clean := make([]slog.Attr, len(attrs))
		for i, a := range attrs {
			clean[i] = h.sanitizeAttr(a, sensitive, depth+1)
		}
		return slog.GroupValue(clean...)
	case slog.KindLogValuer:
		resolved := v.Resolve()
		return h.sanitizeValue(resolved, sensitive, depth+1)
	case slog.KindString:
		if sensitive {
			if v.String() == "" {
				return slog.StringValue("")
			}
			return slog.StringValue(RedactedValue)
		}
		return slog.StringValue(h.sanitizeString(v.String()))
	case slog.KindAny:
		if err, ok := v.Any().(error); ok && err != nil {
			if sensitive {
				return slog.StringValue(RedactedValue)
			}
			return slog.StringValue(h.sanitizeString(err.Error()))
		}
		if sensitive {
			return slog.StringValue(RedactedValue)
		}
		return slog.StringValue(h.sanitizeString(fmt.Sprint(v.Any())))
	default:
		if sensitive {
			return slog.StringValue(RedactedValue)
		}
		return v
	}
}

func (h *RedactingHandler) sanitizeString(s string) string {
	if s == "" {
		return ""
	}
	for _, secret := range h.secrets {
		if secret != "" && strings.Contains(s, secret) {
			s = strings.ReplaceAll(s, secret, RedactedValue)
		}
	}
	s = authHeaderPattern.ReplaceAllString(s, "$1 "+RedactedValue)
	s = discordTokenShape.ReplaceAllString(s, RedactedValue)
	s = jsonSecretStr.ReplaceAllString(s, `"$1":"`+RedactedValue+`"`)
	s = jsonSecretArr.ReplaceAllString(s, `"$1":"`+RedactedValue+`"`)
	return s
}

func isSensitiveKey(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	switch k {
	case "token", "discord_token", "voice_token", "secret", "secret_key",
		"authorization", "password", "session_id", "api_key", "private_key":
		return true
	default:
		return strings.Contains(k, "secret") || strings.Contains(k, "token")
	}
}
