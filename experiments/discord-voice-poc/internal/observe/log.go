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
	jsonSecretStr     = regexp.MustCompile(`(?i)"(token|discord_token|voice_token|session_id|secret_key|authorization|password)"\s*:\s*"[^"]*"`)
	jsonSecretArr     = regexp.MustCompile(`(?i)"(secret_key)"\s*:\s*\[[^\]]*\]`)
)

// LogOption configures a RedactingHandler.
type LogOption func(*RedactingHandler)

// WithMinLevel enforces a minimum slog.Level floor regardless of the inner handler's level.
func WithMinLevel(level slog.Level) LogOption {
	return func(h *RedactingHandler) {
		lvl := level
		h.minLevel = &lvl
	}
}

// WithSecretValues registers exact literal secrets (such as a bot token) to scrub from
// messages, string attributes, and diagnostic values.
func WithSecretValues(secrets ...string) LogOption {
	return func(h *RedactingHandler) {
		for _, s := range secrets {
			if s != "" && !slices.Contains(h.secrets, s) {
				h.secrets = append(h.secrets, s)
			}
		}
	}
}

// RedactingHandler wraps a slog.Handler and recursively redacts sensitive keys,
// groups, LogValuer outputs, and secret patterns in diagnostic strings.
type RedactingHandler struct {
	inner            slog.Handler
	minLevel         *slog.Level
	secrets          []string
	inSensitiveGroup bool
}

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

// NewLogger constructs a JSON slog.Logger protected by RedactingHandler.
func NewLogger(w io.Writer, level slog.Level, opts ...LogOption) *slog.Logger {
	if w == nil {
		w = io.Discard
	}
	inner := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(NewRedactingHandler(inner, opts...))
}

// Enabled reports whether level is enabled by both the minimum level floor and inner handler.
func (h *RedactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if h.minLevel != nil && level < *h.minLevel {
		return false
	}
	return h.inner.Enabled(ctx, level)
}

// Handle clones the record with sanitized message and attributes before forwarding.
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

// WithGroup returns a new handler scoped to name, marking all nested attributes sensitive
// if name itself is a sensitive key.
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

func (h *RedactingHandler) sanitizeAttr(attr slog.Attr, sensitiveParent bool, depth int) slog.Attr {
	if attr.Equal(slog.Attr{}) {
		return attr
	}
	if sensitiveParent || isSensitiveKey(attr.Key) {
		return slog.String(attr.Key, RedactedValue)
	}
	if depth >= maxResolveDepth {
		return slog.String(attr.Key, "[MAX_DEPTH]")
	}

	switch attr.Value.Kind() {
	case slog.KindLogValuer:
		resolved := attr.Value.Resolve()
		return h.sanitizeAttr(slog.Attr{Key: attr.Key, Value: resolved}, false, depth+1)

	case slog.KindGroup:
		groupAttrs := attr.Value.Group()
		clean := make([]slog.Attr, len(groupAttrs))
		for i, child := range groupAttrs {
			clean[i] = h.sanitizeAttr(child, false, depth+1)
		}
		return slog.Attr{Key: attr.Key, Value: slog.GroupValue(clean...)}

	case slog.KindString:
		return slog.String(attr.Key, h.sanitizeString(attr.Value.String()))

	case slog.KindAny:
		switch v := attr.Value.Any().(type) {
		case error:
			raw := v.Error()
			if scrubbed := h.sanitizeString(raw); scrubbed != raw {
				return slog.String(attr.Key, scrubbed)
			}
		case fmt.Stringer:
			raw := v.String()
			if scrubbed := h.sanitizeString(raw); scrubbed != raw {
				return slog.String(attr.Key, scrubbed)
			}
		default:
			raw := fmt.Sprint(v)
			if scrubbed := h.sanitizeString(raw); scrubbed != raw {
				return slog.String(attr.Key, scrubbed)
			}
		}
		return attr

	default:
		return attr
	}
}

func (h *RedactingHandler) sanitizeString(s string) string {
	if s == "" {
		return s
	}
	out := s
	for _, secret := range h.secrets {
		if strings.Contains(out, secret) {
			out = strings.ReplaceAll(out, secret, RedactedValue)
		}
	}
	out = authHeaderPattern.ReplaceAllString(out, "$1 "+RedactedValue)
	out = discordTokenShape.ReplaceAllString(out, RedactedValue)
	out = jsonSecretStr.ReplaceAllString(out, `"$1":"`+RedactedValue+`"`)
	out = jsonSecretArr.ReplaceAllString(out, `"$1":"`+RedactedValue+`"`)
	return out
}

func isSensitiveKey(key string) bool {
	if key == "" {
		return false
	}
	norm := normalizeKey(key)
	switch norm {
	case "token",
		"discord_token",
		"voice_token",
		"bot_token",
		"access_token",
		"refresh_token",
		"session_id",
		"sessionid",
		"voice_session_id",
		"secret",
		"secret_key",
		"secretkey",
		"private_key",
		"signing_key",
		"encryption_key",
		"key_material",
		"exporter_secret",
		"ratchet_key",
		"authorization",
		"auth",
		"auth_header",
		"cookie",
		"credential",
		"credentials",
		"password",
		"passwd",
		"pwd",
		"raw_payload",
		"gateway_payload",
		"payload",
		"raw_message",
		"raw_event",
		"wire_hex",
		"data":
		return true
	}

	return strings.Contains(norm, "token") ||
		strings.Contains(norm, "secret") ||
		strings.Contains(norm, "password") ||
		strings.Contains(norm, "passwd") ||
		strings.Contains(norm, "credential") ||
		strings.Contains(norm, "session_id") ||
		strings.Contains(norm, "authorization") ||
		strings.Contains(norm, "private_key")
}

func normalizeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key) + 4)
	for i := 0; i < len(key); i++ {
		c := key[i]
		switch {
		case c == '-' || c == ' ' || c == '.':
			b.WriteByte('_')
		case c >= 'A' && c <= 'Z':
			if i > 0 {
				prev := key[i-1]
				if prev >= 'a' && prev <= 'z' {
					b.WriteByte('_')
				}
			}
			b.WriteByte(c + ('a' - 'A'))
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}
