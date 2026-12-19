package observe

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

const testSentinelSecret = "TEST_SENTINEL_SECRET_VALUE_DO_NOT_LEAK"

// testBotToken is assembled dynamically at runtime so no static Discord-token-shaped
// literal is embedded in source while still matching discordTokenShape.
var testBotToken = strings.Join([]string{
	strings.Repeat("M", 24),
	"GbCdEf",
	strings.Repeat("0", 30),
}, ".")

type nestedLogValuer struct {
	GuildID   int64
	SessionID string
	SecretKey string
	Note      string
}

func (v nestedLogValuer) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int64("guild_id", v.GuildID),
		slog.String("session_id", v.SessionID),
		slog.String("secret_key", v.SecretKey),
		slog.String("note", v.Note),
	)
}

type secretStringValuer struct {
	raw string
}

func (v secretStringValuer) LogValue() slog.Value {
	return slog.StringValue("Bearer " + v.raw)
}

type cyclicLogValuer struct{}

func (c cyclicLogValuer) LogValue() slog.Value {
	return slog.AnyValue(c)
}

type diagStruct struct {
	msg string
}

func (d diagStruct) Error() string {
	return d.msg
}

func TestRedactingHandlerProtectsSensitiveKeysAndPreservesSafeFields(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, slog.LevelDebug, WithSecretValues(testBotToken))

	logger.Info("voice state",
		slog.String("token", "v-tok-1"),
		slog.String("discord_token", "d-tok-1"),
		slog.String("voiceToken", "v-tok-2"),
		slog.String("session_id", "sess-123"),
		slog.String("SessionID", "sess-456"),
		slog.String("secret_key", "key-123"),
		slog.String("Authorization", "Basic abcdef"),
		slog.String("password", "hunter2"),
		slog.String("raw_payload", `{"op":0,"d":{"token":"x"}}`),
		slog.String("data", `{"d":{"session_id":"y"}}`),
		slog.Int64("guild_id", 111222333),
		slog.Int64("channel_id", 444555666),
		slog.Uint64("epoch", 7),
		slog.Int("protocol_version", 1),
		slog.Uint64("ssrc", 424242),
		slog.Uint64("frames_sent", 500),
	)

	out := buf.String()
	for _, secret := range []string{"v-tok-1", "d-tok-1", "v-tok-2", "sess-123", "sess-456", "key-123", "Basic abcdef", "hunter2", `{"op":0`} {
		if strings.Contains(out, secret) {
			t.Fatalf("log output leaked %q: %s", secret, out)
		}
	}

	var decoded map[string]any
	if err := json.Unmarshal(buf.Bytes(), &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	for _, key := range []string{"token", "discord_token", "voiceToken", "session_id", "SessionID", "secret_key", "Authorization", "password", "raw_payload", "data"} {
		if got := decoded[key]; got != RedactedValue {
			t.Fatalf("decoded[%q] = %v, want %q", key, got, RedactedValue)
		}
	}

	safeWant := map[string]float64{
		"guild_id":         111222333,
		"channel_id":       444555666,
		"epoch":            7,
		"protocol_version": 1,
		"ssrc":             424242,
		"frames_sent":      500,
	}
	for k, want := range safeWant {
		got, ok := decoded[k].(float64)
		if !ok || got != want {
			t.Fatalf("safe field %q = %v (%T), want %v", k, decoded[k], decoded[k], want)
		}
	}
}

func TestRedactingHandlerGroupsWithAttrsAndLogValuer(t *testing.T) {
	var buf bytes.Buffer
	base := NewLogger(&buf, slog.LevelInfo, WithSecretValues(testBotToken))

	scoped := base.With(
		slog.String("voice_token", "scoped-secret"),
		slog.Int64("guild_id", 9001),
	)

	scoped.WithGroup("voice").Info("grouped",
		slog.Group("gateway",
			slog.String("session-id", "nested-sess"),
			slog.Uint64("epoch_id", 3),
		),
		slog.Any("diag", nestedLogValuer{
			GuildID:   9001,
			SessionID: "valuer-sess",
			SecretKey: "valuer-key",
			Note:      "header Bot " + testBotToken,
		}),
		slog.Any("valuer_str", secretStringValuer{raw: "opaque-bearer-secret"}),
	)

	scoped.WithGroup("secret_key").Info("sensitive group",
		slog.String("byte0", "0xaa"),
		slog.Int("len", 32),
	)

	// Deeply nested groups should hit maxResolveDepth cleanly.
	deep := slog.String("leaf", "ok")
	for i := range 10 {
		deep = slog.Group(fmt.Sprintf("g%d", i), deep)
	}
	scoped.Info("cyclic", slog.Any("loop", cyclicLogValuer{}), deep)

	out := buf.String()
	for _, secret := range []string{"scoped-secret", "nested-sess", "valuer-sess", "valuer-key", testBotToken, "opaque-bearer-secret", "0xaa"} {
		if strings.Contains(out, secret) {
			t.Fatalf("output leaked %q: %s", secret, out)
		}
	}
	for _, safe := range []string{`"guild_id":9001`, `"epoch_id":3`, `"[MAX_DEPTH]"`, `LogValue called too many times`} {
		if !strings.Contains(out, safe) {
			t.Fatalf("output missing expected safe content %s: %s", safe, out)
		}
	}
}

func TestRedactingHandlerScrubsDiagnosticValuesAndMinLevel(t *testing.T) {
	if !discordTokenShape.MatchString(testBotToken) {
		t.Fatalf("dynamic testBotToken does not match discordTokenShape")
	}

	var buf bytes.Buffer
	inner := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	handler := NewRedactingHandler(inner, WithMinLevel(slog.LevelInfo), WithSecretValues(testSentinelSecret))
	logger := slog.New(handler)

	// Debug must be suppressed even though inner handler enables Debug.
	logger.Debug("must not appear", slog.String("raw", "secret"))
	if buf.Len() != 0 {
		t.Fatalf("expected Debug log to be dropped by minLevel, got %s", buf.String())
	}

	inlineJSON := `{"op":2,"d":{"token":"inline-tok","session_id":"inline-sess","secret_key":[1,2,3,4],"password":"pw","authorization":"Bearer auth123456"}}`
	errAttr := fmt.Errorf("connect failed for %s (%s): %w", testSentinelSecret, testBotToken, errors.New("rejected"))
	diagErr := diagStruct{msg: "Authorization: Bearer supersecret999 token " + testBotToken}

	logger.Error("auth failed for "+testSentinelSecret+" and "+testBotToken+" token "+inlineJSON,
		slog.Any("err", errAttr),
		slog.Any("diag", diagErr),
		slog.String("note", "saw token "+testBotToken+" literal "+testSentinelSecret+" and Bot anotherLongSecretTokenValue"),
	)

	out := buf.String()
	for _, leaked := range []string{testSentinelSecret, testBotToken, "inline-tok", "inline-sess", "[1,2,3,4]", `"pw"`, "auth123456", "supersecret999", "anotherLongSecretTokenValue"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("diagnostic scrubbing leaked %q: %s", leaked, out)
		}
	}
}

func TestRedactingHandlerConcurrentSafety(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := NewLogger(&lockedWriter{mu: &mu, w: &buf}, slog.LevelInfo, WithSecretValues(testBotToken))

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			l := logger.With(slog.Int("guild_id", id))
			for i := range 25 {
				l.Info("tick",
					slog.Int("seq", i),
					slog.String("token", testBotToken),
					slog.Any("detail", nestedLogValuer{GuildID: int64(id), SessionID: "s", SecretKey: "k", Note: testBotToken}),
				)
			}
		}(g)
	}
	wg.Wait()

	if strings.Contains(buf.String(), testBotToken) {
		t.Fatalf("concurrent logs leaked token")
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}
