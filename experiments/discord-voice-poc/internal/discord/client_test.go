package discord

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/rest"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
)

const testBotUserID = snowflake.ID(123456789012345678)

// DisGo parses ApplicationID from the base64-encoded first dot-separated segment;
// assemble it dynamically with a clearly fake non-token suffix so no token-shaped literal sits in source.
var testBotToken = config.Secret(
	base64.RawStdEncoding.EncodeToString([]byte(testBotUserID.String())) + ".fake_token_do_not_use",
)

type failRoundTripper struct {
	calls atomic.Int32
}

func (f *failRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	f.calls.Add(1)
	return nil, errors.New("unexpected offline HTTP request: " + req.URL.String())
}

type fakeGateway struct {
	mu          sync.Mutex
	openCalls   int
	closeCalls  int
	status      gateway.Status
	intents     gateway.Intents
	onOpen      func(ctx context.Context) error
	onClose     func(ctx context.Context)
	sentOpcodes []gateway.Opcode
}

func (g *fakeGateway) ShardID() int               { return 0 }
func (g *fakeGateway) ShardCount() int            { return 1 }
func (g *fakeGateway) SessionID() *string         { return nil }
func (g *fakeGateway) LastSequenceReceived() *int { return nil }
func (g *fakeGateway) ResumeURL() *string         { return nil }
func (g *fakeGateway) Intents() gateway.Intents   { return g.intents }
func (g *fakeGateway) Latency() time.Duration     { return 0 }
func (g *fakeGateway) Presence() *gateway.MessageDataPresenceUpdate {
	return nil
}

func (g *fakeGateway) Status() gateway.Status {
	g.mu.Lock()
	st := g.status
	g.mu.Unlock()
	return st
}

func (g *fakeGateway) Open(ctx context.Context) error {
	g.mu.Lock()
	g.openCalls++
	fn := g.onOpen
	g.mu.Unlock()

	if fn != nil {
		if err := fn(ctx); err != nil {
			return err
		}
	}

	g.mu.Lock()
	g.status = gateway.StatusReady
	g.mu.Unlock()
	return nil
}

func (g *fakeGateway) Close(ctx context.Context) {
	g.mu.Lock()
	g.closeCalls++
	g.status = gateway.StatusDisconnected
	fn := g.onClose
	g.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

func (g *fakeGateway) CloseWithCode(ctx context.Context, _ int, _ string) {
	g.Close(ctx)
}

func (g *fakeGateway) Send(_ context.Context, op gateway.Opcode, _ gateway.MessageData) error {
	g.mu.Lock()
	g.sentOpcodes = append(g.sentOpcodes, op)
	g.mu.Unlock()
	return nil
}

type voiceStateCall struct {
	guildID   snowflake.ID
	channelID *snowflake.ID
}

type voiceServerCall struct {
	guildID  snowflake.ID
	endpoint string
}

type fakeVoiceTarget struct {
	mu           sync.Mutex
	voiceStates  []voiceStateCall
	voiceServers []voiceServerCall
	reconnects   []bool
	shutdowns    int

	onVoiceState func(guildID snowflake.ID, channelID *snowflake.ID)
	onShutdown   func(ctx context.Context) error
}

func (t *fakeVoiceTarget) HandleVoiceStateUpdate(guildID snowflake.ID, channelID *snowflake.ID) {
	t.mu.Lock()
	fn := t.onVoiceState
	t.voiceStates = append(t.voiceStates, voiceStateCall{guildID: guildID, channelID: channelID})
	t.mu.Unlock()
	if fn != nil {
		fn(guildID, channelID)
	}
}

func (t *fakeVoiceTarget) HandleVoiceServerUpdate(guildID snowflake.ID, endpoint string) {
	t.mu.Lock()
	t.voiceServers = append(t.voiceServers, voiceServerCall{guildID: guildID, endpoint: endpoint})
	t.mu.Unlock()
}

func (t *fakeVoiceTarget) HandleGatewayReconnect(resumed bool) {
	t.mu.Lock()
	t.reconnects = append(t.reconnects, resumed)
	t.mu.Unlock()
}

func (t *fakeVoiceTarget) Shutdown(ctx context.Context) error {
	t.mu.Lock()
	t.shutdowns++
	fn := t.onShutdown
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (t *fakeVoiceTarget) SnapshotCounts() (states, servers, reconnects, shutdowns int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.voiceStates), len(t.voiceServers), len(t.reconnects), t.shutdowns
}

func waitChan(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func assertPending[T any](t *testing.T, ch <-chan T, label string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("%s completed unexpectedly early: %v", label, v)
	default:
	}
}

func newOfflineTestClient(t *testing.T, target VoiceEventTarget, baseLogger *slog.Logger) (*Client, *fakeGateway, *failRoundTripper) {
	t.Helper()
	fg := &fakeGateway{intents: RequiredIntents}
	rt := &failRoundTripper{}
	c, err := newClient(
		ClientOptions{
			Token:       testBotToken,
			Logger:      baseLogger,
			VoiceTarget: target,
		},
		bot.WithGateway(fg),
		bot.WithRestClientConfigOpts(rest.WithHTTPClient(&http.Client{Transport: rt})),
	)
	if err != nil {
		t.Fatalf("newClient error: %v", err)
	}
	return c, fg, rt
}

func TestNewClientValidationAndOfflineWiring(t *testing.T) {
	if _, err := NewClient(ClientOptions{Token: ""}); !errors.Is(err, ErrEmptyToken) {
		t.Fatalf("NewClient(empty token) = %v, want ErrEmptyToken", err)
	}

	c, fg, rt := newOfflineTestClient(t, nil, nil)
	defer func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
	}()

	if rt.calls.Load() != 0 {
		t.Fatalf("offline NewClient made %d HTTP requests, want 0", rt.calls.Load())
	}
	if c.Intents() != gateway.IntentGuilds|gateway.IntentGuildVoiceStates {
		t.Fatalf("Intents() = %v, want Guilds|GuildVoiceStates", c.Intents())
	}
	if c.Sessions() == nil {
		t.Fatalf("expected default owned *voice.SessionManager when VoiceTarget is nil")
	}
	if c.DAVEFactory() == nil || c.DAVEFactory().Provider() != dave.ProviderDAVEGo {
		t.Fatalf("expected pure-Go davego factory wired")
	}
	if err := c.Open(context.Background()); err != nil {
		t.Fatalf("Open error: %v", err)
	}
	fg.mu.Lock()
	opens := fg.openCalls
	fg.mu.Unlock()
	if opens != 1 {
		t.Fatalf("expected 1 Open call on injected gateway, got %d", opens)
	}

	// Verify DisGo VoiceManager creates a real inspectable dave-go session (NOT noop).
	vc := c.VoiceManager().CreateConn(snowflake.ID(999))
	if vc == nil {
		t.Fatalf("CreateConn returned nil")
	}
	snap, ok := dave.Inspect(vc.DAVE())
	if !ok {
		t.Fatalf("VoiceConn DAVE session is not inspectable dave-go session (got noop fallback?)")
	}
	if snap.E2EEActive {
		t.Fatalf("expected fresh offline conn E2EEActive=false, got %+v", snap)
	}
	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount = %d, want 1", c.DAVEFactory().TrackedCount())
	}
}

func TestClientLoggerClampingAndRedaction(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	c, _, _ := newOfflineTestClient(t, &fakeVoiceTarget{}, base)
	defer func() { _ = c.Shutdown(context.Background()) }()

	ctx := context.Background()
	if c.disgoLogger.Enabled(ctx, slog.LevelDebug) {
		t.Fatalf("expected DisGo logger to clamp Debug level")
	}
	if c.DAVEFactory().Logger().Enabled(ctx, slog.LevelDebug) {
		t.Fatalf("expected DAVE factory logger to clamp Debug level")
	}

	c.disgoLogger.Debug("raw gateway identify", "data", `{"token":"secret"}`)
	c.DAVEFactory().Logger().Debug("frame encrypted debug line", "secret_key", "abc")
	if buf.Len() != 0 {
		t.Fatalf("expected no Debug log output, got: %s", buf.String())
	}

	c.disgoLogger.Info("gateway diagnostic",
		"token", testBotToken.Value(),
		"msg", "bearer "+testBotToken.Value(),
		"guild_id", 101,
	)
	c.DAVEFactory().Logger().Info("dave diagnostic",
		"secret_key", "[1,2,3]",
		"epoch_id", 5,
	)

	out := buf.String()
	if strings.Contains(out, testBotToken.Value()) || strings.Contains(out, "[1,2,3]") {
		t.Fatalf("secret leaked in client/DAVE logs: %s", out)
	}
	if !strings.Contains(out, `"guild_id":101`) || !strings.Contains(out, `"epoch_id":5`) {
		t.Fatalf("expected safe fields preserved in logs: %s", out)
	}
}

func TestClientWaitReadyAndReconnectEvents(t *testing.T) {
	target := &fakeVoiceTarget{}
	c, fg, _ := newOfflineTestClient(t, target, nil)
	defer func() { _ = c.Shutdown(context.Background()) }()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.WaitReady(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady(canceledCtx) = %v, want context.Canceled", err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- c.WaitReady(context.Background())
	}()
	assertPending(t, waitDone, "WaitReady before Ready")

	readyPayload := gateway.EventReady{
		User: discord.OAuth2User{ID: testBotUserID, Username: "cadence-poc"},
	}
	// Dispatch first Ready through DisGo's real EventManager.
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 1, readyPayload)
	if err := <-waitDone; err != nil {
		t.Fatalf("WaitReady after first Ready = %v", err)
	}
	if c.BotUserID() != testBotUserID {
		t.Fatalf("BotUserID() = %s, want %s", c.BotUserID(), testBotUserID)
	}
	if err := c.WaitReady(canceledCtx); err != nil {
		t.Fatalf("subsequent WaitReady after Ready = %v, want nil", err)
	}

	// First Ready must not count as reconnect.
	_, _, recCnt, _ := target.SnapshotCounts()
	if recCnt != 0 {
		t.Fatalf("first Ready triggered %d reconnects, want 0", recCnt)
	}

	// Second Ready counts as non-resumed reconnect; Resumed counts as resumed reconnect.
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 2, readyPayload)
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeResumed, 3, gateway.EventResumed{})

	target.mu.Lock()
	gotRec := append([]bool(nil), target.reconnects...)
	target.mu.Unlock()
	if len(gotRec) != 2 || gotRec[0] != false || gotRec[1] != true {
		t.Fatalf("reconnects = %v, want [false true]", gotRec)
	}
}

func TestClientVoiceStateAndServerUpdateFiltering(t *testing.T) {
	target := &fakeVoiceTarget{}
	c, fg, _ := newOfflineTestClient(t, target, nil)
	defer func() { _ = c.Shutdown(context.Background()) }()

	// Populate SelfUser via Ready.
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 1, gateway.EventReady{
		User: discord.OAuth2User{ID: testBotUserID},
	})
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	// VoiceServerUpdate: nil endpoint ignored; valid endpoint forwarded.
	ep := "us-east-1.discord.media"
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceServerUpdate, 2, gateway.EventVoiceServerUpdate{
		GuildID:  111,
		Endpoint: nil,
	})
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceServerUpdate, 3, gateway.EventVoiceServerUpdate{
		GuildID:  111,
		Endpoint: &ep,
	})

	// Other user's disconnect must be ignored.
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 4, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{GuildID: 111, UserID: 999999, ChannelID: nil},
	})

	// Bot non-nil channel update must be ignored (DisGo's VoiceManager owns open/move).
	ch := snowflake.ID(222)
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 5, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{GuildID: 111, UserID: testBotUserID, ChannelID: &ch},
	})

	stCnt, srvCnt, _, _ := target.SnapshotCounts()
	if stCnt != 0 || srvCnt != 1 {
		t.Fatalf("counts before bot disconnect = states:%d servers:%d, want 0/1", stCnt, srvCnt)
	}

	// Bot disconnect (ChannelID == nil) must dispatch asynchronously without blocking HandleGatewayEvent.
	discEntered := make(chan struct{})
	allowDisc := make(chan struct{})
	target.mu.Lock()
	target.onVoiceState = func(guildID snowflake.ID, channelID *snowflake.ID) {
		close(discEntered)
		<-allowDisc
	}
	target.mu.Unlock()

	dispatchDone := make(chan struct{})
	go func() {
		c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 6, gateway.EventVoiceStateUpdate{
			VoiceState: discord.VoiceState{GuildID: 111, UserID: testBotUserID, ChannelID: nil},
		})
		close(dispatchDone)
	}()

	waitChan(t, discEntered, "discEntered")
	// Gateway handler returned while async disconnect target is still blocked on allowDisc.
	waitChan(t, dispatchDone, "dispatchDone")

	close(allowDisc)
	target.mu.Lock()
	vs := append([]voiceStateCall(nil), target.voiceStates...)
	vsrv := append([]voiceServerCall(nil), target.voiceServers...)
	target.mu.Unlock()
	if len(vs) != 1 || vs[0].guildID != 111 || vs[0].channelID != nil {
		t.Fatalf("forwarded voiceStates = %+v, want [{111 nil}]", vs)
	}
	if len(vsrv) != 1 || vsrv[0].guildID != 111 || vsrv[0].endpoint != ep {
		t.Fatalf("forwarded voiceServers = %+v, want [{111 %s}]", vsrv, ep)
	}
}

func TestClientShutdownOrderAsyncHandlersDAVEAndIdempotency(t *testing.T) {
	var eventsMu sync.Mutex
	var events []string
	record := func(e string) {
		eventsMu.Lock()
		events = append(events, e)
		eventsMu.Unlock()
	}

	discEntered := make(chan struct{})
	allowDisc := make(chan struct{})
	shutStarted := make(chan struct{})
	allowShut := make(chan struct{})
	shutDoneRecorded := make(chan struct{})
	var asyncFinished atomic.Bool
	var shutFinished atomic.Bool
	errTargetShut := errors.New("target shutdown failure")

	target := &fakeVoiceTarget{
		onVoiceState: func(snowflake.ID, *snowflake.ID) {
			close(discEntered)
			<-allowDisc
			asyncFinished.Store(true)
			record("async_disc_done")
		},
		onShutdown: func(context.Context) error {
			record("voice_shutdown_start")
			close(shutStarted)
			<-allowShut
			record("voice_shutdown_done")
			close(shutDoneRecorded)
			return errTargetShut
		},
	}

	c, fg, _ := newOfflineTestClient(t, target, nil)
	fg.mu.Lock()
	fg.onClose = func(context.Context) {
		record("gateway_close")
	}
	fg.mu.Unlock()

	// Create one DAVE session via DisGo VoiceManager so we confirm DAVEFactory shutdown tracking drains it.
	if conn := c.VoiceManager().CreateConn(snowflake.ID(555)); conn == nil || conn.DAVE() == nil {
		t.Fatalf("expected VoiceManager conn with DAVE session")
	}
	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount = %d, want 1", c.DAVEFactory().TrackedCount())
	}

	// Authenticate client and launch an in-flight async bot disconnect handler.
	readyPayload := gateway.EventReady{User: discord.OAuth2User{ID: testBotUserID}}
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 1, readyPayload)
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 2, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{GuildID: 555, UserID: testBotUserID, ChannelID: nil},
	})
	waitChan(t, discEntered, "discEntered")

	const concurrentWaiters = 2
	var waiterCount atomic.Int32
	waitersReady := make(chan struct{})
	c.mu.Lock()
	c.onWaitShutdown = func() {
		if waiterCount.Add(1) == concurrentWaiters {
			close(waitersReady)
		}
	}
	c.mu.Unlock()

	primaryShutErr := make(chan error, 1)
	go func() {
		err := c.Shutdown(context.Background())
		shutFinished.Store(true)
		primaryShutErr <- err
	}()
	waitChan(t, shutStarted, "shutStarted")

	waiterErrs := make([]chan error, concurrentWaiters)
	var waiterEarly atomic.Bool
	for i := range concurrentWaiters {
		ch := make(chan error, 1)
		waiterErrs[i] = ch
		go func() {
			err := c.Shutdown(context.Background())
			if !shutFinished.Load() || !asyncFinished.Load() {
				waiterEarly.Store(true)
			}
			ch <- err
		}()
	}
	waitChan(t, waitersReady, "waitersReady")
	for i, ch := range waiterErrs {
		assertPending(t, ch, "waiterErr["+string(rune('0'+i))+"]")
	}

	// Release voice target shutdown first while async handler is still blocked;
	// gateway must NOT close until async handler also finishes.
	close(allowShut)
	waitChan(t, shutDoneRecorded, "shutDoneRecorded")
	assertPending(t, primaryShutErr, "primaryShutErr while async handler still running")
	fg.mu.Lock()
	closesBeforeAsync := fg.closeCalls
	fg.mu.Unlock()
	if closesBeforeAsync != 0 {
		close(allowDisc)
		t.Fatalf("gateway closed (%d times) while async disconnect handler still in flight", closesBeforeAsync)
	}

	close(allowDisc)
	if err := <-primaryShutErr; !errors.Is(err, errTargetShut) {
		t.Fatalf("primary Shutdown = %v, want %v", err, errTargetShut)
	}
	for i, ch := range waiterErrs {
		if err := <-ch; !errors.Is(err, errTargetShut) {
			t.Fatalf("concurrent Shutdown #%d = %v, want %v", i, err, errTargetShut)
		}
	}
	if waiterEarly.Load() {
		t.Fatalf("concurrent Shutdown waiter returned before primary shutdown and async handlers completed")
	}
	// Repeated post-shutdown call returns identical stored error (Option B).
	if err := c.Shutdown(context.Background()); !errors.Is(err, errTargetShut) {
		t.Fatalf("repeated Shutdown = %v, want %v", err, errTargetShut)
	}

	// Verify exact shutdown order and DAVE cleanup.
	eventsMu.Lock()
	gotEvents := append([]string(nil), events...)
	eventsMu.Unlock()
	wantEvents := []string{"voice_shutdown_start", "voice_shutdown_done", "async_disc_done", "gateway_close"}
	if len(gotEvents) != len(wantEvents) {
		t.Fatalf("shutdown event order = %v, want %v", gotEvents, wantEvents)
	}
	for i := range wantEvents {
		if gotEvents[i] != wantEvents[i] {
			t.Fatalf("shutdown event[%d] = %q, want %q (all=%v)", i, gotEvents[i], wantEvents[i], gotEvents)
		}
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
	}

	// Post-shutdown Open returns ErrClientClosed, and post-shutdown events are ignored (listeners removed).
	if err := c.Open(context.Background()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Open after Shutdown = %v, want ErrClientClosed", err)
	}
	beforeSt, beforeSrv, beforeRec, beforeShut := target.SnapshotCounts()
	ep := "late.discord.media"
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 10, readyPayload)
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeResumed, 11, gateway.EventResumed{})
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceServerUpdate, 12, gateway.EventVoiceServerUpdate{GuildID: 555, Endpoint: &ep})
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 13, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{GuildID: 555, UserID: testBotUserID, ChannelID: nil},
	})
	afterSt, afterSrv, afterRec, afterShut := target.SnapshotCounts()
	if afterSt != beforeSt || afterSrv != beforeSrv || afterRec != beforeRec || afterShut != beforeShut {
		t.Fatalf("post-shutdown events invoked target handlers: before=(%d,%d,%d,%d) after=(%d,%d,%d,%d)",
			beforeSt, beforeSrv, beforeRec, beforeShut, afterSt, afterSrv, afterRec, afterShut)
	}
}

func TestClientWaitReadyShutdownAndCancellation(t *testing.T) {
	t.Run("ShutdownBeforeReady", func(t *testing.T) {
		target := &fakeVoiceTarget{}
		c, _, _ := newOfflineTestClient(t, target, nil)

		const waiters = 2
		var entered atomic.Int32
		waitersBlocked := make(chan struct{})
		c.mu.Lock()
		c.onWaitReady = func() {
			if entered.Add(1) == waiters {
				close(waitersBlocked)
			}
		}
		c.mu.Unlock()

		waitErrs := make([]chan error, waiters)
		for i := range waiters {
			ch := make(chan error, 1)
			waitErrs[i] = ch
			go func() {
				ch <- c.WaitReady(context.Background())
			}()
		}
		waitChan(t, waitersBlocked, "waitersBlocked")
		for i, ch := range waitErrs {
			assertPending(t, ch, "WaitReady["+string(rune('0'+i))+"] before Shutdown")
		}

		// Concurrent Shutdown calls must safely unblock all WaitReady callers with ErrClientClosed.
		shutErr1 := make(chan error, 1)
		shutErr2 := make(chan error, 1)
		go func() { shutErr1 <- c.Shutdown(context.Background()) }()
		go func() { shutErr2 <- c.Shutdown(context.Background()) }()
		if err := <-shutErr1; err != nil {
			t.Fatalf("Shutdown #1 error: %v", err)
		}
		if err := <-shutErr2; err != nil {
			t.Fatalf("Shutdown #2 error: %v", err)
		}

		for i, ch := range waitErrs {
			if err := <-ch; !errors.Is(err, ErrClientClosed) {
				t.Fatalf("WaitReady[%d] after Shutdown = %v, want ErrClientClosed", i, err)
			}
		}

		// Subsequent WaitReady after Shutdown returns ErrClientClosed immediately without blocking.
		c.mu.Lock()
		c.onWaitReady = func() {
			t.Errorf("WaitReady after Shutdown unexpectedly reached blocking path")
		}
		c.mu.Unlock()
		if err := c.WaitReady(context.Background()); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("post-Shutdown WaitReady = %v, want ErrClientClosed", err)
		}
	})

	t.Run("ReadyBeforeShutdown", func(t *testing.T) {
		target := &fakeVoiceTarget{}
		c, fg, _ := newOfflineTestClient(t, target, nil)

		c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 1, gateway.EventReady{
			User: discord.OAuth2User{ID: testBotUserID, Username: "cadence-poc"},
		})
		if err := c.WaitReady(context.Background()); err != nil {
			t.Fatalf("WaitReady after Ready = %v, want nil", err)
		}
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
		if err := c.WaitReady(context.Background()); err != nil {
			t.Fatalf("WaitReady after Ready+Shutdown = %v, want nil", err)
		}
	})

	t.Run("CallerCancellation", func(t *testing.T) {
		target := &fakeVoiceTarget{}
		c, _, _ := newOfflineTestClient(t, target, nil)
		defer func() {
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown error: %v", err)
			}
		}()

		waiting := make(chan struct{})
		c.mu.Lock()
		c.onWaitReady = func() {
			close(waiting)
		}
		c.mu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		waitErr := make(chan error, 1)
		go func() {
			waitErr <- c.WaitReady(ctx)
		}()

		waitChan(t, waiting, "WaitReady waiting")
		assertPending(t, waitErr, "WaitReady before cancel")
		cancel()

		if err := <-waitErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitReady after cancel = %v, want context.Canceled", err)
		}
	})
}

func TestClientOpenShutdownCoordination(t *testing.T) {
	t.Run("OpenFirstThenShutdown", func(t *testing.T) {
		var eventsMu sync.Mutex
		var events []string
		record := func(e string) {
			eventsMu.Lock()
			events = append(events, e)
			eventsMu.Unlock()
		}

		openEntered := make(chan struct{})
		openCanceled := make(chan struct{})
		allowOpenReturn := make(chan struct{})
		var openReturned atomic.Bool
		var openReturnedAtClose atomic.Bool

		c, fg, _ := newOfflineTestClient(t, &fakeVoiceTarget{}, nil)
		fg.mu.Lock()
		fg.onOpen = func(ctx context.Context) error {
			record("open_start")
			close(openEntered)
			<-ctx.Done()
			record("open_canceled")
			close(openCanceled)
			<-allowOpenReturn
			openReturned.Store(true)
			record("open_return")
			return ctx.Err()
		}
		fg.onClose = func(context.Context) {
			openReturnedAtClose.Store(openReturned.Load())
			record("gateway_close")
		}
		fg.mu.Unlock()

		openErr := make(chan error, 1)
		go func() {
			openErr <- c.Open(context.Background())
		}()
		waitChan(t, openEntered, "openEntered")

		shutErr := make(chan error, 1)
		go func() {
			shutErr <- c.Shutdown(context.Background())
		}()
		waitChan(t, openCanceled, "openCanceled")

		// Shutdown canceled Open's context, but must wait for OpenGateway to return before closing raw client.
		assertPending(t, shutErr, "Shutdown while OpenGateway still unwinding")
		fg.mu.Lock()
		closesBeforeReturn := fg.closeCalls
		fg.mu.Unlock()
		if closesBeforeReturn != 0 {
			close(allowOpenReturn)
			t.Fatalf("gateway closed (%d times) before in-flight Open returned", closesBeforeReturn)
		}

		close(allowOpenReturn)
		if err := <-openErr; !errors.Is(err, ErrClientClosed) {
			t.Fatalf("Open interrupted by Shutdown = %v, want ErrClientClosed", err)
		}
		if err := <-shutErr; err != nil {
			t.Fatalf("Shutdown error = %v", err)
		}
		if !openReturnedAtClose.Load() {
			t.Fatalf("gateway closed before Open returned")
		}

		eventsMu.Lock()
		gotEvents := append([]string(nil), events...)
		eventsMu.Unlock()
		wantEvents := []string{"open_start", "open_canceled", "open_return", "gateway_close"}
		if len(gotEvents) != len(wantEvents) {
			t.Fatalf("events = %v, want %v", gotEvents, wantEvents)
		}
		for i := range wantEvents {
			if gotEvents[i] != wantEvents[i] {
				t.Fatalf("event[%d] = %q, want %q (all=%v)", i, gotEvents[i], wantEvents[i], gotEvents)
			}
		}
	})

	t.Run("OpenSucceedsAsShutdownStarts", func(t *testing.T) {
		openEntered := make(chan struct{})
		allowOpenReturn := make(chan struct{})
		shutStarted := make(chan struct{})
		var openReturned atomic.Bool
		var openReturnedAtClose atomic.Bool

		target := &fakeVoiceTarget{
			onShutdown: func(context.Context) error {
				close(shutStarted)
				return nil
			},
		}
		c, fg, _ := newOfflineTestClient(t, target, nil)
		fg.mu.Lock()
		fg.onOpen = func(context.Context) error {
			close(openEntered)
			<-allowOpenReturn
			openReturned.Store(true)
			return nil
		}
		fg.onClose = func(context.Context) {
			openReturnedAtClose.Store(openReturned.Load())
		}
		fg.mu.Unlock()

		openErr := make(chan error, 1)
		go func() {
			openErr <- c.Open(context.Background())
		}()
		waitChan(t, openEntered, "openEntered")

		shutErr := make(chan error, 1)
		go func() {
			shutErr <- c.Shutdown(context.Background())
		}()
		waitChan(t, shutStarted, "shutStarted")
		assertPending(t, shutErr, "Shutdown while Open still in flight")

		fg.mu.Lock()
		closesBeforeReturn := fg.closeCalls
		fg.mu.Unlock()
		if closesBeforeReturn != 0 {
			close(allowOpenReturn)
			t.Fatalf("gateway closed (%d times) while Open still in flight", closesBeforeReturn)
		}

		close(allowOpenReturn)
		if err := <-openErr; !errors.Is(err, ErrClientClosed) {
			t.Fatalf("Open completing after Shutdown began = %v, want ErrClientClosed", err)
		}
		if err := <-shutErr; err != nil {
			t.Fatalf("Shutdown error = %v", err)
		}
		if !openReturnedAtClose.Load() {
			t.Fatalf("gateway closed before Open completed")
		}
	})

	t.Run("ShutdownFirstThenOpen", func(t *testing.T) {
		shutStarted := make(chan struct{})
		allowShut := make(chan struct{})
		target := &fakeVoiceTarget{
			onShutdown: func(context.Context) error {
				close(shutStarted)
				<-allowShut
				return nil
			},
		}
		c, fg, _ := newOfflineTestClient(t, target, nil)
		fg.mu.Lock()
		fg.onOpen = func(context.Context) error {
			return errors.New("onOpen should never run after Shutdown begins")
		}
		fg.mu.Unlock()

		shutErr := make(chan error, 1)
		go func() {
			shutErr <- c.Shutdown(context.Background())
		}()
		waitChan(t, shutStarted, "shutStarted")

		if err := c.Open(context.Background()); !errors.Is(err, ErrClientClosed) {
			close(allowShut)
			t.Fatalf("Open during active Shutdown = %v, want ErrClientClosed", err)
		}

		close(allowShut)
		if err := <-shutErr; err != nil {
			t.Fatalf("Shutdown error = %v", err)
		}

		if err := c.Open(context.Background()); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("Open after Shutdown = %v, want ErrClientClosed", err)
		}
		fg.mu.Lock()
		opens := fg.openCalls
		fg.mu.Unlock()
		if opens != 0 {
			t.Fatalf("fakeGateway.openCalls = %d, want 0", opens)
		}
	})

	t.Run("OpenCallerCancellationAndErrors", func(t *testing.T) {
		openEntered := make(chan struct{})
		c, fg, _ := newOfflineTestClient(t, &fakeVoiceTarget{}, nil)
		defer func() {
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown error: %v", err)
			}
		}()

		fg.mu.Lock()
		fg.onOpen = func(ctx context.Context) error {
			close(openEntered)
			<-ctx.Done()
			return ctx.Err()
		}
		fg.mu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		openErr := make(chan error, 1)
		go func() {
			openErr <- c.Open(ctx)
		}()
		waitChan(t, openEntered, "openEntered")
		cancel()
		if err := <-openErr; !errors.Is(err, context.Canceled) || errors.Is(err, ErrClientClosed) {
			t.Fatalf("Open after caller cancel = %v, want context.Canceled (not ErrClientClosed)", err)
		}

		sentinelErr := errors.New("dial refused")
		fg.mu.Lock()
		fg.onOpen = func(context.Context) error {
			return sentinelErr
		}
		fg.mu.Unlock()
		if err := c.Open(context.Background()); !errors.Is(err, sentinelErr) {
			t.Fatalf("Open gateway failure = %v, want %v", err, sentinelErr)
		}
	})

	t.Run("ConcurrentOpenAndShutdown", func(t *testing.T) {
		const initialOpens = 3
		const racingOpens = 4
		const shutdownCallers = 3

		errShut := errors.New("voice target close note")
		target := &fakeVoiceTarget{
			onShutdown: func(context.Context) error {
				return errShut
			},
		}
		c, fg, _ := newOfflineTestClient(t, target, nil)

		var initialEntered atomic.Int32
		initialReady := make(chan struct{})
		var activeOpens atomic.Int32
		var openDuringClosed atomic.Bool
		var closeWhileOpenActive atomic.Bool

		fg.mu.Lock()
		fg.onOpen = func(ctx context.Context) error {
			activeOpens.Add(1)
			defer activeOpens.Add(-1)

			fg.mu.Lock()
			closed := fg.closeCalls > 0
			fg.mu.Unlock()
			if closed {
				openDuringClosed.Store(true)
			}

			if n := initialEntered.Add(1); n == initialOpens {
				close(initialReady)
			}

			<-ctx.Done()
			return ctx.Err()
		}
		fg.onClose = func(context.Context) {
			if activeOpens.Load() > 0 {
				closeWhileOpenActive.Store(true)
			}
		}
		fg.mu.Unlock()

		openErrs := make([]chan error, initialOpens+racingOpens)
		for i := range initialOpens {
			ch := make(chan error, 1)
			openErrs[i] = ch
			go func() {
				ch <- c.Open(context.Background())
			}()
		}
		waitChan(t, initialReady, "initialReady")

		startGate := make(chan struct{})
		for i := initialOpens; i < initialOpens+racingOpens; i++ {
			ch := make(chan error, 1)
			openErrs[i] = ch
			go func() {
				<-startGate
				ch <- c.Open(context.Background())
			}()
		}

		shutErrs := make([]chan error, shutdownCallers)
		for i := range shutdownCallers {
			ch := make(chan error, 1)
			shutErrs[i] = ch
			go func() {
				<-startGate
				ch <- c.Shutdown(context.Background())
			}()
		}

		close(startGate)

		for i, ch := range openErrs {
			if err := <-ch; !errors.Is(err, ErrClientClosed) {
				t.Fatalf("concurrent Open #%d = %v, want ErrClientClosed", i, err)
			}
		}
		for i, ch := range shutErrs {
			if err := <-ch; !errors.Is(err, errShut) {
				t.Fatalf("concurrent Shutdown #%d = %v, want %v", i, err, errShut)
			}
		}

		if openDuringClosed.Load() {
			t.Fatalf("OpenGateway ran after fakeGateway.Close")
		}
		if closeWhileOpenActive.Load() {
			t.Fatalf("fakeGateway.Close ran while OpenGateway was still active")
		}
		fg.mu.Lock()
		closes := fg.closeCalls
		fg.mu.Unlock()
		if closes != 1 {
			t.Fatalf("fakeGateway.closeCalls = %d, want 1", closes)
		}
	})
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestClientLifecycleLoggingAndRedaction(t *testing.T) {
	var logBuf syncLogBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	fg := &fakeGateway{intents: RequiredIntents}
	rt := &failRoundTripper{}
	c, err := newClient(
		ClientOptions{
			Token:  testBotToken,
			Logger: logger,
		},
		bot.WithGateway(fg),
		bot.WithRestClientConfigOpts(rest.WithHTTPClient(&http.Client{Transport: rt})),
	)
	if err != nil {
		t.Fatalf("newClient error: %v", err)
	}

	// Open.
	if err := c.Open(context.Background()); err != nil {
		t.Fatalf("Open error: %v", err)
	}

	// Ready and Resumed.
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeReady, 1, gateway.EventReady{
		User: discord.OAuth2User{ID: testBotUserID, Username: "cadence-poc"},
	})
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady error: %v", err)
	}
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeResumed, 2, gateway.EventResumed{})

	// VoiceServerUpdate with sensitive voice token that must NEVER be logged.
	const voiceToken = "secret-voice-token-xyz123"
	const guildID = snowflake.ID(111222333)
	const chanID = snowflake.ID(444555666)
	endpoint := "us-east123.discord.media:443"
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceServerUpdate, 3, gateway.EventVoiceServerUpdate{
		GuildID:  guildID,
		Token:    voiceToken,
		Endpoint: &endpoint,
	})

	// Bot external disconnect with sensitive session ID that must NEVER be logged.
	const sessionID = "secret-session-id-xyz123"
	c.Raw().EventManager.HandleGatewayEvent(fg, gateway.EventTypeVoiceStateUpdate, 4, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{
			GuildID:   guildID,
			UserID:    testBotUserID,
			SessionID: sessionID,
			ChannelID: nil,
		},
	})

	// Successful Join on a fake-backed voice client logs voice join started + completed.
	vh := newIntegrationVoiceHarness(1)
	joinClient, mg, _ := newIntegrationClient(t, vh, ClientOptions{Logger: logger})
	dispatchReady(t, joinClient, mg)
	joinDone := make(chan error, 1)
	go func() {
		joinDone <- joinClient.Join(context.Background(), guildID, chanID)
	}()
	mg.WaitVoiceState(t, guildID, chanID)
	driveVoiceHandshake(joinClient, mg, guildID, chanID, sessionID, voiceToken, "us-west1.discord.media:443", true)
	if err := <-joinDone; err != nil {
		t.Fatalf("joinClient.Join error: %v", err)
	}
	if err := joinClient.Shutdown(context.Background()); err != nil {
		t.Fatalf("joinClient.Shutdown error: %v", err)
	}

	// Join failure logs start + failure cleanly.
	canceledJoinCtx, cancelJoin := context.WithCancel(context.Background())
	cancelJoin()
	if err := c.Join(canceledJoinCtx, guildID, chanID); err == nil {
		t.Fatalf("expected canceled Join to fail")
	}

	// Verify redacted POC logger scrubs literal bot tokens, auth headers, and JSON secret fields
	// even if surfaced inside an upstream error string.
	c.logger.Warn("voice join failed",
		slog.Int64("guild_id", int64(guildID)),
		slog.Int64("channel_id", int64(chanID)),
		slog.String("err", `auth Bot `+testBotToken.Value()+` payload {"voice_token":"`+voiceToken+`","session_id":"`+sessionID+`"}`),
	)

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}

	out := logBuf.String()
	wantSubstrings := []string{
		`"msg":"discord gateway opening"`,
		`"msg":"discord gateway opened"`,
		`"msg":"discord gateway ready"`,
		`"bot_user_id":123456789012345678`,
		`"msg":"discord gateway reconnected"`,
		`"resumed":true`,
		`"msg":"discord voice server update"`,
		`"endpoint":"us-east123.discord.media:443"`,
		`"msg":"discord bot voice disconnected externally"`,
		`"guild_id":111222333`,
		`"msg":"voice join started"`,
		`"channel_id":444555666`,
		`"msg":"voice join completed"`,
		`"msg":"voice join failed"`,
		`"msg":"discord client shutdown started"`,
		`"msg":"discord client voice sessions shut down"`,
		`"msg":"discord client shutdown completed"`,
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(out, want) {
			t.Fatalf("expected log substring %s missing from logs:\n%s", want, out)
		}
	}

	forbiddenSubstrings := []string{
		testBotToken.Value(),
		voiceToken,
		sessionID,
		"raw_payload",
	}
	for _, bad := range forbiddenSubstrings {
		if strings.Contains(out, bad) {
			t.Fatalf("forbidden secret %q leaked in client logs:\n%s", bad, out)
		}
	}
}

func TestClientVoiceGatewayEventLoggingAndSecretSafety(t *testing.T) {
	var logBuf syncLogBuffer
	base := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	logger := redactPOCLogger(base, testBotToken.Value())
	handler := voiceGatewayEventHandler(logger)

	secretKey := []byte("FAKE_SECRET_KEY_MARKER_012345678")
	rawExternal := []byte("RAW_EXTERNAL_SENDER_PAYLOAD_SECRET")
	rawAppendProposals := append([]byte{0}, []byte("RAW_PROPOSALS_APPEND_SECRET")...)
	rawRevokeProposals := append([]byte{1}, []byte("RAW_PROPOSALS_REVOKE_SECRET")...)
	rawCommit := []byte("RAW_MLS_COMMIT_PAYLOAD_SECRET")
	rawWelcome := []byte("RAW_MLS_WELCOME_PAYLOAD_SECRET")
	rawUnknown := []byte(`{"secret_key":[1,2,3],"raw_payload":"RAW_UNKNOWN_SECRET"}`)

	const voiceIP = "203.0.113.77"
	handler(nil, disgovoice.OpcodeReady, 1, disgovoice.GatewayMessageDataReady{
		SSRC:  4242,
		IP:    voiceIP,
		Port:  54321,
		Modes: []disgovoice.EncryptionMode{disgovoice.EncryptionModeAEADAES256GCMRTPSize, disgovoice.EncryptionModeAEADXChaCha20Poly1305RTPSize},
	})
	handler(nil, disgovoice.OpcodeResumed, 2, disgovoice.GatewayMessageDataResumed{})
	handler(nil, disgovoice.OpcodeSessionDescription, 3, disgovoice.GatewayMessageDataSessionDescription{
		Mode:                disgovoice.EncryptionModeAEADAES256GCMRTPSize,
		SecretKey:           secretKey,
		DaveProtocolVersion: 1,
	})
	handler(nil, disgovoice.OpcodeClientsConnect, 4, disgovoice.GatewayMessageDataClientsConnect{
		UserIDs: []snowflake.ID{1001, 1002},
	})
	handler(nil, disgovoice.OpcodeClientDisconnect, 5, disgovoice.GatewayMessageDataClientDisconnect{
		UserID: 1002,
	})
	handler(nil, disgovoice.OpcodeDavePrepareEpoch, 6, disgovoice.GatewayMessageDataDaveProtocolPrepareEpoch{
		Epoch:           1,
		ProtocolVersion: 1,
	})
	handler(nil, disgovoice.OpcodeDaveMLSExternalSenderPackage, 7, disgovoice.GatewayMessageDataDaveMLSExternalSenderPackage(rawExternal))
	handler(nil, disgovoice.OpcodeDaveMLSProposals, 8, disgovoice.GatewayMessageDataDaveMLSProposals(rawAppendProposals))
	handler(nil, disgovoice.OpcodeDaveMLSProposals, 9, disgovoice.GatewayMessageDataDaveMLSProposals(rawRevokeProposals))
	handler(nil, disgovoice.OpcodeDaveMLSPrepareCommitTransition, 10, disgovoice.GatewayMessageDataDaveMLSAnnounceCommitTransition{
		TransitionID:  7,
		CommitMessage: rawCommit,
	})
	handler(nil, disgovoice.OpcodeDaveMLSWelcome, 11, disgovoice.GatewayMessageDataDaveMLSWelcome{
		TransitionID:   8,
		WelcomeMessage: rawWelcome,
	})
	handler(nil, disgovoice.OpcodeDavePrepareTransition, 12, disgovoice.GatewayMessageDataDaveProtocolPrepareTransition{
		TransitionID:    9,
		ProtocolVersion: 1,
	})
	handler(nil, disgovoice.OpcodeDaveExecuteTransition, 13, disgovoice.GatewayMessageDataDaveProtocolExecuteTransition{
		TransitionID: 9,
	})
	// Noisy/unknown events must not emit raw payloads.
	handler(nil, disgovoice.OpcodeHeartbeatACK, 14, disgovoice.GatewayMessageDataHeartbeatACK{T: 999})
	handler(nil, disgovoice.OpcodeSpeaking, 15, disgovoice.GatewayMessageDataSpeaking{SSRC: 4242, UserID: 1001})
	handler(nil, disgovoice.Opcode(99), 16, disgovoice.GatewayMessageDataUnknown(rawUnknown))

	out := logBuf.String()
	for _, want := range []string{
		`"event":"ready"`,
		`"ssrc":4242`,
		`"modes_count":2`,
		`"event":"resumed"`,
		`"event":"session_description"`,
		`"mode":"aead_aes256_gcm_rtpsize"`,
		`"dave_protocol_version":1`,
		`"transport_key_bytes":32`,
		`"event":"clients_connect"`,
		`"user_count":2`,
		`"event":"client_disconnect"`,
		`"user_id":1002`,
		`"event":"dave_prepare_epoch"`,
		`"epoch":1`,
		`"event":"dave_mls_external_sender"`,
		`"payload_bytes":34`,
		`"event":"dave_mls_proposals"`,
		`"op_type":"append"`,
		`"op_type":"revoke"`,
		`"event":"dave_mls_announce_commit"`,
		`"transition_id":7`,
		`"commit_bytes":29`,
		`"event":"dave_mls_welcome"`,
		`"transition_id":8`,
		`"welcome_bytes":30`,
		`"event":"dave_prepare_transition"`,
		`"transition_id":9`,
		`"event":"dave_execute_transition"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %s in voice-gateway logs:\n%s", want, out)
		}
	}

	forbidden := []string{
		voiceIP,
		"54321",
		testBotToken.Value(),
		string(secretKey),
		hex.EncodeToString(secretKey),
		base64.StdEncoding.EncodeToString(secretKey),
		string(rawExternal),
		string(rawAppendProposals[1:]),
		string(rawRevokeProposals[1:]),
		string(rawCommit),
		string(rawWelcome),
		"RAW_UNKNOWN_SECRET",
		"HeartbeatACK",
	}
	for _, bad := range forbidden {
		if strings.Contains(out, bad) {
			t.Fatalf("sensitive value %q leaked into voice-gateway logs:\n%s", bad, out)
		}
	}
}
