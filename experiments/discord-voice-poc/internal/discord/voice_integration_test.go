package discord

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"slices"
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
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

type sentVoiceState struct {
	GuildID   snowflake.ID
	ChannelID *snowflake.ID
}

type integrationMainGateway struct {
	mu               sync.Mutex
	openCalls        int
	closeCalls       int
	status           gateway.Status
	intents          gateway.Intents
	voiceStates      []sentVoiceState
	vsCh             chan struct{}
	onSendVoiceState func(guildID snowflake.ID, channelID *snowflake.ID)
}

func newIntegrationMainGateway() *integrationMainGateway {
	return &integrationMainGateway{
		intents: RequiredIntents,
		vsCh:    make(chan struct{}),
	}
}

func (g *integrationMainGateway) ShardID() int               { return 0 }
func (g *integrationMainGateway) ShardCount() int            { return 1 }
func (g *integrationMainGateway) SessionID() *string         { return nil }
func (g *integrationMainGateway) LastSequenceReceived() *int { return nil }
func (g *integrationMainGateway) ResumeURL() *string         { return nil }
func (g *integrationMainGateway) Intents() gateway.Intents   { return g.intents }
func (g *integrationMainGateway) Latency() time.Duration     { return 0 }
func (g *integrationMainGateway) Presence() *gateway.MessageDataPresenceUpdate {
	return nil
}

func (g *integrationMainGateway) Status() gateway.Status {
	g.mu.Lock()
	st := g.status
	g.mu.Unlock()
	return st
}

func (g *integrationMainGateway) Open(context.Context) error {
	g.mu.Lock()
	g.openCalls++
	g.status = gateway.StatusReady
	g.mu.Unlock()
	return nil
}

func (g *integrationMainGateway) Close(context.Context) {
	g.mu.Lock()
	g.closeCalls++
	g.status = gateway.StatusDisconnected
	g.mu.Unlock()
}

func (g *integrationMainGateway) CloseWithCode(ctx context.Context, _ int, _ string) {
	g.Close(ctx)
}

func (g *integrationMainGateway) Send(_ context.Context, op gateway.Opcode, data gateway.MessageData) error {
	if op != gateway.OpcodeVoiceStateUpdate {
		return nil
	}
	vsu, ok := data.(gateway.MessageDataVoiceStateUpdate)
	if !ok {
		return nil
	}
	var chCopy *snowflake.ID
	if vsu.ChannelID != nil {
		v := *vsu.ChannelID
		chCopy = &v
	}
	rec := sentVoiceState{GuildID: vsu.GuildID, ChannelID: chCopy}
	g.mu.Lock()
	g.voiceStates = append(g.voiceStates, rec)
	fn := g.onSendVoiceState
	close(g.vsCh)
	g.vsCh = make(chan struct{})
	g.mu.Unlock()
	if fn != nil {
		fn(rec.GuildID, rec.ChannelID)
	}
	return nil
}

func (g *integrationMainGateway) SetOnSendVoiceState(fn func(guildID snowflake.ID, channelID *snowflake.ID)) {
	g.mu.Lock()
	g.onSendVoiceState = fn
	g.mu.Unlock()
}

func (g *integrationMainGateway) SentVoiceStates() []sentVoiceState {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]sentVoiceState(nil), g.voiceStates...)
}

func (g *integrationMainGateway) CloseCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closeCalls
}

func (g *integrationMainGateway) WaitVoiceState(t *testing.T, guildID, channelID snowflake.ID) sentVoiceState {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		g.mu.Lock()
		for _, rec := range g.voiceStates {
			if rec.GuildID == guildID && rec.ChannelID != nil && *rec.ChannelID == channelID {
				g.mu.Unlock()
				return rec
			}
		}
		ch := g.vsCh
		g.mu.Unlock()

		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("timed out waiting for OpcodeVoiceStateUpdate guild=%s channel=%s", guildID, channelID)
		}
	}
}

func (g *integrationMainGateway) WaitVoiceStateNil(t *testing.T, guildID snowflake.ID) sentVoiceState {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		g.mu.Lock()
		for _, rec := range g.voiceStates {
			if rec.GuildID == guildID && rec.ChannelID == nil {
				g.mu.Unlock()
				return rec
			}
		}
		ch := g.vsCh
		g.mu.Unlock()

		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("timed out waiting for nil OpcodeVoiceStateUpdate guild=%s", guildID)
		}
	}
}

func dispatchBotVoiceDisconnect(c *Client, mg *integrationMainGateway, guildID snowflake.ID) {
	c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 99, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{
			GuildID:   guildID,
			ChannelID: nil,
			UserID:    testBotUserID,
		},
	})
}

type fakeVoiceGateway struct {
	daveSession  godave.Session
	eventHandler disgovoice.EventHandlerFunc
	closeHandler disgovoice.CloseHandlerFunc

	mu               sync.Mutex
	ssrc             uint32
	status           disgovoice.Status
	openCalls        int
	closeCalls       int
	channelIDs       []godave.ChannelID
	speakingFlags    []disgovoice.SpeakingFlags
	mlsKeyPackages   int
	daveProtoVersion int
	openErr          error
	blockOpenUntil   chan struct{}

	openEntered  chan struct{}
	enteredOnce  sync.Once
	openFailedCh chan struct{}
	failOnce     sync.Once
	closedCh     chan struct{}
	closeOnce    sync.Once
	openExited   chan struct{}
	exitOnce     sync.Once
	keyPackageCh chan struct{}
}

func (g *fakeVoiceGateway) OpenCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.openCalls
}

func (g *fakeVoiceGateway) CloseCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closeCalls
}

func (g *fakeVoiceGateway) SSRC() uint32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ssrc
}

func (g *fakeVoiceGateway) Status() disgovoice.Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status
}

func (g *fakeVoiceGateway) Latency() time.Duration { return 0 }

func (g *fakeVoiceGateway) Open(ctx context.Context, state disgovoice.State) error {
	defer g.exitOnce.Do(func() { close(g.openExited) })

	g.mu.Lock()
	g.openCalls++
	if g.status == disgovoice.StatusWaitingForReady || g.status == disgovoice.StatusReady {
		g.mu.Unlock()
		return discord.ErrGatewayAlreadyConnected
	}
	openErr := g.openErr
	blockCh := g.blockOpenUntil
	g.mu.Unlock()

	if blockCh != nil {
		if g.openEntered != nil {
			g.enteredOnce.Do(func() { close(g.openEntered) })
		}
		select {
		case <-blockCh:
		case <-g.closedCh:
			return context.Canceled
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if openErr != nil {
		if g.openFailedCh != nil {
			g.failOnce.Do(func() { close(g.openFailedCh) })
		}
		return openErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	g.daveSession.SetChannelID(godave.ChannelID(state.ChannelID))

	g.mu.Lock()
	g.channelIDs = append(g.channelIDs, godave.ChannelID(state.ChannelID))
	g.status = disgovoice.StatusWaitingForReady
	ssrc := g.ssrc
	g.mu.Unlock()

	g.eventHandler(g, disgovoice.OpcodeReady, 1, disgovoice.GatewayMessageDataReady{
		SSRC:  ssrc,
		IP:    "127.0.0.1",
		Port:  50000,
		Modes: []disgovoice.EncryptionMode{disgovoice.EncryptionModeAEADAES256GCMRTPSize},
	})
	return nil
}

func (g *fakeVoiceGateway) Close() {
	g.CloseWithCode(1000, "closed")
}

func (g *fakeVoiceGateway) CloseWithCode(int, string) {
	g.mu.Lock()
	g.closeCalls++
	g.status = disgovoice.StatusDisconnected
	g.mu.Unlock()
	g.closeOnce.Do(func() { close(g.closedCh) })
}

func (g *fakeVoiceGateway) Send(_ context.Context, op disgovoice.Opcode, data disgovoice.GatewayMessageData) error {
	g.mu.Lock()
	st := g.status
	protoVer := g.daveProtoVersion
	g.mu.Unlock()

	switch op {
	case disgovoice.OpcodeSelectProtocol:
		g.mu.Lock()
		g.status = disgovoice.StatusReady
		g.mu.Unlock()

		g.daveSession.OnSelectProtocolAck(uint16(protoVer))
		key := make([]byte, 32)
		for i := range key {
			key[i] = byte(i + 1)
		}
		g.eventHandler(g, disgovoice.OpcodeSessionDescription, 2, disgovoice.GatewayMessageDataSessionDescription{
			Mode:                disgovoice.EncryptionModeAEADAES256GCMRTPSize,
			SecretKey:           key,
			DaveProtocolVersion: protoVer,
		})
		return nil

	case disgovoice.OpcodeSpeaking:
		if st != disgovoice.StatusReady {
			return discord.ErrShardNotReady
		}
		sp := data.(disgovoice.GatewayMessageDataSpeaking)
		g.mu.Lock()
		g.speakingFlags = append(g.speakingFlags, sp.Speaking)
		g.mu.Unlock()
		return nil

	case disgovoice.OpcodeDaveMLSKeyPackage:
		g.mu.Lock()
		g.mlsKeyPackages++
		g.mu.Unlock()
		select {
		case g.keyPackageCh <- struct{}{}:
		default:
		}
		return nil

	default:
		return nil
	}
}

type fakeUDPConn struct {
	daveSession godave.Session

	mu               sync.Mutex
	closed           bool
	ssrc             uint32
	encrypter        disgovoice.Encrypter
	encBuffer        []byte
	writes           int
	writesAfterClose int
	writeCh          chan struct{}
}

func (u *fakeUDPConn) LocalAddr() net.Addr              { return nil }
func (u *fakeUDPConn) RemoteAddr() net.Addr             { return nil }
func (u *fakeUDPConn) SetDeadline(time.Time) error      { return nil }
func (u *fakeUDPConn) SetReadDeadline(time.Time) error  { return nil }
func (u *fakeUDPConn) SetWriteDeadline(time.Time) error { return nil }
func (u *fakeUDPConn) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (u *fakeUDPConn) ReadPacket() (*disgovoice.Packet, error) {
	return nil, net.ErrClosed
}

func (u *fakeUDPConn) SetSecretKey(mode disgovoice.EncryptionMode, secretKey []byte) error {
	enc, err := disgovoice.NewEncrypter(mode, secretKey)
	if err != nil {
		return err
	}
	u.mu.Lock()
	u.encrypter = enc
	u.mu.Unlock()
	return nil
}

func (u *fakeUDPConn) Open(_ context.Context, _ string, _ int, ssrc uint32) (string, int, error) {
	u.mu.Lock()
	u.ssrc = ssrc
	u.mu.Unlock()
	u.daveSession.AssignSsrcToCodec(ssrc, godave.CodecOpus)
	return "127.0.0.1", 50001, nil
}

func (u *fakeUDPConn) Write(p []byte) (int, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		u.writesAfterClose++
		return 0, net.ErrClosed
	}

	capNeeded := u.daveSession.MaxEncryptedFrameSize(len(p))
	if cap(u.encBuffer) < capNeeded {
		u.encBuffer = slices.Grow(u.encBuffer[:0], capNeeded)
	}
	n, err := u.daveSession.Encrypt(u.ssrc, p, u.encBuffer[:capNeeded])
	if err != nil {
		return 0, err
	}
	if u.encrypter != nil {
		var hdr [disgovoice.RTPHeaderSize]byte
		_ = u.encrypter.Encrypt(hdr, u.encBuffer[:n])
	}
	u.writes++
	select {
	case u.writeCh <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (u *fakeUDPConn) Close() error {
	u.mu.Lock()
	u.closed = true
	u.mu.Unlock()
	return nil
}

func (u *fakeUDPConn) WaitWrites(t *testing.T, target int) {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		u.mu.Lock()
		n := u.writes
		u.mu.Unlock()
		if n >= target {
			return
		}
		select {
		case <-u.writeCh:
		case <-timer.C:
			t.Fatalf("timed out waiting for %d UDP writes (got %d)", target, n)
		}
	}
}

func (u *fakeUDPConn) Counts() (writes, afterClose int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.writes, u.writesAfterClose
}

type integrationVoiceHarness struct {
	mu               sync.Mutex
	daveProtoVersion int
	nextSSRC         uint32
	onCreateGW       func(g *fakeVoiceGateway)
	gws              []*fakeVoiceGateway
	udps             []*fakeUDPConn
	removedChs       []chan struct{}
}

func (h *integrationVoiceHarness) CreateConn(guildID, userID snowflake.ID, voiceStateUpdateFunc disgovoice.StateUpdateFunc, removeConnFunc func(), opts ...disgovoice.ConnConfigOpt) disgovoice.Conn {
	removedCh := make(chan struct{})
	var once sync.Once
	wrappedRemove := func() {
		removeConnFunc()
		once.Do(func() { close(removedCh) })
	}
	h.mu.Lock()
	h.removedChs = append(h.removedChs, removedCh)
	h.mu.Unlock()
	return disgovoice.NewConn(guildID, userID, voiceStateUpdateFunc, wrappedRemove, opts...)
}

func (h *integrationVoiceHarness) RemovedChs() []chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]chan struct{}(nil), h.removedChs...)
}

func newIntegrationVoiceHarness(daveProtoVersion int) *integrationVoiceHarness {
	return &integrationVoiceHarness{
		daveProtoVersion: daveProtoVersion,
		nextSSRC:         1000,
	}
}

func (h *integrationVoiceHarness) CreateGateway(daveSess godave.Session, eh disgovoice.EventHandlerFunc, ch disgovoice.CloseHandlerFunc, _ ...disgovoice.GatewayConfigOpt) disgovoice.Gateway {
	h.mu.Lock()
	h.nextSSRC++
	g := &fakeVoiceGateway{
		daveSession:      daveSess,
		eventHandler:     eh,
		closeHandler:     ch,
		ssrc:             h.nextSSRC,
		daveProtoVersion: h.daveProtoVersion,
		closedCh:         make(chan struct{}),
		openExited:       make(chan struct{}),
		keyPackageCh:     make(chan struct{}, 8),
	}
	if h.onCreateGW != nil {
		h.onCreateGW(g)
	}
	h.gws = append(h.gws, g)
	h.mu.Unlock()
	return g
}

func (h *integrationVoiceHarness) CreateUDPConn(daveSess godave.Session, _ disgovoice.SsrcLookupFunc, _ ...disgovoice.UDPConnConfigOpt) disgovoice.UDPConn {
	u := &fakeUDPConn{
		daveSession: daveSess,
		writeCh:     make(chan struct{}, 128),
	}
	h.mu.Lock()
	h.udps = append(h.udps, u)
	h.mu.Unlock()
	return u
}

func (h *integrationVoiceHarness) Gateways() []*fakeVoiceGateway {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*fakeVoiceGateway(nil), h.gws...)
}

func (h *integrationVoiceHarness) UDPs() []*fakeUDPConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*fakeUDPConn(nil), h.udps...)
}

func (h *integrationVoiceHarness) AssertZeroWritesAfterClose(t *testing.T) {
	t.Helper()
	for i, u := range h.UDPs() {
		_, afterClose := u.Counts()
		if afterClose != 0 {
			t.Fatalf("UDP conn #%d had %d writes after Close()", i, afterClose)
		}
	}
}

func newIntegrationClient(t *testing.T, harness *integrationVoiceHarness, opts ClientOptions) (*Client, *integrationMainGateway, *failRoundTripper) {
	t.Helper()
	mg := newIntegrationMainGateway()
	rt := &failRoundTripper{}
	opts.Token = testBotToken
	c, err := newClient(
		opts,
		bot.WithGateway(mg),
		bot.WithRestClientConfigOpts(rest.WithHTTPClient(&http.Client{Transport: rt})),
		bot.WithVoiceManagerConfigOpts(
			disgovoice.WithConnCreateFunc(harness.CreateConn),
			disgovoice.WithConnConfigOpts(
				disgovoice.WithConnGatewayCreateFunc(harness.CreateGateway),
				disgovoice.WithUDPConnCreateFunc(harness.CreateUDPConn),
			),
		),
	)
	if err != nil {
		t.Fatalf("newClient error: %v", err)
	}
	if rt.calls.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests during offline client construction, got %d", rt.calls.Load())
	}
	return c, mg, rt
}

func dispatchReady(t *testing.T, c *Client, mg *integrationMainGateway) {
	t.Helper()
	c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeReady, 1, gateway.EventReady{
		User: discord.OAuth2User{ID: testBotUserID, Username: "cadence-poc"},
	})
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if !c.IsReady() {
		t.Fatalf("expected c.IsReady() == true after Ready")
	}
}

func driveVoiceHandshake(c *Client, mg *integrationMainGateway, guildID, channelID snowflake.ID, sessionID, token, endpoint string, stateFirst bool) {
	ch := channelID
	vsu := gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{
			GuildID:   guildID,
			ChannelID: &ch,
			UserID:    testBotUserID,
			SessionID: sessionID,
		},
	}
	vsrv := gateway.EventVoiceServerUpdate{
		Token:    token,
		GuildID:  guildID,
		Endpoint: &endpoint,
	}
	if stateFirst {
		c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 2, vsu)
		c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceServerUpdate, 3, vsrv)
	} else {
		c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceServerUpdate, 2, vsrv)
		c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 3, vsu)
	}
}

func TestIntegrationJoinRejectedBeforeReady(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	defer func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	if c.IsReady() {
		t.Fatalf("expected IsReady() == false before Ready")
	}
	err := c.Join(context.Background(), snowflake.ID(100), snowflake.ID(200))
	if !errors.Is(err, ErrClientNotReady) {
		t.Fatalf("Join before Ready = %v, want ErrClientNotReady", err)
	}
	if got := mg.SentVoiceStates(); len(got) != 0 {
		t.Fatalf("expected 0 voice state sends before Ready, got %+v", got)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("expected TrackedCount == 0, got %d", c.DAVEFactory().TrackedCount())
	}
}

func TestIntegrationEventOrderingsAndFullAudioFlow(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stateFirst bool
	}{
		{name: "VoiceStateBeforeVoiceServer", stateFirst: true},
		{name: "VoiceServerBeforeVoiceState", stateFirst: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			harness := newIntegrationVoiceHarness(0)
			c, mg, rt := newIntegrationClient(t, harness, ClientOptions{})
			dispatchReady(t, c, mg)

			guildID := snowflake.ID(1111)
			channelID := snowflake.ID(2222)

			joinErr := make(chan error, 1)
			go func() {
				joinErr <- c.Join(context.Background(), guildID, channelID)
			}()

			sent := mg.WaitVoiceState(t, guildID, channelID)
			if sent.ChannelID == nil || *sent.ChannelID != channelID {
				t.Fatalf("sent ChannelID = %v, want %s", sent.ChannelID, channelID)
			}

			driveVoiceHandshake(c, mg, guildID, channelID, "sess-1", "vtok-1", "voice-a.discord.media", tc.stateFirst)

			if err := <-joinErr; err != nil {
				t.Fatalf("Join error: %v", err)
			}

			sess, ok := c.Sessions().Get(guildID)
			if !ok {
				t.Fatalf("expected GuildSession for guild %s", guildID)
			}
			if sess.State() != voice.StatePlaying {
				t.Fatalf("session State = %s, want playing", sess.State())
			}

			udps := harness.UDPs()
			if len(udps) != 1 {
				t.Fatalf("UDP conn count = %d, want 1", len(udps))
			}
			udps[0].WaitWrites(t, 2)

			snap := sess.Snapshot()
			if !snap.DAVEAvailable {
				t.Fatalf("expected DAVEAvailable=true on real DisGo conn")
			}
			if !snap.DAVE.ProtocolReady || snap.DAVE.E2EEActive || snap.DAVE.ProtocolVersion != 0 {
				t.Fatalf("unexpected v0 DAVE snapshot: %+v", snap.DAVE)
			}

			gws := harness.Gateways()
			if len(gws) != 1 || len(gws[0].channelIDs) != 1 || gws[0].channelIDs[0] != godave.ChannelID(channelID) {
				t.Fatalf("expected real DAVE SetChannelID(%d), got %+v", channelID, gws)
			}
			if c.DAVEFactory().TrackedCount() != 1 {
				t.Fatalf("TrackedCount = %d, want 1", c.DAVEFactory().TrackedCount())
			}
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if c.DAVEFactory().TrackedCount() != 0 {
				t.Fatalf("TrackedCount after Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
			}
			if rt.calls.Load() != 0 {
				t.Fatalf("unexpected HTTP calls: %d", rt.calls.Load())
			}
			harness.AssertZeroWritesAfterClose(t)
		})
	}
}

func TestIntegrationDAVEProtocolV1ReadinessAndSenderGating(t *testing.T) {
	harness := newIntegrationVoiceHarness(1)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{
		Manager: voice.ManagerOptions{
			Session: voice.SessionOptions{
				Sender: voice.SenderOptions{
					FrameInterval: 2 * time.Millisecond,
				},
			},
		},
	})
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(3333)
	channelID := snowflake.ID(4444)

	joinErr := make(chan error, 1)
	go func() {
		joinErr <- c.Join(context.Background(), guildID, channelID)
	}()
	mg.WaitVoiceState(t, guildID, channelID)
	driveVoiceHandshake(c, mg, guildID, channelID, "sess-v1", "vtok-v1", "voice-v1.discord.media", true)
	if err := <-joinErr; err != nil {
		t.Fatalf("Join(v1) error: %v", err)
	}

	// Real dave-go emits an MLS key package through DisGo VoiceConn callbacks when v1 is negotiated.
	gws := harness.Gateways()
	waitChan(t, gws[0].keyPackageCh, "MLS KeyPackage from real dave-go")

	sess, _ := c.Sessions().Get(guildID)
	waitTicker := time.NewTicker(2 * time.Millisecond)
	defer waitTicker.Stop()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for sess.Stats().DAVEHeldTicks < 2 {
		select {
		case <-waitTicker.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting for DAVEHeldTicks >= 2 (got %d)", sess.Stats().DAVEHeldTicks)
		}
	}

	snap := sess.Snapshot()
	if !snap.DAVEAvailable || snap.DAVE.ProtocolReady || snap.DAVE.E2EEActive || snap.DAVE.ProtocolVersion != 1 {
		t.Fatalf("expected v1 pre-epoch ProtocolReady=false E2EEActive=false, got %+v", snap.DAVE)
	}
	if snap.Stats.FramesSent != 0 || snap.Stats.DAVEHeldTicks == 0 {
		t.Fatalf("expected sender to hold frames while v1 DAVE unready, stats=%+v", snap.Stats)
	}
	if writes, _ := harness.UDPs()[0].Counts(); writes != 0 {
		t.Fatalf("expected 0 UDP writes while DAVE v1 unready, got %d", writes)
	}

	if _, err := c.Sessions().EpochCode(context.Background(), guildID); !errors.Is(err, dave.ErrNoActiveEpoch) {
		t.Fatalf("EpochCode before active epoch = %v, want dave.ErrNoActiveEpoch", err)
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	if _, err := c.Sessions().WaitDAVEReady(shortCtx, guildID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitDAVEReady(shortCtx) = %v, want context.DeadlineExceeded", err)
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
	}
	harness.AssertZeroWritesAfterClose(t)
}

func TestIntegrationConnectionFailureAndCleanup(t *testing.T) {
	t.Run("voice gateway dial failure cleans up conn and DAVE session", func(t *testing.T) {
		errDial := errors.New("voice ws unreachable")
		openFailed := make(chan struct{})
		harness := newIntegrationVoiceHarness(0)
		harness.onCreateGW = func(g *fakeVoiceGateway) {
			g.openErr = errDial
			g.openFailedCh = openFailed
		}
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
		defer func() { _ = c.Shutdown(context.Background()) }()
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(5001)
		channelID := snowflake.ID(5002)
		joinCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- c.Join(joinCtx, guildID, channelID)
		}()

		mg.WaitVoiceState(t, guildID, channelID)
		driveVoiceHandshake(c, mg, guildID, channelID, "sess-fail", "vtok-fail", "voice-fail.discord.media", true)

		waitChan(t, openFailed, "fakeVoiceGateway.Open failure reached")
		gws := harness.Gateways()
		if len(gws) != 1 || gws[0].OpenCalls() != 1 {
			t.Fatalf("expected 1 gateway with 1 Open call, got %d gateways", len(gws))
		}
		waitChan(t, gws[0].openExited, "fakeVoiceGateway.Open exited")

		// Cancel caller context only after confirming the voice gateway open failure path executed.
		cancel()
		err := <-errCh
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrClientClosed) {
			t.Fatalf("Join after gateway failure + caller cancel = %v, want context.Canceled (not ErrClientClosed)", err)
		}
		sess, _ := c.Sessions().Get(guildID)
		if sess.State() != voice.StateIdle {
			t.Fatalf("State after failed Join = %s, want idle", sess.State())
		}
		if c.VoiceManager().GetConn(guildID) != nil {
			t.Fatalf("expected DisGo VoiceManager conn removed on failed Join cleanup")
		}
		if c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("expected TrackedCount == 0 after failed Join cleanup, got %d", c.DAVEFactory().TrackedCount())
		}
	})

	t.Run("Join timeout before handshake cleans up conn and DAVE session", func(t *testing.T) {
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
		defer func() { _ = c.Shutdown(context.Background()) }()
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(5011)
		channelID := snowflake.ID(5012)
		ctx, cancel := context.WithCancel(context.Background())

		errCh := make(chan error, 1)
		go func() {
			errCh <- c.Join(ctx, guildID, channelID)
		}()
		mg.WaitVoiceState(t, guildID, channelID)
		cancel()

		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Join(canceled) = %v, want context.Canceled", err)
		}
		if c.VoiceManager().GetConn(guildID) != nil {
			t.Fatalf("expected DisGo VoiceManager conn removed on canceled Join")
		}
		if c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("expected TrackedCount == 0 after canceled Join, got %d", c.DAVEFactory().TrackedCount())
		}
	})
}

func TestIntegrationExternalDisconnectAndRejoin(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(6001)
	ch1 := snowflake.ID(6002)

	join1 := make(chan error, 1)
	go func() { join1 <- c.Join(context.Background(), guildID, ch1) }()
	mg.WaitVoiceState(t, guildID, ch1)
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-1", "tok-1", "voice-1.discord.media", true)
	if err := <-join1; err != nil {
		t.Fatalf("Join #1: %v", err)
	}
	harness.UDPs()[0].WaitWrites(t, 2)

	// External bot disconnect from Discord gateway.
	c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 4, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{
			GuildID:   guildID,
			UserID:    testBotUserID,
			ChannelID: nil,
		},
	})

	sess, _ := c.Sessions().Get(guildID)
	// Wait via deterministic Leave(nil-state)/snapshot barrier by polling state? No — use Shutdown/Wait? Actually wait until VoiceManager.GetConn == nil & StateDisconnected:
	// Wait via a ticker capped at 3s because async disconnect handler runs on client.asyncWG.
	waitTicker := time.NewTicker(2 * time.Millisecond)
	deadline := time.NewTimer(3 * time.Second)
	for sess.State() != voice.StateDisconnected || c.DAVEFactory().TrackedCount() != 0 {
		select {
		case <-waitTicker.C:
		case <-deadline.C:
			waitTicker.Stop()
			deadline.Stop()
			t.Fatalf("timed out waiting for disconnect cleanup: state=%s tracked=%d", sess.State(), c.DAVEFactory().TrackedCount())
		}
	}
	waitTicker.Stop()
	deadline.Stop()

	if c.VoiceManager().GetConn(guildID) != nil {
		t.Fatalf("expected DisGo VoiceManager conn removed on external disconnect")
	}

	// Explicit rejoin creates a fresh DisGo VoiceConn and fresh DAVE session.
	ch2 := snowflake.ID(6003)
	join2 := make(chan error, 1)
	go func() { join2 <- c.Join(context.Background(), guildID, ch2) }()
	mg.WaitVoiceState(t, guildID, ch2)
	driveVoiceHandshake(c, mg, guildID, ch2, "sess-2", "tok-2", "voice-2.discord.media", false)
	if err := <-join2; err != nil {
		t.Fatalf("Join #2 (rejoin): %v", err)
	}

	if len(harness.UDPs()) != 2 {
		t.Fatalf("expected 2 UDP conns across rejoin, got %d", len(harness.UDPs()))
	}
	harness.UDPs()[1].WaitWrites(t, 2)
	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount after rejoin = %d, want 1", c.DAVEFactory().TrackedCount())
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
	}
	harness.AssertZeroWritesAfterClose(t)
}

func TestIntegrationExplicitLeaveAndMoveRejoin(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(7001)
	ch1 := snowflake.ID(7002)
	ch2 := snowflake.ID(7003)

	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
	mg.WaitVoiceState(t, guildID, ch1)
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-m1", "tok-m1", "voice-m1.discord.media", true)
	if err := <-joinErr; err != nil {
		t.Fatalf("Join: %v", err)
	}
	harness.UDPs()[0].WaitWrites(t, 2)

	// MoveStrategyRejoin closes old conn (sending nil VoiceStateUpdate), waits for Discord's nil
	// VoiceStateUpdate disconnect echo and VoiceManager removal, and only then opens ch2.
	moveErr := make(chan error, 1)
	go func() { moveErr <- c.Sessions().Move(context.Background(), guildID, ch2) }()
	mg.WaitVoiceStateNil(t, guildID)
	waitChan(t, harness.RemovedChs()[0], "old conn removed from VoiceManager")
	if c.VoiceManager().GetConn(guildID) != nil || len(harness.UDPs()) != 1 {
		t.Fatalf("expected old conn removed and no replacement created before disconnect ack (conn_present=%t udps=%d)",
			c.VoiceManager().GetConn(guildID) != nil, len(harness.UDPs()))
	}
	dispatchBotVoiceDisconnect(c, mg, guildID)
	mg.WaitVoiceState(t, guildID, ch2)
	driveVoiceHandshake(c, mg, guildID, ch2, "sess-m2", "tok-m2", "voice-m2.discord.media", true)
	if err := <-moveErr; err != nil {
		t.Fatalf("Move: %v", err)
	}

	if len(harness.UDPs()) != 2 {
		t.Fatalf("expected 2 UDP conns across MoveStrategyRejoin, got %d", len(harness.UDPs()))
	}
	harness.UDPs()[1].WaitWrites(t, 2)
	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount after Move = %d, want 1", c.DAVEFactory().TrackedCount())
	}
	gws := harness.Gateways()
	if len(gws) != 2 || gws[1].channelIDs[0] != godave.ChannelID(ch2) {
		t.Fatalf("expected 2nd DAVE session bound to ch2=%d, got %+v", ch2, gws)
	}

	// Explicit Leave stops sender, closes conn, removes from VoiceManager, and prunes DAVE session.
	if err := c.Sessions().Leave(context.Background(), guildID); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if sess, _ := c.Sessions().Get(guildID); sess.State() != voice.StateIdle {
		t.Fatalf("State after Leave = %s, want idle", sess.State())
	}
	if c.VoiceManager().GetConn(guildID) != nil {
		t.Fatalf("expected nil VoiceManager conn after Leave")
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Leave = %d, want 0", c.DAVEFactory().TrackedCount())
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	harness.AssertZeroWritesAfterClose(t)
}

func TestIntegrationShutdownDuringConnecting(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	gwEntered := make(chan struct{})
	harness.onCreateGW = func(g *fakeVoiceGateway) {
		g.blockOpenUntil = make(chan struct{})
		g.openEntered = gwEntered
	}

	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(8001)
	ch1 := snowflake.ID(8002)

	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
	mg.WaitVoiceState(t, guildID, ch1)

	// Trigger DisGo's async voice gateway Open, then confirm fakeVoiceGateway.Open is blocked.
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-shut", "tok-shut", "voice-shut.discord.media", true)
	waitChan(t, gwEntered, "fakeVoiceGateway.Open entered")

	shutErr := c.Shutdown(context.Background())
	if shutErr != nil {
		t.Fatalf("Shutdown during Connecting = %v", shutErr)
	}
	err := <-joinErr
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Join aborted by Shutdown = %v, want ErrClientClosed", err)
	}
	gws := harness.Gateways()
	if len(gws) != 1 {
		t.Fatalf("gateway count = %d, want 1", len(gws))
	}
	waitChan(t, gws[0].openExited, "fakeVoiceGateway.Open goroutine exited")
	if gws[0].CloseCalls() == 0 {
		t.Fatalf("expected fakeVoiceGateway.CloseWithCode called during Shutdown teardown")
	}
	// Verify repeated CloseWithCode is idempotent and safe.
	gws[0].CloseWithCode(1000, "repeat")

	if c.VoiceManager().GetConn(guildID) != nil {
		t.Fatalf("expected VoiceManager conn cleared after Shutdown")
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Shutdown during Connecting = %d, want 0", c.DAVEFactory().TrackedCount())
	}
}

func TestIntegrationDuplicateAndStaleEvents(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(9001)
	ch1 := snowflake.ID(9002)
	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
	mg.WaitVoiceState(t, guildID, ch1)

	// Duplicate VoiceStateUpdate and VoiceServerUpdate events during handshake must not break or duplicate conns.
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-dup", "tok-dup", "voice-dup.discord.media", true)
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-dup", "tok-dup", "voice-dup.discord.media", false)
	if err := <-joinErr; err != nil {
		t.Fatalf("Join with duplicates: %v", err)
	}
	if gws := harness.Gateways(); len(gws) != 1 {
		t.Fatalf("gateway count after duplicate handshakes = %d, want 1", len(gws))
	}
	if udps := harness.UDPs(); len(udps) != 1 {
		t.Fatalf("UDP conn count after duplicate handshakes = %d, want 1", len(udps))
	}
	if c.VoiceManager().GetConn(guildID) == nil {
		t.Fatalf("expected active DisGo VoiceManager conn after duplicate handshakes")
	}
	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount after duplicate handshakes = %d, want 1", c.DAVEFactory().TrackedCount())
	}

	// Non-bot disconnect event must be ignored completely.
	c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 10, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{
			GuildID:   guildID,
			UserID:    snowflake.ID(99999999),
			ChannelID: nil,
		},
	})
	harness.UDPs()[0].WaitWrites(t, 2)
	if sess, _ := c.Sessions().Get(guildID); sess.State() != voice.StatePlaying {
		t.Fatalf("other user disconnect affected bot session state: %s", sess.State())
	}

	// Leave, then send stale events for the closed conn.
	if err := c.Sessions().Leave(context.Background(), guildID); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-stale", "tok-stale", "voice-stale.discord.media", true)
	c.Raw().EventManager.HandleGatewayEvent(mg, gateway.EventTypeVoiceStateUpdate, 11, gateway.EventVoiceStateUpdate{
		VoiceState: discord.VoiceState{GuildID: guildID, UserID: testBotUserID, ChannelID: nil},
	})
	if len(harness.Gateways()) != 1 || c.VoiceManager().GetConn(guildID) != nil || c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("stale events after Leave created conn/DAVE leak: gws=%d conn=%v tracked=%d",
			len(harness.Gateways()), c.VoiceManager().GetConn(guildID), c.DAVEFactory().TrackedCount())
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	// Post-shutdown stale events must also be harmless no-ops.
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-post", "tok-post", "voice-post.discord.media", true)
	if len(harness.Gateways()) != 1 || c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("post-shutdown stale events leaked gateways/DAVE: gws=%d tracked=%d",
			len(harness.Gateways()), c.DAVEFactory().TrackedCount())
	}
	harness.AssertZeroWritesAfterClose(t)
}

func TestIntegrationMultiGuildConcurrentLifecycle(t *testing.T) {
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
	dispatchReady(t, c, mg)

	guildA, chA := snowflake.ID(10001), snowflake.ID(10101)
	guildB, chB := snowflake.ID(20001), snowflake.ID(20101)

	var wg sync.WaitGroup
	errA := make(chan error, 1)
	errB := make(chan error, 1)

	wg.Add(2)
	go func() {
		defer wg.Done()
		err := c.Join(context.Background(), guildA, chA)
		errA <- err
	}()
	go func() {
		defer wg.Done()
		err := c.Join(context.Background(), guildB, chB)
		errB <- err
	}()

	mg.WaitVoiceState(t, guildA, chA)
	mg.WaitVoiceState(t, guildB, chB)
	driveVoiceHandshake(c, mg, guildA, chA, "sess-A", "tok-A", "voice-a.discord.media", true)
	driveVoiceHandshake(c, mg, guildB, chB, "sess-B", "tok-B", "voice-b.discord.media", false)

	wg.Wait()
	if err := <-errA; err != nil {
		t.Fatalf("Join(guildA): %v", err)
	}
	if err := <-errB; err != nil {
		t.Fatalf("Join(guildB): %v", err)
	}

	if c.DAVEFactory().TrackedCount() != 2 {
		t.Fatalf("TrackedCount with 2 active guilds = %d, want 2", c.DAVEFactory().TrackedCount())
	}
	for i, u := range harness.UDPs() {
		u.WaitWrites(t, 2)
		if writes, _ := u.Counts(); writes < 2 {
			t.Fatalf("guild UDP #%d writes = %d, want >= 2", i, writes)
		}
	}

	// Concurrent independent playback controls and shutdown across guilds.
	var opWG sync.WaitGroup
	opWG.Add(2)
	go func() {
		defer opWG.Done()
		if err := c.Sessions().Pause(guildA); err != nil {
			t.Errorf("Pause(guildA): %v", err)
		}
		if err := c.Sessions().Skip(guildA, 550); err != nil {
			t.Errorf("Skip(guildA): %v", err)
		}
		if err := c.Sessions().Resume(guildA); err != nil {
			t.Errorf("Resume(guildA): %v", err)
		}
	}()
	go func() {
		defer opWG.Done()
		if err := c.Sessions().Skip(guildB, 660); err != nil {
			t.Errorf("Skip(guildB): %v", err)
		}
		if err := c.Sessions().Leave(context.Background(), guildB); err != nil {
			t.Errorf("Leave(guildB): %v", err)
		}
	}()
	opWG.Wait()

	if c.DAVEFactory().TrackedCount() != 1 {
		t.Fatalf("TrackedCount after guildB Leave = %d, want 1", c.DAVEFactory().TrackedCount())
	}
	if sessA, _ := c.Sessions().Get(guildA); sessA.State() != voice.StatePlaying {
		t.Fatalf("guildB Leave affected guildA State=%s, want playing", sessA.State())
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
	}
	harness.AssertZeroWritesAfterClose(t)
}

func TestIntegrationJoinShutdownAdmissionAndCancellation(t *testing.T) {
	t.Run("caller cancellation and deadline preserve caller ctx error", func(t *testing.T) {
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
		defer func() { _ = c.Shutdown(context.Background()) }()
		dispatchReady(t, c, mg)

		// Explicit caller cancellation.
		guildCancel := snowflake.ID(30001)
		chCancel := snowflake.ID(30101)
		cancelCtx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- c.Join(cancelCtx, guildCancel, chCancel) }()
		mg.WaitVoiceState(t, guildCancel, chCancel)
		cancel()
		if err := <-errCh; !errors.Is(err, context.Canceled) || errors.Is(err, ErrClientClosed) {
			t.Fatalf("Join(caller canceled) = %v, want context.Canceled (not ErrClientClosed)", err)
		}

		// Caller deadline exceeded.
		guildDL := snowflake.ID(30002)
		chDL := snowflake.ID(30102)
		dlCtx, dlCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer dlCancel()
		if err := c.Join(dlCtx, guildDL, chDL); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrClientClosed) {
			t.Fatalf("Join(caller deadline) = %v, want context.DeadlineExceeded (not ErrClientClosed)", err)
		}
		if c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("TrackedCount = %d, want 0", c.DAVEFactory().TrackedCount())
		}
	})

	t.Run("concurrent Join and Shutdown admission ordering", func(t *testing.T) {
		const racingJoins = 4
		const shutdownCallers = 3

		harness := newIntegrationVoiceHarness(0)
		gwEntered := make(chan struct{})
		harness.onCreateGW = func(g *fakeVoiceGateway) {
			g.blockOpenUntil = make(chan struct{})
			g.openEntered = gwEntered
		}

		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{})
		dispatchReady(t, c, mg)

		// One pre-admitted Join blocked inside fakeVoiceGateway.Open before concurrent Shutdown/Join storm.
		guildPre := snowflake.ID(40001)
		chPre := snowflake.ID(40101)
		preJoinErr := make(chan error, 1)
		go func() { preJoinErr <- c.Join(context.Background(), guildPre, chPre) }()
		mg.WaitVoiceState(t, guildPre, chPre)
		driveVoiceHandshake(c, mg, guildPre, chPre, "sess-pre", "tok-pre", "voice-pre.discord.media", true)
		waitChan(t, gwEntered, "pre-admitted fakeVoiceGateway.Open entered")
		harness.mu.Lock()
		harness.onCreateGW = nil
		harness.mu.Unlock()

		startGate := make(chan struct{})
		joinErrs := make([]chan error, racingJoins)
		for i := range racingJoins {
			ch := make(chan error, 1)
			joinErrs[i] = ch
			gID := snowflake.ID(41000 + i)
			cID := snowflake.ID(42000 + i)
			go func() {
				<-startGate
				ch <- c.Join(context.Background(), gID, cID)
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

		if err := <-preJoinErr; !errors.Is(err, ErrClientClosed) {
			t.Fatalf("pre-admitted Join = %v, want ErrClientClosed", err)
		}
		for i, ch := range joinErrs {
			if err := <-ch; !errors.Is(err, ErrClientClosed) {
				t.Fatalf("racing Join #%d = %v, want ErrClientClosed", i, err)
			}
		}
		for i, ch := range shutErrs {
			if err := <-ch; err != nil {
				t.Fatalf("concurrent Shutdown #%d = %v, want nil", i, err)
			}
		}

		gws := harness.Gateways()
		waitChan(t, gws[0].openExited, "pre-admitted fakeVoiceGateway.Open exited")
		if mg.CloseCalls() != 1 {
			t.Fatalf("main gateway CloseCalls = %d, want 1", mg.CloseCalls())
		}
		if c.VoiceManager().GetConn(guildPre) != nil {
			t.Fatalf("expected pre-admitted VoiceManager conn cleared after Shutdown")
		}
		if c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("TrackedCount after concurrent Shutdown = %d, want 0", c.DAVEFactory().TrackedCount())
		}

		beforeSends := len(mg.SentVoiceStates())
		if err := c.Join(context.Background(), snowflake.ID(49999), snowflake.ID(49998)); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("post-Shutdown Join = %v, want ErrClientClosed", err)
		}
		if afterSends := len(mg.SentVoiceStates()); afterSends != beforeSends {
			t.Fatalf("post-Shutdown Join emitted voice state send (%d -> %d)", beforeSends, afterSends)
		}
	})
}

func TestIntegrationMoveRejoinSyncAndDelayedDisconnectEcho(t *testing.T) {
	t.Run("SyncEchoInClose", func(t *testing.T) {
		var logBuf syncLogBuffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{Logger: logger})
		defer func() {
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			harness.AssertZeroWritesAfterClose(t)
		}()
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(9001)
		ch1 := snowflake.ID(9002)
		ch2 := snowflake.ID(9003)

		joinErr := make(chan error, 1)
		go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
		mg.WaitVoiceState(t, guildID, ch1)
		driveVoiceHandshake(c, mg, guildID, ch1, "sess-sync1", "tok-sync1", "voice-sync1.discord.media", true)
		if err := <-joinErr; err != nil {
			t.Fatalf("Join: %v", err)
		}
		harness.UDPs()[0].WaitWrites(t, 2)
		if err := c.Sessions().Skip(guildID, 550); err != nil {
			t.Fatalf("Skip: %v", err)
		}

		// Echo the nil GuildVoiceStateUpdate synchronously while oldConn.Close() sends VOICE_STATE_UPDATE(nil).
		mg.SetOnSendVoiceState(func(gid snowflake.ID, ch *snowflake.ID) {
			if gid == guildID && ch == nil {
				dispatchBotVoiceDisconnect(c, mg, gid)
			}
		})

		moveErr := make(chan error, 1)
		go func() { moveErr <- c.Sessions().Move(context.Background(), guildID, ch2) }()
		mg.WaitVoiceState(t, guildID, ch2)
		driveVoiceHandshake(c, mg, guildID, ch2, "sess-sync2", "tok-sync2", "voice-sync2.discord.media", true)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move: %v", err)
		}

		mg.SetOnSendVoiceState(nil)
		harness.UDPs()[1].WaitWrites(t, 2)
		if c.DAVEFactory().TrackedCount() != 1 {
			t.Fatalf("TrackedCount = %d, want 1", c.DAVEFactory().TrackedCount())
		}
		sess, ok := c.Sessions().Get(guildID)
		if !ok {
			t.Fatalf("expected session for guild %s", guildID)
		}
		if snap := sess.Snapshot(); snap.State != voice.StatePlaying || snap.ChannelID != ch2 || snap.FrequencyHz != 550 {
			t.Fatalf("unexpected snapshot after sync move: %+v", snap)
		}
		logs := logBuf.String()
		if !strings.Contains(logs, `"msg":"discord bot voice disconnected for move rejoin"`) {
			t.Fatalf("expected move rejoin disconnect info log, got:\n%s", logs)
		}
		if strings.Contains(logs, `"msg":"discord bot voice disconnected externally"`) {
			t.Fatalf("unexpected external disconnect warning on expected move disconnect:\n%s", logs)
		}
	})

	t.Run("DelayedEchoDoesNotCloseReplacement", func(t *testing.T) {
		var logBuf syncLogBuffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{Logger: logger})
		defer func() {
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			harness.AssertZeroWritesAfterClose(t)
		}()
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(9101)
		ch1 := snowflake.ID(9102)
		ch2 := snowflake.ID(9103)

		joinErr := make(chan error, 1)
		go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
		mg.WaitVoiceState(t, guildID, ch1)
		driveVoiceHandshake(c, mg, guildID, ch1, "sess-del1", "tok-del1", "voice-del1.discord.media", true)
		if err := <-joinErr; err != nil {
			t.Fatalf("Join: %v", err)
		}
		harness.UDPs()[0].WaitWrites(t, 2)

		moveErr := make(chan error, 1)
		go func() { moveErr <- c.Sessions().Move(context.Background(), guildID, ch2) }()

		// oldConn.Close has sent nil and removed itself, but Discord's echo hasn't arrived yet.
		mg.WaitVoiceStateNil(t, guildID)
		waitChan(t, harness.RemovedChs()[0], "old conn removed from VoiceManager")
		if c.VoiceManager().GetConn(guildID) != nil || len(harness.Gateways()) != 1 {
			t.Fatalf("expected nil VoiceManager conn and 1 gateway before delayed ack (conn_present=%t gws=%d)",
				c.VoiceManager().GetConn(guildID) != nil, len(harness.Gateways()))
		}
		select {
		case err := <-moveErr:
			t.Fatalf("Move returned before delayed disconnect echo: %v", err)
		default:
		}

		// Deliver the delayed echo now; replacement connection opens cleanly and stays open.
		dispatchBotVoiceDisconnect(c, mg, guildID)
		mg.WaitVoiceState(t, guildID, ch2)
		driveVoiceHandshake(c, mg, guildID, ch2, "sess-del2", "tok-del2", "voice-del2.discord.media", true)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move after delayed echo: %v", err)
		}

		gws := harness.Gateways()
		if len(gws) != 2 || gws[1].CloseCalls() != 0 {
			t.Fatalf("expected 2 gateways with replacement unclosed, gws=%d close1=%d", len(gws), gws[len(gws)-1].CloseCalls())
		}
		harness.UDPs()[1].WaitWrites(t, 2)
		if c.DAVEFactory().TrackedCount() != 1 {
			t.Fatalf("TrackedCount = %d, want 1", c.DAVEFactory().TrackedCount())
		}
		if strings.Contains(logBuf.String(), `"msg":"discord bot voice disconnected externally"`) {
			t.Fatalf("unexpected external disconnect warning:\n%s", logBuf.String())
		}
	})
}

func TestIntegrationMoveRejoinGenuineExternalDisconnectDuringOpen(t *testing.T) {
	var logBuf syncLogBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	harness := newIntegrationVoiceHarness(0)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{Logger: logger})
	defer func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		harness.AssertZeroWritesAfterClose(t)
	}()
	dispatchReady(t, c, mg)

	guildID := snowflake.ID(9201)
	ch1 := snowflake.ID(9202)
	ch2 := snowflake.ID(9203)
	ch3 := snowflake.ID(9204)

	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
	mg.WaitVoiceState(t, guildID, ch1)
	driveVoiceHandshake(c, mg, guildID, ch1, "sess-ext1", "tok-ext1", "voice-ext1.discord.media", true)
	if err := <-joinErr; err != nil {
		t.Fatalf("Join: %v", err)
	}
	harness.UDPs()[0].WaitWrites(t, 2)

	moveErr := make(chan error, 1)
	go func() { moveErr <- c.Sessions().Move(context.Background(), guildID, ch2) }()
	mg.WaitVoiceStateNil(t, guildID)
	// First nil echo acknowledges old connection teardown.
	dispatchBotVoiceDisconnect(c, mg, guildID)

	// Wait until replacement conn.Open has sent ch2 VoiceStateUpdate and is awaiting handshake.
	mg.WaitVoiceState(t, guildID, ch2)
	// Second nil event during replacement Open is a genuine external disconnect.
	dispatchBotVoiceDisconnect(c, mg, guildID)

	if err := <-moveErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("Move during external disconnect = %v, want context.Canceled", err)
	}
	sess, ok := c.Sessions().Get(guildID)
	if !ok {
		t.Fatalf("expected session retained in Disconnected")
	}
	if snap := sess.Snapshot(); snap.State != voice.StateDisconnected || !errors.Is(snap.LastErr, voice.ErrExternalDisconnect) {
		t.Fatalf("unexpected snapshot after genuine disconnect: %+v", snap)
	}
	if c.DAVEFactory().TrackedCount() != 0 {
		t.Fatalf("TrackedCount after genuine disconnect = %d, want 0", c.DAVEFactory().TrackedCount())
	}
	if !strings.Contains(logBuf.String(), `"msg":"discord bot voice disconnected externally"`) {
		t.Fatalf("expected genuine external disconnect warning in logs:\n%s", logBuf.String())
	}

	// Recovery Join into ch3 succeeds cleanly.
	join3Err := make(chan error, 1)
	go func() { join3Err <- c.Join(context.Background(), guildID, ch3) }()
	mg.WaitVoiceState(t, guildID, ch3)
	driveVoiceHandshake(c, mg, guildID, ch3, "sess-ext3", "tok-ext3", "voice-ext3.discord.media", true)
	if err := <-join3Err; err != nil {
		t.Fatalf("recovery Join after disconnected Move: %v", err)
	}
	harness.UDPs()[2].WaitWrites(t, 2)
}

func TestIntegrationMoveRejoinMissingAckTimeoutAndShutdown(t *testing.T) {
	t.Run("MissingAckTimeout", func(t *testing.T) {
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{
			Manager: voice.ManagerOptions{
				Session: voice.SessionOptions{
					MoveDisconnectTimeout: 40 * time.Millisecond,
				},
			},
		})
		defer func() {
			if err := c.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			harness.AssertZeroWritesAfterClose(t)
		}()
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(9301)
		ch1 := snowflake.ID(9302)
		ch2 := snowflake.ID(9303)
		ch3 := snowflake.ID(9304)

		joinErr := make(chan error, 1)
		go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
		mg.WaitVoiceState(t, guildID, ch1)
		driveVoiceHandshake(c, mg, guildID, ch1, "sess-to1", "tok-to1", "voice-to1.discord.media", true)
		if err := <-joinErr; err != nil {
			t.Fatalf("Join: %v", err)
		}
		harness.UDPs()[0].WaitWrites(t, 2)

		err := c.Sessions().Move(context.Background(), guildID, ch2)
		if !errors.Is(err, voice.ErrMoveDisconnectAckTimeout) {
			t.Fatalf("Move without ack = %v, want ErrMoveDisconnectAckTimeout", err)
		}
		if len(harness.Gateways()) != 1 {
			t.Fatalf("expected no replacement gateway created on ack timeout, got %d", len(harness.Gateways()))
		}
		if c.VoiceManager().GetConn(guildID) != nil || c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("expected clean manager and DAVE state after timeout (conn=%v dave=%d)",
				c.VoiceManager().GetConn(guildID), c.DAVEFactory().TrackedCount())
		}

		// Subsequent Join recovers cleanly.
		join3Err := make(chan error, 1)
		go func() { join3Err <- c.Join(context.Background(), guildID, ch3) }()
		mg.WaitVoiceState(t, guildID, ch3)
		driveVoiceHandshake(c, mg, guildID, ch3, "sess-to3", "tok-to3", "voice-to3.discord.media", true)
		if err := <-join3Err; err != nil {
			t.Fatalf("recovery Join: %v", err)
		}
		harness.UDPs()[1].WaitWrites(t, 2)
	})

	t.Run("ShutdownDuringAckWait", func(t *testing.T) {
		harness := newIntegrationVoiceHarness(0)
		c, mg, _ := newIntegrationClient(t, harness, ClientOptions{
			Manager: voice.ManagerOptions{
				Session: voice.SessionOptions{
					MoveDisconnectTimeout: 2 * time.Second,
				},
			},
		})
		dispatchReady(t, c, mg)

		guildID := snowflake.ID(9401)
		ch1 := snowflake.ID(9402)
		ch2 := snowflake.ID(9403)

		joinErr := make(chan error, 1)
		go func() { joinErr <- c.Join(context.Background(), guildID, ch1) }()
		mg.WaitVoiceState(t, guildID, ch1)
		driveVoiceHandshake(c, mg, guildID, ch1, "sess-sh1", "tok-sh1", "voice-sh1.discord.media", true)
		if err := <-joinErr; err != nil {
			t.Fatalf("Join: %v", err)
		}
		harness.UDPs()[0].WaitWrites(t, 2)

		moveErr := make(chan error, 1)
		go func() { moveErr <- c.Sessions().Move(context.Background(), guildID, ch2) }()
		mg.WaitVoiceStateNil(t, guildID)

		shutErr := make(chan error, 1)
		go func() { shutErr <- c.Shutdown(context.Background()) }()
		if err := <-shutErr; err != nil {
			t.Fatalf("Shutdown during ack wait: %v", err)
		}
		if err := <-moveErr; !errors.Is(err, voice.ErrSessionClosed) {
			t.Fatalf("Move interrupted by Shutdown = %v, want ErrSessionClosed", err)
		}
		if len(harness.Gateways()) != 1 || c.DAVEFactory().TrackedCount() != 0 {
			t.Fatalf("gws=%d dave=%d, want 1 and 0", len(harness.Gateways()), c.DAVEFactory().TrackedCount())
		}
		harness.AssertZeroWritesAfterClose(t)
	})
}

type integrationTrackSource struct {
	prefix byte
	seq    atomic.Uint64
}

func (s *integrationTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	n := s.seq.Add(1)
	return []byte{0xF8, s.prefix, byte(n), byte(n >> 8)}, nil
}

func (s *integrationTrackSource) Close() error { return nil }

type integrationTrackProvider struct {
	prefix byte
}

func (p *integrationTrackProvider) Open(ctx context.Context, _ voice.TrackDescriptor) (audio.TrackSource, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return &integrationTrackSource{prefix: p.prefix}, nil
}

func newIntegrationMultiGuildManagerOptions(t *testing.T) (voice.ManagerOptions, func(snowflake.ID) []voice.PlaybackEvent) {
	t.Helper()
	var obsMu sync.Mutex
	eventsByGuild := make(map[snowflake.ID][]voice.PlaybackEvent)

	opts := voice.ManagerOptions{
		SessionOptionsForGuild: func(guildID snowflake.ID) (voice.SessionOptions, error) {
			pm := observe.NewPlaybackMetrics()
			gid := guildID
			obs := voice.PlaybackObserverFunc(func(_ context.Context, ev voice.PlaybackEvent) {
				obsMu.Lock()
				eventsByGuild[gid] = append(eventsByGuild[gid], ev)
				obsMu.Unlock()
			})
			return voice.SessionOptions{
				MoveStrategy:  config.MoveStrategyRejoin,
				TrackProvider: &integrationTrackProvider{prefix: byte(guildID)},
				Sender:        voice.SenderOptions{FrameInterval: 5 * time.Millisecond},
				Controller: voice.ControllerOptions{
					Observer: obs,
					Metrics:  pm,
				},
				Retirer: voice.RetirerOptions{Metrics: pm},
			}, nil
		},
	}

	snapshotEvents := func(guildID snowflake.ID) []voice.PlaybackEvent {
		obsMu.Lock()
		defer obsMu.Unlock()
		return append([]voice.PlaybackEvent(nil), eventsByGuild[guildID]...)
	}
	return opts, snapshotEvents
}

func joinAndPlayIntegrationGuild(
	t *testing.T,
	c *Client,
	mg *integrationMainGateway,
	guildID, channelID snowflake.ID,
	sessionID, token, endpoint, trackID string,
) (*voice.GuildSession, uint64) {
	t.Helper()
	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background(), guildID, channelID) }()
	mg.WaitVoiceState(t, guildID, channelID)
	driveVoiceHandshake(c, mg, guildID, channelID, sessionID, token, endpoint, true)
	if err := <-joinErr; err != nil {
		t.Fatalf("Join(%s, %s): %v", guildID, channelID, err)
	}
	sess, ok := c.Sessions().Get(guildID)
	if !ok {
		t.Fatalf("expected session for guild %s", guildID)
	}
	if err := sess.Controller().Play(context.Background(), voice.TrackDescriptor{TrackID: trackID}); err != nil {
		t.Fatalf("Play(%s, %s): %v", guildID, trackID, err)
	}
	snap := sess.PlaybackSnapshot()
	if snap.ActiveStreamID == 0 {
		t.Fatalf("expected non-zero ActiveStreamID for guild %s", guildID)
	}
	return sess, snap.ActiveStreamID
}

func TestIntegrationMultiGuildMoveRejoinContinuity(t *testing.T) {
	// MG-9: Prove active playback stream & controller survive DisGo MoveStrategyRejoin across DAVE-backed
	// sessions while unaffected guilds remain isolated and undisturbed.
	harness := newIntegrationVoiceHarness(0)
	mgrOpts, eventsFor := newIntegrationMultiGuildManagerOptions(t)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{Manager: mgrOpts})
	defer func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if got := c.DAVEFactory().TrackedCount(); got != 0 {
			t.Fatalf("TrackedCount after Shutdown = %d, want 0", got)
		}
		harness.AssertZeroWritesAfterClose(t)
	}()
	dispatchReady(t, c, mg)

	const (
		guildA = snowflake.ID(9501)
		chA1   = snowflake.ID(9511)
		chA2   = snowflake.ID(9512)
		guildB = snowflake.ID(9601)
		chB1   = snowflake.ID(9611)
	)

	sessA, streamA := joinAndPlayIntegrationGuild(t, c, mg, guildA, chA1, "sess-mg9-a1", "tok-mg9-a1", "voice-a1.discord.media", "mg9-a-t1")
	ctrlA := sessA.Controller()
	udpA1 := harness.UDPs()[0]
	udpA1.WaitWrites(t, 3)

	sessB, streamB := joinAndPlayIntegrationGuild(t, c, mg, guildB, chB1, "sess-mg9-b1", "tok-mg9-b1", "voice-b1.discord.media", "mg9-b-t1")
	ctrlB := sessB.Controller()
	udpB1 := harness.UDPs()[1]
	udpB1.WaitWrites(t, 3)

	if got := c.DAVEFactory().TrackedCount(); got != 2 {
		t.Fatalf("TrackedCount with 2 active guilds = %d, want 2", got)
	}

	// Move guildA to chA2 using real DisGo MoveStrategyRejoin + disconnect echo.
	moveErr := make(chan error, 1)
	go func() { moveErr <- c.Sessions().Move(context.Background(), guildA, chA2) }()
	mg.WaitVoiceStateNil(t, guildA)
	dispatchBotVoiceDisconnect(c, mg, guildA)
	mg.WaitVoiceState(t, guildA, chA2)
	driveVoiceHandshake(c, mg, guildA, chA2, "sess-mg9-a2", "tok-mg9-a2", "voice-a2.discord.media", true)
	if err := <-moveErr; err != nil {
		t.Fatalf("Move(guildA -> chA2): %v", err)
	}

	if sessA.Controller() != ctrlA {
		t.Fatalf("guildA Controller pointer changed across MoveStrategyRejoin")
	}
	if gotStream := sessA.PlaybackSnapshot().ActiveStreamID; gotStream != streamA {
		t.Fatalf("guildA ActiveStreamID = %d, want continuous %d", gotStream, streamA)
	}
	if snapA := sessA.Snapshot(); snapA.State != voice.StatePlaying || snapA.ChannelID != chA2 {
		t.Fatalf("guildA post-move snapshot = %+v, want StatePlaying in %s", snapA, chA2)
	}

	udps := harness.UDPs()
	if len(udps) != 3 {
		t.Fatalf("expected 3 UDP conns (2 initial + 1 replacement), got %d", len(udps))
	}
	udpA2 := udps[2]
	udpA2.WaitWrites(t, 3)

	// Confirm post-move playback replacement works on the same persistent controller.
	if err := sessA.Controller().Play(context.Background(), voice.TrackDescriptor{TrackID: "mg9-a-t2"}); err != nil {
		t.Fatalf("post-move Play(guildA): %v", err)
	}
	afterPlayWrites, _ := udpA2.Counts()
	udpA2.WaitWrites(t, afterPlayWrites+3)

	// GuildB stayed completely undisturbed throughout GuildA's move and track replacement.
	if sessB.Controller() != ctrlB {
		t.Fatalf("guildB Controller pointer changed during guildA move")
	}
	if gotStreamB := sessB.PlaybackSnapshot().ActiveStreamID; gotStreamB != streamB {
		t.Fatalf("guildB ActiveStreamID = %d, want continuous %d", gotStreamB, streamB)
	}
	if snapB := sessB.Snapshot(); snapB.State != voice.StatePlaying || snapB.ChannelID != chB1 {
		t.Fatalf("guildB snapshot disturbed: %+v", snapB)
	}
	beforeB, _ := udpB1.Counts()
	udpB1.WaitWrites(t, beforeB+3)

	if got := c.DAVEFactory().TrackedCount(); got != 2 {
		t.Fatalf("TrackedCount after MoveStrategyRejoin = %d, want 2", got)
	}
	stats := c.Sessions().PlaybackStats()
	if stats[guildA.String()].TracksStarted != 2 || stats[guildB.String()].TracksStarted != 1 {
		t.Fatalf("unexpected PlaybackStats after MG-9: %+v", stats)
	}
	for _, ev := range eventsFor(guildB) {
		if ev.Track != nil && !strings.HasPrefix(ev.Track.TrackID, "mg9-b-") {
			t.Fatalf("guildB observer leaked guildA track %q", ev.Track.TrackID)
		}
	}
}

func TestIntegrationMultiGuildMoveFailureAndRecoveryIsolation(t *testing.T) {
	// MG-10: Prove dial failure during Move, recovery Join+Play, and external disconnect+rejoin
	// on GuildA leave GuildB's session, controller, transport, and ActiveStreamID isolated.
	harness := newIntegrationVoiceHarness(0)
	mgrOpts, _ := newIntegrationMultiGuildManagerOptions(t)
	c, mg, _ := newIntegrationClient(t, harness, ClientOptions{Manager: mgrOpts})
	defer func() {
		if err := c.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if got := c.DAVEFactory().TrackedCount(); got != 0 {
			t.Fatalf("TrackedCount after Shutdown = %d, want 0", got)
		}
		harness.AssertZeroWritesAfterClose(t)
	}()
	dispatchReady(t, c, mg)

	const (
		guildA = snowflake.ID(9701)
		chA1   = snowflake.ID(9711)
		chA2   = snowflake.ID(9712)
		chA3   = snowflake.ID(9713)
		chA4   = snowflake.ID(9714)
		guildB = snowflake.ID(9801)
		chB1   = snowflake.ID(9811)
	)

	sessA, _ := joinAndPlayIntegrationGuild(t, c, mg, guildA, chA1, "sess-mg10-a1", "tok-mg10-a1", "voice-10a1.discord.media", "mg10-a-t1")
	ctrlA := sessA.Controller()
	harness.UDPs()[0].WaitWrites(t, 3)

	sessB, streamB := joinAndPlayIntegrationGuild(t, c, mg, guildB, chB1, "sess-mg10-b1", "tok-mg10-b1", "voice-10b1.discord.media", "mg10-b-t1")
	ctrlB := sessB.Controller()
	udpB := harness.UDPs()[1]
	udpB.WaitWrites(t, 3)

	// Step 1: Inject dial failure on GuildA's replacement gateway during Move(guildA -> chA2).
	errDial := errors.New("voice gateway dial failed")
	openFailed := make(chan struct{})
	harness.mu.Lock()
	harness.onCreateGW = func(g *fakeVoiceGateway) {
		g.openErr = errDial
		g.openFailedCh = openFailed
	}
	harness.mu.Unlock()

	moveCtx, moveCancel := context.WithCancel(context.Background())
	defer moveCancel()
	moveErr := make(chan error, 1)
	go func() { moveErr <- c.Sessions().Move(moveCtx, guildA, chA2) }()
	mg.WaitVoiceStateNil(t, guildA)
	dispatchBotVoiceDisconnect(c, mg, guildA)
	mg.WaitVoiceState(t, guildA, chA2)
	driveVoiceHandshake(c, mg, guildA, chA2, "sess-mg10-a2", "tok-mg10-a2", "voice-10a2.discord.media", true)
	waitChan(t, openFailed, "guildA replacement gateway Open failure")
	moveCancel()

	if err := <-moveErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("Move(guildA) after dial failure + cancel = %v, want context.Canceled", err)
	}
	harness.mu.Lock()
	harness.onCreateGW = nil
	harness.mu.Unlock()

	if snapA := sessA.Snapshot(); snapA.State != voice.StateDisconnected || !errors.Is(snapA.LastErr, context.Canceled) {
		t.Fatalf("guildA post-dial-fail snapshot = %+v, want StateDisconnected with context.Canceled", snapA)
	}
	if c.VoiceManager().GetConn(guildA) != nil {
		t.Fatalf("expected nil VoiceManager conn for guildA after failed Move")
	}
	if got := c.DAVEFactory().TrackedCount(); got != 1 {
		t.Fatalf("TrackedCount after guildA failed Move = %d, want 1 (guildB only)", got)
	}

	// GuildB remains completely unaffected.
	if sessB.Controller() != ctrlB || sessB.PlaybackSnapshot().ActiveStreamID != streamB || sessB.Snapshot().State != voice.StatePlaying {
		t.Fatalf("guildB disturbed by guildA failed Move")
	}
	beforeB, _ := udpB.Counts()
	udpB.WaitWrites(t, beforeB+3)

	// Step 2: Recover GuildA into chA3 and start fresh playback.
	join3Err := make(chan error, 1)
	go func() { join3Err <- c.Join(context.Background(), guildA, chA3) }()
	mg.WaitVoiceState(t, guildA, chA3)
	driveVoiceHandshake(c, mg, guildA, chA3, "sess-mg10-a3", "tok-mg10-a3", "voice-10a3.discord.media", true)
	if err := <-join3Err; err != nil {
		t.Fatalf("recovery Join(guildA -> chA3): %v", err)
	}
	if sessA.Controller() != ctrlA {
		t.Fatalf("guildA Controller pointer changed on recovery Join")
	}
	if err := sessA.Controller().Play(context.Background(), voice.TrackDescriptor{TrackID: "mg10-a-t3"}); err != nil {
		t.Fatalf("recovery Play(guildA): %v", err)
	}
	udpsAfterRecover := harness.UDPs()
	udpsAfterRecover[len(udpsAfterRecover)-1].WaitWrites(t, 3)
	if got := c.DAVEFactory().TrackedCount(); got != 2 {
		t.Fatalf("TrackedCount after guildA recovery = %d, want 2", got)
	}

	// Step 3: External disconnect on GuildA followed by rejoin into chA4 while GuildB plays undisturbed.
	dispatchBotVoiceDisconnect(c, mg, guildA)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sessA.State() != voice.StateDisconnected {
		timer := time.NewTimer(2 * time.Millisecond)
		<-timer.C
	}
	if snapA := sessA.Snapshot(); snapA.State != voice.StateDisconnected || !errors.Is(snapA.LastErr, voice.ErrExternalDisconnect) {
		t.Fatalf("guildA snapshot after external disconnect = %+v, want StateDisconnected with ErrExternalDisconnect", snapA)
	}
	if got := c.DAVEFactory().TrackedCount(); got != 1 {
		t.Fatalf("TrackedCount after guildA external disconnect = %d, want 1", got)
	}

	// GuildB still untouched.
	if sessB.Controller() != ctrlB || sessB.PlaybackSnapshot().ActiveStreamID != streamB || sessB.Snapshot().State != voice.StatePlaying {
		t.Fatalf("guildB disturbed by guildA external disconnect")
	}
	beforeB2, _ := udpB.Counts()
	udpB.WaitWrites(t, beforeB2+3)

	join4Err := make(chan error, 1)
	go func() { join4Err <- c.Join(context.Background(), guildA, chA4) }()
	mg.WaitVoiceState(t, guildA, chA4)
	driveVoiceHandshake(c, mg, guildA, chA4, "sess-mg10-a4", "tok-mg10-a4", "voice-10a4.discord.media", true)
	if err := <-join4Err; err != nil {
		t.Fatalf("rejoin Join(guildA -> chA4): %v", err)
	}
	if err := sessA.Controller().Play(context.Background(), voice.TrackDescriptor{TrackID: "mg10-a-t4"}); err != nil {
		t.Fatalf("rejoin Play(guildA): %v", err)
	}
	udpsFinal := harness.UDPs()
	udpsFinal[len(udpsFinal)-1].WaitWrites(t, 3)

	if snapA := sessA.Snapshot(); snapA.State != voice.StatePlaying || snapA.ChannelID != chA4 {
		t.Fatalf("guildA final snapshot = %+v, want StatePlaying in %s", snapA, chA4)
	}
	if sessB.Controller() != ctrlB || sessB.PlaybackSnapshot().ActiveStreamID != streamB {
		t.Fatalf("guildB resources replaced during guildA rejoin")
	}
	if got := c.DAVEFactory().TrackedCount(); got != 2 {
		t.Fatalf("TrackedCount final = %d, want 2", got)
	}
	stats := c.Sessions().PlaybackStats()
	if len(stats) != 2 || stats[guildA.String()] != sessA.PlaybackSnapshot().Metrics || stats[guildB.String()] != sessB.PlaybackSnapshot().Metrics {
		t.Fatalf("unexpected multi-guild PlaybackStats: %+v", stats)
	}
	if stats[guildA.String()].TracksStarted != 3 || stats[guildB.String()].TracksStarted != 1 {
		t.Fatalf("unexpected TracksStarted counts: guildA=%d guildB=%d", stats[guildA.String()].TracksStarted, stats[guildB.String()].TracksStarted)
	}
}
