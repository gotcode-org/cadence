// Package discord wires the pinned DisGo bot client, redacted logging, pure-Go
// DAVE factory, and Phase 4 SessionManager event/shutdown lifecycle for the POC.
package discord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/disgoorg/disgo"
	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/gateway"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

// RequiredIntents are the minimal Discord gateway intents required by the voice POC.
const RequiredIntents = gateway.IntentGuilds | gateway.IntentGuildVoiceStates

var (
	// ErrEmptyToken indicates an empty Discord bot token was provided.
	ErrEmptyToken = errors.New("discord bot token is required")
	// ErrClientClosed indicates an operation was attempted after Shutdown began.
	ErrClientClosed = errors.New("discord client closed")
	// ErrClientNotReady indicates Join was attempted before the Discord Ready event completed.
	ErrClientNotReady = errors.New("discord client not ready")
	// ErrNoSessionManager indicates Join was called on a client with a custom VoiceTarget instead of an owned SessionManager.
	ErrNoSessionManager = errors.New("discord client has no owned session manager")
)

// VoiceEventTarget receives routed Discord gateway lifecycle events and shutdown requests.
type VoiceEventTarget interface {
	HandleVoiceStateUpdate(guildID snowflake.ID, channelID *snowflake.ID)
	HandleVoiceServerUpdate(guildID snowflake.ID, endpoint string)
	HandleGatewayReconnect(resumed bool)
	Shutdown(ctx context.Context) error
}

var _ VoiceEventTarget = (*voice.SessionManager)(nil)

// ClientOptions configures a POC Discord client wrapper.
type ClientOptions struct {
	Token        config.Secret
	Logger       *slog.Logger
	DAVE         *dave.Factory
	Manager      voice.ManagerOptions
	WriteTimeout time.Duration
	VoiceTarget  VoiceEventTarget
}

// Client wraps a DisGo *bot.Client with clamped redacted loggers, pure-Go DAVE wiring,
// bot-filtered voice event routing, and ordered shutdown synchronization.
type Client struct {
	raw         *bot.Client
	logger      *slog.Logger
	disgoLogger *slog.Logger
	daveFactory *dave.Factory
	sessions    *voice.SessionManager
	voiceTarget VoiceEventTarget
	listeners   []bot.EventListener
	intents     gateway.Intents

	readyOnce sync.Once
	readyCh   chan struct{}
	closingCh chan struct{}

	mu           sync.Mutex
	readySeen    bool
	readyUserID  snowflake.ID
	closing      bool
	shutdownDone chan struct{}
	shutdownErr  error
	asyncWG      sync.WaitGroup
	openWG       sync.WaitGroup
	nextOpenID   uint64
	openCancels  map[uint64]context.CancelFunc
	joinWG       sync.WaitGroup
	nextJoinID   uint64
	joinCancels  map[uint64]context.CancelFunc

	// Unexported test hooks invoked with c.mu released.
	onWaitShutdown func()
	onWaitReady    func()
}

// NewClient constructs a DisGo bot client wired with RequiredIntents, a pure-Go DAVE
// factory, redacted loggers clamped to at least Info, and a voice.SessionManager.
func NewClient(opts ClientOptions) (*Client, error) {
	return newClient(opts)
}

func newClient(opts ClientOptions, extraBotOpts ...bot.ConfigOpt) (*Client, error) {
	if opts.Token.IsEmpty() {
		return nil, ErrEmptyToken
	}

	rawToken := opts.Token.Value()
	logger := redactPOCLogger(opts.Logger, rawToken)
	disgoLogger := clampDisGoLogger(opts.Logger, rawToken)

	daveFactory := opts.DAVE
	if daveFactory == nil {
		var err error
		daveFactory, err = dave.NewFactory(dave.FactoryOptions{
			Provider:     dave.ProviderDAVEGo,
			Logger:       opts.Logger,
			SecretValues: []string{rawToken},
		})
		if err != nil {
			return nil, fmt.Errorf("create DAVE factory: %w", err)
		}
	}

	botOpts := make([]bot.ConfigOpt, 0, 4+len(extraBotOpts))
	botOpts = append(botOpts,
		bot.WithLogger(disgoLogger),
		bot.WithGatewayConfigOpts(gateway.WithIntents(RequiredIntents)),
		bot.WithVoiceManagerConfigOpts(
			disgovoice.WithDaveSessionCreateFunc(daveFactory.CreateFunc()),
			disgovoice.WithDaveSessionLogger(daveFactory.Logger()),
			disgovoice.WithConnConfigOpts(disgovoice.WithConnEventHandlerFunc(voiceGatewayEventHandler(logger))),
		),
	)
	botOpts = append(botOpts, extraBotOpts...)

	rawClient, err := disgo.New(rawToken, botOpts...)
	if err != nil {
		return nil, fmt.Errorf("create disgo client: %w", err)
	}

	var sessions *voice.SessionManager
	voiceTarget := opts.VoiceTarget
	if voiceTarget == nil {
		connFactory, err := voice.NewDisGoConnFactoryWithDAVE(rawClient.VoiceManager, opts.WriteTimeout, daveFactory)
		if err != nil {
			rawClient.Close(context.Background())
			return nil, fmt.Errorf("create DisGo conn factory: %w", err)
		}
		sessions, err = voice.NewSessionManager(connFactory, opts.Manager)
		if err != nil {
			rawClient.Close(context.Background())
			return nil, fmt.Errorf("create voice session manager: %w", err)
		}
		voiceTarget = sessions
	}

	c := &Client{
		raw:         rawClient,
		logger:      logger,
		disgoLogger: disgoLogger,
		daveFactory: daveFactory,
		sessions:    sessions,
		voiceTarget: voiceTarget,
		intents:     RequiredIntents,
		readyCh:     make(chan struct{}),
		closingCh:   make(chan struct{}),
		openCancels: make(map[uint64]context.CancelFunc),
		joinCancels: make(map[uint64]context.CancelFunc),
	}

	c.listeners = []bot.EventListener{
		bot.NewListenerFunc(c.onReady),
		bot.NewListenerFunc(c.onResumed),
		bot.NewListenerFunc(c.onVoiceServerUpdate),
		bot.NewListenerFunc(c.onGuildVoiceStateUpdate),
	}
	rawClient.AddEventListeners(c.listeners...)
	return c, nil
}

// Open connects the underlying Discord gateway.
//
// Lifecycle invariants:
//   - Open returns ErrClientClosed immediately if Shutdown has already begun.
//   - In-flight Open calls are tracked by openWG and receive a derived context that
//     Shutdown cancels before waiting for OpenGateway to return and before calling raw.Close.
//   - An Open interrupted or overtaken by Shutdown returns ErrClientClosed unless the
//     caller's own ctx was canceled/expired first.
func (c *Client) Open(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrClientClosed
	}
	openCtx, openCancel := context.WithCancel(ctx)
	c.nextOpenID++
	openID := c.nextOpenID
	c.openCancels[openID] = openCancel
	c.openWG.Add(1)
	c.mu.Unlock()

	defer func() {
		openCancel()
		c.mu.Lock()
		delete(c.openCancels, openID)
		c.mu.Unlock()
		c.openWG.Done()
	}()

	c.logger.Info("discord gateway opening")
	err := c.raw.OpenGateway(openCtx)
	if err != nil {
		if ctx.Err() != nil {
			c.logger.Warn("discord gateway open failed", slog.Any("err", err))
			return err
		}
		if errors.Is(err, context.Canceled) && c.isClosing() {
			c.logger.Info("discord gateway open interrupted by shutdown")
			return ErrClientClosed
		}
		c.logger.Warn("discord gateway open failed", slog.Any("err", err))
		return err
	}
	if c.isClosing() {
		c.logger.Info("discord gateway open interrupted by shutdown")
		return ErrClientClosed
	}
	c.logger.Info("discord gateway opened")
	return nil
}

// WaitReady blocks until the initial Discord Ready event is processed, Shutdown begins,
// or ctx is done. If Ready already arrived before Shutdown, WaitReady returns nil.
func (c *Client) WaitReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-c.readyCh:
		return nil
	default:
	}
	select {
	case <-c.closingCh:
		return ErrClientClosed
	default:
	}

	c.mu.Lock()
	onWait := c.onWaitReady
	c.mu.Unlock()
	if onWait != nil {
		onWait()
	}

	select {
	case <-c.readyCh:
		return nil
	case <-c.closingCh:
		select {
		case <-c.readyCh:
			return nil
		default:
			return ErrClientClosed
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// BotUserID returns the authenticated bot user snowflake ID once cached (or ApplicationID).
func (c *Client) BotUserID() snowflake.ID {
	if id := c.raw.ID(); id != 0 {
		return id
	}
	return c.raw.ApplicationID
}

// IsReady reports whether the client has processed Ready with a cached bot user ID
// and has not begun Shutdown.
func (c *Client) IsReady() bool {
	c.mu.Lock()
	ready := c.readySeen && c.readyUserID != 0 && !c.closing
	c.mu.Unlock()
	return ready
}

// Join connects the owned guild session to channelID after verifying the client is open
// and has completed Discord Ready.
//
// Lifecycle invariants:
//   - Pre-Ready calls return ErrClientNotReady; post-Shutdown calls return ErrClientClosed.
//   - Admission (checking closing/ready and calling joinWG.Add(1)) is atomic under c.mu.
//   - Shutdown cancels all admitted Join derived contexts outside c.mu, lets SessionManager
//     tear down any in-progress sessions, and waits on joinWG.Wait() strictly before raw.Close.
//   - Caller ctx cancellation/deadline errors are preserved verbatim; teardown cancellation
//     while caller ctx remains active returns ErrClientClosed.
func (c *Client) Join(ctx context.Context, guildID, channelID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if !c.readySeen || c.readyUserID == 0 {
		c.mu.Unlock()
		return ErrClientNotReady
	}
	if c.sessions == nil {
		c.mu.Unlock()
		return ErrNoSessionManager
	}
	joinCtx, joinCancel := context.WithCancel(ctx)
	c.nextJoinID++
	joinID := c.nextJoinID
	c.joinCancels[joinID] = joinCancel
	c.joinWG.Add(1)
	c.mu.Unlock()

	defer func() {
		joinCancel()
		c.mu.Lock()
		delete(c.joinCancels, joinID)
		c.mu.Unlock()
		c.joinWG.Done()
	}()

	start := time.Now()
	c.logger.Info("voice join started", slog.Int64("guild_id", int64(guildID)), slog.Int64("channel_id", int64(channelID)))

	err := c.sessions.Join(joinCtx, guildID, channelID)
	elapsed := time.Since(start)
	if err != nil {
		outErr := err
		if ctx.Err() == nil && c.isClosing() && (errors.Is(err, voice.ErrManagerClosed) || errors.Is(err, voice.ErrSessionClosed) || errors.Is(err, context.Canceled)) {
			outErr = ErrClientClosed
		}
		c.logger.Warn("voice join failed",
			slog.Int64("guild_id", int64(guildID)),
			slog.Int64("channel_id", int64(channelID)),
			slog.Duration("elapsed", elapsed),
			slog.Any("err", outErr),
		)
		return outErr
	}
	if c.isClosing() {
		c.logger.Warn("voice join failed",
			slog.Int64("guild_id", int64(guildID)),
			slog.Int64("channel_id", int64(channelID)),
			slog.Duration("elapsed", elapsed),
			slog.Any("err", ErrClientClosed),
		)
		return ErrClientClosed
	}
	c.logger.Info("voice join completed",
		slog.Int64("guild_id", int64(guildID)),
		slog.Int64("channel_id", int64(channelID)),
		slog.Duration("elapsed", elapsed),
	)
	return nil
}

// Intents returns the Discord gateway intents configured for this client.
func (c *Client) Intents() gateway.Intents {
	return c.intents
}

// Raw returns the wrapped DisGo *bot.Client.
func (c *Client) Raw() *bot.Client {
	return c.raw
}

// VoiceManager returns DisGo's underlying voice.Manager.
func (c *Client) VoiceManager() disgovoice.Manager {
	return c.raw.VoiceManager
}

// DAVEFactory returns the pure-Go DAVE factory configured for this client.
func (c *Client) DAVEFactory() *dave.Factory {
	return c.daveFactory
}

// Sessions returns the owned voice.SessionManager, or nil if a custom VoiceTarget was injected.
func (c *Client) Sessions() *voice.SessionManager {
	return c.sessions
}

// Shutdown cancels any in-flight Open and Join calls, removes event listeners, shuts down the
// voice session manager before closing DisGo's client/gateway, waits for any in-flight async
// disconnect handlers, tracked Open calls, and admitted Join calls, closes the raw client,
// and awaits tracked DAVE sessions up to ctx. Concurrent and subsequent callers wait for
// completion and receive the same final error.
func (c *Client) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.shutdownDone != nil {
		done := c.shutdownDone
		onWait := c.onWaitShutdown
		c.mu.Unlock()
		if onWait != nil {
			onWait()
		}
		<-done
		c.mu.Lock()
		err := c.shutdownErr
		c.mu.Unlock()
		return err
	}

	done := make(chan struct{})
	c.shutdownDone = done
	c.closing = true
	close(c.closingCh)
	cancels := make([]context.CancelFunc, 0, len(c.openCancels)+len(c.joinCancels))
	for _, cancel := range c.openCancels {
		cancels = append(cancels, cancel)
	}
	for _, cancel := range c.joinCancels {
		cancels = append(cancels, cancel)
	}
	c.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	shutStart := time.Now()
	c.logger.Info("discord client shutdown started", slog.Int("canceled_ops", len(cancels)))

	c.raw.RemoveEventListeners(c.listeners...)

	var errs []error
	if err := c.voiceTarget.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("shutdown voice target: %w", err))
		c.logger.Warn("discord client voice sessions shut down", slog.Bool("had_err", true), slog.Any("err", err))
	} else {
		c.logger.Info("discord client voice sessions shut down", slog.Bool("had_err", false))
	}

	c.asyncWG.Wait()
	c.openWG.Wait()
	c.joinWG.Wait()
	c.raw.Close(ctx)

	if err := c.daveFactory.WaitAllShutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("shutdown DAVE sessions: %w", err))
	}

	err := errors.Join(errs...)
	c.mu.Lock()
	c.shutdownErr = err
	c.mu.Unlock()
	close(done)

	elapsed := time.Since(shutStart)
	if err != nil {
		c.logger.Warn("discord client shutdown completed", slog.Duration("elapsed", elapsed), slog.Any("err", err))
	} else {
		c.logger.Info("discord client shutdown completed", slog.Duration("elapsed", elapsed))
	}
	return err
}

func (c *Client) isClosing() bool {
	select {
	case <-c.closingCh:
		return true
	default:
		return false
	}
}

func (c *Client) onReady(_ *events.Ready) {
	selfID := c.raw.ID()

	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	first := !c.readySeen
	c.readySeen = true
	if selfID != 0 {
		c.readyUserID = selfID
	}
	if first {
		c.readyOnce.Do(func() { close(c.readyCh) })
	}
	c.mu.Unlock()

	if first {
		c.logger.Info("discord gateway ready", slog.Int64("bot_user_id", int64(selfID)))
		return
	}
	c.logger.Info("discord gateway reconnected", slog.Bool("resumed", false), slog.Int64("bot_user_id", int64(selfID)))
	c.voiceTarget.HandleGatewayReconnect(false)
}

func (c *Client) onResumed(_ *events.Resumed) {
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	if closing {
		return
	}
	c.logger.Info("discord gateway reconnected", slog.Bool("resumed", true))
	c.voiceTarget.HandleGatewayReconnect(true)
}

func (c *Client) onVoiceServerUpdate(e *events.VoiceServerUpdate) {
	if e == nil || e.Endpoint == nil || *e.Endpoint == "" {
		return
	}
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	if closing {
		return
	}
	c.logger.Info("discord voice server update",
		slog.Int64("guild_id", int64(e.GuildID)),
		slog.String("endpoint", *e.Endpoint),
	)
	c.voiceTarget.HandleVoiceServerUpdate(e.GuildID, *e.Endpoint)
}

func (c *Client) onGuildVoiceStateUpdate(e *events.GuildVoiceStateUpdate) {
	if e == nil || e.VoiceState.ChannelID != nil {
		return
	}
	botID := c.BotUserID()
	if botID == 0 || e.VoiceState.UserID != botID {
		return
	}
	if c.isClosing() {
		return
	}

	guildID := e.VoiceState.GuildID
	if c.sessions != nil {
		if sess, ok := c.sessions.Get(guildID); ok && sess.TryAckMoveDisconnect() {
			c.logger.Info("discord bot voice disconnected for move rejoin", slog.Int64("guild_id", int64(guildID)))
			return
		}
	}

	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	c.asyncWG.Add(1)
	c.mu.Unlock()

	c.logger.Warn("discord bot voice disconnected externally", slog.Int64("guild_id", int64(guildID)))
	go func() {
		defer c.asyncWG.Done()
		c.voiceTarget.HandleVoiceStateUpdate(guildID, nil)
	}()
}

func redactPOCLogger(base *slog.Logger, token string) *slog.Logger {
	var inner slog.Handler
	if base != nil {
		inner = base.Handler()
	}
	var opts []observe.LogOption
	if token != "" {
		opts = append(opts, observe.WithSecretValues(token))
	}
	return slog.New(observe.NewRedactingHandler(inner, opts...))
}

func voiceGatewayEventHandler(logger *slog.Logger) disgovoice.EventHandlerFunc {
	if logger == nil {
		return nil
	}
	return func(_ disgovoice.Gateway, op disgovoice.Opcode, seq int, data disgovoice.GatewayMessageData) {
		switch d := data.(type) {
		case disgovoice.GatewayMessageDataReady:
			logger.Info("discord voice gateway event",
				slog.String("event", "ready"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Uint64("ssrc", uint64(d.SSRC)),
				slog.Int("modes_count", len(d.Modes)),
			)
		case disgovoice.GatewayMessageDataResumed:
			logger.Info("discord voice gateway event",
				slog.String("event", "resumed"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
			)
		case disgovoice.GatewayMessageDataSessionDescription:
			logger.Info("discord voice gateway event",
				slog.String("event", "session_description"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.String("mode", string(d.Mode)),
				slog.Int("dave_protocol_version", d.DaveProtocolVersion),
				slog.Int("transport_key_bytes", len(d.SecretKey)),
			)
		case disgovoice.GatewayMessageDataClientsConnect:
			logger.Info("discord voice gateway event",
				slog.String("event", "clients_connect"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Int("user_count", len(d.UserIDs)),
			)
		case disgovoice.GatewayMessageDataClientDisconnect:
			logger.Info("discord voice gateway event",
				slog.String("event", "client_disconnect"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Int64("user_id", int64(d.UserID)),
			)
		case disgovoice.GatewayMessageDataDaveProtocolPrepareTransition:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_prepare_transition"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
				slog.Uint64("protocol_version", uint64(d.ProtocolVersion)),
			)
		case disgovoice.GatewayMessageDataDaveProtocolExecuteTransition:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_execute_transition"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
			)
		case disgovoice.GatewayMessageDataDaveProtocolPrepareEpoch:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_prepare_epoch"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Int("epoch", d.Epoch),
				slog.Uint64("protocol_version", uint64(d.ProtocolVersion)),
			)
		case disgovoice.GatewayMessageDataDaveMLSExternalSenderPackage:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_mls_external_sender"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Int("payload_bytes", len(d)),
			)
		case disgovoice.GatewayMessageDataDaveMLSProposals:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_mls_proposals"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.String("op_type", daveProposalOpType(d)),
				slog.Int("payload_bytes", len(d)),
			)
		case disgovoice.GatewayMessageDataDaveMLSAnnounceCommitTransition:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_mls_announce_commit"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
				slog.Int("commit_bytes", len(d.CommitMessage)),
			)
		case disgovoice.GatewayMessageDataDaveMLSWelcome:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_mls_welcome"),
				slog.Int("op", int(op)),
				slog.Int("seq", seq),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
				slog.Int("welcome_bytes", len(d.WelcomeMessage)),
			)
		}
	}
}

func daveProposalOpType(payload []byte) string {
	if len(payload) == 0 {
		return "empty"
	}
	switch payload[0] {
	case 0:
		return "append"
	case 1:
		return "revoke"
	default:
		return "unknown"
	}
}

func clampDisGoLogger(base *slog.Logger, token string) *slog.Logger {
	var inner slog.Handler
	if base != nil {
		inner = base.Handler()
	}
	opts := []observe.LogOption{
		observe.WithMinLevel(slog.LevelInfo),
	}
	if token != "" {
		opts = append(opts, observe.WithSecretValues(token))
	}
	return slog.New(observe.NewRedactingHandler(inner, opts...))
}
