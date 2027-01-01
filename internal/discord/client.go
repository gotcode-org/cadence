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

// Package discord manages Cadence's Discord gateway client lifecycle, readiness
// tracking, redacted logging, and bounded shutdown.
package discord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/disgoorg/disgo"
	"github.com/disgoorg/disgo/bot"
	"github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/rest"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/dave"
	"gotcode.org/gotcode/cadence/internal/observe"
	"gotcode.org/gotcode/cadence/internal/voice"
)

// RequiredIntents are the minimal Discord gateway intents required for gateway
// and voice-state operation.
const RequiredIntents = gateway.IntentGuilds | gateway.IntentGuildVoiceStates

// CommandIntents adds guild-message and message-content intents required when
// minimal prefix playback commands (!play / !stop) are enabled.
const CommandIntents = RequiredIntents | gateway.IntentGuildMessages | gateway.IntentMessageContent

var (
	// ErrEmptyToken indicates that an empty Discord bot token was provided.
	ErrEmptyToken = errors.New("discord: bot token is required")
	// ErrClientClosed indicates that an operation was attempted after Shutdown began.
	ErrClientClosed = errors.New("discord: client closed")
	// ErrClientNotReady indicates a voice operation was attempted before initial Ready completed.
	ErrClientNotReady = errors.New("discord: client not ready")
	// ErrGatewayClosed indicates that the gateway closed fatally and cannot reconnect.
	ErrGatewayClosed = errors.New("discord: gateway closed")
	// ErrShutdownTimeout indicates that gateway shutdown exceeded the caller deadline.
	ErrShutdownTimeout = errors.New("discord: shutdown timed out")
)

// GuildSettings holds per-guild runtime configuration independent of storage internals.
type GuildSettings struct {
	DefaultVolume       *int
	EmptyChannelGraceMs *int64
	UpdatedAt           time.Time
}

// GuildSettingsStore provides bounded access to per-guild persistent settings.
type GuildSettingsStore interface {
	GetGuildSettings(ctx context.Context, guildID string) (settings GuildSettings, found bool, err error)
	SetEmptyChannelGraceMs(ctx context.Context, guildID string, graceMs *int64) (GuildSettings, error)
}

// ======================================================================================
// ClientOptions
// ======================================================================================
// ClientOptions configures a Discord gateway and voice Client.
type ClientOptions struct {
	IdentityID                         string
	Token                              config.Secret
	Logger                             *slog.Logger
	Metrics                            *observe.Metrics
	DAVE                               *dave.Factory
	Voice                              voice.ManagerOptions
	Gateway                            gateway.Gateway
	VoiceConnFactory                   voice.ConnFactory
	MediaRootDir                       string
	FFmpegPath                         string
	FFprobePath                        string
	YTDLPPath                          string
	EmptyChannelGracePeriod            time.Duration
	TrackOpenTimeout                   time.Duration
	YouTubeTrackOpenTimeout            time.Duration
	GuildSettings                      GuildSettingsStore
	GuildLock                          func(guildID snowflake.ID) func()
	DisableMetricsCallbacks            bool
	OnExternalDisconnect               func(guildID snowflake.ID)
	OnExternalDisconnectCleanupPending func(guildID snowflake.ID)
	CommandHandler                     func(source *Client, e *events.GuildMessageCreate)
	InteractionHandler                 func(source *Client, e *events.ApplicationCommandInteractionCreate)
	SessionThreadREST                  SessionThreadREST
}

// ======================================================================================
// Client
// ======================================================================================
// Client wraps a DisGo *bot.Client with redacted logging, gateway readiness tracking,
// per-guild voice session management, DAVE factory ownership, and bounded shutdown.
type Client struct {
	identityID                         string
	raw                                *bot.Client
	logger                             *slog.Logger
	metrics                            *observe.Metrics
	daveFactory                        *dave.Factory
	sessions                           *voice.SessionManager
	listeners                          []bot.EventListener
	intents                            gateway.Intents
	commands                           *commandHandler
	playback                           *PlaybackManager
	sessionThreads                     *SessionThreadManager
	commandHandler                     func(source *Client, e *events.GuildMessageCreate)
	interactionHandler                 func(source *Client, e *events.ApplicationCommandInteractionCreate)
	onExternalDisconnect               func(guildID snowflake.ID)
	onExternalDisconnectCleanupPending func(guildID snowflake.ID)
	registerCommandsFn                 func(ctx context.Context) error
	emptyChannelGracePeriod            time.Duration
	guildSettings                      GuildSettingsStore
	guildLock                          func(guildID snowflake.ID) func()
	lookupMemberBotFn                  func(ctx context.Context, guildID, userID snowflake.ID) (bool, error)
	createMessageFn                    func(ctx context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) error
	botUsers                           *botUserCache

	readyOnce sync.Once
	readyCh   chan struct{}
	closingCh chan struct{}

	mu                 sync.Mutex
	readySeen          bool
	readyUserID        snowflake.ID
	closing            bool
	closeErr           error
	shutdownDone       chan struct{}
	shutdownErr        error
	asyncWG            sync.WaitGroup
	openWG             sync.WaitGroup
	nextOpenID         uint64
	openCancels        map[uint64]context.CancelFunc
	joinWG             sync.WaitGroup
	nextJoinID         uint64
	joinCancels        map[uint64]context.CancelFunc
	cleanupSessions    map[snowflake.ID]*voice.GuildSession
	emptyTimers        map[snowflake.ID]*emptyChannelTimer
	nextTimerGen       uint64
	resolvingMembers   map[snowflake.ID]struct{}
	lastSettingsErrLog map[snowflake.ID]time.Time
}

const (
	botUserCacheCapacity     = 4096
	unknownMemberLookupLimit = 16
	unknownMemberLookupWait  = 2 * time.Second
	guildSettingsLookupWait  = 500 * time.Millisecond
	settingsErrLogInterval   = 60 * time.Second
)

type emptyChannelTimer struct {
	channelID snowflake.ID
	grace     time.Duration
	gen       uint64
	timer     *time.Timer
}

type botUserCache struct {
	mu   sync.Mutex
	ring []snowflake.ID
	idx  int
	m    map[snowflake.ID]bool
}

func newBotUserCache(capacity int) *botUserCache {
	if capacity <= 0 {
		capacity = botUserCacheCapacity
	}
	return &botUserCache{
		ring: make([]snowflake.ID, capacity),
		m:    make(map[snowflake.ID]bool, capacity),
	}
}

func (c *botUserCache) Get(userID snowflake.ID) (bool, bool) {
	if c == nil || userID == 0 {
		return false, false
	}
	c.mu.Lock()
	isBot, ok := c.m[userID]
	c.mu.Unlock()
	return isBot, ok
}

func (c *botUserCache) Set(userID snowflake.ID, isBot bool) {
	if c == nil || userID == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.m[userID]; exists {
		c.m[userID] = isBot
		return
	}
	if len(c.m) >= len(c.ring) {
		if old := c.ring[c.idx]; old != 0 {
			delete(c.m, old)
		}
	}
	c.ring[c.idx] = userID
	c.idx = (c.idx + 1) % len(c.ring)
	c.m[userID] = isBot
}

// ======================================================================================
// NewClient
// ======================================================================================
// NewClient constructs a DisGo bot client configured with minimal intents, redacted
// Info-clamped DisGo logging, and gateway lifecycle listeners.
func NewClient(opts ClientOptions) (*Client, error) {
	if opts.Token.IsEmpty() {
		return nil, ErrEmptyToken
	}

	rawToken := opts.Token.Value()
	logger := redactLogger(opts.Logger, rawToken)
	disgoLogger := clampDisGoLogger(opts.Logger, rawToken)
	if id := stringsTrimSpace(opts.IdentityID); id != "" {
		logger = logger.With(slog.String("identity_id", id))
		disgoLogger = disgoLogger.With(slog.String("identity_id", id))
	}

	daveFactory := opts.DAVE
	if daveFactory == nil {
		var err error
		daveFactory, err = dave.NewFactory(dave.FactoryOptions{
			Provider: dave.ProviderDAVEGo,
			Logger:   opts.Logger,
		})
		if err != nil {
			return nil, fmt.Errorf("create DAVE factory: %w", err)
		}
	}

	intents := RequiredIntents
	mediaRoot := stringsTrimSpace(opts.MediaRootDir)
	commandsEnabled := mediaRoot != "" || opts.CommandHandler != nil
	if commandsEnabled {
		intents = CommandIntents
	}

	if opts.EmptyChannelGracePeriod < 0 {
		return nil, fmt.Errorf("empty channel grace period must be non-negative: %s", opts.EmptyChannelGracePeriod)
	}
	guildLock := opts.GuildLock
	if guildLock == nil {
		guildLock = newGuildLockTable().Lock
	}

	c := &Client{
		identityID:                         stringsTrimSpace(opts.IdentityID),
		logger:                             logger,
		metrics:                            opts.Metrics,
		daveFactory:                        daveFactory,
		intents:                            intents,
		commandHandler:                     opts.CommandHandler,
		interactionHandler:                 opts.InteractionHandler,
		onExternalDisconnect:               opts.OnExternalDisconnect,
		onExternalDisconnectCleanupPending: opts.OnExternalDisconnectCleanupPending,
		emptyChannelGracePeriod:            opts.EmptyChannelGracePeriod,
		guildSettings:                      opts.GuildSettings,
		guildLock:                          guildLock,
		botUsers:                           newBotUserCache(botUserCacheCapacity),
		readyCh:                            make(chan struct{}),
		closingCh:                          make(chan struct{}),
		openCancels:                        make(map[uint64]context.CancelFunc),
		joinCancels:                        make(map[uint64]context.CancelFunc),
		cleanupSessions:                    make(map[snowflake.ID]*voice.GuildSession),
		emptyTimers:                        make(map[snowflake.ID]*emptyChannelTimer),
		resolvingMembers:                   make(map[snowflake.ID]struct{}),
		lastSettingsErrLog:                 make(map[snowflake.ID]time.Time),
	}

	botOpts := make([]bot.ConfigOpt, 0, 6)
	botOpts = append(botOpts,
		bot.WithLogger(disgoLogger),
		bot.WithGatewayCloseHandler(c.onGatewayClosed),
		bot.WithVoiceManagerConfigOpts(
			disgovoice.WithDaveSessionCreateFunc(daveFactory.CreateFunc()),
			disgovoice.WithDaveSessionLogger(disgoLogger),
			disgovoice.WithConnConfigOpts(
				disgovoice.WithConnEventHandlerFunc(voiceGatewayEventHandler(logger)),
			),
		),
	)
	if commandsEnabled {
		botOpts = append(botOpts, bot.WithCacheConfigOpts(
			cache.WithCaches(cache.FlagVoiceStates|cache.FlagChannels|cache.FlagGuilds|cache.FlagRoles),
		))
	} else if opts.EmptyChannelGracePeriod > 0 || opts.GuildSettings != nil {
		botOpts = append(botOpts, bot.WithCacheConfigOpts(
			cache.WithCaches(cache.FlagVoiceStates),
		))
	}
	if opts.Gateway != nil {
		botOpts = append(botOpts, bot.WithGateway(opts.Gateway))
	} else {
		botOpts = append(botOpts, bot.WithGatewayConfigOpts(
			gateway.WithIntents(intents),
			gateway.WithCloseObserver(c.onGatewayCloseObserved),
		))
	}

	rawClient, err := disgo.New(rawToken, botOpts...)
	if err != nil {
		return nil, fmt.Errorf("create disgo client: %w", err)
	}
	c.raw = rawClient
	c.lookupMemberBotFn = func(ctx context.Context, guildID, userID snowflake.ID) (bool, error) {
		member, err := rawClient.Rest.GetMember(guildID, userID, rest.WithCtx(ctx))
		if err != nil {
			return false, err
		}
		return member.User.Bot, nil
	}
	c.createMessageFn = func(ctx context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) error {
		if c.raw == nil || c.raw.Rest == nil {
			return ErrClientClosed
		}
		_, err := c.raw.Rest.CreateMessage(channelID, msg, rest.WithCtx(ctx))
		return err
	}

	connFactory := opts.VoiceConnFactory
	if connFactory == nil {
		connFactory, err = voice.NewDisGoConnFactory(rawClient.VoiceManager, daveFactory)
		if err != nil {
			rawClient.Close(context.Background())
			return nil, fmt.Errorf("create DisGo voice conn factory: %w", err)
		}
	}
	voiceOpts := opts.Voice
	if voiceOpts.Session.Logger == nil && voiceOpts.SessionOptionsForGuild == nil {
		voiceOpts.Session.Logger = logger
	}
	onTrackEnded := func(guildID snowflake.ID, trackID uint64, reason voice.TrackEndReason, err error) {
		if c.playback != nil {
			c.playback.OnTrackEnded(guildID, trackID, reason, err)
		}
	}
	onFirstFrame := func(guildID snowflake.ID, trackID uint64, sourceGen uint64) {
		if c.playback != nil {
			c.playback.OnTrackStarted(guildID, trackID, sourceGen)
		}
	}
	if voiceOpts.SessionOptionsForGuild != nil {
		origFactory := voiceOpts.SessionOptionsForGuild
		voiceOpts.SessionOptionsForGuild = func(guildID snowflake.ID) (voice.SessionOptions, error) {
			so, err := origFactory(guildID)
			if err != nil {
				return so, err
			}
			if so.OnTrackEnded == nil {
				so.OnTrackEnded = onTrackEnded
			}
			if so.OnFirstFrame == nil {
				so.OnFirstFrame = onFirstFrame
			}
			return so, nil
		}
	} else {
		if voiceOpts.Session.OnTrackEnded == nil {
			voiceOpts.Session.OnTrackEnded = onTrackEnded
		}
		if voiceOpts.Session.OnFirstFrame == nil {
			voiceOpts.Session.OnFirstFrame = onFirstFrame
		}
	}
	sessions, err := voice.NewSessionManager(connFactory, voiceOpts)
	if err != nil {
		rawClient.Close(context.Background())
		return nil, fmt.Errorf("create voice session manager: %w", err)
	}
	c.sessions = sessions

	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice:              &clientVoiceTarget{client: c},
		OpenTrack:          MediaTrackOpener(opts.FFmpegPath, audio.YouTubeOptions{YTDLPPath: opts.YTDLPPath}),
		OpenTimeout:        opts.TrackOpenTimeout,
		YouTubeOpenTimeout: opts.YouTubeTrackOpenTimeout,
		Logger:             logger,
		OnStateChanged: func(ev PlaybackStateEvent) {
			if c.sessionThreads != nil {
				c.sessionThreads.NotifyEvent(ev)
			}
		},
	})
	if err != nil {
		_ = sessions.Shutdown(context.Background())
		rawClient.Close(context.Background())
		return nil, fmt.Errorf("create playback manager: %w", err)
	}
	c.playback = pb

	threadREST := opts.SessionThreadREST
	if threadREST == nil && rawClient != nil {
		threadREST = newDisgoSessionThreadREST(rawClient.Rest)
	}
	c.sessionThreads = NewSessionThreadManager(SessionThreadOptions{
		IdentityID: c.identityID,
		REST:       threadREST,
		SnapshotFn: func(guildID snowflake.ID) PlaybackSnapshot {
			return c.playback.Snapshot(guildID)
		},
		AckSkipsFn: func(guildID snowflake.ID, upToTrackID uint64) {
			c.playback.AckSkips(guildID, upToTrackID)
		},
		AckStopsFn: func(guildID snowflake.ID, upToTrackID uint64) {
			c.playback.AckStops(guildID, upToTrackID)
		},
		ContextFn: func(guildID snowflake.ID) PlaybackContext {
			pctx := PlaybackContext{GuildID: guildID, IdentityID: c.identityID}
			if c.sessions != nil {
				if sess, ok := c.sessions.Get(guildID); ok {
					ch := sess.ChannelID()
					pctx.ChannelID = ch
					pctx.ChannelName = c.ChannelName(ch)
				}
			}
			return pctx
		},
		Logger: logger,
	})

	c.listeners = []bot.EventListener{
		bot.NewListenerFunc(c.onReady),
		bot.NewListenerFunc(c.onResumed),
		bot.NewListenerFunc(c.onVoiceServerUpdate),
		bot.NewListenerFunc(c.onGuildVoiceStateUpdate),
	}
	if opts.CommandHandler != nil {
		c.listeners = append(c.listeners, bot.NewListenerFunc(c.onGuildMessageCreate))
	} else if mediaRoot != "" {
		c.commands = newCommandHandler(c, mediaRoot, opts.FFmpegPath)
		c.listeners = append(c.listeners, bot.NewListenerFunc(c.onGuildMessageCreate))
		logger.Info("discord playback commands enabled (!join, !leave, !play, !stop); ensure MESSAGE CONTENT INTENT is enabled",
			slog.String("media_root_dir", mediaRoot),
		)
	}
	if opts.InteractionHandler != nil {
		c.listeners = append(c.listeners, bot.NewListenerFunc(c.onInteractionCreate))
	}
	rawClient.AddEventListeners(c.listeners...)

	if opts.Metrics != nil && !opts.DisableMetricsCallbacks {
		opts.Metrics.SetGatewayStatusChecks(c.IsReady, c.Latency)
		opts.Metrics.SetVoiceSessionsCheck(c.activeVoiceSessions)
	}

	return c, nil
}

// ======================================================================================
// Client.Open
// ======================================================================================
// Open connects the underlying DisGo gateway, blocking until initial handshake
// completes, ctx expires, or Shutdown interrupts it.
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

// ======================================================================================
// Client.WaitReady
// ======================================================================================
// WaitReady blocks until the initial Ready listener completes, the gateway closes
// fatally, Shutdown begins, or ctx is done.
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
	case <-c.readyCh:
		return nil
	case <-c.closingCh:
		c.mu.Lock()
		closeErr := c.closeErr
		closing := c.closing
		c.mu.Unlock()
		if closeErr != nil && !closing {
			return fmt.Errorf("%w: %w", ErrGatewayClosed, closeErr)
		}
		return ErrClientClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ======================================================================================
// Client.ReadyStatus
// ======================================================================================
// ReadyStatus reports whether the Discord gateway is currently ready and provides
// a human-readable status reason suitable for /readyz.
func (c *Client) ReadyStatus() (bool, string) {
	c.mu.Lock()
	closing := c.closing
	closeErr := c.closeErr
	readySeen := c.readySeen
	readyUserID := c.readyUserID
	c.mu.Unlock()

	if closing {
		return false, "shutting down"
	}
	if closeErr != nil {
		return false, "gateway closed"
	}
	if !readySeen || readyUserID == 0 {
		return false, "connecting to discord"
	}
	if c.raw == nil || c.raw.Gateway == nil || c.raw.Gateway.Status() != gateway.StatusReady {
		return false, "gateway reconnecting"
	}
	return true, "ready"
}

// ======================================================================================
// Client.IsReady
// ======================================================================================
// IsReady reports whether ReadyStatus is currently true.
func (c *Client) IsReady() bool {
	ready, _ := c.ReadyStatus()
	return ready
}

// ======================================================================================
// Client.Latency
// ======================================================================================
// Latency returns the current DisGo gateway heartbeat latency, or 0 if unavailable.
func (c *Client) Latency() time.Duration {
	if c.raw == nil || c.raw.Gateway == nil {
		return 0
	}
	return c.raw.Gateway.Latency()
}

// ======================================================================================
// Client.BotUserID
// ======================================================================================
// BotUserID returns the authenticated bot user snowflake ID once cached.
func (c *Client) BotUserID() snowflake.ID {
	if c.raw != nil {
		if id := c.raw.ID(); id != 0 {
			return id
		}
	}
	c.mu.Lock()
	id := c.readyUserID
	c.mu.Unlock()
	if id != 0 {
		return id
	}
	if c.raw != nil {
		return c.raw.ApplicationID
	}
	return 0
}

// ======================================================================================
// Client.Intents
// ======================================================================================
// Intents returns the Discord gateway intents configured on this client.
func (c *Client) Intents() gateway.Intents {
	return c.intents
}

// ======================================================================================
// Client.Raw
// ======================================================================================
// Raw returns the underlying DisGo *bot.Client.
func (c *Client) Raw() *bot.Client {
	return c.raw
}

// ======================================================================================
// Client.Sessions
// ======================================================================================
// Sessions returns the owned per-guild voice.SessionManager.
func (c *Client) Sessions() *voice.SessionManager {
	return c.sessions
}

// ======================================================================================
// Client.DAVEFactory
// ======================================================================================
// DAVEFactory returns the pure-Go DAVE session factory owned by this client.
func (c *Client) DAVEFactory() *dave.Factory {
	return c.daveFactory
}

// ======================================================================================
// Client.Join
// ======================================================================================
// Join connects the guild's voice session to channelID after initial Ready completes.
// Join does not wait for DAVE E2EE readiness by default.
func (c *Client) Join(ctx context.Context, guildID, channelID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	opCtx, done, err := c.admitVoiceOp(ctx)
	if err != nil {
		c.metrics.RecordVoiceOperation("join", "error")
		return err
	}
	defer done()

	err = c.sessions.Join(opCtx, guildID, channelID)
	if err != nil {
		outErr := err
		if ctx.Err() == nil && c.isClosing() && (errors.Is(err, voice.ErrManagerClosed) || errors.Is(err, voice.ErrSessionClosed) || errors.Is(err, context.Canceled)) {
			outErr = ErrClientClosed
		}
		c.metrics.RecordVoiceOperation("join", "error")
		return outErr
	}
	if c.isClosing() {
		c.metrics.RecordVoiceOperation("join", "error")
		return ErrClientClosed
	}
	c.metrics.RecordVoiceOperation("join", "ok")
	c.evaluateEmptyChannel(guildID)
	return nil
}

// ======================================================================================
// Client.Move
// ======================================================================================
// Move transitions an active guild voice session to targetChannelID using rejoin
// synchronization. Move does not wait for DAVE E2EE readiness by default.
func (c *Client) Move(ctx context.Context, guildID, targetChannelID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	opCtx, done, err := c.admitVoiceOp(ctx)
	if err != nil {
		c.metrics.RecordVoiceOperation("move", "error")
		return err
	}
	defer done()

	err = c.sessions.Move(opCtx, guildID, targetChannelID)
	if err != nil {
		outErr := err
		if ctx.Err() == nil && c.isClosing() && (errors.Is(err, voice.ErrManagerClosed) || errors.Is(err, voice.ErrSessionClosed) || errors.Is(err, context.Canceled)) {
			outErr = ErrClientClosed
		}
		c.metrics.RecordVoiceOperation("move", "error")
		return outErr
	}
	c.metrics.RecordVoiceOperation("move", "ok")
	c.metrics.RecordVoiceDisconnect("move")
	c.archiveSessionThread(opCtx, guildID)
	c.evaluateEmptyChannel(guildID)
	return nil
}

// ======================================================================================
// Client.Leave
// ======================================================================================
// Leave disconnects an active guild voice session while preserving the bounded
// disconnect-echo barrier.
func (c *Client) Leave(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	wasActive := false
	if sess, ok := c.sessions.Get(guildID); ok {
		wasActive = isSessionStateActive(sess.State())
	}

	err := c.sessions.Leave(ctx, guildID)
	if err != nil {
		c.metrics.RecordVoiceOperation("leave", "error")
		return err
	}
	c.metrics.RecordVoiceOperation("leave", "ok")
	if wasActive {
		c.metrics.RecordVoiceDisconnect("explicit")
	}
	c.archiveSessionThread(ctx, guildID)
	return nil
}

func (c *Client) archiveSessionThread(ctx context.Context, guildID snowflake.ID) {
	if c == nil || c.sessionThreads == nil || guildID == 0 {
		return
	}
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	archCtx, cancel := context.WithTimeout(ctx, defaultSessionArchiveTimeout)
	defer cancel()
	_ = c.sessionThreads.ArchiveSession(archCtx, guildID)
}

// ======================================================================================
// Client.SetSource
// ======================================================================================
// SetSource transfers ownership of src to the guild's active voice session.
func (c *Client) SetSource(ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.isClosing() {
		return ErrClientClosed
	}
	if c.sessions == nil {
		return voice.ErrSessionNotFound
	}
	sess, ok := c.sessions.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", voice.ErrSessionNotFound, guildID)
	}
	return sess.SetSource(ctx, src)
}

// ======================================================================================
// Client.ClearSource
// ======================================================================================
// ClearSource stops and closes the active TrackSource on the guild's voice session.
func (c *Client) ClearSource(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.isClosing() {
		return ErrClientClosed
	}
	if c.sessions == nil {
		return voice.ErrSessionNotFound
	}
	sess, ok := c.sessions.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", voice.ErrSessionNotFound, guildID)
	}
	return sess.ClearSource(ctx)
}

func (c *Client) admitVoiceOp(ctx context.Context) (context.Context, func(), error) {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return nil, nil, ErrClientClosed
	}
	if !c.readySeen || c.readyUserID == 0 {
		c.mu.Unlock()
		return nil, nil, ErrClientNotReady
	}
	opCtx, opCancel := context.WithCancel(ctx)
	c.nextJoinID++
	opID := c.nextJoinID
	c.joinCancels[opID] = opCancel
	c.joinWG.Add(1)
	c.mu.Unlock()

	done := func() {
		opCancel()
		c.mu.Lock()
		delete(c.joinCancels, opID)
		c.mu.Unlock()
		c.joinWG.Done()
	}
	return opCtx, done, nil
}

// ActiveVoiceSessions returns the count of active voice sessions owned by this client.
func (c *Client) ActiveVoiceSessions() int {
	return c.activeVoiceSessions()
}

// IdentityID returns the configured identity identifier for this client, if any.
func (c *Client) IdentityID() string {
	return c.identityID
}

// VoiceState returns the cached voice state for userID in guildID.
func (c *Client) VoiceState(guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
	if c == nil || c.raw == nil {
		return disgodiscord.VoiceState{}, false
	}
	return c.raw.Caches.VoiceState(guildID, userID)
}

// ChannelName returns the cached voice/stage channel name formatted as "#name",
// or "#<id>" when the channel is unavailable or unnamed in the cache.
func (c *Client) ChannelName(channelID snowflake.ID) string {
	if channelID == 0 {
		return ""
	}
	if c != nil && c.raw != nil {
		if ch, ok := c.raw.Caches.GuildAudioChannel(channelID); ok {
			if name := strings.TrimSpace(ch.Name()); name != "" {
				return "#" + name
			}
		}
	}
	return fmt.Sprintf("#%d", channelID)
}

// Reply sends a text message to channelID using this client's REST client
// with mention parsing explicitly disabled.
func (c *Client) Reply(ctx context.Context, channelID snowflake.ID, content string) {
	if c == nil || channelID == 0 {
		return
	}
	msg := disgodiscord.MessageCreate{
		Content:         content,
		AllowedMentions: disabledAllowedMentions(),
	}
	if err := c.sendMessageCreate(ctx, channelID, msg); err != nil && c.logger != nil {
		c.logger.Warn("failed to send command reply",
			slog.Uint64("channel_id", uint64(channelID)),
			slog.Any("err", err),
		)
	}
}

// ReplyPresentation renders and sends p to channelID, falling back to plain text
// only when Discord definitively rejects the embed payload.
func (c *Client) ReplyPresentation(ctx context.Context, channelID snowflake.ID, p ResponsePresentation) {
	if c == nil || channelID == 0 {
		return
	}
	msg := RenderDiscordMessage(p, false)
	if msg.AllowedMentions == nil {
		msg.AllowedMentions = disabledAllowedMentions()
	}
	err := c.sendMessageCreate(ctx, channelID, msg)
	if err == nil {
		return
	}
	if len(msg.Embeds) > 0 && isDefinitiveEmbedRejection(err) {
		if c.logger != nil {
			c.logger.Warn("discord rejected embed reply; falling back to plain text",
				slog.Uint64("channel_id", uint64(channelID)),
				slog.Any("err", err),
			)
		}
		fallback := disgodiscord.MessageCreate{
			Content:         RenderPlainText(p),
			AllowedMentions: disabledAllowedMentions(),
		}
		if fbErr := c.sendMessageCreate(ctx, channelID, fallback); fbErr == nil {
			return
		} else {
			err = fbErr
		}
	}
	if c.logger != nil {
		c.logger.Warn("failed to send command reply",
			slog.Uint64("channel_id", uint64(channelID)),
			slog.Any("err", err),
		)
	}
}

func (c *Client) sendMessageCreate(ctx context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) error {
	if c.createMessageFn != nil {
		return c.createMessageFn(ctx, channelID, msg)
	}
	if c.raw == nil || c.raw.Rest == nil {
		return ErrClientClosed
	}
	_, err := c.raw.Rest.CreateMessage(channelID, msg, rest.WithCtx(ctx))
	return err
}

func (c *Client) activeVoiceSessions() int {
	if c.sessions == nil {
		return 0
	}
	count := 0
	for _, snap := range c.sessions.Status() {
		if isSessionStateActive(snap.State) {
			count++
		}
	}
	return count
}

func isSessionStateActive(st voice.SessionState) bool {
	return st == voice.StateConnected || st == voice.StateConnecting || st == voice.StateMoving
}

// ======================================================================================
// Client.Shutdown
// ======================================================================================
// Shutdown cancels any in-flight Open call, removes event listeners, and closes the
// DisGo client within ctx. Concurrent and repeated calls wait for the same outcome.
func (c *Client) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.shutdownDone != nil {
		done := c.shutdownDone
		c.mu.Unlock()
		select {
		case <-done:
			c.mu.Lock()
			err := c.shutdownErr
			c.mu.Unlock()
			return err
		case <-ctx.Done():
			return errors.Join(ErrShutdownTimeout, ctx.Err())
		}
	}

	done := make(chan struct{})
	c.shutdownDone = done
	c.closing = true
	c.closeSignalChannelLocked()
	for guildID, entry := range c.emptyTimers {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		delete(c.emptyTimers, guildID)
	}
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

	start := time.Now()
	c.logger.Info("discord client shutdown started", slog.Int("canceled_ops", len(cancels)))

	c.raw.RemoveEventListeners(c.listeners...)

	var errs []error

	if c.playback != nil {
		if err := c.playback.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown playback: %w", err))
		}
	}

	if c.sessions != nil {
		active := c.activeVoiceSessions()
		for i := 0; i < active; i++ {
			c.metrics.RecordVoiceDisconnect("shutdown")
		}
		sessCtx := ctx
		var sessCancel context.CancelFunc
		if sessCtx.Err() != nil {
			sessCtx, sessCancel = context.WithTimeout(context.Background(), 2*time.Second)
		}
		if err := c.sessions.Shutdown(sessCtx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown voice sessions: %w", err))
		}
		if sessCancel != nil {
			sessCancel()
		}
	}

	waitWG := func(name string, wg *sync.WaitGroup) {
		wgDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(wgDone)
		}()
		select {
		case <-wgDone:
		case <-ctx.Done():
			errs = append(errs, fmt.Errorf("%w: waiting for %s: %w", ErrShutdownTimeout, name, ctx.Err()))
		}
	}

	waitWG("async", &c.asyncWG)
	waitWG("open", &c.openWG)
	waitWG("voice_ops", &c.joinWG)

	if c.sessionThreads != nil {
		if err := c.sessionThreads.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown session threads: %w", err))
		}
	}

	closeDone := make(chan struct{})
	go func() {
		c.raw.Close(ctx)
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-ctx.Done():
		errs = append(errs, fmt.Errorf("%w: closing disgo client: %w", ErrShutdownTimeout, ctx.Err()))
	}

	if c.daveFactory != nil {
		if err := c.daveFactory.WaitAllShutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown DAVE sessions: %w", err))
		}
	}

	err := errors.Join(errs...)
	c.mu.Lock()
	c.shutdownErr = err
	c.mu.Unlock()
	close(done)

	elapsed := time.Since(start)
	if err != nil {
		c.logger.Warn("discord client shutdown completed with errors", slog.Duration("elapsed", elapsed), slog.Any("err", err))
	} else {
		c.logger.Info("discord client shutdown completed", slog.Duration("elapsed", elapsed))
	}
	return err
}

func (c *Client) onReady(e *events.Ready) {
	c.mu.Lock()
	first := !c.readySeen
	c.readySeen = true
	c.readyUserID = e.User.ID
	c.closeErr = nil
	closing := c.closing
	c.mu.Unlock()

	c.readyOnce.Do(func() {
		close(c.readyCh)
	})
	if c.metrics != nil {
		c.metrics.RecordGatewayEvent("ready")
	}
	if first {
		c.logger.Info("discord gateway ready", slog.Uint64("bot_user_id", uint64(e.User.ID)))
		if !closing && c.interactionHandler != nil && (c.playback != nil || c.registerCommandsFn != nil) {
			c.scheduleSlashCommandRegistration()
		}
		return
	}
	c.logger.Info("discord gateway reconnected", slog.Bool("resumed", false), slog.Uint64("bot_user_id", uint64(e.User.ID)))
	if !closing && c.sessions != nil {
		c.sessions.HandleGatewayReconnect(false)
	}
}

func (c *Client) onResumed(_ *events.Resumed) {
	c.mu.Lock()
	c.closeErr = nil
	closing := c.closing
	c.mu.Unlock()

	if c.metrics != nil {
		c.metrics.RecordGatewayEvent("resumed")
	}
	c.logger.Info("discord gateway resumed")
	if !closing && c.sessions != nil {
		c.sessions.HandleGatewayReconnect(true)
	}
}

func (c *Client) onVoiceServerUpdate(e *events.VoiceServerUpdate) {
	if e == nil || e.Endpoint == nil || *e.Endpoint == "" || c.isClosing() {
		return
	}
	c.logger.Info("discord voice server update",
		slog.Uint64("guild_id", uint64(e.GuildID)),
		slog.String("endpoint", *e.Endpoint),
	)
	if c.sessions != nil {
		c.sessions.HandleVoiceServerUpdate(e.GuildID, *e.Endpoint)
	}
}

func (c *Client) onGuildVoiceStateUpdate(e *events.GuildVoiceStateUpdate) {
	if e == nil || c.isClosing() {
		return
	}
	if e.Member.User.ID != 0 {
		c.botUsers.Set(e.Member.User.ID, e.Member.User.Bot)
	}

	guildID := e.VoiceState.GuildID
	botID := c.BotUserID()
	if botID != 0 && e.VoiceState.UserID == botID && e.VoiceState.ChannelID == nil {
		c.cancelEmptyChannelTimer(guildID)
		if c.sessions != nil {
			if sess, ok := c.sessions.Get(guildID); ok && sess.TryAckMoveDisconnect() {
				c.logger.Info("discord bot voice disconnect acknowledged", slog.Uint64("guild_id", uint64(guildID)))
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

		c.logger.Warn("discord bot voice disconnected externally", slog.Uint64("guild_id", uint64(guildID)))
		go func() {
			defer c.asyncWG.Done()
			defer c.archiveSessionThread(context.Background(), guildID)
			if c.sessions == nil {
				return
			}
			sess, hasSess := c.sessions.Get(guildID)
			wasActive := false
			if hasSess {
				wasActive = isSessionStateActive(sess.State())
			}
			c.sessions.HandleVoiceStateUpdate(guildID, nil)
			if wasActive {
				c.metrics.RecordVoiceDisconnect("external")
			}
			if c.playback == nil {
				if c.onExternalDisconnect != nil {
					c.onExternalDisconnect(guildID)
				}
				return
			}

			discCtx, discCancel := context.WithTimeout(context.Background(), 2*time.Second)
			pbErr := c.playback.HandleExternalDisconnect(discCtx, guildID)
			discCancel()
			if pbErr == nil {
				if c.onExternalDisconnect != nil {
					c.onExternalDisconnect(guildID)
				}
				return
			}

			c.logger.Warn("playback external disconnect cleanup failed; attempting session removal",
				slog.Uint64("guild_id", uint64(guildID)),
				slog.Any("err", pbErr),
			)
			remDone := removeAndConfirmSenderDone(c.sessions, guildID, sess, 2*time.Second)

			if remDone {
				resetCtx, resetCancel := context.WithTimeout(context.Background(), 2*time.Second)
				resetErr := c.playback.ForceResetGuild(resetCtx, guildID)
				resetCancel()
				if resetErr == nil {
					if c.onExternalDisconnect != nil {
						c.onExternalDisconnect(guildID)
					}
					return
				}
				c.logger.Warn("playback force reset failed after session removal; scheduling background cleanup",
					slog.Uint64("guild_id", uint64(guildID)),
					slog.Any("err", resetErr),
				)
			}

			if c.onExternalDisconnectCleanupPending != nil {
				c.onExternalDisconnectCleanupPending(guildID)
			}
			if hasSess {
				c.scheduleGuildCleanup(guildID, sess, func() {
					if c.onExternalDisconnect != nil {
						c.onExternalDisconnect(guildID)
					}
				})
			}
		}()
		return
	}

	if botID != 0 && e.VoiceState.UserID == botID && e.VoiceState.ChannelID != nil && c.sessions != nil {
		if sess, ok := c.sessions.Get(guildID); ok {
			oldCh := sess.ChannelID()
			if sess.State() == voice.StateConnected && oldCh != 0 && *e.VoiceState.ChannelID != oldCh {
				c.mu.Lock()
				if !c.closing {
					c.asyncWG.Add(1)
					c.mu.Unlock()
					go func() {
						defer c.asyncWG.Done()
						c.archiveSessionThread(context.Background(), guildID)
					}()
				} else {
					c.mu.Unlock()
				}
			}
		}
	}

	c.evaluateEmptyChannel(guildID)
}

func (c *Client) evaluateEmptyChannel(guildID snowflake.ID) {
	if c.isClosing() || c.sessions == nil {
		return
	}
	if c.emptyChannelGracePeriod <= 0 && c.guildSettings == nil {
		return
	}
	sess, ok := c.sessions.Get(guildID)
	if !ok || !isSessionStateActive(sess.State()) {
		c.cancelEmptyChannelTimer(guildID)
		return
	}
	grace := c.effectiveEmptyChannelGracePeriod(guildID)
	if grace <= 0 {
		c.cancelEmptyChannelTimer(guildID)
		return
	}
	channelID := c.activeVoiceChannelID(guildID, sess)
	if channelID == 0 {
		return
	}

	knownHumans, unknownUsers := c.inspectChannelOccupants(guildID, channelID, c.BotUserID())
	if knownHumans > 0 {
		c.cancelEmptyChannelTimer(guildID)
		return
	}
	if len(unknownUsers) > 0 {
		c.cancelEmptyChannelTimer(guildID)
		c.scheduleResolveUnknownMembers(guildID, channelID, unknownUsers)
		return
	}
	c.ensureEmptyChannelTimer(guildID, channelID, grace)
}

func (c *Client) effectiveEmptyChannelGracePeriod(guildID snowflake.ID) time.Duration {
	fallback := c.emptyChannelGracePeriod
	if c.guildSettings == nil || guildID == 0 {
		return fallback
	}
	ctx, cancel := c.closingContext(guildSettingsLookupWait)
	defer cancel()

	settings, found, err := c.guildSettings.GetGuildSettings(ctx, guildID.String())
	if err != nil {
		c.logGuildSettingsLookupError(guildID, err)
		return fallback
	}
	if !found || settings.EmptyChannelGraceMs == nil {
		return fallback
	}
	if *settings.EmptyChannelGraceMs <= 0 {
		return 0
	}
	return time.Duration(*settings.EmptyChannelGraceMs) * time.Millisecond
}

func (c *Client) logGuildSettingsLookupError(guildID snowflake.ID, err error) {
	if c.logger == nil {
		return
	}
	now := time.Now()
	c.mu.Lock()
	if c.lastSettingsErrLog == nil {
		c.lastSettingsErrLog = make(map[snowflake.ID]time.Time)
	}
	last, ok := c.lastSettingsErrLog[guildID]
	shouldLog := !ok || now.Sub(last) >= settingsErrLogInterval
	if shouldLog {
		c.lastSettingsErrLog[guildID] = now
	}
	c.mu.Unlock()
	if shouldLog {
		c.logger.Warn("failed to load guild settings; using global empty_channel_grace_period fallback",
			slog.String("guild_id", guildID.String()),
			slog.Any("err", err),
		)
	}
}

func (c *Client) activeVoiceChannelID(guildID snowflake.ID, sess *voice.GuildSession) snowflake.ID {
	if botID := c.BotUserID(); botID != 0 && c.raw != nil {
		if vs, ok := c.raw.Caches.VoiceState(guildID, botID); ok && vs.ChannelID != nil && *vs.ChannelID != 0 {
			return *vs.ChannelID
		}
	}
	if sess != nil {
		return sess.ChannelID()
	}
	return 0
}

func (c *Client) inspectChannelOccupants(guildID, channelID, botID snowflake.ID) (knownHumans int, unknownUsers []snowflake.ID) {
	if c.raw == nil {
		return 0, nil
	}
	for state := range c.raw.Caches.VoiceStates(guildID) {
		if state.ChannelID == nil || *state.ChannelID != channelID {
			continue
		}
		if botID != 0 && state.UserID == botID {
			continue
		}
		if isBot, ok := c.botUsers.Get(state.UserID); ok {
			if !isBot {
				knownHumans++
			}
			continue
		}
		if member, ok := c.raw.Caches.Member(guildID, state.UserID); ok {
			c.botUsers.Set(state.UserID, member.User.Bot)
			if !member.User.Bot {
				knownHumans++
			}
			continue
		}
		unknownUsers = append(unknownUsers, state.UserID)
	}
	return knownHumans, unknownUsers
}

func (c *Client) scheduleResolveUnknownMembers(guildID, channelID snowflake.ID, userIDs []snowflake.ID) {
	if c.lookupMemberBotFn == nil || len(userIDs) == 0 {
		return
	}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	if _, inFlight := c.resolvingMembers[guildID]; inFlight {
		c.mu.Unlock()
		return
	}
	c.resolvingMembers[guildID] = struct{}{}
	c.asyncWG.Add(1)
	c.mu.Unlock()

	if len(userIDs) > unknownMemberLookupLimit {
		userIDs = userIDs[:unknownMemberLookupLimit]
	}

	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.resolvingMembers, guildID)
			c.mu.Unlock()
			c.asyncWG.Done()
		}()
		ctx, cancel := c.closingContext(unknownMemberLookupWait)
		defer cancel()

		resolvedAny := false
		for _, uid := range userIDs {
			if ctx.Err() != nil {
				break
			}
			isBot, err := c.lookupMemberBotFn(ctx, guildID, uid)
			if err != nil {
				continue
			}
			c.botUsers.Set(uid, isBot)
			resolvedAny = true
		}
		if resolvedAny && !c.isClosing() {
			if sess, ok := c.sessions.Get(guildID); ok && isSessionStateActive(sess.State()) && c.activeVoiceChannelID(guildID, sess) == channelID {
				c.evaluateEmptyChannel(guildID)
			}
		}
	}()
}

func (c *Client) ensureEmptyChannelTimer(guildID, channelID snowflake.ID, grace time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || grace <= 0 {
		return
	}
	if existing, ok := c.emptyTimers[guildID]; ok {
		if existing.channelID == channelID && existing.grace == grace {
			return
		}
		if existing.timer != nil {
			existing.timer.Stop()
		}
	}
	c.nextTimerGen++
	gen := c.nextTimerGen
	entry := &emptyChannelTimer{
		channelID: channelID,
		grace:     grace,
		gen:       gen,
	}
	entry.timer = time.AfterFunc(grace, func() {
		c.onEmptyChannelTimerFired(guildID, channelID, gen)
	})
	c.emptyTimers[guildID] = entry
}

func (c *Client) cancelEmptyChannelTimer(guildID snowflake.ID) {
	c.mu.Lock()
	entry, ok := c.emptyTimers[guildID]
	if ok {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		delete(c.emptyTimers, guildID)
	}
	c.mu.Unlock()
}

func (c *Client) onEmptyChannelTimerFired(guildID, expectedChannelID snowflake.ID, gen uint64) {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	entry, ok := c.emptyTimers[guildID]
	if !ok || entry.gen != gen || entry.channelID != expectedChannelID {
		c.mu.Unlock()
		return
	}
	delete(c.emptyTimers, guildID)
	c.asyncWG.Add(1)
	c.mu.Unlock()

	defer c.asyncWG.Done()
	c.autoLeaveEmptyChannel(guildID, expectedChannelID)
}

func (c *Client) autoLeaveEmptyChannel(guildID, expectedChannelID snowflake.ID) {
	unlock := c.guildLock(guildID)
	defer unlock()

	if c.isClosing() || c.sessions == nil {
		return
	}
	sess, ok := c.sessions.Get(guildID)
	if !ok || !isSessionStateActive(sess.State()) {
		return
	}
	if c.activeVoiceChannelID(guildID, sess) != expectedChannelID {
		return
	}
	knownHumans, unknownUsers := c.inspectChannelOccupants(guildID, expectedChannelID, c.BotUserID())
	if knownHumans > 0 || len(unknownUsers) > 0 {
		return
	}

	c.logger.Info("leaving empty voice channel after grace period",
		slog.Uint64("guild_id", uint64(guildID)),
		slog.Uint64("channel_id", uint64(expectedChannelID)),
	)

	leaveCtx, leaveCancel := c.closingContext(10 * time.Second)
	defer leaveCancel()

	executeGuildLeaveCleanup(
		leaveCtx,
		c,
		guildID,
		c.playback,
		c.Leave,
		func() {
			if c.onExternalDisconnect != nil {
				c.onExternalDisconnect(guildID)
			}
		},
		func() {
			if c.onExternalDisconnectCleanupPending != nil {
				c.onExternalDisconnectCleanupPending(guildID)
			}
		},
	)
}

func (c *Client) closingContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	done := make(chan struct{})
	go func() {
		select {
		case <-c.closingCh:
			cancel()
		case <-done:
		}
	}()
	return ctx, func() {
		close(done)
		cancel()
	}
}

func (c *Client) onInteractionCreate(e *events.ApplicationCommandInteractionCreate) {
	if c.interactionHandler != nil {
		c.interactionHandler(c, e)
	}
}

func (c *Client) scheduleSlashCommandRegistration() {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	regCtx, regCancel := context.WithTimeout(context.Background(), 10*time.Second)
	c.nextOpenID++
	opID := c.nextOpenID
	c.openCancels[opID] = regCancel
	c.asyncWG.Add(1)
	regFn := c.registerCommandsFn
	c.mu.Unlock()

	go func() {
		defer c.asyncWG.Done()
		defer func() {
			regCancel()
			c.mu.Lock()
			delete(c.openCancels, opID)
			c.mu.Unlock()
		}()

		var err error
		if regFn != nil {
			err = regFn(regCtx)
		} else if c.raw != nil && c.raw.Rest != nil && c.raw.ApplicationID != 0 {
			_, err = c.raw.Rest.SetGlobalCommands(c.raw.ApplicationID, BuildSlashCommands(), rest.WithCtx(regCtx))
		}
		if err != nil {
			c.logger.Warn("failed to register discord slash commands", slog.Any("err", err))
		} else {
			c.logger.Info("registered discord slash commands")
		}
	}()
}

func removeAndConfirmSenderDone(sessions *voice.SessionManager, guildID snowflake.ID, sess *voice.GuildSession, timeout time.Duration) bool {
	if sessions == nil {
		return false
	}
	remCtx, remCancel := context.WithTimeout(context.Background(), timeout)
	remErr := sessions.Remove(remCtx, guildID)
	done := remCtx.Err() == nil && !errors.Is(remErr, voice.ErrSenderShutdownTimeout)
	remCancel()
	if !done {
		return false
	}
	if sess != nil {
		select {
		case <-sess.SenderDone():
		default:
			return false
		}
	}
	return true
}

func (c *Client) scheduleGuildCleanup(guildID snowflake.ID, sess *voice.GuildSession, onCleared func()) bool {
	if sess == nil || guildID == 0 {
		return false
	}
	c.mu.Lock()
	if c.closing || c.cleanupSessions[guildID] != nil {
		c.mu.Unlock()
		return false
	}
	c.cleanupSessions[guildID] = sess
	c.asyncWG.Add(1)
	c.mu.Unlock()

	go c.runGuildCleanup(guildID, sess, onCleared)
	return true
}

func (c *Client) runGuildCleanup(guildID snowflake.ID, sess *voice.GuildSession, onCleared func()) {
	defer c.asyncWG.Done()

	<-sess.SenderDone()

	resetSucceeded := false
	backoff := time.Second
	for !c.isClosing() {
		if c.playback == nil {
			resetSucceeded = true
			break
		}
		resetCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := c.playback.ForceResetGuild(resetCtx, guildID)
		cancel()
		if err == nil {
			resetSucceeded = true
			break
		}
		if errors.Is(err, ErrPlaybackClosed) || c.isClosing() {
			break
		}
		timer := time.NewTimer(backoff)
		select {
		case <-c.closingCh:
			timer.Stop()
		case <-timer.C:
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}

	c.mu.Lock()
	delete(c.cleanupSessions, guildID)
	if resetSucceeded && !c.closing && onCleared != nil {
		onCleared()
	}
	c.mu.Unlock()
}

type clientVoiceTarget struct {
	client *Client
}

func (v *clientVoiceTarget) SetSourceWithID(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error {
	if v.client == nil || v.client.sessions == nil {
		return voice.ErrSessionNotFound
	}
	sess, ok := v.client.sessions.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.SetSourceWithID(ctx, trackID, src)
}

func (v *clientVoiceTarget) ClearSource(ctx context.Context, guildID snowflake.ID) error {
	if v.client == nil || v.client.sessions == nil {
		return voice.ErrSessionNotFound
	}
	sess, ok := v.client.sessions.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.ClearSource(ctx)
}

func (v *clientVoiceTarget) SetPlaybackPaused(ctx context.Context, guildID snowflake.ID, paused bool) error {
	if v.client == nil || v.client.sessions == nil {
		return voice.ErrSessionNotFound
	}
	sess, ok := v.client.sessions.Get(guildID)
	if !ok {
		return voice.ErrSessionNotFound
	}
	return sess.SetPlaybackPaused(ctx, paused)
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
			)
		case disgovoice.GatewayMessageDataDaveProtocolPrepareTransition:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_prepare_transition"),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
				slog.Uint64("protocol_version", uint64(d.ProtocolVersion)),
			)
		case disgovoice.GatewayMessageDataDaveProtocolExecuteTransition:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_execute_transition"),
				slog.Uint64("transition_id", uint64(d.TransitionID)),
			)
		case disgovoice.GatewayMessageDataDaveProtocolPrepareEpoch:
			logger.Info("discord voice gateway event",
				slog.String("event", "dave_prepare_epoch"),
				slog.Int("epoch", d.Epoch),
				slog.Uint64("protocol_version", uint64(d.ProtocolVersion)),
			)
		}
	}
}

func (c *Client) onGatewayCloseObserved(_ gateway.Gateway, err error) {
	if c.isClosing() {
		return
	}
	if c.metrics != nil {
		c.metrics.RecordGatewayEvent("closed")
	}
	c.logger.Warn("discord gateway connection closed", slog.Any("err", err))
}

func (c *Client) onGatewayClosed(_ gateway.Gateway, err error) {
	c.mu.Lock()
	if c.closeErr == nil {
		if err != nil {
			c.closeErr = err
		} else {
			c.closeErr = ErrGatewayClosed
		}
	}
	closing := c.closing
	c.closeSignalChannelLocked()
	c.mu.Unlock()

	if !closing {
		if c.metrics != nil {
			c.metrics.RecordGatewayEvent("closed")
		}
		c.logger.Error("discord gateway closed fatally", slog.Any("err", err))
	}
}

func (c *Client) closeSignalChannelLocked() {
	select {
	case <-c.closingCh:
	default:
		close(c.closingCh)
	}
}

func (c *Client) isClosing() bool {
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	return closing
}

func redactLogger(logger *slog.Logger, secrets ...string) *slog.Logger {
	if logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(observe.NewRedactingHandler(
		logger.Handler(),
		observe.WithSecretValues(secrets...),
	))
}

func clampDisGoLogger(logger *slog.Logger, secrets ...string) *slog.Logger {
	if logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(observe.NewRedactingHandler(
		logger.Handler(),
		observe.WithMinLevel(slog.LevelInfo),
		observe.WithSecretValues(secrets...),
	))
}
