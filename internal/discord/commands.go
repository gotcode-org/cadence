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

package discord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/voice"
)

const messageDedupeCapacity = 256

type messageDeduper struct {
	mu   sync.Mutex
	ring [messageDedupeCapacity]snowflake.ID
	idx  int
	set  map[snowflake.ID]struct{}
}

func newMessageDeduper() *messageDeduper {
	return &messageDeduper{
		set: make(map[snowflake.ID]struct{}, messageDedupeCapacity),
	}
}

func (d *messageDeduper) Claim(id snowflake.ID) bool {
	if id == 0 {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, dup := d.set[id]; dup {
		return false
	}
	if old := d.ring[d.idx]; old != 0 {
		delete(d.set, old)
	}
	d.ring[d.idx] = id
	d.idx = (d.idx + 1) % len(d.ring)
	d.set[id] = struct{}{}
	return true
}

type refMutex struct {
	mu   sync.Mutex
	refs int
}

type guildLockTable struct {
	mu    sync.Mutex
	locks map[snowflake.ID]*refMutex
}

func newGuildLockTable() *guildLockTable {
	return &guildLockTable{
		locks: make(map[snowflake.ID]*refMutex),
	}
}

func (t *guildLockTable) Lock(guildID snowflake.ID) func() {
	t.mu.Lock()
	rm, ok := t.locks[guildID]
	if !ok {
		rm = &refMutex{}
		t.locks[guildID] = rm
	}
	rm.refs++
	t.mu.Unlock()

	rm.mu.Lock()
	return func() {
		rm.mu.Unlock()
		t.mu.Lock()
		rm.refs--
		if rm.refs == 0 && t.locks[guildID] == rm {
			delete(t.locks, guildID)
		}
		t.mu.Unlock()
	}
}

func stringsTrimSpace(s string) string {
	return strings.TrimSpace(s)
}

func (c *Client) onGuildMessageCreate(e *events.GuildMessageCreate) {
	if c.commandHandler != nil {
		c.commandHandler(c, e)
		return
	}
	if c.commands != nil {
		c.commands.handleGuildMessageCreate(e)
	}
}

func (c *Client) admitCommandOp(ctx context.Context) (context.Context, func(), bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return nil, nil, false
	}
	opCtx, opCancel := context.WithCancel(ctx)
	c.nextJoinID++
	opID := c.nextJoinID
	c.joinCancels[opID] = opCancel
	c.asyncWG.Add(1)
	c.mu.Unlock()

	done := func() {
		opCancel()
		c.mu.Lock()
		delete(c.joinCancels, opID)
		c.mu.Unlock()
		c.asyncWG.Done()
	}
	return opCtx, done, true
}

func parsePlaybackCommand(content string) (cmd, arg string, ok bool) {
	trimmed := strings.TrimSpace(content)
	switch trimmed {
	case "!join":
		return "join", "", true
	case "!leave":
		return "leave", "", true
	case "!stop":
		return "stop", "", true
	case "!skip":
		return "skip", "", true
	case "!pause":
		return "pause", "", true
	case "!resume":
		return "resume", "", true
	case "!clear":
		return "clear", "", true
	case "!queue":
		return "queue", "", true
	case "!np", "!nowplaying":
		return "nowplaying", "", true
	case "!play":
		return "play", "", true
	case "!search":
		return "search", "", true
	case "!help":
		return "help", "", true
	case "!version":
		return "version", "", true
	}
	if strings.HasPrefix(trimmed, "!play") {
		rest := strings.TrimPrefix(trimmed, "!play")
		if rest[0] != ' ' && rest[0] != '\t' {
			return "", "", false
		}
		return "play", strings.TrimSpace(rest), true
	}
	if strings.HasPrefix(trimmed, "!search") {
		rest := strings.TrimPrefix(trimmed, "!search")
		if rest[0] != ' ' && rest[0] != '\t' {
			return "", "", false
		}
		return "search", strings.TrimSpace(rest), true
	}
	if strings.HasPrefix(trimmed, "!help") {
		rest := strings.TrimPrefix(trimmed, "!help")
		if rest[0] != ' ' && rest[0] != '\t' {
			return "", "", false
		}
		return "help", strings.TrimSpace(rest), true
	}
	if trimmed == "!settings" {
		return "settings", "", true
	}
	if strings.HasPrefix(trimmed, "!settings") {
		rest := strings.TrimPrefix(trimmed, "!settings")
		if rest[0] != ' ' && rest[0] != '\t' {
			return "", "", false
		}
		return "settings", strings.TrimSpace(rest), true
	}
	return "", "", false
}

// ======================================================================================
// CommandRouter (Multi-Identity)
// ======================================================================================
// CommandRouter deduplicates guild message commands across all registered bot identities
// and routes !join, !leave, !play, and !stop to the identity assigned to the caller's
// voice channel.
type CommandRouter struct {
	registry                 *BotRegistry
	logger                   *slog.Logger
	mediaRootDir             string
	ffmpegPath               string
	version                  string
	guildSettings            GuildSettingsStore
	mediaIndex               *audio.MediaIndex
	defaultEmptyChannelGrace time.Duration
	dedupe                   *messageDeduper
	locks                    *guildLockTable

	// Testable seams for unit tests without live Discord REST or FFmpeg.
	newPCMFn         func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error)
	voiceStateFn     func(source *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool)
	canManageGuildFn func(source *Client, guildID, userID snowflake.ID, member *disgodiscord.Member) bool
	replyFn          func(source *Client, ctx context.Context, channelID snowflake.ID, content string)
	replyPresFn      func(source *Client, ctx context.Context, channelID snowflake.ID, p ResponsePresentation)
	joinFn           func(id *BotIdentity, ctx context.Context, guildID, channelID snowflake.ID) error
	leaveFn          func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error
	setSourceFn      func(id *BotIdentity, ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error
	clearSrcFn       func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error
	sessionStateFn   func(id *BotIdentity, guildID snowflake.ID) (voice.SessionState, snowflake.ID, bool)
	playbackFn       func(id *BotIdentity) *PlaybackManager
	probeMetaFn            func(ctx context.Context, path string) audio.TrackMetadata
	youtubeResolveFn         func(ctx context.Context, rawURL string) (audio.TrackMetadata, error)
	youtubeResolveStreamFn   func(ctx context.Context, rawURL string) (audio.ResolvedYouTubeVideo, error)
	youtubeResolvePlaylistFn func(ctx context.Context, rawURL string) (audio.YouTubePlaylist, error)
	respondFn        func(source *Client, e *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error
	respondPresFn    func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation, ephemeral bool) error
	deferFn          func(source *Client, e *events.ApplicationCommandInteractionCreate) error
	updateRespFn     func(source *Client, e *events.ApplicationCommandInteractionCreate, content string) error
	updatePresFn     func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error
}

type commandRequest struct {
	Command        string
	Arg            string
	PlayMode       string
	GuildID        snowflake.ID
	TextChannelID  snowflake.ID
	AuthorID       snowflake.ID
	AuthorName     string
	CanManageGuild bool
	IsSlash        bool
}

type commandOutcome struct {
	Target       *BotIdentity
	Message      string
	Presentation *ResponsePresentation
	Ephemeral    bool
}

func newCommandRouter(reg *BotRegistry, mediaRootDir, ffmpegPath, ffprobePath, version string) *CommandRouter {
	trimmedProbe := strings.TrimSpace(ffprobePath)
	var logger *slog.Logger
	if reg != nil && reg.logger != nil {
		logger = reg.logger
	} else {
		logger = slog.New(slog.DiscardHandler)
	}
	return &CommandRouter{
		registry:     reg,
		logger:       logger,
		mediaRootDir: strings.TrimSpace(mediaRootDir),
		ffmpegPath:   strings.TrimSpace(ffmpegPath),
		version:      strings.TrimSpace(version),
		dedupe:       newMessageDeduper(),
		locks:        newGuildLockTable(),
		newPCMFn: func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return audio.NewFFmpegPCMSource(ctx, path, opts)
		},
		voiceStateFn: func(source *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
			if source == nil {
				return disgodiscord.VoiceState{}, false
			}
			return source.VoiceState(guildID, userID)
		},
		canManageGuildFn: defaultCanManageGuild,
		replyFn: func(source *Client, ctx context.Context, channelID snowflake.ID, content string) {
			if source != nil {
				source.Reply(ctx, channelID, content)
			}
		},
		replyPresFn: func(source *Client, ctx context.Context, channelID snowflake.ID, p ResponsePresentation) {
			if source != nil {
				source.ReplyPresentation(ctx, channelID, p)
			}
		},
		joinFn: func(id *BotIdentity, ctx context.Context, guildID, channelID snowflake.ID) error {
			return id.Client.Join(ctx, guildID, channelID)
		},
		leaveFn: func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error {
			return id.Client.Leave(ctx, guildID)
		},
		setSourceFn: func(id *BotIdentity, ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error {
			return id.Client.SetSource(ctx, guildID, src)
		},
		clearSrcFn: func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error {
			return id.Client.ClearSource(ctx, guildID)
		},
		sessionStateFn: func(id *BotIdentity, guildID snowflake.ID) (voice.SessionState, snowflake.ID, bool) {
			if id == nil || id.Client == nil || id.Client.sessions == nil {
				return voice.StateIdle, 0, false
			}
			sess, ok := id.Client.sessions.Get(guildID)
			if !ok {
				return voice.StateIdle, 0, false
			}
			snap := sess.Snapshot()
			return snap.State, snap.ChannelID, true
		},
		playbackFn: func(id *BotIdentity) *PlaybackManager {
			if id == nil || id.Client == nil {
				return nil
			}
			return id.Client.playback
		},
		probeMetaFn: func(ctx context.Context, path string) audio.TrackMetadata {
			return audio.ProbeLocalMetadata(ctx, path, audio.ProbeOptions{
				FFprobePath: trimmedProbe,
				FFmpegPath:  ffmpegPath,
			})
		},
		respondFn: func(_ *Client, e *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error {
			ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
			defer cancel()
			msg := disgodiscord.MessageCreate{
				Content:         content,
				AllowedMentions: disabledAllowedMentions(),
			}
			if ephemeral {
				msg.Flags = disgodiscord.MessageFlagEphemeral
			}
			return e.CreateMessage(msg, rest.WithCtx(ctx))
		},
		respondPresFn: func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation, ephemeral bool) error {
			return respondInteractionPresentation(source, p, ephemeral, func(msg disgodiscord.MessageCreate) error {
				ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
				defer cancel()
				return e.CreateMessage(msg, rest.WithCtx(ctx))
			})
		},
		deferFn: func(_ *Client, e *events.ApplicationCommandInteractionCreate) error {
			ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
			defer cancel()
			return e.DeferCreateMessage(false, rest.WithCtx(ctx))
		},
		updateRespFn: func(source *Client, e *events.ApplicationCommandInteractionCreate, content string) error {
			if source == nil || source.raw == nil || source.raw.Rest == nil {
				return ErrClientClosed
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := source.raw.Rest.UpdateInteractionResponse(
				source.raw.ApplicationID,
				e.Token(),
				disgodiscord.MessageUpdate{
					Content:         &content,
					AllowedMentions: disabledAllowedMentions(),
				},
				rest.WithCtx(ctx),
			)
			return err
		},
		updatePresFn: func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
			return updateInteractionPresentation(source, p, func(upd disgodiscord.MessageUpdate) error {
				if source == nil || source.raw == nil || source.raw.Rest == nil {
					return ErrClientClosed
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, err := source.raw.Rest.UpdateInteractionResponse(
					source.raw.ApplicationID,
					e.Token(),
					upd,
					rest.WithCtx(ctx),
				)
				return err
			})
		},
	}
}

// HandleMessage filters, deduplicates by MessageID, and dispatches guild commands.
func (r *CommandRouter) HandleMessage(source *Client, e *events.GuildMessageCreate) {
	if r == nil || source == nil || e == nil || e.GuildID == 0 {
		return
	}
	author := e.Message.Author
	if author.Bot || author.System {
		return
	}
	for _, bi := range r.registry.Identities() {
		if bi.Client != nil {
			if botID := bi.Client.BotUserID(); botID != 0 && author.ID == botID {
				return
			}
		}
	}

	cmd, arg, ok := parsePlaybackCommand(e.Message.Content)
	if !ok {
		return
	}
	if !r.dedupe.Claim(e.MessageID) {
		return
	}

	guildID := e.GuildID
	channelID := e.ChannelID
	authorID := author.ID
	execClient := r.resolvePrefixExecutionClient(source, guildID, authorID)

	opCtx, done, admitted := execClient.admitCommandOp(context.Background())
	if !admitted {
		return
	}

	authorName := effectiveMessageAuthorName(author, e.Message.Member)
	canManage := r.canManageGuildFn(execClient, guildID, authorID, e.Message.Member)

	go func() {
		defer done()
		unlock := r.locks.Lock(guildID)
		defer unlock()

		out := r.executeCommand(opCtx, execClient, commandRequest{
			Command:        cmd,
			Arg:            arg,
			GuildID:        guildID,
			TextChannelID:  channelID,
			AuthorID:       authorID,
			AuthorName:     authorName,
			CanManageGuild: canManage,
			IsSlash:        false,
		})
		targetClient := r.resolvePrefixReplyClient(execClient, guildID, authorID, out.Target)
		if out.Presentation != nil {
			r.replyPresFn(targetClient, opCtx, channelID, *out.Presentation)
		} else if out.Message != "" {
			r.replyFn(targetClient, opCtx, channelID, out.Message)
		}
	}()
}

// HandleInteraction validates, acknowledges, and executes a native Discord slash command.
func (r *CommandRouter) HandleInteraction(source *Client, e *events.ApplicationCommandInteractionCreate) {
	if r == nil || source == nil || e == nil {
		return
	}
	data := e.SlashCommandInteractionData()
	cmd := data.CommandName()
	var (
		arg      string
		playMode string
	)
	switch cmd {
	case "play":
		arg = strings.TrimSpace(data.String("query"))
		if arg == "" {
			arg = strings.TrimSpace(data.String("file"))
		}
		playMode = strings.TrimSpace(data.String("mode"))
	case "search":
		q := strings.TrimSpace(data.String("query"))
		art := strings.TrimSpace(data.String("artist"))
		alb := strings.TrimSpace(data.String("album"))
		tr := strings.TrimSpace(data.String("track"))
		nonEmpty := 0
		if q != "" {
			nonEmpty++
			arg = q
			playMode = "auto"
		}
		if art != "" {
			nonEmpty++
			arg = art
			playMode = "artist"
		}
		if alb != "" {
			nonEmpty++
			arg = alb
			playMode = "album"
		}
		if tr != "" {
			nonEmpty++
			arg = tr
			playMode = "track"
		}
		if nonEmpty > 1 {
			playMode = "conflict"
		}
	case "help":
		arg = strings.TrimSpace(data.String("topic"))
	case "settings":
		if data.SubCommandName != nil {
			switch *data.SubCommandName {
			case "show":
				arg = "show"
			case "empty-channel-grace":
				arg = "empty-channel-grace " + strings.TrimSpace(data.String("duration"))
			default:
				arg = *data.SubCommandName
			}
		}
	}

	if cmd == "help" {
		pres, ok := PresentHelp(arg)
		if err := r.deliverSlashOutcome(source, e, commandOutcome{Presentation: &pres, Ephemeral: !ok}); err != nil {
			source.logger.Warn("failed to respond to /help interaction", slog.Any("err", err))
		}
		return
	}

	guildIDPtr := e.GuildID()
	if guildIDPtr == nil || *guildIDPtr == 0 {
		pres := presentStatus(ToneError, "", "Slash commands can only be used inside a server.")
		if err := r.deliverSlashOutcome(source, e, commandOutcome{Presentation: &pres, Ephemeral: true}); err != nil {
			source.logger.Warn("failed to respond to non-guild interaction", slog.Any("err", err))
		}
		return
	}
	guildID := *guildIDPtr
	authorID := e.User().ID
	authorName := effectiveInteractionUserName(e.User(), e.Member())
	canManage := false
	if member := e.Member(); member != nil {
		canManage = member.Permissions.Has(disgodiscord.PermissionManageGuild) || member.Permissions.Has(disgodiscord.PermissionAdministrator)
	}
	if !canManage && source.raw != nil {
		if guild, ok := source.raw.Caches.Guild(guildID); ok && guild.OwnerID == authorID {
			canManage = true
		}
	}

	req := commandRequest{
		Command:        cmd,
		Arg:            arg,
		PlayMode:       playMode,
		GuildID:        guildID,
		TextChannelID:  e.Channel().ID(),
		AuthorID:       authorID,
		AuthorName:     authorName,
		CanManageGuild: canManage,
		IsSlash:        true,
	}

	// Synchronous pre-validation before any deferred acknowledgement so validation errors
	// are always delivered ephemerally.
	if cmd != "settings" {
		if msg, failed := r.prevalidateSlash(source, req); failed {
			pres := presentErrorReason("", "Command unavailable.", msg)
			if msg == "Join a voice channel in this server first." ||
				msg == "No bot identity is connected to your voice channel." ||
				strings.HasPrefix(msg, "Usage:") ||
				strings.HasPrefix(msg, "This voice channel is currently handled by") {
				pres = presentStatus(ToneError, "", msg)
			}
			if err := r.deliverSlashOutcome(source, e, commandOutcome{Presentation: &pres, Ephemeral: true}); err != nil {
				source.logger.Warn("failed to send ephemeral validation response", slog.String("cmd", cmd), slog.Any("err", err))
			}
			return
		}
	}

	// Read-only snapshot commands acquire only gp.mu and respond immediately.
	if cmd == "nowplaying" || cmd == "queue" {
		out := r.executeCommand(context.Background(), source, req)
		if err := r.deliverSlashOutcome(source, e, out); err != nil {
			source.logger.Warn("failed to respond to read-only slash command", slog.String("cmd", cmd), slog.Any("err", err))
		}
		return
	}

	// Mutating commands acquire opSem or perform voice/FFmpeg I/O: defer immediately.
	if err := r.deferFn(source, e); err != nil {
		source.logger.Warn("failed to defer slash interaction; aborting command", slog.String("cmd", cmd), slog.Any("err", err))
		return
	}

	opCtx, done, admitted := source.admitCommandOp(context.Background())
	if !admitted {
		pres := presentStatus(ToneWarning, "", "Cadence is shutting down.")
		_ = r.deliverDeferredOutcome(source, e, commandOutcome{Presentation: &pres})
		return
	}

	go func() {
		defer done()
		unlock := r.locks.Lock(guildID)
		defer unlock()

		out := r.executeCommand(opCtx, source, req)
		if err := r.deliverDeferredOutcome(source, e, out); err != nil {
			source.logger.Warn("failed to update deferred slash interaction", slog.String("cmd", cmd), slog.Any("err", err))
		}
	}()
}

func (r *CommandRouter) deliverSlashOutcome(source *Client, e *events.ApplicationCommandInteractionCreate, out commandOutcome) error {
	if out.Presentation != nil && r.respondPresFn != nil {
		return r.respondPresFn(source, e, *out.Presentation, out.Ephemeral)
	}
	return r.respondFn(source, e, out.Message, out.Ephemeral)
}

func (r *CommandRouter) deliverDeferredOutcome(source *Client, e *events.ApplicationCommandInteractionCreate, out commandOutcome) error {
	if out.Presentation != nil && r.updatePresFn != nil {
		return r.updatePresFn(source, e, *out.Presentation)
	}
	return r.updateRespFn(source, e, out.Message)
}

func respondInteractionPresentation(
	source *Client,
	p ResponsePresentation,
	ephemeral bool,
	sendFn func(disgodiscord.MessageCreate) error,
) error {
	msg := RenderDiscordMessage(p, ephemeral)
	if msg.AllowedMentions == nil {
		msg.AllowedMentions = disabledAllowedMentions()
	}
	err := sendFn(msg)
	if err != nil && len(msg.Embeds) > 0 && isDefinitiveEmbedRejection(err) {
		if source != nil && source.logger != nil {
			source.logger.Warn("discord rejected slash embed response; falling back to plain text", slog.Any("err", err))
		}
		return sendFn(disgodiscord.MessageCreate{
			Content:         RenderPlainText(p),
			AllowedMentions: disabledAllowedMentions(),
			Flags:           msg.Flags,
		})
	}
	return err
}

func updateInteractionPresentation(
	source *Client,
	p ResponsePresentation,
	updateFn func(disgodiscord.MessageUpdate) error,
) error {
	upd := RenderDiscordMessageUpdate(p)
	if upd.AllowedMentions == nil {
		upd.AllowedMentions = disabledAllowedMentions()
	}
	err := updateFn(upd)
	if err != nil && upd.Embeds != nil && len(*upd.Embeds) > 0 && isDefinitiveEmbedRejection(err) {
		if source != nil && source.logger != nil {
			source.logger.Warn("discord rejected deferred embed update; falling back to plain text", slog.Any("err", err))
		}
		return updateFn(
			disgodiscord.NewMessageUpdate().
				WithContent(RenderPlainText(p)).
				ClearEmbeds().
				WithAllowedMentions(disabledAllowedMentions()),
		)
	}
	return err
}

func (r *CommandRouter) prevalidateSlash(source *Client, req commandRequest) (string, bool) {
	if req.Command == "search" {
		if _, errMsg := parseSearchArgs(req.Arg, req.PlayMode, true); errMsg != "" {
			return errMsg, true
		}
		return "", false
	}

	vs, ok := r.voiceStateFn(source, req.GuildID, req.AuthorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		return "Join a voice channel in this server first.", true
	}
	targetChannel := *vs.ChannelID

	if assignedID, assigned := r.registry.allocator.LookupChannel(req.GuildID, targetChannel); assigned {
		if source != nil && source.identityID != "" && assignedID != source.identityID {
			return "This voice channel is currently handled by another Cadence bot. Use the bot currently connected to that voice channel for slash commands (or use prefix commands).", true
		}
	}

	if req.Command == "play" {
		if _, errMsg := parsePlayArgs(req.Arg, req.PlayMode, true); errMsg != "" {
			return errMsg, true
		}
		return "", false
	}

	if _, assigned := r.registry.allocator.LookupChannel(req.GuildID, targetChannel); !assigned {
		return "No bot identity is connected to your voice channel.", true
	}
	return "", false
}

func presentOutcome(target *BotIdentity, p ResponsePresentation, ephemeral bool) commandOutcome {
	return commandOutcome{
		Target:       target,
		Message:      RenderPlainText(p),
		Presentation: &p,
		Ephemeral:    ephemeral,
	}
}

func (r *CommandRouter) executeCommand(ctx context.Context, source *Client, req commandRequest) commandOutcome {
	if req.Command == "help" {
		pres, ok := PresentHelp(req.Arg)
		return presentOutcome(nil, pres, !ok)
	}
	if req.Command == "version" {
		return presentOutcome(nil, presentVersionReport(r.version, "", nil), false)
	}
	if req.Command == "settings" {
		return r.runSettings(ctx, source, req)
	}
	if req.Command == "search" {
		return r.runSearch(ctx, req.Arg, req.PlayMode, req.IsSlash)
	}

	vs, ok := r.voiceStateFn(source, req.GuildID, req.AuthorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", "Join a voice channel in this server first."), true)
	}
	targetChannel := *vs.ChannelID

	if req.IsSlash {
		if assignedID, assigned := r.registry.allocator.LookupChannel(req.GuildID, targetChannel); assigned {
			if source != nil && source.identityID != "" && assignedID != source.identityID {
				msg := "This voice channel is currently handled by another Cadence bot. Use the bot currently connected to that voice channel for slash commands (or use prefix commands)."
				return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
			}
		}
	}

	switch req.Command {
	case "join":
		return r.runJoin(ctx, req.GuildID, targetChannel)
	case "leave":
		return r.runLeave(ctx, req.GuildID, targetChannel)
	case "play":
		preferred := ""
		if req.IsSlash {
			preferred = source.identityID
		}
		return r.runPlay(ctx, req.GuildID, targetChannel, req.TextChannelID, req.AuthorID, req.AuthorName, req.Arg, req.PlayMode, req.IsSlash, preferred)
	case "nowplaying":
		return r.runNowPlaying(req.GuildID, targetChannel)
	case "queue":
		return r.runQueue(req.GuildID, targetChannel)
	case "skip":
		return r.runSkip(ctx, req.GuildID, targetChannel)
	case "pause":
		return r.runPause(ctx, req.GuildID, targetChannel)
	case "resume":
		return r.runResume(ctx, req.GuildID, targetChannel)
	case "clear":
		return r.runClear(ctx, req.GuildID, targetChannel)
	case "stop":
		return r.runStop(ctx, req.GuildID, targetChannel)
	default:
		return presentOutcome(nil, presentStatus(ToneError, "", "Unsupported command."), true)
	}
}

func (r *CommandRouter) lookupChannelIdentity(guildID, targetChannel snowflake.ID) (*BotIdentity, string, bool) {
	idID, assigned := r.registry.allocator.LookupChannel(guildID, targetChannel)
	if !assigned {
		return nil, wrapCodeBlock("No bot identity is connected to your voice channel."), false
	}
	id, ok := r.registry.Identity(idID)
	if !ok {
		r.registry.allocator.Release(guildID, idID)
		return nil, wrapCodeBlock("No bot identity is connected to your voice channel."), false
	}
	return id, "", true
}

func (r *CommandRouter) ensureChannelIdentity(ctx context.Context, guildID, targetChannel snowflake.ID) (*BotIdentity, bool, error) {
	return r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, "")
}

func (r *CommandRouter) ensureChannelIdentityPreferring(ctx context.Context, guildID, targetChannel snowflake.ID, preferredID string) (*BotIdentity, bool, error) {
	id, existing, err := r.registry.allocator.ReservePreferring(guildID, targetChannel, preferredID, r.registry.Identities())
	if err != nil {
		return nil, false, err
	}
	if existing {
		st, ch, ok := r.sessionStateFn(id, guildID)
		if ok && st == voice.StateConnected && ch == targetChannel {
			return id, true, nil
		}
		// Existing allocation diverged from actual GuildSession state (e.g., pending disconnect cleanup).
		r.registry.allocator.Release(guildID, id.ID)
		id, existing, err = r.registry.allocator.ReservePreferring(guildID, targetChannel, preferredID, r.registry.Identities())
		if err != nil {
			return nil, false, err
		}
		if existing {
			return nil, false, ErrReservationLost
		}
	}

	if err := r.joinFn(id, ctx, guildID, targetChannel); err != nil {
		r.registry.allocator.Release(guildID, id.ID)
		return nil, false, fmt.Errorf("join (%s): %w", id.ID, err)
	}
	if err := r.registry.allocator.Confirm(guildID, targetChannel, id.ID); err != nil {
		_ = r.leaveFn(id, ctx, guildID)
		return nil, false, fmt.Errorf("confirm (%s): %w", id.ID, err)
	}
	return id, false, nil
}

func (r *CommandRouter) runJoin(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, existing, err := r.ensureChannelIdentity(ctx, guildID, targetChannel)
	if err != nil {
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}
	if existing {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Already connected in this voice channel."), false)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, "Joined voice channel."), false)
}

type guildLeaveCleanupResult struct {
	pbErr          error
	leaveErr       error
	cleanupPending bool
}

func executeGuildLeaveCleanup(
	ctx context.Context,
	client *Client,
	guildID snowflake.ID,
	pb *PlaybackManager,
	leaveFn func(context.Context, snowflake.ID) error,
	onReleased func(),
	onCleanupPending func(),
) guildLeaveCleanupResult {
	if client != nil {
		client.cancelEmptyChannelTimer(guildID)
	}

	var sess *voice.GuildSession
	if client != nil && client.sessions != nil {
		sess, _ = client.sessions.Get(guildID)
	}

	var pbErr error
	if pb != nil {
		pbErr = pb.HandleLeave(ctx, guildID)
	}
	var leaveErr error
	if leaveFn != nil {
		leaveErr = leaveFn(ctx, guildID)
	}

	needFallback := pbErr != nil || (leaveErr != nil && !isNoSessionErr(leaveErr))
	if !needFallback {
		if onReleased != nil {
			onReleased()
		}
		return guildLeaveCleanupResult{pbErr: pbErr, leaveErr: leaveErr}
	}

	if client != nil && client.sessions != nil {
		remDone := removeAndConfirmSenderDone(client.sessions, guildID, sess, 2*time.Second)

		if remDone {
			resetOK := pbErr == nil
			if !resetOK && pb != nil {
				resetCtx, resetCancel := context.WithTimeout(context.Background(), 2*time.Second)
				resetOK = pb.ForceResetGuild(resetCtx, guildID) == nil
				resetCancel()
			}
			if resetOK {
				if onReleased != nil {
					onReleased()
				}
				return guildLeaveCleanupResult{pbErr: pbErr, leaveErr: leaveErr}
			}
		}

		if onCleanupPending != nil {
			onCleanupPending()
		}
		if sess != nil {
			client.scheduleGuildCleanup(guildID, sess, onReleased)
		}
		return guildLeaveCleanupResult{pbErr: pbErr, leaveErr: leaveErr, cleanupPending: true}
	}

	if onReleased != nil {
		onReleased()
	}
	return guildLeaveCleanupResult{pbErr: pbErr, leaveErr: leaveErr}
}

func (r *CommandRouter) runLeave(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}

	res := executeGuildLeaveCleanup(
		ctx,
		id.Client,
		guildID,
		r.playbackFn(id),
		func(leaveCtx context.Context, gID snowflake.ID) error {
			return r.leaveFn(id, leaveCtx, gID)
		},
		func() {
			r.registry.allocator.Release(guildID, id.ID)
		},
		func() {
			r.registry.allocator.MarkCleanupPending(guildID, id.ID)
		},
	)
	if res.cleanupPending {
		return presentOutcome(id, presentStatus(ToneWarning, id.ID, "Leave cleanup pending; voice identity quarantined until teardown completes."), true)
	}
	if res.leaveErr != nil && !isNoSessionErr(res.leaveErr) {
		if id.Client != nil && id.Client.sessions != nil {
			return presentOutcome(id, presentError(id.ID, "Left voice channel with cleanup warning.", res.leaveErr), true)
		}
		return presentOutcome(id, presentError(id.ID, "Unable to leave voice channel.", res.leaveErr), true)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, "Left voice channel."), false)
}

type playSearchMode uint8

const (
	playModeAuto playSearchMode = iota
	playModeTrack
	playModeAlbum
	playModeArtist
)

type playRequest struct {
	mode         playSearchMode
	query        string
	explicitFile bool
}

func playUsageMessage(isSlash bool) string {
	if isSlash {
		return "Usage: /play query:<name or local-file> [mode:auto|track|album|artist]"
	}
	return "Usage: !play [--track|-t | --album|-a | --artist|-r] <query|local-file>"
}

func parsePlayArgs(raw, slashMode string, isSlash bool) (playRequest, string) {
	mode := playModeAuto
	hasSlashMode := false
	if s := strings.ToLower(strings.TrimSpace(slashMode)); s != "" {
		hasSlashMode = true
		switch s {
		case "auto":
			mode = playModeAuto
		case "track":
			mode = playModeTrack
		case "album":
			mode = playModeAlbum
		case "artist":
			mode = playModeArtist
		default:
			return playRequest{}, "Invalid play mode. Use auto, track, album, or artist."
		}
	}

	s := strings.TrimSpace(raw)
	if s == "" {
		return playRequest{}, playUsageMessage(isSlash)
	}

	if !hasSlashMode {
		modeSet := false
		for s != "" {
			if !strings.HasPrefix(s, "-") {
				break
			}
			var tok, rest string
			if idx := strings.IndexAny(s, " \t\r\n"); idx >= 0 {
				tok = s[:idx]
				rest = strings.TrimSpace(s[idx+1:])
			} else {
				tok = s
				rest = ""
			}
			if tok == "--" {
				s = rest
				break
			}
			var parsed playSearchMode
			switch tok {
			case "--track", "-t":
				parsed = playModeTrack
			case "--album", "-a":
				parsed = playModeAlbum
			case "--artist", "-r":
				parsed = playModeArtist
			default:
				return playRequest{}, fmt.Sprintf("Unknown flag %q. %s", tok, playUsageMessage(isSlash))
			}
			if modeSet && parsed != mode {
				return playRequest{}, "Conflicting search mode flags. Specify at most one of --track (-t), --album (-a), or --artist (-r)."
			}
			mode = parsed
			modeSet = true
			s = rest
		}
	}

	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	if s == "" {
		return playRequest{}, playUsageMessage(isSlash)
	}

	explicitFile := false
	if len(s) > 5 && strings.EqualFold(s[:5], "file:") {
		if mode == playModeAlbum || mode == playModeArtist {
			return playRequest{}, "file: paths are only supported for track playback, not --album or --artist searches."
		}
		explicitFile = true
		s = strings.TrimSpace(s[5:])
		if s == "" {
			return playRequest{}, playUsageMessage(isSlash)
		}
	}

	return playRequest{
		mode:         mode,
		query:        s,
		explicitFile: explicitFile,
	}, ""
}

func searchUsageMessage(isSlash bool) string {
	if isSlash {
		return "Usage: /search query:<text> | artist:<name> | album:<title> | track:<title>"
	}
	return "Usage: !search [--track|-t | --album|-a | --artist|-r] <query>"
}

func parseSearchArgs(raw, slashMode string, isSlash bool) (playRequest, string) {
	if strings.EqualFold(strings.TrimSpace(slashMode), "conflict") {
		return playRequest{}, "Specify only one of query, artist, album, or track."
	}
	mode := playModeAuto
	hasSlashMode := false
	if s := strings.ToLower(strings.TrimSpace(slashMode)); s != "" {
		hasSlashMode = true
		switch s {
		case "auto":
			mode = playModeAuto
		case "track":
			mode = playModeTrack
		case "album":
			mode = playModeAlbum
		case "artist":
			mode = playModeArtist
		default:
			return playRequest{}, "Invalid search mode. Use auto, track, album, or artist."
		}
	}

	s := strings.TrimSpace(raw)
	if s == "" {
		return playRequest{}, searchUsageMessage(isSlash)
	}

	if !hasSlashMode {
		modeSet := false
		for s != "" {
			if !strings.HasPrefix(s, "-") {
				break
			}
			var tok, rest string
			if idx := strings.IndexAny(s, " \t\r\n"); idx >= 0 {
				tok = s[:idx]
				rest = strings.TrimSpace(s[idx+1:])
			} else {
				tok = s
				rest = ""
			}
			if tok == "--" {
				s = rest
				break
			}
			var parsed playSearchMode
			switch tok {
			case "--track", "-t":
				parsed = playModeTrack
			case "--album", "-a":
				parsed = playModeAlbum
			case "--artist", "-r":
				parsed = playModeArtist
			default:
				return playRequest{}, fmt.Sprintf("Unknown flag %q. %s", tok, searchUsageMessage(isSlash))
			}
			if modeSet && parsed != mode {
				return playRequest{}, "Conflicting search mode flags. Specify at most one of --track (-t), --album (-a), or --artist (-r)."
			}
			mode = parsed
			modeSet = true
			s = rest
		}
	}

	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	if s == "" {
		return playRequest{}, searchUsageMessage(isSlash)
	}

	return playRequest{
		mode:  mode,
		query: s,
	}, ""
}

func (r *CommandRouter) runSearch(ctx context.Context, raw, slashMode string, isSlash bool) commandOutcome {
	req, errMsg := parseSearchArgs(raw, slashMode, isSlash)
	if errMsg != "" {
		return presentOutcome(nil, presentStatus(ToneError, "", errMsg), true)
	}
	if r.mediaIndex == nil {
		return presentOutcome(nil, presentStatus(ToneError, "", "Local media library indexing is unavailable."), true)
	}

	var (
		artists []audio.ArtistGroup
		albums  []audio.AlbumGroup
		tracks  []audio.MediaEntry
	)

	if req.mode == playModeAuto || req.mode == playModeArtist {
		res, err := r.mediaIndex.SearchArtists(ctx, req.query)
		if err != nil {
			return presentOutcome(nil, presentError("", "Unable to search local artists.", err), true)
		}
		if res.Status == audio.MatchFound && res.Artist != nil {
			artists = append(artists, *res.Artist)
		} else if res.Status == audio.MatchAmbiguous {
			for i := range res.Candidates {
				artists = append(artists, res.Candidates[i].Artist)
			}
		}
	}

	if req.mode == playModeAuto || req.mode == playModeAlbum {
		res, err := r.mediaIndex.SearchAlbums(ctx, req.query)
		if err != nil {
			return presentOutcome(nil, presentError("", "Unable to search local albums.", err), true)
		}
		if res.Status == audio.MatchFound && res.Album != nil {
			albums = append(albums, *res.Album)
		} else if res.Status == audio.MatchAmbiguous {
			for i := range res.Candidates {
				albums = append(albums, res.Candidates[i].Album)
			}
		}
	}

	if req.mode == playModeAuto || req.mode == playModeTrack {
		res, err := r.mediaIndex.SearchTracks(ctx, req.query)
		if err != nil {
			return presentOutcome(nil, presentError("", "Unable to search local tracks.", err), true)
		}
		if res.Status == audio.MatchFound && res.Match != nil {
			tracks = append(tracks, *res.Match)
		} else if res.Status == audio.MatchAmbiguous {
			for i := range res.Candidates {
				tracks = append(tracks, res.Candidates[i].Entry)
			}
		}
	}

	modeLabel := "artists, albums, or tracks"
	switch req.mode {
	case playModeArtist:
		modeLabel = "artists"
	case playModeAlbum:
		modeLabel = "albums"
	case playModeTrack:
		modeLabel = "tracks"
	}

	return presentOutcome(nil, presentSearchResults(req.query, modeLabel, artists, albums, tracks), false)
}

func (r *CommandRouter) runPlay(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName, query, slashMode string, isSlash bool, preferredID string) commandOutcome {
	req, errMsg := parsePlayArgs(query, slashMode, isSlash)
	if errMsg != "" {
		return presentOutcome(nil, presentStatus(ToneError, "", errMsg), true)
	}

	switch req.mode {
	case playModeAlbum:
		return r.runPlayAlbum(ctx, guildID, targetChannel, textChannelID, authorID, authorName, req.query, preferredID)
	case playModeArtist:
		return r.runPlayArtist(ctx, guildID, targetChannel, textChannelID, authorID, authorName, req.query, preferredID)
	default:
		// Default (!play <query>) and --track (-t) resolve and play a track.
		return r.runPlayTrack(ctx, guildID, targetChannel, textChannelID, authorID, authorName, req, preferredID)
	}
}

func (r *CommandRouter) runPlayTrack(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName string, req playRequest, preferredID string) commandOutcome {
	if !req.explicitFile && audio.LooksLikeHTTPURL(req.query) {
		canonicalURL, urlErr := audio.ParseYouTubeVideoURL(req.query)
		if urlErr != nil {
			if errors.Is(urlErr, audio.ErrYouTubePlaylistUnsupported) {
				if req.mode == playModeTrack {
					return presentOutcome(nil, presentStatus(ToneError, "", "Playlist URLs cannot be used with --track (-t). Use !play <playlist-url> instead."), true)
				}
				return r.runPlayYouTubePlaylist(ctx, guildID, targetChannel, textChannelID, authorID, authorName, req.query, preferredID)
			}
			return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(urlErr)), true)
		}
		if r.youtubeResolveStreamFn == nil && r.youtubeResolveFn == nil {
			return presentOutcome(nil, presentStatus(ToneError, "", "YouTube playback is not configured."), true)
		}
		startup := audio.NewStartupTrace("youtube", uint64(guildID), r.logger)
		resolveStart := time.Now()
		var (
			meta   audio.TrackMetadata
			stream *audio.YouTubeStreamInfo
			resErr error
		)
		if r.youtubeResolveFn != nil {
			meta, resErr = r.youtubeResolveFn(ctx, canonicalURL)
		} else {
			var resolved audio.ResolvedYouTubeVideo
			resolved, resErr = r.youtubeResolveStreamFn(ctx, canonicalURL)
			meta = resolved.Metadata
			stream = resolved.Stream
		}
		resolveDur := time.Since(resolveStart)
		if resErr != nil {
			startup.LogStage(r.logger, "youtube_resolve", "error", resolveDur, resErr)
			return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(resErr)), true)
		}
		startup.LogStage(r.logger, "youtube_resolve", "ok", resolveDur, nil)
		if strings.TrimSpace(meta.Provider) == "" {
			meta.Provider = "youtube"
		}
		if strings.TrimSpace(meta.SourceURL) == "" {
			meta.SourceURL = canonicalURL
		}
		return r.enqueueSingleTrack(ctx, guildID, targetChannel, textChannelID, authorID, authorName, canonicalURL, meta, preferredID, stream, startup)
	}

	resolvedExact, exactErr := audio.ResolveMediaPath(r.mediaRootDir, req.query)
	if exactErr == nil {
		var meta audio.TrackMetadata
		if r.probeMetaFn != nil {
			meta = r.probeMetaFn(ctx, resolvedExact)
		} else {
			meta = audio.TrackMetadata{
				Title:    filepath.Base(resolvedExact),
				Provider: "local",
			}
		}
		return r.enqueueSingleTrack(ctx, guildID, targetChannel, textChannelID, authorID, authorName, resolvedExact, meta, preferredID, nil, nil)
	}
	if req.explicitFile || r.mediaIndex == nil {
		if r.mediaIndex == nil && strings.TrimSpace(r.mediaRootDir) == "" {
			return presentOutcome(nil, presentStatus(ToneError, "", "Local media library is not configured; provide a supported YouTube video URL."), true)
		}
		return presentOutcome(nil, presentError("", "Invalid media file.", exactErr), true)
	}

	searchRes, searchErr := r.mediaIndex.SearchTracks(ctx, req.query)
	if searchErr != nil {
		return presentOutcome(nil, presentError("", "Unable to search local media library.", searchErr), true)
	}
	switch searchRes.Status {
	case audio.MatchNone:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching track found in the local media library for %q.", req.query)), true)
	case audio.MatchAmbiguous:
		return presentOutcome(nil, presentPlayAmbiguous("", req.query, searchRes.Candidates), true)
	case audio.MatchFound:
		return r.enqueueMatchedTrack(ctx, guildID, targetChannel, textChannelID, authorID, authorName, searchRes.Match, req.query, preferredID)
	default:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching track found in the local media library for %q.", req.query)), true)
	}
}

func (r *CommandRouter) runPlayAlbum(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName, query, preferredID string) commandOutcome {
	if r.mediaIndex == nil {
		return presentOutcome(nil, presentStatus(ToneError, "", "Local media library indexing is unavailable."), true)
	}
	albumRes, err := r.mediaIndex.SearchAlbums(ctx, query)
	if err != nil {
		return presentOutcome(nil, presentError("", "Unable to search local albums.", err), true)
	}
	switch albumRes.Status {
	case audio.MatchNone:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching album found in the local media library for %q.", query)), true)
	case audio.MatchAmbiguous:
		lines := make([]string, 0, len(albumRes.Candidates))
		for i := range albumRes.Candidates {
			alb := albumRes.Candidates[i].Album
			label := fmt.Sprintf("%d. [Album] %s", i+1, alb.Title)
			if artist := strings.TrimSpace(alb.Artist); artist != "" {
				label += " — " + artist
			}
			meta := pluralTracks(alb.TrackCount)
			if alb.TotalDuration > 0 {
				meta += ", " + formatTrackDuration(alb.TotalDuration)
			}
			label += fmt.Sprintf(" (%s)", meta)
			lines = append(lines, label)
		}
		return presentOutcome(nil, presentPlayEntityAmbiguous("", "album", query, lines), true)
	case audio.MatchFound:
		if albumRes.Album == nil {
			return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching album found in the local media library for %q.", query)), true)
		}
		return r.enqueueAlbum(ctx, guildID, targetChannel, textChannelID, authorID, authorName, *albumRes.Album, preferredID)
	default:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching album found in the local media library for %q.", query)), true)
	}
}

func (r *CommandRouter) runPlayArtist(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName, query, preferredID string) commandOutcome {
	if r.mediaIndex == nil {
		return presentOutcome(nil, presentStatus(ToneError, "", "Local media library indexing is unavailable."), true)
	}
	artistRes, err := r.mediaIndex.SearchArtists(ctx, query)
	if err != nil {
		return presentOutcome(nil, presentError("", "Unable to search local artists.", err), true)
	}
	switch artistRes.Status {
	case audio.MatchNone:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching artist found in the local media library for %q.", query)), true)
	case audio.MatchAmbiguous:
		lines := make([]string, 0, len(artistRes.Candidates))
		for i := range artistRes.Candidates {
			art := artistRes.Candidates[i].Artist
			label := fmt.Sprintf("%d. [Artist] %s (%d album", i+1, art.Name, len(art.Albums))
			if len(art.Albums) != 1 {
				label += "s"
			}
			label += ")"
			lines = append(lines, label)
		}
		return presentOutcome(nil, presentPlayEntityAmbiguous("", "artist", query, lines), true)
	case audio.MatchFound:
		if artistRes.Artist == nil {
			return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching artist found in the local media library for %q.", query)), true)
		}
		return r.enqueueArtist(ctx, guildID, targetChannel, textChannelID, authorID, authorName, *artistRes.Artist, preferredID)
	default:
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching artist found in the local media library for %q.", query)), true)
	}
}

func (r *CommandRouter) enqueueMatchedTrack(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName string, match *audio.MediaEntry, query, preferredID string) commandOutcome {
	if match == nil {
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("No matching track found in the local media library for %q.", query)), true)
	}
	revalidated, revalErr := audio.ResolveMediaPath(r.mediaRootDir, match.RelPath)
	if revalErr != nil {
		r.mediaIndex.DeleteEntry(ctx, match.RelPath)
		return presentOutcome(nil, presentStatus(ToneError, "", "The matched local media file is no longer available."), true)
	}
	meta := match.Metadata
	if strings.TrimSpace(meta.Provider) == "" {
		meta.Provider = "local"
	}
	return r.enqueueSingleTrack(ctx, guildID, targetChannel, textChannelID, authorID, authorName, revalidated, meta, preferredID, nil, nil)
}

func (r *CommandRouter) ensureSessionThread(ctx context.Context, id *BotIdentity, guildID, voiceChannelID, textChannelID snowflake.ID) {
	if id != nil && id.Client != nil && id.Client.sessionThreads != nil {
		id.Client.sessionThreads.EnsureSession(ctx, guildID, voiceChannelID, textChannelID)
	}
}

func (r *CommandRouter) runPlayYouTubePlaylist(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName, rawURL, preferredID string) commandOutcome {
	canonicalURL, err := audio.ParseYouTubePlaylistURL(rawURL)
	if err != nil {
		return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(err)), true)
	}
	if r.youtubeResolvePlaylistFn == nil {
		return presentOutcome(nil, presentStatus(ToneError, "", "YouTube playback is not configured."), true)
	}

	playlistKind := string(audio.PlaylistKindOrdinary)
	if strings.Contains(strings.ToUpper(canonicalURL), "LIST=RD") {
		playlistKind = string(audio.PlaylistKindRadioMix)
	}
	resolveStart := time.Now()
	pl, err := r.youtubeResolvePlaylistFn(ctx, canonicalURL)
	if err != nil {
		resolveDur := time.Since(resolveStart)
		if r.logger != nil {
			r.logger.Warn("youtube playlist resolution failed",
				slog.Uint64("guild_id", uint64(guildID)),
				slog.String("playlist_kind", playlistKind),
				slog.Int64("duration_ms", resolveDur.Milliseconds()),
				slog.Any("err", err),
			)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return presentOutcome(nil, presentStatus(ToneError, "", "Timed out loading the YouTube playlist or mix. Please try again."), true)
		}
		return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(err)), true)
	}
	if len(pl.Entries) == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(audio.ErrYouTubePlaylistEmpty)), true)
	}

	var (
		specs    = make([]TrackSpec, 0, len(pl.Entries))
		totalDur time.Duration
		seenIDs  map[string]struct{}
	)
	if pl.Kind == audio.PlaylistKindRadioMix {
		seenIDs = make(map[string]struct{}, len(pl.Entries))
	}
	for _, entry := range pl.Entries {
		meta := entry.Metadata
		if strings.TrimSpace(meta.Provider) == "" {
			meta.Provider = "youtube"
		}
		if strings.TrimSpace(meta.SourceURL) == "" {
			continue
		}
		if seenIDs != nil {
			dedupeKey := strings.TrimSpace(entry.ID)
			if dedupeKey == "" {
				dedupeKey = strings.TrimSpace(meta.SourceURL)
			}
			if _, seen := seenIDs[dedupeKey]; seen {
				continue
			}
			seenIDs[dedupeKey] = struct{}{}
		}
		title := strings.TrimSpace(meta.Title)
		if title == "" {
			title = meta.SourceURL
			meta.Title = title
		}
		if meta.Duration > 0 {
			totalDur += meta.Duration
		}
		specs = append(specs, TrackSpec{
			Source:          meta.SourceURL,
			DisplayName:     title,
			Metadata:        meta,
			RequestedBy:     authorID,
			RequestedByName: authorName,
			Stream:          nil, // Lazy per-track stream opening on playback.
		})
	}
	if len(specs) == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", youtubeUserError(audio.ErrYouTubePlaylistEmpty)), true)
	}

	id, _, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	if err != nil {
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}

	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneError, id.ID, "Playlist queueing requires an active playback manager."), true)
	}
	r.ensureSessionThread(ctx, id, guildID, targetChannel, textChannelID)

	res, err := pb.PlayBatch(ctx, guildID, specs)
	if err != nil {
		if errors.Is(err, ErrQueueFull) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, fmt.Sprintf("Playback queue does not have room for %s from playlist %q (maximum %s pending).", pluralTracks(len(specs)), pl.Title, pluralTracks(pb.MaxQueueLen()))), true)
		}
		if errors.Is(err, ErrPlaybackResetInProgress) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback is currently resetting. Try again in a moment."), true)
		}
		if errors.Is(err, ErrPlaybackClosed) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback manager is shutting down."), true)
		}
		return presentOutcome(id, presentError(id.ID, fmt.Sprintf("Unable to queue playlist %q.", pl.Title), err), true)
	}
	return presentOutcome(id, presentYouTubePlaylistPlay(id.ID, pl, totalDur, res, r.resolvePlaybackContext(id, guildID)), false)
}

func youtubeUserError(err error) string {
	switch {
	case errors.Is(err, audio.ErrYouTubeRadioUnsupported):
		return "YouTube radio/mix playlist-only URLs (RD...) are not supported without a seed video. Use a watch?v=...&list=RD... URL instead."
	case errors.Is(err, audio.ErrYouTubePlaylistEmpty):
		return "This YouTube playlist contains no playable videos."
	case errors.Is(err, audio.ErrYouTubePlaylistTooLarge):
		return "This YouTube playlist exceeds the maximum supported size."
	case errors.Is(err, audio.ErrYouTubePlaylistUnsupported):
		return "YouTube playlist URLs require a valid playlist ID."
	case errors.Is(err, audio.ErrYouTubeLiveStream):
		return "Live YouTube streams are not supported."
	case errors.Is(err, audio.ErrInvalidYouTubeURL):
		return "Unsupported or invalid YouTube URL. Provide an https:// YouTube video URL."
	case errors.Is(err, audio.ErrYouTubeUnavailable):
		return "This YouTube video is unavailable (private, deleted, or restricted)."
	case errors.Is(err, audio.ErrYouTubeExtractorUnavailable):
		return "YouTube playback is unavailable because yt-dlp could not be started."
	case errors.Is(err, audio.ErrYouTubeMetadataTooLarge):
		return "Unable to load YouTube video metadata (response exceeded size limit)."
	case errors.Is(err, context.DeadlineExceeded):
		return "Timed out resolving YouTube video."
	case errors.Is(err, context.Canceled):
		return "YouTube lookup was canceled."
	default:
		return fmt.Sprintf("Unable to play YouTube video: %s", presentUserError(err))
	}
}

func (r *CommandRouter) enqueueSingleTrack(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName, absPath string, meta audio.TrackMetadata, preferredID string, stream *audio.YouTubeStreamInfo, startup *audio.StartupTrace) commandOutcome {
	joinStart := time.Now()
	id, existingConn, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	joinDur := time.Since(joinStart)
	if err != nil {
		if startup != nil {
			startup.LogStage(r.logger, "voice_connect", "error", joinDur, err)
		}
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}
	if startup != nil {
		startup.LogStage(r.logger, "voice_connect", "ok", joinDur, nil, slog.Bool("already_connected", existingConn))
	}

	if pb := r.playbackFn(id); pb != nil {
		r.ensureSessionThread(ctx, id, guildID, targetChannel, textChannelID)
		displayName := strings.TrimSpace(meta.Title)
		if displayName == "" {
			displayName = filepath.Base(absPath)
		}
		res, err := pb.Play(ctx, guildID, TrackSpec{
			Source:          absPath,
			DisplayName:     displayName,
			Metadata:        meta,
			RequestedBy:     authorID,
			RequestedByName: authorName,
			Stream:          stream,
			Startup:         startup,
		})
		if err != nil {
			if errors.Is(err, ErrQueueFull) {
				return presentOutcome(id, presentStatus(ToneError, id.ID, fmt.Sprintf("Playback queue is full (maximum %s).", pluralTracks(pb.MaxQueueLen()))), true)
			}
			return presentOutcome(id, presentError(id.ID, "Unable to play track.", err), true)
		}
		if res.StartedNow {
			return presentOutcome(id, presentPlayStarted(id.ID, res, r.resolvePlaybackContext(id, guildID)), false)
		}
		return presentOutcome(id, presentPlayQueued(id.ID, res), false)
	}

	// Fallback path for unit tests constructing CommandRouter without PlaybackManager.
	pcmSrc, err := r.newPCMFn(ctx, absPath, audio.FFmpegOptions{BinaryPath: r.ffmpegPath})
	if err != nil {
		return presentOutcome(id, presentError(id.ID, "Unable to open media decoder.", err), true)
	}
	encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
	if err != nil {
		_ = pcmSrc.Close()
		return presentOutcome(id, presentError(id.ID, "Unable to initialize Opus encoder.", err), true)
	}
	if err := r.setSourceFn(id, ctx, guildID, encSrc); err != nil {
		_ = encSrc.Close()
		return presentOutcome(id, presentError(id.ID, "Unable to start playback.", err), true)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, fmt.Sprintf("Playback queued: %s", safeFilename(filepath.Base(absPath)))), false)
}

func (r *CommandRouter) enqueueAlbum(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName string, album audio.AlbumGroup, preferredID string) commandOutcome {
	if len(album.Tracks) == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("Album %q contains no playable tracks.", album.Title)), true)
	}

	// Preflight: validate every track on disk before touching voice or playback queue.
	specs := make([]TrackSpec, 0, len(album.Tracks))
	for _, tr := range album.Tracks {
		revalidated, revalErr := audio.ResolveMediaPath(r.mediaRootDir, tr.RelPath)
		if revalErr != nil {
			r.mediaIndex.DeleteEntry(ctx, tr.RelPath)
			return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("Unable to queue album %q: track %q is no longer available.", album.Title, tr.RelPath)), true)
		}
		meta := tr.Metadata
		if strings.TrimSpace(meta.Provider) == "" {
			meta.Provider = "local"
		}
		specs = append(specs, TrackSpec{
			Source:          revalidated,
			DisplayName:     filepath.Base(revalidated),
			Metadata:        meta,
			RequestedBy:     authorID,
			RequestedByName: authorName,
		})
	}

	id, _, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	if err != nil {
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}

	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneError, id.ID, "Album queueing requires an active playback manager."), true)
	}
	r.ensureSessionThread(ctx, id, guildID, targetChannel, textChannelID)

	res, err := pb.PlayBatch(ctx, guildID, specs)
	if err != nil {
		if errors.Is(err, ErrQueueFull) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, fmt.Sprintf("Playback queue does not have room for %s from %q (maximum %s pending).", pluralTracks(len(specs)), album.Title, pluralTracks(pb.MaxQueueLen()))), true)
		}
		if errors.Is(err, ErrPlaybackResetInProgress) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback is currently resetting. Try again in a moment."), true)
		}
		if errors.Is(err, ErrPlaybackClosed) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback manager is shutting down."), true)
		}
		return presentOutcome(id, presentError(id.ID, fmt.Sprintf("Unable to queue album %q.", album.Title), err), true)
	}
	return presentOutcome(id, presentAlbumPlay(id.ID, album, res, r.resolvePlaybackContext(id, guildID)), false)
}

func (r *CommandRouter) enqueueArtist(ctx context.Context, guildID, targetChannel, textChannelID, authorID snowflake.ID, authorName string, artist audio.ArtistGroup, preferredID string) commandOutcome {
	// Only queue albums owned by the artist (never compilation/guest appearances).
	if len(artist.Albums) == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("Artist %q has no owned albums to play.", artist.Name)), true)
	}

	var (
		specs    []TrackSpec
		totalDur time.Duration
	)
	seen := make(map[string]struct{})
	for _, alb := range artist.Albums {
		for _, tr := range alb.Tracks {
			if _, dup := seen[tr.RelPath]; dup {
				continue
			}
			seen[tr.RelPath] = struct{}{}
			revalidated, revalErr := audio.ResolveMediaPath(r.mediaRootDir, tr.RelPath)
			if revalErr != nil {
				r.mediaIndex.DeleteEntry(ctx, tr.RelPath)
				return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("Unable to queue artist %q: track %q is no longer available.", artist.Name, tr.RelPath)), true)
			}
			meta := tr.Metadata
			if strings.TrimSpace(meta.Provider) == "" {
				meta.Provider = "local"
			}
			if meta.Duration > 0 {
				totalDur += meta.Duration
			}
			specs = append(specs, TrackSpec{
				Source:          revalidated,
				DisplayName:     filepath.Base(revalidated),
				Metadata:        meta,
				RequestedBy:     authorID,
				RequestedByName: authorName,
			})
		}
	}
	if len(specs) == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", fmt.Sprintf("Artist %q contains no playable tracks.", artist.Name)), true)
	}

	id, _, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	if err != nil {
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}

	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneError, id.ID, "Artist queueing requires an active playback manager."), true)
	}
	r.ensureSessionThread(ctx, id, guildID, targetChannel, textChannelID)

	res, err := pb.PlayBatch(ctx, guildID, specs)
	if err != nil {
		if errors.Is(err, ErrQueueFull) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, fmt.Sprintf("Playback queue does not have room for %s from %q (maximum %s pending).", pluralTracks(len(specs)), artist.Name, pluralTracks(pb.MaxQueueLen()))), true)
		}
		if errors.Is(err, ErrPlaybackResetInProgress) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback is currently resetting. Try again in a moment."), true)
		}
		if errors.Is(err, ErrPlaybackClosed) {
			return presentOutcome(id, presentStatus(ToneError, id.ID, "Playback manager is shutting down."), true)
		}
		return presentOutcome(id, presentError(id.ID, fmt.Sprintf("Unable to queue artist %q.", artist.Name), err), true)
	}
	return presentOutcome(id, presentArtistPlay(id.ID, artist, totalDur, res, r.resolvePlaybackContext(id, guildID)), false)
}

func (r *CommandRouter) runNowPlaying(guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), false)
	}
	return presentOutcome(id, presentNowPlaying(id.ID, pb.Snapshot(guildID), r.resolvePlaybackContext(id, guildID)), false)
}

func (r *CommandRouter) runQueue(guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback queue is empty."), false)
	}
	return presentOutcome(id, presentQueue(id.ID, pb.Snapshot(guildID), r.resolvePlaybackContext(id, guildID)), false)
}

func (r *CommandRouter) runSkip(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), true)
	}
	skipped, next, err := pb.Skip(ctx, guildID)
	if skipped == nil && err == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), false)
	}
	if err != nil {
		if next != nil {
			return presentOutcome(id, presentSkipWarning(id.ID, *skipped, *next, err), true)
		}
		return presentOutcome(id, presentError(id.ID, "Unable to skip track.", err), true)
	}
	return presentOutcome(id, presentSkip(id.ID, *skipped, next), false)
}

func (r *CommandRouter) runPause(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), true)
	}
	changed, err := pb.Pause(ctx, guildID)
	if err != nil {
		return presentOutcome(id, presentError(id.ID, "Unable to pause playback.", err), true)
	}
	if !changed {
		snap := pb.Snapshot(guildID)
		if snap.State == PlaybackPaused {
			return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback is already paused."), false)
		}
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), false)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, "Playback paused."), false)
}

func (r *CommandRouter) runResume(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback is not paused."), true)
	}
	changed, err := pb.Resume(ctx, guildID)
	if err != nil {
		return presentOutcome(id, presentError(id.ID, "Unable to resume playback.", err), true)
	}
	if !changed {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback is not paused."), false)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, "Playback resumed."), false)
}

func (r *CommandRouter) runClear(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback queue is already empty."), false)
	}
	cleared, err := pb.Clear(ctx, guildID)
	if err != nil {
		return presentOutcome(id, presentError(id.ID, "Unable to clear queue.", err), true)
	}
	if cleared == 0 {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Playback queue is already empty."), false)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, fmt.Sprintf("Cleared %s from queue.", pluralTracks(cleared))), false)
}

func (r *CommandRouter) runStop(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", msg), true)
	}
	if pb := r.playbackFn(id); pb != nil {
		if err := pb.Stop(ctx, guildID); err != nil {
			return presentOutcome(id, presentError(id.ID, "Unable to stop playback.", err), true)
		}
		return presentOutcome(id, presentStop(id.ID), false)
	}
	err := r.clearSrcFn(id, ctx, guildID)
	if errors.Is(err, voice.ErrSessionNotFound) {
		return presentOutcome(id, presentStatus(ToneInfo, id.ID, "Nothing is currently playing."), false)
	}
	if err != nil {
		return presentOutcome(id, presentError(id.ID, "Unable to stop playback.", err), true)
	}
	return presentOutcome(id, presentStatus(ToneSuccess, id.ID, "Playback stopped."), false)
}

func (r *CommandRouter) resolvePlaybackContext(id *BotIdentity, guildID snowflake.ID) PlaybackContext {
	pctx := PlaybackContext{GuildID: guildID}
	if id == nil {
		return pctx
	}
	pctx.IdentityID = id.ID
	if r.sessionStateFn == nil {
		return pctx
	}
	st, ch, ok := r.sessionStateFn(id, guildID)
	if !ok || ch == 0 || (st != voice.StateConnected && st != voice.StateMoving) {
		return pctx
	}
	pctx.ChannelID = ch
	if id.Client != nil {
		pctx.ChannelName = id.Client.ChannelName(ch)
	} else {
		pctx.ChannelName = fmt.Sprintf("#%d", ch)
	}
	return pctx
}

func effectiveMessageAuthorName(author disgodiscord.User, member *disgodiscord.Member) string {
	if member != nil {
		if name := strings.TrimSpace(member.EffectiveName()); name != "" {
			return name
		}
	}
	return strings.TrimSpace(author.EffectiveName())
}

func effectiveInteractionUserName(user disgodiscord.User, member *disgodiscord.ResolvedMember) string {
	if member != nil {
		if name := strings.TrimSpace(member.EffectiveName()); name != "" {
			return name
		}
	}
	return strings.TrimSpace(user.EffectiveName())
}

func (r *CommandRouter) resolvePrefixExecutionClient(source *Client, guildID, authorID snowflake.ID) *Client {
	return r.resolvePrefixReplyClient(source, guildID, authorID, nil)
}

func (r *CommandRouter) resolvePrefixReplyClient(source *Client, guildID, authorID snowflake.ID, explicit *BotIdentity) *Client {
	if explicit != nil && explicit.Client != nil {
		return explicit.Client
	}
	if r != nil && r.registry != nil {
		if r.voiceStateFn != nil && guildID != 0 && authorID != 0 {
			if vs, ok := r.voiceStateFn(source, guildID, authorID); ok && vs.ChannelID != nil && *vs.ChannelID != 0 {
				if id, _, found := r.lookupChannelIdentity(guildID, *vs.ChannelID); found && id != nil && id.Client != nil {
					return id.Client
				}
			}
		}
		for _, bi := range r.registry.Identities() {
			if bi != nil && bi.Client != nil {
				return bi.Client
			}
		}
	}
	return source
}

func allocationErrorMessage(err error) string {
	switch {
	case errors.Is(err, ErrNoAvailableIdentity):
		return "All bot identities are currently busy in this server."
	case errors.Is(err, ErrRegistryClosed):
		return "Cadence is shutting down."
	case errors.Is(err, ErrReservationLost):
		return "Voice connection was interrupted before confirmation; please try again."
	case errors.Is(err, voice.ErrOperationInProgress):
		return "A voice operation is already in progress for this channel."
	default:
		return fmt.Sprintf("Unable to allocate bot identity: %v", err)
	}
}

// ======================================================================================
// Standalone commandHandler (single-client mode)
// ======================================================================================
type commandHandler struct {
	client       *Client
	mediaRootDir string
	ffmpegPath   string
	locks        *guildLockTable

	// Testable seams for unit testing without live Discord REST or FFmpeg.
	newPCMFn     func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error)
	voiceStateFn func(guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool)
	replyFn      func(ctx context.Context, channelID snowflake.ID, content string)
	joinFn       func(ctx context.Context, guildID, channelID snowflake.ID) error
	moveFn       func(ctx context.Context, guildID, channelID snowflake.ID) error
	leaveFn      func(ctx context.Context, guildID snowflake.ID) error
	setSourceFn  func(ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error
	clearSrcFn   func(ctx context.Context, guildID snowflake.ID) error
	sessionFn    func(guildID snowflake.ID) (*voice.GuildSession, bool)
}

func newCommandHandler(client *Client, mediaRootDir, ffmpegPath string) *commandHandler {
	h := &commandHandler{
		client:       client,
		mediaRootDir: strings.TrimSpace(mediaRootDir),
		ffmpegPath:   strings.TrimSpace(ffmpegPath),
		locks:        newGuildLockTable(),
	}
	h.newPCMFn = func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return audio.NewFFmpegPCMSource(ctx, path, opts)
	}
	h.voiceStateFn = func(guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return client.VoiceState(guildID, userID)
	}
	h.replyFn = func(ctx context.Context, channelID snowflake.ID, content string) {
		client.Reply(ctx, channelID, content)
	}
	h.joinFn = client.Join
	h.moveFn = client.Move
	h.leaveFn = client.Leave
	h.setSourceFn = client.SetSource
	h.clearSrcFn = client.ClearSource
	h.sessionFn = func(guildID snowflake.ID) (*voice.GuildSession, bool) {
		if client == nil || client.sessions == nil {
			return nil, false
		}
		return client.sessions.Get(guildID)
	}
	return h
}

func (h *commandHandler) handleGuildMessageCreate(e *events.GuildMessageCreate) {
	if e == nil || e.GuildID == 0 {
		return
	}
	author := e.Message.Author
	if author.Bot || author.System {
		return
	}
	if h.client != nil {
		if botID := h.client.BotUserID(); botID != 0 && author.ID == botID {
			return
		}
	}

	cmd, arg, ok := parsePlaybackCommand(e.Message.Content)
	if !ok {
		return
	}

	opCtx, done, admitted := h.client.admitCommandOp(context.Background())
	if !admitted {
		return
	}

	guildID := e.GuildID
	channelID := e.ChannelID
	authorID := author.ID

	go func() {
		defer done()
		unlock := h.locks.Lock(guildID)
		defer unlock()

		switch cmd {
		case "join":
			vs, ok := h.voiceStateFn(guildID, authorID)
			if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
				h.replyFn(opCtx, channelID, wrapCodeBlock("Join a voice channel in this server first."))
				return
			}
			if err := h.ensureVoiceChannel(opCtx, guildID, *vs.ChannelID); err != nil {
				h.replyFn(opCtx, channelID, formatIdentityError("", "Unable to connect to voice channel.", err))
				return
			}
			h.replyFn(opCtx, channelID, wrapCodeBlock("Joined voice channel."))
		case "leave":
			if err := h.leaveFn(opCtx, guildID); err != nil {
				h.replyFn(opCtx, channelID, formatIdentityError("", "Unable to leave voice channel.", err))
				return
			}
			h.replyFn(opCtx, channelID, wrapCodeBlock("Left voice channel."))
		case "play":
			h.executePlay(opCtx, guildID, channelID, authorID, arg)
		case "stop":
			h.executeStop(opCtx, guildID, channelID)
		}
	}()
}

func (h *commandHandler) executePlay(ctx context.Context, guildID, textChannelID, authorID snowflake.ID, relPath string) {
	if relPath == "" {
		h.replyFn(ctx, textChannelID, wrapCodeBlock("Usage: !play <local-file>"))
		return
	}

	vs, ok := h.voiceStateFn(guildID, authorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		h.replyFn(ctx, textChannelID, wrapCodeBlock("Join a voice channel in this server before using !play."))
		return
	}
	targetVoiceChannel := *vs.ChannelID

	absPath, err := audio.ResolveMediaPath(h.mediaRootDir, relPath)
	if err != nil {
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Invalid media file.", err))
		return
	}

	pcmSrc, err := h.newPCMFn(ctx, absPath, audio.FFmpegOptions{
		BinaryPath: h.ffmpegPath,
	})
	if err != nil {
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Unable to open media decoder.", err))
		return
	}

	encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
	if err != nil {
		_ = pcmSrc.Close()
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Unable to initialize Opus encoder.", err))
		return
	}

	if err := h.ensureVoiceChannel(ctx, guildID, targetVoiceChannel); err != nil {
		_ = encSrc.Close()
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Unable to connect to voice channel.", err))
		return
	}

	if err := h.setSourceFn(ctx, guildID, encSrc); err != nil {
		_ = encSrc.Close()
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Unable to start playback.", err))
		return
	}

	h.replyFn(ctx, textChannelID, wrapCodeBlock("Playback queued: "+safeFilename(filepath.Base(absPath))))
}

func (h *commandHandler) ensureVoiceChannel(ctx context.Context, guildID, targetChannelID snowflake.ID) error {
	if sess, ok := h.sessionFn(guildID); ok && sess.State() == voice.StateConnected {
		if sess.Snapshot().ChannelID == targetChannelID {
			return nil
		}
		return h.moveFn(ctx, guildID, targetChannelID)
	}
	err := h.joinFn(ctx, guildID, targetChannelID)
	if errors.Is(err, voice.ErrAlreadyConnected) {
		return h.moveFn(ctx, guildID, targetChannelID)
	}
	return err
}

func (h *commandHandler) executeStop(ctx context.Context, guildID, textChannelID snowflake.ID) {
	err := h.clearSrcFn(ctx, guildID)
	if errors.Is(err, voice.ErrSessionNotFound) {
		h.replyFn(ctx, textChannelID, wrapCodeBlock("Nothing is currently playing."))
		return
	}
	if err != nil {
		h.replyFn(ctx, textChannelID, formatIdentityError("", "Unable to stop playback.", err))
		return
	}
	h.replyFn(ctx, textChannelID, wrapCodeBlock("Playback stopped."))
}

const maxEmptyChannelGrace = 24 * time.Hour

func defaultCanManageGuild(source *Client, guildID, userID snowflake.ID, member *disgodiscord.Member) bool {
	if source == nil || source.raw == nil || guildID == 0 || userID == 0 {
		return false
	}
	guild, guildOK := source.raw.Caches.Guild(guildID)
	if !guildOK {
		return false
	}
	if guild.OwnerID == userID {
		return true
	}
	if member == nil {
		cached, ok := source.raw.Caches.Member(guildID, userID)
		if !ok {
			return false
		}
		member = &cached
	}
	perms := source.raw.Caches.MemberPermissions(*member)
	return perms.Has(disgodiscord.PermissionManageGuild) || perms.Has(disgodiscord.PermissionAdministrator)
}

func formatGraceDuration(d time.Duration) string {
	if d <= 0 {
		return "disabled (0s)"
	}
	return d.String()
}

func parseEmptyChannelGraceInput(raw string) (*int64, string, bool) {
	val := strings.TrimSpace(raw)
	if val == "" {
		return nil, "Usage: !settings empty-channel-grace <duration|default> or /settings empty-channel-grace duration:<duration|default>", false
	}
	lower := strings.ToLower(val)
	if lower == "default" || lower == "reset" {
		return nil, "", true
	}
	if lower == "0" {
		zero := int64(0)
		return &zero, "", true
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		return nil, fmt.Sprintf("Invalid duration %q. Use a Go duration such as 30s, 2m, 0s, or default.", val), false
	}
	if d < 0 {
		return nil, "Empty-channel grace period cannot be negative.", false
	}
	if d > maxEmptyChannelGrace {
		return nil, fmt.Sprintf("Empty-channel grace period cannot exceed %s.", maxEmptyChannelGrace), false
	}
	if d > 0 && d < time.Millisecond {
		return nil, "Empty-channel grace period must be 0s or at least 1ms.", false
	}
	ms := d.Milliseconds()
	return &ms, "", true
}

func (r *CommandRouter) runSettings(ctx context.Context, source *Client, req commandRequest) commandOutcome {
	fields := strings.Fields(strings.TrimSpace(req.Arg))
	sub := "show"
	var rest string
	if len(fields) > 0 {
		sub = strings.ToLower(fields[0])
		if len(fields) > 1 {
			rest = strings.Join(fields[1:], " ")
		}
	}

	switch sub {
	case "show":
		return r.runSettingsShow(ctx, source, req)
	case "empty-channel-grace":
		return r.runSettingsEmptyChannelGrace(ctx, source, req, rest)
	default:
		return presentOutcome(nil, presentStatus(ToneError, "", "Usage: !settings [show|empty-channel-grace <duration|default>]"), true)
	}
}

func (r *CommandRouter) runSettingsShow(ctx context.Context, source *Client, req commandRequest) commandOutcome {
	if ctx == nil {
		ctx = context.Background()
	}
	storageStatus := "disabled"
	var (
		hasOverride bool
		overrideMs  int64
		readErr     error
	)
	if r.guildSettings != nil {
		storageStatus = "enabled"
		lookupCtx, cancel := context.WithTimeout(ctx, guildSettingsLookupWait)
		settings, found, err := r.guildSettings.GetGuildSettings(lookupCtx, req.GuildID.String())
		cancel()
		if err != nil {
			readErr = err
			if source != nil && source.logger != nil {
				source.logger.Warn("failed to read guild settings for settings show",
					slog.String("guild_id", req.GuildID.String()),
					slog.Any("err", err),
				)
			}
		} else if found && settings.EmptyChannelGraceMs != nil {
			hasOverride = true
			overrideMs = *settings.EmptyChannelGraceMs
		}
	}

	effective := r.defaultEmptyChannelGrace
	sourceLabel := "global default"
	if hasOverride {
		sourceLabel = "server override"
		if overrideMs <= 0 {
			effective = 0
		} else {
			effective = time.Duration(overrideMs) * time.Millisecond
		}
	}

	graceText := fmt.Sprintf("%s (%s)", formatGraceDuration(effective), sourceLabel)
	globalText := formatGraceDuration(r.defaultEmptyChannelGrace)
	if readErr != nil {
		graceText = fmt.Sprintf("%s (fallback; storage read error)", globalText)
	}

	pres := ResponsePresentation{
		Tone:  ToneInfo,
		Title: "Server Settings",
		Fields: []PresentationField{
			{Name: "Empty Channel Grace", Value: graceText, Inline: false},
			{Name: "Global Default", Value: globalText, Inline: true},
			{Name: "Storage", Value: storageStatus, Inline: true},
		},
	}
	return presentOutcome(nil, pres, false)
}

func (r *CommandRouter) runSettingsEmptyChannelGrace(ctx context.Context, source *Client, req commandRequest, rawVal string) commandOutcome {
	if !req.CanManageGuild {
		return presentOutcome(nil, presentStatus(ToneError, "", "You need the Manage Server permission to update server settings."), true)
	}
	if r.guildSettings == nil {
		return presentOutcome(nil, presentStatus(ToneWarning, "", "Persistent server settings require storage to be enabled."), true)
	}

	gracePtr, errMsg, ok := parseEmptyChannelGraceInput(rawVal)
	if !ok {
		return presentOutcome(nil, presentStatus(ToneError, "", errMsg), true)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	updated, err := r.guildSettings.SetEmptyChannelGraceMs(writeCtx, req.GuildID.String(), gracePtr)
	cancel()
	if err != nil {
		if source != nil && source.logger != nil {
			source.logger.Warn("failed to persist guild settings",
				slog.String("guild_id", req.GuildID.String()),
				slog.Any("err", err),
			)
		}
		return presentOutcome(nil, presentStatus(ToneError, "", "Failed to save server settings. Please try again later."), true)
	}

	if r.registry != nil {
		r.registry.EvaluateEmptyChannel(req.GuildID)
	}

	var valueText string
	if updated.EmptyChannelGraceMs == nil {
		valueText = fmt.Sprintf("%s (global default)", formatGraceDuration(r.defaultEmptyChannelGrace))
	} else if *updated.EmptyChannelGraceMs <= 0 {
		valueText = "disabled (0s)"
	} else {
		valueText = (time.Duration(*updated.EmptyChannelGraceMs) * time.Millisecond).String()
	}

	pres := ResponsePresentation{
		Tone:  ToneSuccess,
		Title: "Server Settings Updated",
		Fields: []PresentationField{
			{Name: "Empty Channel Grace", Value: valueText, Inline: false},
		},
	}
	return presentOutcome(nil, pres, false)
}
