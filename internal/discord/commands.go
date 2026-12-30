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
	mediaRootDir             string
	ffmpegPath               string
	version                  string
	guildSettings            GuildSettingsStore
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
	probeMetaFn      func(ctx context.Context, path string) audio.TrackMetadata
	respondFn        func(source *Client, e *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error
	respondPresFn    func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation, ephemeral bool) error
	deferFn          func(source *Client, e *events.ApplicationCommandInteractionCreate) error
	updateRespFn     func(source *Client, e *events.ApplicationCommandInteractionCreate, content string) error
	updatePresFn     func(source *Client, e *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error
}

type commandRequest struct {
	Command        string
	Arg            string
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
	return &CommandRouter{
		registry:     reg,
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

	opCtx, done, admitted := source.admitCommandOp(context.Background())
	if !admitted {
		return
	}

	guildID := e.GuildID
	channelID := e.ChannelID
	authorID := author.ID
	authorName := effectiveMessageAuthorName(author, e.Message.Member)
	canManage := r.canManageGuildFn(source, guildID, authorID, e.Message.Member)

	go func() {
		defer done()
		unlock := r.locks.Lock(guildID)
		defer unlock()

		out := r.executeCommand(opCtx, source, commandRequest{
			Command:        cmd,
			Arg:            arg,
			GuildID:        guildID,
			TextChannelID:  channelID,
			AuthorID:       authorID,
			AuthorName:     authorName,
			CanManageGuild: canManage,
			IsSlash:        false,
		})
		targetClient := replyClient(source, out.Target)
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
	var arg string
	switch cmd {
	case "play":
		arg = strings.TrimSpace(data.String("file"))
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
			if msg == "Join a voice channel in this server first." || msg == "No bot identity is connected to your voice channel." || strings.HasPrefix(msg, "Usage:") {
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
	vs, ok := r.voiceStateFn(source, req.GuildID, req.AuthorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		return "Join a voice channel in this server first.", true
	}
	targetChannel := *vs.ChannelID

	if req.Command == "play" {
		if req.Arg == "" {
			return "Usage: /play file:<local-file>", true
		}
		if _, err := audio.ResolveMediaPath(r.mediaRootDir, req.Arg); err != nil {
			return presentUserError(err), true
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

	vs, ok := r.voiceStateFn(source, req.GuildID, req.AuthorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		return presentOutcome(nil, presentStatus(ToneError, "", "Join a voice channel in this server first."), true)
	}
	targetChannel := *vs.ChannelID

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
		return r.runPlay(ctx, req.GuildID, targetChannel, req.AuthorID, req.AuthorName, req.Arg, req.IsSlash, preferred)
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

func (r *CommandRouter) runPlay(ctx context.Context, guildID, targetChannel, authorID snowflake.ID, authorName, relPath string, isSlash bool, preferredID string) commandOutcome {
	if relPath == "" {
		usage := "Usage: !play <local-file>"
		if isSlash {
			usage = "Usage: /play file:<local-file>"
		}
		return presentOutcome(nil, presentStatus(ToneError, "", usage), true)
	}
	absPath, err := audio.ResolveMediaPath(r.mediaRootDir, relPath)
	if err != nil {
		return presentOutcome(nil, presentError("", "Invalid media file.", err), true)
	}

	var meta audio.TrackMetadata
	if r.probeMetaFn != nil {
		meta = r.probeMetaFn(ctx, absPath)
	} else {
		meta = audio.TrackMetadata{
			Title:    filepath.Base(absPath),
			Provider: "local",
		}
	}

	id, _, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	if err != nil {
		return presentOutcome(nil, presentErrorReason("", "Unable to join voice channel.", allocationErrorMessage(err)), true)
	}

	if pb := r.playbackFn(id); pb != nil {
		res, err := pb.Play(ctx, guildID, TrackSpec{
			Source:          absPath,
			DisplayName:     filepath.Base(absPath),
			Metadata:        meta,
			RequestedBy:     authorID,
			RequestedByName: authorName,
		})
		if err != nil {
			if errors.Is(err, ErrQueueFull) {
				return presentOutcome(id, presentStatus(ToneError, id.ID, fmt.Sprintf("Playback queue is full (maximum %s).", pluralTracks(DefaultMaxQueueLen))), true)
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

func replyClient(source *Client, id *BotIdentity) *Client {
	if id != nil && id.Client != nil {
		return id.Client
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
