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
	return "", "", false
}

// ======================================================================================
// CommandRouter (Multi-Identity)
// ======================================================================================
// CommandRouter deduplicates guild message commands across all registered bot identities
// and routes !join, !leave, !play, and !stop to the identity assigned to the caller's
// voice channel.
type CommandRouter struct {
	registry     *BotRegistry
	mediaRootDir string
	ffmpegPath   string
	version      string
	dedupe       *messageDeduper
	locks        *guildLockTable

	// Testable seams for unit tests without live Discord REST or FFmpeg.
	newPCMFn       func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error)
	voiceStateFn   func(source *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool)
	replyFn        func(source *Client, ctx context.Context, channelID snowflake.ID, content string)
	joinFn         func(id *BotIdentity, ctx context.Context, guildID, channelID snowflake.ID) error
	leaveFn        func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error
	setSourceFn    func(id *BotIdentity, ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error
	clearSrcFn     func(id *BotIdentity, ctx context.Context, guildID snowflake.ID) error
	sessionStateFn func(id *BotIdentity, guildID snowflake.ID) (voice.SessionState, snowflake.ID, bool)
	playbackFn     func(id *BotIdentity) *PlaybackManager
	respondFn      func(source *Client, e *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error
	deferFn        func(source *Client, e *events.ApplicationCommandInteractionCreate) error
	updateRespFn   func(source *Client, e *events.ApplicationCommandInteractionCreate, content string) error
}

type commandRequest struct {
	Command       string
	Arg           string
	GuildID       snowflake.ID
	TextChannelID snowflake.ID
	AuthorID      snowflake.ID
	IsSlash       bool
}

type commandOutcome struct {
	Target    *BotIdentity
	Message   string
	Ephemeral bool
}

func newCommandRouter(reg *BotRegistry, mediaRootDir, ffmpegPath, version string) *CommandRouter {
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
		replyFn: func(source *Client, ctx context.Context, channelID snowflake.ID, content string) {
			if source != nil {
				source.Reply(ctx, channelID, content)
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
		respondFn: func(_ *Client, e *events.ApplicationCommandInteractionCreate, content string, ephemeral bool) error {
			ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
			defer cancel()
			msg := disgodiscord.MessageCreate{Content: content}
			if ephemeral {
				msg.Flags = disgodiscord.MessageFlagEphemeral
			}
			return e.CreateMessage(msg, rest.WithCtx(ctx))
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
				disgodiscord.MessageUpdate{Content: &content},
				rest.WithCtx(ctx),
			)
			return err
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

	go func() {
		defer done()
		unlock := r.locks.Lock(guildID)
		defer unlock()

		out := r.executeCommand(opCtx, source, commandRequest{
			Command:       cmd,
			Arg:           arg,
			GuildID:       guildID,
			TextChannelID: channelID,
			AuthorID:      authorID,
			IsSlash:       false,
		})
		if out.Message != "" {
			r.replyFn(replyClient(source, out.Target), opCtx, channelID, out.Message)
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
	}

	if cmd == "help" {
		text, ok := FormatHelp(arg)
		if err := r.respondFn(source, e, text, !ok); err != nil {
			source.logger.Warn("failed to respond to /help interaction", slog.Any("err", err))
		}
		return
	}

	guildIDPtr := e.GuildID()
	if guildIDPtr == nil || *guildIDPtr == 0 {
		if err := r.respondFn(source, e, "Slash commands can only be used inside a server.", true); err != nil {
			source.logger.Warn("failed to respond to non-guild interaction", slog.Any("err", err))
		}
		return
	}
	guildID := *guildIDPtr
	authorID := e.User().ID

	req := commandRequest{
		Command:       cmd,
		Arg:           arg,
		GuildID:       guildID,
		TextChannelID: e.Channel().ID(),
		AuthorID:      authorID,
		IsSlash:       true,
	}

	// Synchronous pre-validation before any deferred acknowledgement so validation errors
	// are always delivered ephemerally.
	if msg, failed := r.prevalidateSlash(source, req); failed {
		if err := r.respondFn(source, e, msg, true); err != nil {
			source.logger.Warn("failed to send ephemeral validation response", slog.String("cmd", cmd), slog.Any("err", err))
		}
		return
	}

	// Read-only snapshot commands acquire only gp.mu and respond immediately.
	if cmd == "nowplaying" || cmd == "queue" {
		out := r.executeCommand(context.Background(), source, req)
		if err := r.respondFn(source, e, out.Message, out.Ephemeral); err != nil {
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
		_ = r.updateRespFn(source, e, "Cadence is shutting down.")
		return
	}

	go func() {
		defer done()
		unlock := r.locks.Lock(guildID)
		defer unlock()

		out := r.executeCommand(opCtx, source, req)
		if err := r.updateRespFn(source, e, out.Message); err != nil {
			source.logger.Warn("failed to update deferred slash interaction", slog.String("cmd", cmd), slog.Any("err", err))
		}
	}()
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
			return fmt.Sprintf("Invalid media file: %v", err), true
		}
		return "", false
	}

	if _, assigned := r.registry.allocator.LookupChannel(req.GuildID, targetChannel); !assigned {
		return "No bot identity is connected to your voice channel.", true
	}
	return "", false
}

func (r *CommandRouter) callerVoiceChannel(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID) (snowflake.ID, bool) {
	vs, ok := r.voiceStateFn(source, guildID, authorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		r.replyFn(source, ctx, textChannelID, "Join a voice channel in this server first.")
		return 0, false
	}
	return *vs.ChannelID, true
}

func (r *CommandRouter) executeCommand(ctx context.Context, source *Client, req commandRequest) commandOutcome {
	if req.Command == "help" {
		text, ok := FormatHelp(req.Arg)
		return commandOutcome{Message: text, Ephemeral: !ok}
	}
	if req.Command == "version" {
		return commandOutcome{Message: formatVersionReport(r.version, "", nil)}
	}

	vs, ok := r.voiceStateFn(source, req.GuildID, req.AuthorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		return commandOutcome{Message: "Join a voice channel in this server first.", Ephemeral: true}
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
		return r.runPlay(ctx, req.GuildID, targetChannel, req.AuthorID, req.Arg, req.IsSlash, preferred)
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
		return commandOutcome{Message: "Unsupported command.", Ephemeral: true}
	}
}

func (r *CommandRouter) lookupChannelIdentity(guildID, targetChannel snowflake.ID) (*BotIdentity, string, bool) {
	idID, assigned := r.registry.allocator.LookupChannel(guildID, targetChannel)
	if !assigned {
		return nil, "No bot identity is connected to your voice channel.", false
	}
	id, ok := r.registry.Identity(idID)
	if !ok {
		r.registry.allocator.Release(guildID, idID)
		return nil, "No bot identity is connected to your voice channel.", false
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
		return commandOutcome{Message: allocationErrorMessage(err), Ephemeral: true}
	}
	if existing {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Already connected in this voice channel (%s).", id.ID)}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Joined voice channel (%s).", id.ID)}
}

func (r *CommandRouter) runLeave(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}

	var sess *voice.GuildSession
	if id.Client != nil && id.Client.sessions != nil {
		sess, _ = id.Client.sessions.Get(guildID)
	}

	var pbErr error
	if pb := r.playbackFn(id); pb != nil {
		pbErr = pb.HandleLeave(ctx, guildID)
	}
	leaveErr := r.leaveFn(id, ctx, guildID)

	needFallback := pbErr != nil || (leaveErr != nil && !isNoSessionErr(leaveErr))
	if !needFallback {
		r.registry.allocator.Release(guildID, id.ID)
		return commandOutcome{Target: id, Message: fmt.Sprintf("Left voice channel (%s).", id.ID)}
	}

	if id.Client != nil && id.Client.sessions != nil {
		remDone := removeAndConfirmSenderDone(id.Client.sessions, guildID, sess, 2*time.Second)

		if remDone {
			resetOK := pbErr == nil
			if !resetOK {
				if pb := r.playbackFn(id); pb != nil {
					resetCtx, resetCancel := context.WithTimeout(context.Background(), 2*time.Second)
					resetOK = pb.ForceResetGuild(resetCtx, guildID) == nil
					resetCancel()
				}
			}
			if resetOK {
				r.registry.allocator.Release(guildID, id.ID)
				if leaveErr != nil && !isNoSessionErr(leaveErr) {
					return commandOutcome{Target: id, Message: fmt.Sprintf("Left voice channel (%s) with cleanup warning: %v", id.ID, leaveErr), Ephemeral: true}
				}
				return commandOutcome{Target: id, Message: fmt.Sprintf("Left voice channel (%s).", id.ID)}
			}
		}

		r.registry.allocator.MarkCleanupPending(guildID, id.ID)
		if sess != nil {
			id.Client.scheduleGuildCleanup(guildID, sess, func() {
				r.registry.allocator.Release(guildID, id.ID)
			})
		}
		return commandOutcome{Target: id, Message: fmt.Sprintf("Leave cleanup pending for %s; voice identity quarantined until teardown completes.", id.ID), Ephemeral: true}
	}

	r.registry.allocator.Release(guildID, id.ID)
	if leaveErr != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to leave voice channel (%s): %v", id.ID, leaveErr), Ephemeral: true}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Left voice channel (%s).", id.ID)}
}

func (r *CommandRouter) runPlay(ctx context.Context, guildID, targetChannel, authorID snowflake.ID, relPath string, isSlash bool, preferredID string) commandOutcome {
	if relPath == "" {
		usage := "Usage: !play <local-file>"
		if isSlash {
			usage = "Usage: /play file:<local-file>"
		}
		return commandOutcome{Message: usage, Ephemeral: true}
	}
	absPath, err := audio.ResolveMediaPath(r.mediaRootDir, relPath)
	if err != nil {
		return commandOutcome{Message: fmt.Sprintf("Invalid media file: %v", err), Ephemeral: true}
	}

	id, _, err := r.ensureChannelIdentityPreferring(ctx, guildID, targetChannel, preferredID)
	if err != nil {
		return commandOutcome{Message: allocationErrorMessage(err), Ephemeral: true}
	}

	if pb := r.playbackFn(id); pb != nil {
		res, err := pb.Play(ctx, guildID, TrackSpec{
			Source:      absPath,
			DisplayName: filepath.Base(absPath),
			RequestedBy: authorID,
		})
		if err != nil {
			if errors.Is(err, ErrQueueFull) {
				return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queue is full (%s): maximum %d pending tracks.", id.ID, DefaultMaxQueueLen), Ephemeral: true}
			}
			return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to start playback (%s): %v", id.ID, err), Ephemeral: true}
		}
		if res.StartedNow {
			return commandOutcome{Target: id, Message: fmt.Sprintf("Playing (%s): %s", id.ID, res.Track.Spec.DisplayName)}
		}
		return commandOutcome{Target: id, Message: fmt.Sprintf("Queued (%s) #%d: %s", id.ID, res.Position, res.Track.Spec.DisplayName)}
	}

	// Fallback path for unit tests constructing CommandRouter without PlaybackManager.
	pcmSrc, err := r.newPCMFn(ctx, absPath, audio.FFmpegOptions{BinaryPath: r.ffmpegPath})
	if err != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to open media decoder: %v", err), Ephemeral: true}
	}
	encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
	if err != nil {
		_ = pcmSrc.Close()
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to initialize Opus encoder: %v", err), Ephemeral: true}
	}
	if err := r.setSourceFn(id, ctx, guildID, encSrc); err != nil {
		_ = encSrc.Close()
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to start playback (%s): %v", id.ID, err), Ephemeral: true}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queued (%s): %s", id.ID, filepath.Base(absPath))}
}

func (r *CommandRouter) runNowPlaying(guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: "Nothing is currently playing."}
	}
	snap := pb.Snapshot(guildID)
	if snap.Current == nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Nothing is currently playing (%s).", id.ID)}
	}
	return commandOutcome{
		Target:  id,
		Message: fmt.Sprintf("Now playing (%s) [%s]: %s (%d upcoming)", id.ID, snap.State, snap.Current.Spec.DisplayName, len(snap.Queue)),
	}
}

func (r *CommandRouter) runQueue(guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queue is empty (%s).", id.ID)}
	}
	snap := pb.Snapshot(guildID)
	if snap.Current == nil && len(snap.Queue) == 0 {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queue is empty (%s).", id.ID)}
	}
	var b strings.Builder
	if snap.Current != nil {
		fmt.Fprintf(&b, "**Now (%s, %s):** %s", id.ID, snap.State, snap.Current.Spec.DisplayName)
	} else {
		fmt.Fprintf(&b, "**Queue (%s, %s):**", id.ID, snap.State)
	}
	if len(snap.Queue) == 0 {
		b.WriteString("\nNo upcoming tracks.")
		return commandOutcome{Target: id, Message: b.String()}
	}
	const maxDisplay = 10
	limit := len(snap.Queue)
	if limit > maxDisplay {
		limit = maxDisplay
	}
	b.WriteString("\n**Up next:**")
	for i := 0; i < limit; i++ {
		fmt.Fprintf(&b, "\n%d. %s", i+1, snap.Queue[i].Spec.DisplayName)
	}
	if len(snap.Queue) > maxDisplay {
		fmt.Fprintf(&b, "\n...and %d more.", len(snap.Queue)-maxDisplay)
	}
	return commandOutcome{Target: id, Message: b.String()}
}

func (r *CommandRouter) runSkip(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: "Nothing is currently playing.", Ephemeral: true}
	}
	skipped, next, err := pb.Skip(ctx, guildID)
	if skipped == nil && err == nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Nothing is currently playing (%s).", id.ID)}
	}
	if err != nil {
		if next != nil {
			return commandOutcome{Target: id, Message: fmt.Sprintf("Skipped (%s): %s -> %s (warning: %v)", id.ID, skipped.Spec.DisplayName, next.Spec.DisplayName, err), Ephemeral: true}
		}
		return commandOutcome{Target: id, Message: fmt.Sprintf("Skip error (%s): %v", id.ID, err), Ephemeral: true}
	}
	if next != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Skipped (%s): %s -> Playing: %s", id.ID, skipped.Spec.DisplayName, next.Spec.DisplayName)}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Skipped (%s): %s (queue is now empty).", id.ID, skipped.Spec.DisplayName)}
}

func (r *CommandRouter) runPause(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: "Nothing is currently playing.", Ephemeral: true}
	}
	changed, err := pb.Pause(ctx, guildID)
	if err != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to pause playback (%s): %v", id.ID, err), Ephemeral: true}
	}
	if !changed {
		snap := pb.Snapshot(guildID)
		if snap.State == PlaybackPaused {
			return commandOutcome{Target: id, Message: fmt.Sprintf("Playback is already paused (%s).", id.ID)}
		}
		return commandOutcome{Target: id, Message: fmt.Sprintf("Nothing is currently playing (%s).", id.ID)}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Playback paused (%s).", id.ID)}
}

func (r *CommandRouter) runResume(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: "Playback is not paused.", Ephemeral: true}
	}
	changed, err := pb.Resume(ctx, guildID)
	if err != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to resume playback (%s): %v", id.ID, err), Ephemeral: true}
	}
	if !changed {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback is not paused (%s).", id.ID)}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Playback resumed (%s).", id.ID)}
}

func (r *CommandRouter) runClear(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	pb := r.playbackFn(id)
	if pb == nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queue is already empty (%s).", id.ID)}
	}
	cleared, err := pb.Clear(ctx, guildID)
	if err != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to clear queue (%s): %v", id.ID, err), Ephemeral: true}
	}
	if cleared == 0 {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback queue is already empty (%s).", id.ID)}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Cleared %d queued track(s) (%s).", cleared, id.ID)}
}

func (r *CommandRouter) runStop(ctx context.Context, guildID, targetChannel snowflake.ID) commandOutcome {
	id, msg, ok := r.lookupChannelIdentity(guildID, targetChannel)
	if !ok {
		return commandOutcome{Message: msg, Ephemeral: true}
	}
	if pb := r.playbackFn(id); pb != nil {
		if err := pb.Stop(ctx, guildID); err != nil {
			return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to stop playback (%s): %v", id.ID, err), Ephemeral: true}
		}
		return commandOutcome{Target: id, Message: fmt.Sprintf("Playback stopped (%s).", id.ID)}
	}
	err := r.clearSrcFn(id, ctx, guildID)
	if errors.Is(err, voice.ErrSessionNotFound) {
		return commandOutcome{Target: id, Message: "Nothing is currently playing."}
	}
	if err != nil {
		return commandOutcome{Target: id, Message: fmt.Sprintf("Failed to stop playback (%s): %v", id.ID, err), Ephemeral: true}
	}
	return commandOutcome{Target: id, Message: fmt.Sprintf("Playback stopped (%s).", id.ID)}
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
				h.replyFn(opCtx, channelID, "Join a voice channel in this server first.")
				return
			}
			if err := h.ensureVoiceChannel(opCtx, guildID, *vs.ChannelID); err != nil {
				h.replyFn(opCtx, channelID, fmt.Sprintf("Failed to connect to voice channel: %v", err))
				return
			}
			h.replyFn(opCtx, channelID, "Joined voice channel.")
		case "leave":
			if err := h.leaveFn(opCtx, guildID); err != nil {
				h.replyFn(opCtx, channelID, fmt.Sprintf("Failed to leave voice channel: %v", err))
				return
			}
			h.replyFn(opCtx, channelID, "Left voice channel.")
		case "play":
			h.executePlay(opCtx, guildID, channelID, authorID, arg)
		case "stop":
			h.executeStop(opCtx, guildID, channelID)
		}
	}()
}

func (h *commandHandler) executePlay(ctx context.Context, guildID, textChannelID, authorID snowflake.ID, relPath string) {
	if relPath == "" {
		h.replyFn(ctx, textChannelID, "Usage: !play <local-file>")
		return
	}

	vs, ok := h.voiceStateFn(guildID, authorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		h.replyFn(ctx, textChannelID, "Join a voice channel in this server before using !play.")
		return
	}
	targetVoiceChannel := *vs.ChannelID

	absPath, err := audio.ResolveMediaPath(h.mediaRootDir, relPath)
	if err != nil {
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Invalid media file: %v", err))
		return
	}

	pcmSrc, err := h.newPCMFn(ctx, absPath, audio.FFmpegOptions{
		BinaryPath: h.ffmpegPath,
	})
	if err != nil {
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Failed to open media decoder: %v", err))
		return
	}

	encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
	if err != nil {
		_ = pcmSrc.Close()
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Failed to initialize Opus encoder: %v", err))
		return
	}

	if err := h.ensureVoiceChannel(ctx, guildID, targetVoiceChannel); err != nil {
		_ = encSrc.Close()
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Failed to connect to voice channel: %v", err))
		return
	}

	if err := h.setSourceFn(ctx, guildID, encSrc); err != nil {
		_ = encSrc.Close()
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Failed to start playback: %v", err))
		return
	}

	h.replyFn(ctx, textChannelID, "Playback queued: "+filepath.Base(absPath))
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
		h.replyFn(ctx, textChannelID, "Nothing is currently playing.")
		return
	}
	if err != nil {
		h.replyFn(ctx, textChannelID, fmt.Sprintf("Failed to stop playback: %v", err))
		return
	}
	h.replyFn(ctx, textChannelID, "Playback stopped.")
}
