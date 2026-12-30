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
	"path/filepath"
	"strings"
	"sync"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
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
	case "!play":
		return "play", "", true
	}
	if strings.HasPrefix(trimmed, "!play") {
		rest := strings.TrimPrefix(trimmed, "!play")
		if rest[0] != ' ' && rest[0] != '\t' {
			return "", "", false
		}
		return "play", strings.TrimSpace(rest), true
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
}

func newCommandRouter(reg *BotRegistry, mediaRootDir, ffmpegPath string) *CommandRouter {
	return &CommandRouter{
		registry:     reg,
		mediaRootDir: strings.TrimSpace(mediaRootDir),
		ffmpegPath:   strings.TrimSpace(ffmpegPath),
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

		switch cmd {
		case "join":
			r.executeJoin(source, opCtx, guildID, channelID, authorID)
		case "leave":
			r.executeLeave(source, opCtx, guildID, channelID, authorID)
		case "play":
			r.executePlay(source, opCtx, guildID, channelID, authorID, arg)
		case "stop":
			r.executeStop(source, opCtx, guildID, channelID, authorID)
		}
	}()
}

func (r *CommandRouter) callerVoiceChannel(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID) (snowflake.ID, bool) {
	vs, ok := r.voiceStateFn(source, guildID, authorID)
	if !ok || vs.ChannelID == nil || *vs.ChannelID == 0 {
		r.replyFn(source, ctx, textChannelID, "Join a voice channel in this server first.")
		return 0, false
	}
	return *vs.ChannelID, true
}

func (r *CommandRouter) ensureChannelIdentity(ctx context.Context, guildID, targetChannel snowflake.ID) (*BotIdentity, bool, error) {
	id, existing, err := r.registry.allocator.Reserve(guildID, targetChannel, r.registry.Identities())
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
		id, existing, err = r.registry.allocator.Reserve(guildID, targetChannel, r.registry.Identities())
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

func (r *CommandRouter) executeJoin(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID) {
	targetChannel, ok := r.callerVoiceChannel(source, ctx, guildID, textChannelID, authorID)
	if !ok {
		return
	}
	id, existing, err := r.ensureChannelIdentity(ctx, guildID, targetChannel)
	if err != nil {
		r.replyFn(source, ctx, textChannelID, allocationErrorMessage(err))
		return
	}
	if existing {
		r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Already connected in this voice channel (%s).", id.ID))
		return
	}
	r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Joined voice channel (%s).", id.ID))
}

func (r *CommandRouter) executeLeave(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID) {
	targetChannel, ok := r.callerVoiceChannel(source, ctx, guildID, textChannelID, authorID)
	if !ok {
		return
	}
	idID, assigned := r.registry.allocator.LookupChannel(guildID, targetChannel)
	if !assigned {
		r.replyFn(source, ctx, textChannelID, "No bot identity is connected to your voice channel.")
		return
	}
	id, ok := r.registry.Identity(idID)
	if !ok {
		r.registry.allocator.Release(guildID, idID)
		r.replyFn(source, ctx, textChannelID, "No bot identity is connected to your voice channel.")
		return
	}
	err := r.leaveFn(id, ctx, guildID)
	r.registry.allocator.Release(guildID, id.ID)
	if err != nil {
		r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Failed to leave voice channel (%s): %v", id.ID, err))
		return
	}
	r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Left voice channel (%s).", id.ID))
}

func (r *CommandRouter) executePlay(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID, relPath string) {
	if relPath == "" {
		r.replyFn(source, ctx, textChannelID, "Usage: !play <local-file>")
		return
	}
	targetChannel, ok := r.callerVoiceChannel(source, ctx, guildID, textChannelID, authorID)
	if !ok {
		return
	}
	absPath, err := audio.ResolveMediaPath(r.mediaRootDir, relPath)
	if err != nil {
		r.replyFn(source, ctx, textChannelID, fmt.Sprintf("Invalid media file: %v", err))
		return
	}
	pcmSrc, err := r.newPCMFn(ctx, absPath, audio.FFmpegOptions{BinaryPath: r.ffmpegPath})
	if err != nil {
		r.replyFn(source, ctx, textChannelID, fmt.Sprintf("Failed to open media decoder: %v", err))
		return
	}
	encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
	if err != nil {
		_ = pcmSrc.Close()
		r.replyFn(source, ctx, textChannelID, fmt.Sprintf("Failed to initialize Opus encoder: %v", err))
		return
	}

	id, _, err := r.ensureChannelIdentity(ctx, guildID, targetChannel)
	if err != nil {
		_ = encSrc.Close()
		r.replyFn(source, ctx, textChannelID, allocationErrorMessage(err))
		return
	}

	if err := r.setSourceFn(id, ctx, guildID, encSrc); err != nil {
		_ = encSrc.Close()
		r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Failed to start playback (%s): %v", id.ID, err))
		return
	}
	r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Playback queued (%s): %s", id.ID, filepath.Base(absPath)))
}

func (r *CommandRouter) executeStop(source *Client, ctx context.Context, guildID, textChannelID, authorID snowflake.ID) {
	targetChannel, ok := r.callerVoiceChannel(source, ctx, guildID, textChannelID, authorID)
	if !ok {
		return
	}
	idID, assigned := r.registry.allocator.LookupChannel(guildID, targetChannel)
	if !assigned {
		r.replyFn(source, ctx, textChannelID, "No bot identity is connected to your voice channel.")
		return
	}
	id, ok := r.registry.Identity(idID)
	if !ok {
		r.replyFn(source, ctx, textChannelID, "No bot identity is connected to your voice channel.")
		return
	}
	err := r.clearSrcFn(id, ctx, guildID)
	if errors.Is(err, voice.ErrSessionNotFound) {
		r.replyFn(source, ctx, textChannelID, "Nothing is currently playing.")
		return
	}
	if err != nil {
		r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Failed to stop playback (%s): %v", id.ID, err))
		return
	}
	r.replyFn(replyClient(source, id), ctx, textChannelID, fmt.Sprintf("Playback stopped (%s).", id.ID))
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
