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

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/voice"
)

type commandHandler struct {
	client       *Client
	mediaRootDir string
	ffmpegPath   string

	mu      sync.Mutex
	guildMu map[snowflake.ID]*sync.Mutex

	// Testable seams for unit testing without live Discord REST or FFmpeg.
	newPCMFn     func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error)
	voiceStateFn func(guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool)
	replyFn      func(ctx context.Context, channelID snowflake.ID, content string)
	joinFn       func(ctx context.Context, guildID, channelID snowflake.ID) error
	moveFn       func(ctx context.Context, guildID, channelID snowflake.ID) error
	setSourceFn  func(ctx context.Context, guildID snowflake.ID, src audio.TrackSource) error
	clearSrcFn   func(ctx context.Context, guildID snowflake.ID) error
	sessionFn    func(guildID snowflake.ID) (*voice.GuildSession, bool)
}

func newCommandHandler(client *Client, mediaRootDir, ffmpegPath string) *commandHandler {
	h := &commandHandler{
		client:       client,
		mediaRootDir: strings.TrimSpace(mediaRootDir),
		ffmpegPath:   strings.TrimSpace(ffmpegPath),
		guildMu:      make(map[snowflake.ID]*sync.Mutex),
	}
	h.newPCMFn = func(ctx context.Context, path string, opts audio.FFmpegOptions) (audio.PCMFrameSource, error) {
		return audio.NewFFmpegPCMSource(ctx, path, opts)
	}
	h.voiceStateFn = func(guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		if client == nil || client.raw == nil {
			return disgodiscord.VoiceState{}, false
		}
		return client.raw.Caches.VoiceState(guildID, userID)
	}
	h.replyFn = func(ctx context.Context, channelID snowflake.ID, content string) {
		if client == nil || client.raw == nil || client.raw.Rest == nil || channelID == 0 {
			return
		}
		if _, err := client.raw.Rest.CreateMessage(
			channelID,
			disgodiscord.MessageCreate{Content: content},
			rest.WithCtx(ctx),
		); err != nil && client.logger != nil {
			client.logger.Warn("failed to send command reply",
				slog.Int64("channel_id", int64(channelID)),
				slog.Any("err", err),
			)
		}
	}
	h.joinFn = client.Join
	h.moveFn = client.Move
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

func stringsTrimSpace(s string) string {
	return strings.TrimSpace(s)
}

func (c *Client) onGuildMessageCreate(e *events.GuildMessageCreate) {
	if c.commands == nil {
		return
	}
	c.commands.handleGuildMessageCreate(e)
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

func (h *commandHandler) guildLock(guildID snowflake.ID) *sync.Mutex {
	h.mu.Lock()
	m, ok := h.guildMu[guildID]
	if !ok {
		m = &sync.Mutex{}
		h.guildMu[guildID] = m
	}
	h.mu.Unlock()
	return m
}

func parsePlaybackCommand(content string) (cmd, arg string, ok bool) {
	trimmed := strings.TrimSpace(content)
	if trimmed == "!stop" {
		return "stop", "", true
	}
	if trimmed == "!play" {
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
		mu := h.guildLock(guildID)
		mu.Lock()
		defer mu.Unlock()

		switch cmd {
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
