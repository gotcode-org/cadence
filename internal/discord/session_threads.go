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
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
)

const (
	// DefaultSessionThreadUpdateInterval is how often an active playing session
	// thread refreshes its persistent Now Playing progress bar.
	DefaultSessionThreadUpdateInterval = 15 * time.Second

	defaultSessionThreadRESTTimeout = 5 * time.Second
	defaultSessionDrainTimeout      = 2 * time.Second
	defaultSessionArchiveTimeout    = 3 * time.Second
	maxDiscordThreadNameRunes       = 100
)

// SessionThreadREST abstracts the Discord REST operations needed by SessionThreadManager.
type SessionThreadREST interface {
	GetChannel(ctx context.Context, channelID snowflake.ID) (disgodiscord.Channel, error)
	CreateThread(ctx context.Context, channelID snowflake.ID, name string, autoArchive disgodiscord.AutoArchiveDuration) (snowflake.ID, error)
	CreateMessage(ctx context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) (snowflake.ID, error)
	UpdateMessage(ctx context.Context, channelID, messageID snowflake.ID, msg disgodiscord.MessageUpdate) error
	ArchiveThread(ctx context.Context, threadID snowflake.ID) error
}

type disgoSessionThreadREST struct {
	rest rest.Rest
}

func newDisgoSessionThreadREST(r rest.Rest) SessionThreadREST {
	if r == nil {
		return nil
	}
	return &disgoSessionThreadREST{rest: r}
}

func (d *disgoSessionThreadREST) GetChannel(ctx context.Context, channelID snowflake.ID) (disgodiscord.Channel, error) {
	return d.rest.GetChannel(channelID, rest.WithCtx(ctx))
}

func (d *disgoSessionThreadREST) CreateThread(ctx context.Context, channelID snowflake.ID, name string, autoArchive disgodiscord.AutoArchiveDuration) (snowflake.ID, error) {
	th, err := d.rest.CreateThread(channelID, disgodiscord.GuildPublicThreadCreate{
		Name:                name,
		AutoArchiveDuration: autoArchive,
	}, rest.WithCtx(ctx))
	if err != nil {
		return 0, err
	}
	if th == nil {
		return 0, errors.New("discord: nil thread returned")
	}
	return th.ID(), nil
}

func (d *disgoSessionThreadREST) CreateMessage(ctx context.Context, channelID snowflake.ID, msg disgodiscord.MessageCreate) (snowflake.ID, error) {
	created, err := d.rest.CreateMessage(channelID, msg, rest.WithCtx(ctx))
	if err != nil {
		return 0, err
	}
	if created == nil {
		return 0, errors.New("discord: nil message returned")
	}
	return created.ID, nil
}

func (d *disgoSessionThreadREST) UpdateMessage(ctx context.Context, channelID, messageID snowflake.ID, msg disgodiscord.MessageUpdate) error {
	_, err := d.rest.UpdateMessage(channelID, messageID, msg, rest.WithCtx(ctx))
	return err
}

func (d *disgoSessionThreadREST) ArchiveThread(ctx context.Context, threadID snowflake.ID) error {
	archived := true
	_, err := d.rest.UpdateChannel(threadID, disgodiscord.GuildThreadUpdate{
		Archived: &archived,
	}, rest.WithCtx(ctx))
	return err
}

// SessionTicker abstracts periodic ticks for deterministic testing.
type SessionTicker interface {
	C() <-chan time.Time
	Stop()
}

type realSessionTicker struct {
	t *time.Ticker
}

func (r *realSessionTicker) C() <-chan time.Time { return r.t.C }
func (r *realSessionTicker) Stop()             { r.t.Stop() }

// SessionThreadOptions configures a SessionThreadManager.
type SessionThreadOptions struct {
	REST           SessionThreadREST
	SnapshotFn     func(guildID snowflake.ID) PlaybackSnapshot
	AckSkipsFn     func(guildID snowflake.ID, upToTrackID uint64)
	AckStopsFn     func(guildID snowflake.ID, upToTrackID uint64)
	ContextFn      func(guildID snowflake.ID) PlaybackContext
	Logger         *slog.Logger
	UpdateInterval time.Duration
	RESTTimeout    time.Duration
	DrainTimeout   time.Duration
	ArchiveTimeout time.Duration
	NewTicker      func(d time.Duration) SessionTicker
}

type guildThreadSession struct {
	sessionGen      uint64
	guildID         snowflake.ID
	voiceChannelID  snowflake.ID
	parentChannelID snowflake.ID
	threadID          snowflake.ID
	nowPlayingMsgID   snowflake.ID
	nowPlayingTrackID uint64
	nowPlayingTrack   *QueueTrack
	lastElapsed       time.Duration
	parentNoticed     bool
	threadDisabled  bool
	stopped         bool

	workerCancel context.CancelFunc
	wakeCh       chan struct{}
	doneCh       chan struct{}
}

// SessionThreadManager manages one Discord playback session thread and persistent
// Now Playing message per active guild voice session.
type SessionThreadManager struct {
	rest           SessionThreadREST
	snapshotFn     func(guildID snowflake.ID) PlaybackSnapshot
	ackSkipsFn     func(guildID snowflake.ID, upToTrackID uint64)
	ackStopsFn     func(guildID snowflake.ID, upToTrackID uint64)
	contextFn      func(guildID snowflake.ID) PlaybackContext
	logger         *slog.Logger
	updateInterval time.Duration
	restTimeout    time.Duration
	drainTimeout   time.Duration
	archiveTimeout time.Duration
	newTicker      func(d time.Duration) SessionTicker

	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	mu       sync.Mutex
	closed   bool
	nextGen  uint64
	sessions map[snowflake.ID]*guildThreadSession
	wg       sync.WaitGroup
}

// NewSessionThreadManager constructs a SessionThreadManager.
func NewSessionThreadManager(opts SessionThreadOptions) *SessionThreadManager {
	updateInterval := opts.UpdateInterval
	if updateInterval <= 0 {
		updateInterval = DefaultSessionThreadUpdateInterval
	}
	restTimeout := opts.RESTTimeout
	if restTimeout <= 0 {
		restTimeout = defaultSessionThreadRESTTimeout
	}
	drainTimeout := opts.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = defaultSessionDrainTimeout
	}
	archiveTimeout := opts.ArchiveTimeout
	if archiveTimeout <= 0 {
		archiveTimeout = defaultSessionArchiveTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	snapshotFn := opts.SnapshotFn
	if snapshotFn == nil {
		snapshotFn = func(guildID snowflake.ID) PlaybackSnapshot {
			return PlaybackSnapshot{GuildID: guildID, State: PlaybackIdle}
		}
	}
	contextFn := opts.ContextFn
	if contextFn == nil {
		contextFn = func(guildID snowflake.ID) PlaybackContext {
			return PlaybackContext{GuildID: guildID}
		}
	}
	newTicker := opts.NewTicker
	if newTicker == nil {
		newTicker = func(d time.Duration) SessionTicker {
			return &realSessionTicker{t: time.NewTicker(d)}
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &SessionThreadManager{
		rest:            opts.REST,
		snapshotFn:      snapshotFn,
		ackSkipsFn:      opts.AckSkipsFn,
		ackStopsFn:      opts.AckStopsFn,
		contextFn:       contextFn,
		logger:          logger,
		updateInterval:  updateInterval,
		restTimeout:     restTimeout,
		drainTimeout:    drainTimeout,
		archiveTimeout:  archiveTimeout,
		newTicker:       newTicker,
		lifecycleCtx:    ctx,
		lifecycleCancel: cancel,
		sessions:        make(map[snowflake.ID]*guildThreadSession),
	}
}

// EnsureSession creates or reuses the guild's session-thread state for
// (guildID, voiceChannelID). If voiceChannelID changed, any previous session
// thread is detached and archived asynchronously.
func (m *SessionThreadManager) EnsureSession(ctx context.Context, guildID, voiceChannelID, originChannelID snowflake.ID) {
	if m == nil || guildID == 0 || voiceChannelID == 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	if existing := m.sessions[guildID]; existing != nil && existing.voiceChannelID == voiceChannelID {
		if existing.parentChannelID != 0 || originChannelID == 0 {
			m.mu.Unlock()
			return
		}
	}
	m.mu.Unlock()

	parentID, disabled := m.resolveParentChannel(ctx, originChannelID)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	if existing := m.sessions[guildID]; existing != nil && existing.voiceChannelID == voiceChannelID {
		if existing.parentChannelID == 0 && parentID != 0 {
			existing.parentChannelID = parentID
			existing.threadDisabled = existing.threadDisabled || disabled
		}
		m.mu.Unlock()
		return
	}

	var prev *guildThreadSession
	if existing := m.sessions[guildID]; existing != nil {
		prev = existing
		delete(m.sessions, guildID)
		prev.sessionGen++
		if prev.workerCancel != nil {
			prev.workerCancel()
		}
		m.wg.Add(1)
	}

	m.nextGen++
	workerCtx, workerCancel := context.WithCancel(m.lifecycleCtx)
	sess := &guildThreadSession{
		sessionGen:      m.nextGen,
		guildID:         guildID,
		voiceChannelID:  voiceChannelID,
		parentChannelID: parentID,
		threadDisabled:  disabled,
		workerCancel:    workerCancel,
		wakeCh:          make(chan struct{}, 1),
		doneCh:          make(chan struct{}),
	}
	m.sessions[guildID] = sess
	m.wg.Add(1)
	go m.runSessionWorker(workerCtx, sess)
	if prev != nil {
		go m.teardownDetachedSession(prev)
	}
	m.mu.Unlock()
}

// ThreadID returns the active session thread ID for guildID, or 0 if none.
func (m *SessionThreadManager) ThreadID(guildID snowflake.ID) snowflake.ID {
	if m == nil || guildID == 0 {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if sess := m.sessions[guildID]; sess != nil {
		return sess.threadID
	}
	return 0
}

// Notify signals the guild's session-thread worker to refresh its persistent
// Now Playing message from the latest PlaybackSnapshot. Never blocks.
func (m *SessionThreadManager) Notify(guildID snowflake.ID) {
	m.NotifyEvent(PlaybackStateEvent{GuildID: guildID})
}

// NotifyEvent updates stopped tracking from ev and wakes the guild's worker. Never blocks.
func (m *SessionThreadManager) NotifyEvent(ev PlaybackStateEvent) {
	if m == nil || ev.GuildID == 0 {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	sess := m.sessions[ev.GuildID]
	if sess == nil {
		m.mu.Unlock()
		return
	}
	switch ev.Kind {
	case PlaybackEventStop:
		sess.stopped = true
	case PlaybackEventPlay, PlaybackEventPlayBatch, PlaybackEventTrackStarted, PlaybackEventSkip, PlaybackEventResume:
		sess.stopped = false
	}
	wakeCh := sess.wakeCh
	m.mu.Unlock()

	select {
	case wakeCh <- struct{}{}:
	default:
	}
}

// ArchiveSession ends the active session for guildID, stops its worker, and
// archives its Discord thread (if one was created).
func (m *SessionThreadManager) ArchiveSession(ctx context.Context, guildID snowflake.ID) error {
	if m == nil || guildID == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	sess := m.sessions[guildID]
	if sess == nil {
		m.mu.Unlock()
		return nil
	}
	delete(m.sessions, guildID)
	sess.sessionGen++
	cancel := sess.workerCancel
	doneCh := sess.doneCh
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	select {
	case <-doneCh:
	case <-ctx.Done():
		return ctx.Err()
	}

	return m.finalizeAndArchiveSession(ctx, sess, "archived")
}

// Shutdown stops all session workers and archives active session threads within ctx.
func (m *SessionThreadManager) Shutdown(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	detached := make([]*guildThreadSession, 0, len(m.sessions))
	for guildID, sess := range m.sessions {
		delete(m.sessions, guildID)
		sess.sessionGen++
		detached = append(detached, sess)
	}
	m.mu.Unlock()

	m.lifecycleCancel()
	for _, sess := range detached {
		if sess.workerCancel != nil {
			sess.workerCancel()
		}
	}

	workersDone := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(workersDone)
	}()

	// Phase A: Wait for workers to unwind using an independent bounded drain context
	// so caller ctx expiration mid-drain does not abandon canceling REST calls.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), m.drainTimeout)
	defer drainCancel()
	select {
	case <-workersDone:
	case <-drainCtx.Done():
		return drainCtx.Err()
	}

	// Phase B: Best-effort finalize and archive active session threads using a separate
	// cleanup context (falling back to archiveTimeout if caller ctx already expired).
	var errs []error
	if m.rest != nil {
		for _, sess := range detached {
			if sess.threadID == 0 {
				continue
			}
			archParent := ctx
			if archParent.Err() != nil {
				archParent = context.Background()
			}
			if err := m.finalizeAndArchiveSession(archParent, sess, "shutdown"); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (m *SessionThreadManager) teardownDetachedSession(sess *guildThreadSession) {
	defer m.wg.Done()
	if sess.workerCancel != nil {
		sess.workerCancel()
	}
	// Always wait for the detached worker to exit before inspecting sess.threadID
	// or archiving, even if lifecycleCtx is already canceled.
	<-sess.doneCh
	if m.lifecycleCtx.Err() != nil || sess.threadID == 0 || m.rest == nil {
		return
	}
	_ = m.finalizeAndArchiveSession(m.lifecycleCtx, sess, "replaced")
}

// finalizeAndArchiveSession updates any active Now Playing message to Session ended
// before archiving the thread. Must only be called after the session worker has exited.
func (m *SessionThreadManager) finalizeAndArchiveSession(ctx context.Context, sess *guildThreadSession, reason string) error {
	if m == nil || sess == nil || sess.threadID == 0 || m.rest == nil {
		return nil
	}
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}

	if sess.nowPlayingMsgID != 0 {
		msgID := sess.nowPlayingMsgID
		sess.nowPlayingMsgID = 0
		var pres ResponsePresentation
		if sess.nowPlayingTrack != nil {
			pres = presentSessionEnded(*sess.nowPlayingTrack, m.contextFn(sess.guildID), sess.lastElapsed)
		} else {
			pres = presentStatus(ToneInfo, "Playback session ended.")
			pres.Title = "Session Ended"
		}
		if err := m.updatePresentationMessage(ctx, sess.threadID, msgID, pres); err != nil &&
			!errors.Is(err, context.Canceled) &&
			!isUnknownMessageErr(err) &&
			!isThreadUnavailableErr(err) {
			m.logger.Warn("failed to finalize session thread message before archive",
				slog.String("reason", reason),
				slog.Uint64("guild_id", uint64(sess.guildID)),
				slog.Uint64("thread_id", uint64(sess.threadID)),
				slog.Uint64("message_id", uint64(msgID)),
				slog.Any("err", err),
			)
		}
	}

	archCtx, archCancel := context.WithTimeout(ctx, m.archiveTimeout)
	err := m.rest.ArchiveThread(archCtx, sess.threadID)
	archCancel()
	if err != nil && !isThreadUnavailableErr(err) {
		m.logger.Warn("failed to archive session thread",
			slog.String("reason", reason),
			slog.Uint64("guild_id", uint64(sess.guildID)),
			slog.Uint64("thread_id", uint64(sess.threadID)),
			slog.Any("err", err),
		)
		return err
	}
	return nil
}

func (m *SessionThreadManager) resolveParentChannel(ctx context.Context, originChannelID snowflake.ID) (snowflake.ID, bool) {
	if originChannelID == 0 || m.rest == nil {
		return originChannelID, false
	}
	lookupCtx, cancel := context.WithTimeout(ctx, m.restTimeout)
	defer cancel()
	ch, err := m.rest.GetChannel(lookupCtx, originChannelID)
	if err != nil || ch == nil {
		return originChannelID, false
	}
	switch t := ch.(type) {
	case disgodiscord.GuildThread:
		if p := t.ParentID(); p != nil && *p != 0 {
			return *p, false
		}
		return 0, true
	case *disgodiscord.GuildThread:
		if t != nil {
			if p := t.ParentID(); p != nil && *p != 0 {
				return *p, false
			}
		}
		return 0, true
	}
	switch ch.Type() {
	case disgodiscord.ChannelTypeGuildVoice, disgodiscord.ChannelTypeGuildStageVoice:
		return originChannelID, true
	case disgodiscord.ChannelTypeGuildPublicThread, disgodiscord.ChannelTypeGuildPrivateThread, disgodiscord.ChannelTypeGuildNewsThread:
		return 0, true
	default:
		return originChannelID, false
	}
}

func (m *SessionThreadManager) runSessionWorker(workerCtx context.Context, sess *guildThreadSession) {
	defer m.wg.Done()
	defer close(sess.doneCh)

	var ticker SessionTicker
	stopTicker := func() {
		if ticker != nil {
			ticker.Stop()
			ticker = nil
		}
	}
	defer stopTicker()

	for {
		var tickCh <-chan time.Time
		if ticker != nil {
			tickCh = ticker.C()
		}
		select {
		case <-workerCtx.Done():
			return
		case <-sess.wakeCh:
		case <-tickCh:
		}
		if workerCtx.Err() != nil {
			return
		}

		playing := m.syncSessionPresentation(workerCtx, sess)
		if workerCtx.Err() != nil {
			return
		}
		if playing {
			if ticker == nil {
				ticker = m.newTicker(m.updateInterval)
			}
		} else {
			stopTicker()
		}
	}
}

func (m *SessionThreadManager) syncSessionPresentation(workerCtx context.Context, sess *guildThreadSession) bool {
	if m.rest == nil {
		return false
	}

	m.mu.Lock()
	if m.closed || m.sessions[sess.guildID] != sess {
		m.mu.Unlock()
		return false
	}
	myGen := sess.sessionGen
	parentID := sess.parentChannelID
	threadID := sess.threadID
	msgID := sess.nowPlayingMsgID
	trackID := sess.nowPlayingTrackID
	lastTrack := sess.nowPlayingTrack
	parentNoticed := sess.parentNoticed
	threadDisabled := sess.threadDisabled
	stopped := sess.stopped
	m.mu.Unlock()

	snap := m.snapshotFn(sess.guildID)
	pctx := m.contextFn(sess.guildID)

	if snap.Current == nil && len(snap.Queue) == 0 && msgID == 0 && threadID == 0 {
		return false
	}

	// Lazily create session thread if needed.
	if threadID == 0 && !threadDisabled && parentID != 0 && (snap.Current != nil || len(snap.Queue) > 0) {
		threadName := formatSessionThreadName(pctx.ChannelName)
		reqCtx, reqCancel := context.WithTimeout(workerCtx, m.restTimeout)
		createdThreadID, err := m.rest.CreateThread(reqCtx, parentID, threadName, disgodiscord.AutoArchiveDuration1h)
		reqCancel()
		if workerCtx.Err() != nil {
			return false
		}
		if err != nil {
			m.logger.Warn("failed to create session thread",
				slog.Uint64("guild_id", uint64(sess.guildID)),
				slog.Uint64("parent_channel_id", uint64(parentID)),
				slog.Any("err", err),
			)
			if isThreadUnavailableErr(err) {
				m.mu.Lock()
				if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
					sess.threadDisabled = true
				}
				m.mu.Unlock()
				threadDisabled = true
			}
		} else {
			m.mu.Lock()
			stillValid := !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen
			if stillValid {
				sess.threadID = createdThreadID
				threadID = createdThreadID
			}
			m.mu.Unlock()
			if !stillValid {
				return false
			}
			if !parentNoticed {
				noticeCtx, noticeCancel := context.WithTimeout(workerCtx, m.restTimeout)
				_, noticeErr := m.rest.CreateMessage(noticeCtx, parentID, disgodiscord.MessageCreate{
					Content:         fmt.Sprintf("Playback session thread: <#%d>", createdThreadID),
					AllowedMentions: disabledAllowedMentions(),
				})
				noticeCancel()
				if noticeErr != nil {
					m.logger.Warn("failed to post session thread parent notice",
						slog.Uint64("guild_id", uint64(sess.guildID)),
						slog.Uint64("parent_channel_id", uint64(parentID)),
						slog.Uint64("thread_id", uint64(createdThreadID)),
						slog.Any("err", noticeErr),
					)
				} else {
					m.mu.Lock()
					if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
						sess.parentNoticed = true
					}
					m.mu.Unlock()
				}
			}
		}
	}

	targetCh := threadID
	if targetCh == 0 {
		if !threadDisabled || parentID == 0 {
			return snap.State == PlaybackPlaying
		}
		targetCh = parentID
	}

	if snap.Current == nil {
		ackUpTo := maxPendingSkipID(snap.PendingSkips)
		if trackID > ackUpTo {
			ackUpTo = trackID
		}
		ackStopsUpTo := maxPendingStopID(snap.PendingStops)
		if trackID > ackStopsUpTo {
			ackStopsUpTo = trackID
		}
		if msgID == 0 {
			if trackID != 0 || lastTrack != nil {
				m.mu.Lock()
				if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
					sess.nowPlayingTrackID = 0
					sess.nowPlayingTrack = nil
				}
				m.mu.Unlock()
			}
			m.ackSkips(sess.guildID, ackUpTo)
			m.ackStops(sess.guildID, ackStopsUpTo)
			return false
		}
		if stoppedElapsed, stoppedRec := lookupStoppedElapsed(snap.PendingStops, trackID); (stoppedRec || stopped) && lastTrack != nil {
			var pres ResponsePresentation
			if stoppedRec {
				pres = presentSessionStopped(*lastTrack, pctx, stoppedElapsed)
			} else {
				pres = presentSessionStopped(*lastTrack, pctx, snap.Elapsed)
			}
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		} else if stopped {
			pres := presentSessionNowPlaying(snap, pctx, true)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		} else if skippedElapsed, skipped := lookupSkippedElapsed(snap.PendingSkips, trackID); skipped && lastTrack != nil {
			pres := presentSessionSkipped(*lastTrack, pctx, skippedElapsed)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		} else if lastTrack != nil {
			pres := presentSessionCompleted(*lastTrack, pctx)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		}
		// Detach the finished, skipped, or stopped track message so it remains as history and
		// any subsequent playback starts a fresh Now Playing message.
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingMsgID = 0
			sess.nowPlayingTrackID = 0
			sess.nowPlayingTrack = nil
		}
		m.mu.Unlock()
		m.ackSkips(sess.guildID, ackUpTo)
		m.ackStops(sess.guildID, ackStopsUpTo)
		return false
	}

	activeTrack := copyTrack(snap.Current)
	if msgID != 0 && trackID != snap.Current.ID {
		if skippedElapsed, skipped := lookupSkippedElapsed(snap.PendingSkips, trackID); skipped && lastTrack != nil {
			pres := presentSessionSkipped(*lastTrack, pctx, skippedElapsed)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		} else if stoppedElapsed, stoppedRec := lookupStoppedElapsed(snap.PendingStops, trackID); stoppedRec && lastTrack != nil {
			pres := presentSessionStopped(*lastTrack, pctx, stoppedElapsed)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		} else if lastTrack != nil {
			pres := presentSessionCompleted(*lastTrack, pctx)
			if err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres); err != nil {
				m.handleTargetError(sess, myGen, targetCh == threadID, err)
			}
		}
		// New track started: detach the previous track's message before creating the next one.
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingMsgID = 0
			sess.nowPlayingTrackID = 0
			sess.nowPlayingTrack = nil
		}
		m.mu.Unlock()
		msgID = 0
		trackID = 0
	}

	pres := presentSessionNowPlaying(snap, pctx, false)
	if msgID == 0 {
		// Acknowledge obsolete skip and stop records before publishing the new active message.
		if snap.Current.ID > 1 {
			m.ackSkips(sess.guildID, snap.Current.ID-1)
			m.ackStops(sess.guildID, snap.Current.ID-1)
		}
		createdMsgID, err := m.sendPresentationMessage(workerCtx, targetCh, pres)
		if err != nil {
			m.handleTargetError(sess, myGen, targetCh == threadID, err)
			return snap.State == PlaybackPlaying
		}
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingMsgID = createdMsgID
			sess.nowPlayingTrackID = snap.Current.ID
			sess.nowPlayingTrack = activeTrack
			sess.lastElapsed = snap.Elapsed
		}
		m.mu.Unlock()
		return snap.State == PlaybackPlaying
	}

	if len(snap.PendingSkips) > 0 && trackID > 1 {
		m.ackSkips(sess.guildID, trackID-1)
	}
	if len(snap.PendingStops) > 0 && trackID > 1 {
		m.ackStops(sess.guildID, trackID-1)
	}

	err := m.updatePresentationMessage(workerCtx, targetCh, msgID, pres)
	if err == nil {
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingTrack = activeTrack
			sess.lastElapsed = snap.Elapsed
		}
		m.mu.Unlock()
		return snap.State == PlaybackPlaying
	}
	if isUnknownMessageErr(err) {
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingMsgID = 0
			sess.nowPlayingTrack = nil
			sess.lastElapsed = 0
		}
		m.mu.Unlock()
		createdMsgID, recErr := m.sendPresentationMessage(workerCtx, targetCh, pres)
		if recErr != nil {
			m.handleTargetError(sess, myGen, targetCh == threadID, recErr)
			return snap.State == PlaybackPlaying
		}
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.nowPlayingMsgID = createdMsgID
			sess.nowPlayingTrackID = snap.Current.ID
			sess.nowPlayingTrack = activeTrack
			sess.lastElapsed = snap.Elapsed
		}
		m.mu.Unlock()
		return snap.State == PlaybackPlaying
	}

	m.handleTargetError(sess, myGen, targetCh == threadID, err)
	return snap.State == PlaybackPlaying
}

func (m *SessionThreadManager) sendPresentationMessage(workerCtx context.Context, channelID snowflake.ID, pres ResponsePresentation) (snowflake.ID, error) {
	msg := RenderDiscordMessage(pres, false)
	if msg.AllowedMentions == nil {
		msg.AllowedMentions = disabledAllowedMentions()
	}
	reqCtx, cancel := context.WithTimeout(workerCtx, m.restTimeout)
	id, err := m.rest.CreateMessage(reqCtx, channelID, msg)
	cancel()
	if err == nil {
		return id, nil
	}
	if len(msg.Embeds) > 0 && isDefinitiveEmbedRejection(err) {
		fb := disgodiscord.MessageCreate{
			Content:         RenderPlainText(pres),
			AllowedMentions: disabledAllowedMentions(),
		}
		fbCtx, fbCancel := context.WithTimeout(workerCtx, m.restTimeout)
		fbID, fbErr := m.rest.CreateMessage(fbCtx, channelID, fb)
		fbCancel()
		return fbID, fbErr
	}
	return 0, err
}

func (m *SessionThreadManager) updatePresentationMessage(workerCtx context.Context, channelID, messageID snowflake.ID, pres ResponsePresentation) error {
	upd := RenderDiscordMessageUpdate(pres)
	reqCtx, cancel := context.WithTimeout(workerCtx, m.restTimeout)
	err := m.rest.UpdateMessage(reqCtx, channelID, messageID, upd)
	cancel()
	if err == nil {
		return nil
	}
	if isDefinitiveEmbedRejection(err) {
		fb := disgodiscord.NewMessageUpdate().
			WithAllowedMentions(disabledAllowedMentions()).
			WithContent(RenderPlainText(pres)).
			ClearEmbeds()
		fbCtx, fbCancel := context.WithTimeout(workerCtx, m.restTimeout)
		fbErr := m.rest.UpdateMessage(fbCtx, channelID, messageID, fb)
		fbCancel()
		return fbErr
	}
	return err
}

func (m *SessionThreadManager) ackSkips(guildID snowflake.ID, upToTrackID uint64) {
	if m.ackSkipsFn != nil && upToTrackID > 0 {
		m.ackSkipsFn(guildID, upToTrackID)
	}
}

func (m *SessionThreadManager) ackStops(guildID snowflake.ID, upToTrackID uint64) {
	if m.ackStopsFn != nil && upToTrackID > 0 {
		m.ackStopsFn(guildID, upToTrackID)
	}
}

func lookupSkippedElapsed(skips []SkippedTrackRecord, trackID uint64) (time.Duration, bool) {
	if trackID == 0 {
		return 0, false
	}
	for _, rec := range skips {
		if rec.TrackID == trackID {
			return rec.Elapsed, true
		}
	}
	return 0, false
}

func lookupStoppedElapsed(stops []StoppedTrackRecord, trackID uint64) (time.Duration, bool) {
	if trackID == 0 {
		return 0, false
	}
	for _, rec := range stops {
		if rec.TrackID == trackID {
			return rec.Elapsed, true
		}
	}
	return 0, false
}

func maxPendingSkipID(skips []SkippedTrackRecord) uint64 {
	var maxID uint64
	for _, rec := range skips {
		if rec.TrackID > maxID {
			maxID = rec.TrackID
		}
	}
	return maxID
}

func maxPendingStopID(stops []StoppedTrackRecord) uint64 {
	var maxID uint64
	for _, rec := range stops {
		if rec.TrackID > maxID {
			maxID = rec.TrackID
		}
	}
	return maxID
}

func (m *SessionThreadManager) handleTargetError(sess *guildThreadSession, myGen uint64, targetingThread bool, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	m.logger.Warn("session thread presentation update failed",
		slog.Uint64("guild_id", uint64(sess.guildID)),
		slog.Bool("targeting_thread", targetingThread),
		slog.Any("err", err),
	)
	if targetingThread && isThreadUnavailableErr(err) {
		m.mu.Lock()
		if !m.closed && m.sessions[sess.guildID] == sess && sess.sessionGen == myGen {
			sess.threadID = 0
			sess.nowPlayingMsgID = 0
			sess.nowPlayingTrackID = 0
			sess.nowPlayingTrack = nil
			sess.threadDisabled = true
		}
		m.mu.Unlock()
	}
}

func formatSessionThreadName(voiceChannelName string) string {
	ch := strings.TrimSpace(voiceChannelName)
	name := "🎵 Playback"
	if ch != "" {
		name = fmt.Sprintf("🎵 Playback — #%s", ch)
	}
	if utf8.RuneCountInString(name) <= maxDiscordThreadNameRunes {
		return name
	}
	runes := []rune(name)
	return string(runes[:maxDiscordThreadNameRunes])
}

func isUnknownMessageErr(err error) bool {
	var restErr *rest.Error
	if !errors.As(err, &restErr) || restErr.Response == nil {
		return false
	}
	return restErr.Response.StatusCode == http.StatusNotFound && restErr.Code == rest.JSONErrorCodeUnknownMessage
}

func isThreadUnavailableErr(err error) bool {
	var restErr *rest.Error
	if !errors.As(err, &restErr) || restErr.Response == nil {
		return false
	}
	switch restErr.Response.StatusCode {
	case http.StatusForbidden:
		return true
	case http.StatusNotFound:
		return restErr.Code != rest.JSONErrorCodeUnknownMessage
	default:
		return false
	}
}
