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
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/voice"
)

const (
	// DefaultMaxQueueLen is the default maximum number of pending tracks per guild.
	DefaultMaxQueueLen = 8000
	// DefaultTrackOpenTimeout bounds how long a single TrackOpener invocation may take.
	DefaultTrackOpenTimeout = 10 * time.Second
	// DefaultDirectYouTubeOpenTimeout bounds a single direct FFmpeg stream attempt
	// so sufficient budget remains for yt-dlp fallback on failure.
	DefaultDirectYouTubeOpenTimeout = 2 * time.Second
)

var (
	// ErrQueueFull indicates a guild's pending playback queue has reached its limit.
	ErrQueueFull = errors.New("discord: playback queue is full")
	// ErrPlaybackClosed indicates an operation was attempted after PlaybackManager.Shutdown began.
	ErrPlaybackClosed = errors.New("discord: playback manager closed")
	// ErrInvalidTrack indicates an empty or malformed TrackSpec was supplied.
	ErrInvalidTrack = errors.New("discord: invalid track specification")
	// ErrPlaybackTimeout indicates PlaybackManager.Shutdown exceeded the caller deadline.
	ErrPlaybackTimeout = errors.New("discord: playback shutdown timed out")
	// ErrNilVoiceTarget indicates PlaybackManager was constructed without a PlaybackVoiceTarget.
	ErrNilVoiceTarget = errors.New("discord: playback voice target is nil")
	// ErrTrackOpenTimeout indicates TrackOpener exceeded its per-track open timeout.
	ErrTrackOpenTimeout = errors.New("discord: track open timed out")
	// ErrTrackOpenInProgress indicates a previous uncooperative TrackOpener call for the guild is still wedged.
	ErrTrackOpenInProgress = errors.New("discord: previous track open is still in progress")
	// ErrInvalidOpenTimeout indicates PlaybackOptions.OpenTimeout is negative.
	ErrInvalidOpenTimeout = errors.New("discord: track open timeout must be non-negative")
	// ErrTrackOpenCanceled indicates an in-flight TrackOpener was canceled by a guild playback reset.
	ErrTrackOpenCanceled = errors.New("discord: track open canceled")
	// ErrPlaybackResetInProgress indicates an operation was rejected while a guild playback reset is active.
	ErrPlaybackResetInProgress = errors.New("discord: playback reset in progress")
)

// ======================================================================================
// PlaybackState & Track Types
// ======================================================================================

// PlaybackState represents the playback lifecycle state for a single guild queue.
type PlaybackState uint8

const (
	// PlaybackIdle indicates no active track is playing or paused.
	PlaybackIdle PlaybackState = iota
	// PlaybackPlaying indicates an active track is currently playing.
	PlaybackPlaying
	// PlaybackPaused indicates an active track (or empty paused state) is paused.
	PlaybackPaused
)

// String returns a human-readable representation of PlaybackState.
func (s PlaybackState) String() string {
	switch s {
	case PlaybackIdle:
		return "idle"
	case PlaybackPlaying:
		return "playing"
	case PlaybackPaused:
		return "paused"
	default:
		return "unknown"
	}
}

// TrackSpec describes a queued track before its audio.TrackSource is opened.
// Metadata holds provider-neutral media properties; RequestedBy and RequestedByName
// carry per-request attribution kept separate from TrackMetadata.
type TrackSpec struct {
	Source          string
	DisplayName     string
	Metadata        audio.TrackMetadata
	RequestedBy     snowflake.ID
	RequestedByName string
	Stream          *audio.YouTubeStreamInfo
	Startup         *audio.StartupTrace
}

// TrackOpener opens an audio.TrackSource for a TrackSpec.
type TrackOpener func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error)

// LocalFileTrackOpener constructs a TrackOpener backed by FFmpeg and Pion Opus.
func LocalFileTrackOpener(ffmpegPath string) TrackOpener {
	bin := strings.TrimSpace(ffmpegPath)
	return func(ctx context.Context, spec TrackSpec) (audio.TrackSource, error) {
		pcmSrc, err := audio.NewFFmpegPCMSource(ctx, spec.Source, audio.FFmpegOptions{BinaryPath: bin})
		if err != nil {
			return nil, err
		}
		encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
		if err != nil {
			_ = pcmSrc.Close()
			return nil, err
		}
		return encSrc, nil
	}
}

// MediaTrackOpener constructs a provider-aware TrackOpener supporting local files
// and YouTube audio streams via direct FFmpeg streaming with yt-dlp pipe fallback.
func MediaTrackOpener(ffmpegPath string, ytOpts audio.YouTubeOptions) TrackOpener {
	return mediaTrackOpenerWithHooks(
		ffmpegPath,
		ytOpts,
		func(ctx context.Context, s *audio.YouTubeStreamInfo, opts audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return audio.NewFFmpegURLPCMSource(ctx, s, opts)
		},
		audio.OpenYouTubeAudioStream,
		func(ctx context.Context, r io.ReadCloser, opts audio.FFmpegOptions) (audio.PCMFrameSource, error) {
			return audio.NewFFmpegPipePCMSource(ctx, r, opts)
		},
		time.Now,
	)
}

func mediaTrackOpenerWithHooks(
	ffmpegPath string,
	ytOpts audio.YouTubeOptions,
	directFFmpegFn func(context.Context, *audio.YouTubeStreamInfo, audio.FFmpegOptions) (audio.PCMFrameSource, error),
	ytStreamFn func(context.Context, string, audio.YouTubeOptions) (io.ReadCloser, error),
	pipeFFmpegFn func(context.Context, io.ReadCloser, audio.FFmpegOptions) (audio.PCMFrameSource, error),
	nowFn func() time.Time,
) TrackOpener {
	localOpener := LocalFileTrackOpener(ffmpegPath)
	bin := strings.TrimSpace(ffmpegPath)
	directBudget := ytOpts.DirectOpenTimeout
	if directBudget <= 0 {
		directBudget = DefaultDirectYouTubeOpenTimeout
	}
	streamMaxAge := ytOpts.StreamMaxAge
	if streamMaxAge <= 0 {
		streamMaxAge = audio.DefaultYouTubeStreamMaxAge
	}
	return func(openCtx context.Context, spec TrackSpec) (audio.TrackSource, error) {
		if strings.EqualFold(strings.TrimSpace(spec.Metadata.Provider), "youtube") {
			if spec.Stream != nil && spec.Stream.IsFresh(nowFn(), streamMaxAge) {
				directCtx, directCancel := context.WithTimeout(openCtx, directBudget)
				directStart := nowFn()
				pcmSrc, directErr := directFFmpegFn(directCtx, spec.Stream, audio.FFmpegOptions{BinaryPath: bin})
				directDur := nowFn().Sub(directStart)
				directCancel()
				if directErr == nil {
					if spec.Startup != nil {
						spec.Startup.LogStage(nil, "ffmpeg_direct_open", "ok", directDur, nil, slog.String("stream_mode", "direct"))
						spec.Startup.MarkDecodeStart()
					}
					encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
					if err != nil {
						_ = pcmSrc.Close()
						return nil, err
					}
					return audio.NewStartupTrackSource(encSrc, spec.Startup), nil
				}
				if spec.Startup != nil {
					attrs := append([]slog.Attr{slog.String("stream_mode", "direct")}, spec.Stream.DiagnosticAttrs()...)
					spec.Startup.LogStage(nil, "ffmpeg_direct_open", "error", directDur, directErr, attrs...)
				}
				if openCtx.Err() != nil {
					return nil, openCtx.Err()
				}
			}

			ytStart := nowFn()
			stream, err := ytStreamFn(openCtx, spec.Source, ytOpts)
			ytDur := nowFn().Sub(ytStart)
			if err != nil {
				if spec.Startup != nil {
					attrs := []slog.Attr{slog.String("stream_mode", "ytdlp_fallback")}
					var diagErr interface{ DiagnosticAttrs() []slog.Attr }
					if errors.As(err, &diagErr) {
						attrs = append(attrs, diagErr.DiagnosticAttrs()...)
					}
					spec.Startup.LogStage(nil, "ytdlp_stream_open", "error", ytDur, err, attrs...)
				}
				return nil, err
			}
			if spec.Startup != nil {
				spec.Startup.LogStage(nil, "ytdlp_stream_open", "ok", ytDur, nil, slog.String("stream_mode", "ytdlp_fallback"))
			}
			// Pass context.Background() as lifetime so openCtx cancellation on OpenTrack return
			// does not terminate active playback; Close() owns process teardown.
			ffStart := nowFn()
			pcmSrc, err := pipeFFmpegFn(context.Background(), stream, audio.FFmpegOptions{BinaryPath: bin})
			ffDur := nowFn().Sub(ffStart)
			if err != nil {
				if spec.Startup != nil {
					spec.Startup.LogStage(nil, "ffmpeg_start", "error", ffDur, err, slog.String("stream_mode", "ytdlp_fallback"))
				}
				_ = stream.Close()
				return nil, err
			}
			if spec.Startup != nil {
				spec.Startup.LogStage(nil, "ffmpeg_start", "ok", ffDur, nil, slog.String("stream_mode", "ytdlp_fallback"))
				spec.Startup.MarkDecodeStart()
			}
			encSrc, err := audio.NewPCMEncoderSource(pcmSrc, audio.PCMEncoderOptions{})
			if err != nil {
				_ = pcmSrc.Close()
				return nil, err
			}
			return audio.NewStartupTrackSource(encSrc, spec.Startup), nil
		}
		return localOpener(openCtx, spec)
	}
}

// QueueTrack represents a uniquely identified track within a guild queue.
type QueueTrack struct {
	ID              uint64
	Spec            TrackSpec
	RequestedByName string
	RequestedAt     time.Time
}

// PlaybackContext describes the transient guild, voice channel, and bot identity
// context where playback occurs. It is resolved live from session state rather than
// stored inside TrackMetadata.
type PlaybackContext struct {
	GuildID     snowflake.ID
	ChannelID   snowflake.ID
	ChannelName string
	IdentityID  string
}

// PlaybackSnapshot holds a concurrency-safe deep copy of a guild's playback state.
type PlaybackSnapshot struct {
	GuildID       snowflake.ID
	State         PlaybackState
	Current       *QueueTrack
	Queue         []QueueTrack
	Elapsed       time.Duration
	LastEndReason voice.TrackEndReason
	LastEndErr    error
	PendingSkips  []SkippedTrackRecord
	PendingStops  []StoppedTrackRecord
}

const (
	maxPendingSkipsPerGuild = 32
	maxPendingStopsPerGuild = 32
)

// SkippedTrackRecord captures the identity and final elapsed playback time of a
// track removed by an explicit PlaybackManager.Skip call.
type SkippedTrackRecord struct {
	TrackID uint64
	Elapsed time.Duration
}

// StoppedTrackRecord captures the identity and final elapsed playback time of a
// track stopped by an explicit PlaybackManager.Stop call.
type StoppedTrackRecord struct {
	TrackID uint64
	Elapsed time.Duration
}

// EnqueueResult describes the outcome of PlaybackManager.Play.
type EnqueueResult struct {
	Track      QueueTrack
	StartedNow bool
	Position   int
}

// BatchEnqueueResult describes the outcome of PlaybackManager.PlayBatch.
type BatchEnqueueResult struct {
	Tracks        []QueueTrack
	StartedNow    bool
	FirstPosition int
}

// PlaybackVoiceTarget abstracts the per-guild voice operations required by PlaybackManager.
type PlaybackVoiceTarget interface {
	SetSourceWithID(ctx context.Context, guildID snowflake.ID, trackID uint64, src audio.TrackSource) error
	ClearSource(ctx context.Context, guildID snowflake.ID) error
	SetPlaybackPaused(ctx context.Context, guildID snowflake.ID, paused bool) error
}

// PlaybackEventKind identifies the playback transition that triggered OnStateChanged.
type PlaybackEventKind string

const (
	PlaybackEventPlay         PlaybackEventKind = "play"
	PlaybackEventPlayBatch    PlaybackEventKind = "play_batch"
	PlaybackEventTrackStarted PlaybackEventKind = "track_started"
	PlaybackEventSkip         PlaybackEventKind = "skip"
	PlaybackEventPause        PlaybackEventKind = "pause"
	PlaybackEventResume       PlaybackEventKind = "resume"
	PlaybackEventClear        PlaybackEventKind = "clear"
	PlaybackEventStop         PlaybackEventKind = "stop"
	PlaybackEventForceReset   PlaybackEventKind = "force_reset"
	PlaybackEventTrackEnded   PlaybackEventKind = "track_ended"
)

// PlaybackStateEvent describes a playback state transition for a guild.
type PlaybackStateEvent struct {
	GuildID snowflake.ID
	Kind    PlaybackEventKind
	State   PlaybackState
	TrackID uint64
}

// PlaybackStateChangedFunc is invoked outside PlaybackManager and AudioSender locks
// after a meaningful guild playback state transition. Implementations must be
// non-blocking and lightweight (for example, signaling a buffered coalescing channel).
type PlaybackStateChangedFunc func(ev PlaybackStateEvent)

// PlaybackOptions configures a PlaybackManager.
type PlaybackOptions struct {
	Voice              PlaybackVoiceTarget
	OpenTrack          TrackOpener
	OpenTimeout        time.Duration
	YouTubeOpenTimeout time.Duration
	MaxQueueLen        int
	Logger             *slog.Logger
	OnStateChanged     PlaybackStateChangedFunc

	nowFn func() time.Time
}

type trackEndEvent struct {
	trackID  uint64
	reason   voice.TrackEndReason
	err      error
	notifyAt time.Time
}

type transitionTrackSource struct {
	inner       audio.TrackSource
	prevTrackID uint64
	sourceGen   uint64
}

func wrapSourceWithGen(inner audio.TrackSource, prevTrackID, sourceGen uint64) audio.TrackSource {
	if inner == nil || (prevTrackID == 0 && sourceGen == 0) {
		return inner
	}
	return &transitionTrackSource{inner: inner, prevTrackID: prevTrackID, sourceGen: sourceGen}
}

func (t *transitionTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	return t.inner.NextFrame(ctx)
}

func (t *transitionTrackSource) Close() error {
	return t.inner.Close()
}

func (t *transitionTrackSource) TransitionPrevTrackID() uint64 {
	return t.prevTrackID
}

func (t *transitionTrackSource) SourceGen() uint64 {
	return t.sourceGen
}

func (t *transitionTrackSource) StartupTrace() *audio.StartupTrace {
	type startupProvider interface {
		StartupTrace() *audio.StartupTrace
	}
	if p, ok := t.inner.(startupProvider); ok && p != nil {
		return p.StartupTrace()
	}
	return nil
}

// ======================================================================================
// PlaybackManager
// ======================================================================================

// PlaybackManager owns independent per-guild playback queues and coordinators for a
// single Discord BotIdentity / Client.
type PlaybackManager struct {
	voice              PlaybackVoiceTarget
	openTrack          TrackOpener
	openTimeout        time.Duration
	youtubeOpenTimeout time.Duration
	maxQueueLen        int
	logger             *slog.Logger
	onStateChanged     PlaybackStateChangedFunc
	eventMu            sync.Mutex
	latestEvents       map[snowflake.ID]PlaybackStateEvent
	eventWakeCh        chan struct{}
	eventStopCh        chan struct{}
	nowFn              func() time.Time

	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	closedAtomic atomic.Bool
	guilds       sync.Map // snowflake.ID -> *GuildPlayback

	mu           sync.Mutex
	closed       bool
	shutdownDone chan struct{}
	shutdownErr  error

	opWG     sync.WaitGroup
	workerWG sync.WaitGroup
	openWG   sync.WaitGroup
	prepWG   sync.WaitGroup
	eventWG  sync.WaitGroup
}

// NewPlaybackManager constructs an open PlaybackManager.
func NewPlaybackManager(opts PlaybackOptions) (*PlaybackManager, error) {
	if opts.Voice == nil {
		return nil, ErrNilVoiceTarget
	}
	if opts.OpenTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOpenTimeout, opts.OpenTimeout)
	}
	if opts.YouTubeOpenTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidOpenTimeout, opts.YouTubeOpenTimeout)
	}
	openTimeout := opts.OpenTimeout
	if openTimeout == 0 {
		openTimeout = DefaultTrackOpenTimeout
	}
	ytOpenTimeout := opts.YouTubeOpenTimeout
	if ytOpenTimeout == 0 {
		ytOpenTimeout = audio.DefaultYouTubeTrackOpenTimeout
	}
	maxLen := opts.MaxQueueLen
	if maxLen <= 0 {
		maxLen = DefaultMaxQueueLen
	}
	openTrack := opts.OpenTrack
	if openTrack == nil {
		openTrack = LocalFileTrackOpener("")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	mgr := &PlaybackManager{
		voice:              opts.Voice,
		openTrack:          openTrack,
		openTimeout:        openTimeout,
		youtubeOpenTimeout: ytOpenTimeout,
		maxQueueLen:        maxLen,
		logger:             logger,
		onStateChanged:     opts.OnStateChanged,
		nowFn:              nowFn,
		lifecycleCtx:       lifecycleCtx,
		lifecycleCancel:    lifecycleCancel,
	}
	if opts.OnStateChanged != nil {
		mgr.latestEvents = make(map[snowflake.ID]PlaybackStateEvent)
		mgr.eventWakeCh = make(chan struct{}, 1)
		mgr.eventStopCh = make(chan struct{})
		mgr.eventWG.Add(1)
		go mgr.runObserver()
	}
	return mgr, nil
}

func (m *PlaybackManager) admitOp() (func(), error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrPlaybackClosed
	}
	m.opWG.Add(1)
	m.mu.Unlock()
	return m.opWG.Done, nil
}

func (m *PlaybackManager) getOrCreateGuild(guildID snowflake.ID) (*GuildPlayback, error) {
	if v, ok := m.guilds.Load(guildID); ok {
		if m.closedAtomic.Load() {
			return nil, ErrPlaybackClosed
		}
		return v.(*GuildPlayback), nil
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrPlaybackClosed
	}
	if v, ok := m.guilds.Load(guildID); ok {
		m.mu.Unlock()
		return v.(*GuildPlayback), nil
	}
	gp := &GuildPlayback{
		guildID: guildID,
		mgr:     m,
		opSem:   make(chan struct{}, 1),
		wakeCh:  make(chan struct{}, 1),
		state:   PlaybackIdle,
	}
	m.guilds.Store(guildID, gp)
	m.workerWG.Add(1)
	go gp.advanceLoop()
	m.mu.Unlock()
	return gp, nil
}

func (m *PlaybackManager) lookupGuild(guildID snowflake.ID) (*GuildPlayback, bool) {
	v, ok := m.guilds.Load(guildID)
	if !ok {
		return nil, false
	}
	return v.(*GuildPlayback), true
}

func (m *PlaybackManager) runObserver() {
	defer m.eventWG.Done()
	for {
		select {
		case <-m.eventStopCh:
			return
		case <-m.eventWakeCh:
		}
		for {
			if m.closedAtomic.Load() {
				return
			}
			m.eventMu.Lock()
			if len(m.latestEvents) == 0 {
				m.eventMu.Unlock()
				break
			}
			batch := m.latestEvents
			m.latestEvents = make(map[snowflake.ID]PlaybackStateEvent, len(batch))
			m.eventMu.Unlock()

			for _, ev := range batch {
				if m.closedAtomic.Load() {
					return
				}
				m.invokeObserver(ev)
			}
		}
	}
}

func (m *PlaybackManager) invokeObserver(ev PlaybackStateEvent) {
	defer func() {
		if r := recover(); r != nil {
			if m.logger != nil {
				m.logger.Error("playback state observer panicked",
					slog.Uint64("guild_id", uint64(ev.GuildID)),
					slog.String("event", string(ev.Kind)),
					slog.Any("panic", r),
				)
			}
		}
	}()
	m.onStateChanged(ev)
}

func (m *PlaybackManager) notifyStateChanged(ev PlaybackStateEvent) {
	if m == nil || m.onStateChanged == nil || m.eventWakeCh == nil || ev.GuildID == 0 {
		return
	}
	if m.closedAtomic.Load() {
		return
	}
	m.eventMu.Lock()
	m.latestEvents[ev.GuildID] = ev
	m.eventMu.Unlock()
	select {
	case m.eventWakeCh <- struct{}{}:
	default:
	}
}

// OnTrackEnded is invoked by AudioSender outside sender locks when an active track ends
// naturally. It is lock-free and never blocks AudioSender.
func (m *PlaybackManager) OnTrackEnded(guildID snowflake.ID, trackID uint64, reason voice.TrackEndReason, err error) {
	if m.closedAtomic.Load() {
		return
	}
	v, ok := m.guilds.Load(guildID)
	if !ok {
		return
	}
	gp := v.(*GuildPlayback)
	gp.latestEnd.Store(&trackEndEvent{
		trackID:  trackID,
		reason:   reason,
		err:      err,
		notifyAt: m.nowFn(),
	})
	select {
	case gp.wakeCh <- struct{}{}:
	default:
	}
}

// OnTrackStarted is invoked by AudioSender outside sender locks when the first
// Opus packet of an installed TrackSource is transmitted.
func (m *PlaybackManager) OnTrackStarted(guildID snowflake.ID, trackID, sourceGen uint64) {
	if m.closedAtomic.Load() || trackID == 0 || sourceGen == 0 {
		return
	}
	v, ok := m.guilds.Load(guildID)
	if !ok {
		return
	}
	gp := v.(*GuildPlayback)
	now := m.nowFn()
	gp.mu.Lock()
	if sourceGen != gp.activeSourceGen {
		gp.mu.Unlock()
		return
	}
	matchesCurrent := gp.current != nil && gp.current.ID == trackID
	matchesPending := gp.pendingTrackID == trackID
	if !matchesCurrent && !matchesPending {
		gp.mu.Unlock()
		return
	}
	if gp.firstFrameTrackID == trackID && gp.firstFrameSourceGen == sourceGen {
		gp.mu.Unlock()
		return
	}
	gp.firstFrameTrackID = trackID
	gp.firstFrameSourceGen = sourceGen
	if gp.state == PlaybackPlaying && gp.playingSince.IsZero() {
		gp.playingSince = now
	}
	notifyState := gp.state
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventTrackStarted,
		State:   notifyState,
		TrackID: trackID,
	})
}

func normalizeTrackSpec(spec TrackSpec) (TrackSpec, error) {
	if strings.TrimSpace(spec.Source) == "" {
		return TrackSpec{}, ErrInvalidTrack
	}
	if strings.TrimSpace(spec.DisplayName) == "" {
		if title := strings.TrimSpace(spec.Metadata.Title); title != "" {
			spec.DisplayName = title
		} else {
			spec.DisplayName = spec.Source
		}
	}
	if strings.TrimSpace(spec.Metadata.Title) == "" {
		spec.Metadata.Title = spec.DisplayName
	}
	spec.RequestedByName = strings.TrimSpace(spec.RequestedByName)
	return spec, nil
}

// Play starts spec immediately if the guild is idle (clearing any stale pause), or
// appends spec to the guild's pending FIFO queue up to MaxQueueLen.
func (m *PlaybackManager) Play(ctx context.Context, guildID snowflake.ID, spec TrackSpec) (EnqueueResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if guildID == 0 {
		return EnqueueResult{}, ErrInvalidTrack
	}
	var err error
	spec, err = normalizeTrackSpec(spec)
	if err != nil {
		return EnqueueResult{}, err
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return EnqueueResult{}, err
	}
	defer doneOp()

	gp, err := m.getOrCreateGuild(guildID)
	if err != nil {
		return EnqueueResult{}, err
	}
	if gp.isResetting() {
		return EnqueueResult{}, ErrPlaybackResetInProgress
	}
	if err := gp.lockOp(ctx); err != nil {
		return EnqueueResult{}, err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	if gp.resettingCount > 0 {
		gp.mu.Unlock()
		return EnqueueResult{}, ErrPlaybackResetInProgress
	}
	myResetGen := gp.resetGen
	gp.nextTrackID++
	if spec.Startup != nil {
		spec.Startup.SetTrackID(gp.nextTrackID)
	}
	track := QueueTrack{
		ID:              gp.nextTrackID,
		Spec:            spec,
		RequestedByName: strings.TrimSpace(spec.RequestedByName),
		RequestedAt:     m.nowFn(),
	}
	if gp.current != nil {
		if len(gp.queue) >= m.maxQueueLen {
			gp.mu.Unlock()
			return EnqueueResult{}, ErrQueueFull
		}
		gp.queue = append(gp.queue, track)
		pos := len(gp.queue)
		curID := gp.current.ID
		curState := gp.state
		prepCancel, prepSrc := gp.ensureNextPreparedLocked()
		gp.mu.Unlock()
		closeDetachedPrep(prepCancel, prepSrc)
		m.notifyStateChanged(PlaybackStateEvent{
			GuildID: guildID,
			Kind:    PlaybackEventPlay,
			State:   curState,
			TrackID: curID,
		})
		return EnqueueResult{
			Track:      track,
			StartedNow: false,
			Position:   pos,
		}, nil
	}
	hasQueued := len(gp.queue) > 0
	if hasQueued && len(gp.queue) >= m.maxQueueLen {
		gp.mu.Unlock()
		return EnqueueResult{}, ErrQueueFull
	}
	if hasQueued {
		gp.queue = append(gp.queue, track)
	}
	wasPaused := gp.state == PlaybackPaused
	gp.mu.Unlock()

	if wasPaused {
		if err := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); err != nil {
			return EnqueueResult{}, err
		}
		gp.mu.Lock()
		if gp.current == nil && gp.state == PlaybackPaused {
			gp.state = PlaybackIdle
		}
		gp.mu.Unlock()
	}

	if hasQueued {
		res, err := m.playFromQueueHead(ctx, gp, guildID, track, myResetGen)
		if err == nil {
			m.notifyStateChanged(PlaybackStateEvent{
				GuildID: guildID,
				Kind:    PlaybackEventPlay,
				State:   PlaybackPlaying,
				TrackID: res.Track.ID,
			})
		}
		return res, err
	}

	res, err := m.startImmediateTrack(ctx, gp, guildID, track, myResetGen)
	if err == nil {
		m.notifyStateChanged(PlaybackStateEvent{
			GuildID: guildID,
			Kind:    PlaybackEventPlay,
			State:   PlaybackPlaying,
			TrackID: res.Track.ID,
		})
	}
	return res, err
}

// PlayBatch atomically validates and admits specs in order for guildID.
// If the guild is idle with an empty queue, specs[0] starts immediately and specs[1:]
// are queued; otherwise all specs are appended to the queue. If capacity is insufficient,
// ErrQueueFull is returned without modifying the current track or queue.
func (m *PlaybackManager) PlayBatch(ctx context.Context, guildID snowflake.ID, specs []TrackSpec) (BatchEnqueueResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if guildID == 0 || len(specs) == 0 {
		return BatchEnqueueResult{}, ErrInvalidTrack
	}
	normalized := make([]TrackSpec, len(specs))
	for i := range specs {
		norm, err := normalizeTrackSpec(specs[i])
		if err != nil {
			return BatchEnqueueResult{}, err
		}
		normalized[i] = norm
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return BatchEnqueueResult{}, err
	}
	defer doneOp()

	gp, err := m.getOrCreateGuild(guildID)
	if err != nil {
		return BatchEnqueueResult{}, err
	}
	if gp.isResetting() {
		return BatchEnqueueResult{}, ErrPlaybackResetInProgress
	}
	if err := gp.lockOp(ctx); err != nil {
		return BatchEnqueueResult{}, err
	}
	defer gp.unlockOp()

	for {
		gp.mu.Lock()
		if gp.resettingCount > 0 {
			gp.mu.Unlock()
			return BatchEnqueueResult{}, ErrPlaybackResetInProgress
		}
		myResetGen := gp.resetGen

		if gp.current != nil {
			if len(gp.queue)+len(normalized) > m.maxQueueLen {
				gp.mu.Unlock()
				return BatchEnqueueResult{}, ErrQueueFull
			}
			now := m.nowFn()
			tracks := make([]QueueTrack, len(normalized))
			firstPos := len(gp.queue) + 1
			for i, s := range normalized {
				gp.nextTrackID++
				tracks[i] = QueueTrack{
					ID:              gp.nextTrackID,
					Spec:            s,
					RequestedByName: s.RequestedByName,
					RequestedAt:     now,
				}
			}
			gp.queue = append(gp.queue, tracks...)
			curID := gp.current.ID
			curState := gp.state
			prepCancel, prepSrc := gp.ensureNextPreparedLocked()
			gp.mu.Unlock()
			closeDetachedPrep(prepCancel, prepSrc)
			m.notifyStateChanged(PlaybackStateEvent{
				GuildID: guildID,
				Kind:    PlaybackEventPlayBatch,
				State:   curState,
				TrackID: curID,
			})
			return BatchEnqueueResult{
				Tracks:        tracks,
				StartedNow:    false,
				FirstPosition: firstPos,
			}, nil
		}

		hasQueued := len(gp.queue) > 0
		neededQueue := len(normalized)
		if !hasQueued {
			neededQueue = len(normalized) - 1
		}
		if len(gp.queue)+neededQueue > m.maxQueueLen {
			gp.mu.Unlock()
			return BatchEnqueueResult{}, ErrQueueFull
		}

		if gp.state == PlaybackPaused {
			gp.mu.Unlock()
			if err := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); err != nil {
				return BatchEnqueueResult{}, err
			}
			gp.mu.Lock()
			if gp.current == nil && gp.state == PlaybackPaused {
				gp.state = PlaybackIdle
			}
			gp.mu.Unlock()
			continue
		}

		now := m.nowFn()
		tracks := make([]QueueTrack, len(normalized))
		for i, s := range normalized {
			gp.nextTrackID++
			tracks[i] = QueueTrack{
				ID:              gp.nextTrackID,
				Spec:            s,
				RequestedByName: s.RequestedByName,
				RequestedAt:     now,
			}
		}

		if hasQueued {
			firstPos := len(gp.queue) + 1
			gp.queue = append(gp.queue, tracks...)
			gp.mu.Unlock()
			res, err := m.playFromQueueHead(ctx, gp, guildID, tracks[len(tracks)-1], myResetGen)
			if err != nil {
				return BatchEnqueueResult{}, err
			}
			m.notifyStateChanged(PlaybackStateEvent{
				GuildID: guildID,
				Kind:    PlaybackEventPlayBatch,
				State:   PlaybackPlaying,
				TrackID: res.Track.ID,
			})
			return BatchEnqueueResult{
				Tracks:        tracks,
				StartedNow:    res.StartedNow && res.Track.ID == tracks[0].ID,
				FirstPosition: firstPos,
			}, nil
		}

		if len(tracks) > 1 {
			gp.queue = append(gp.queue, tracks[1:]...)
		}
		gp.mu.Unlock()

		res, err := m.startImmediateTrack(ctx, gp, guildID, tracks[0], myResetGen)
		if err != nil {
			if errors.Is(err, ErrTrackOpenInProgress) {
				gp.prependLocked(tracks[0])
				gp.mu.Lock()
				gp.state = PlaybackIdle
				gp.mu.Unlock()
				m.notifyStateChanged(PlaybackStateEvent{
					GuildID: guildID,
					Kind:    PlaybackEventPlayBatch,
					State:   PlaybackIdle,
				})
				return BatchEnqueueResult{
					Tracks:        tracks,
					StartedNow:    false,
					FirstPosition: 1,
				}, nil
			}
			return BatchEnqueueResult{}, err
		}
		m.notifyStateChanged(PlaybackStateEvent{
			GuildID: guildID,
			Kind:    PlaybackEventPlayBatch,
			State:   PlaybackPlaying,
			TrackID: res.Track.ID,
		})
		return BatchEnqueueResult{
			Tracks:        tracks,
			StartedNow:    res.StartedNow,
			FirstPosition: res.Position,
		}, nil
	}
}

func (m *PlaybackManager) startImmediateTrack(ctx context.Context, gp *GuildPlayback, guildID snowflake.ID, track QueueTrack, myResetGen uint64) (EnqueueResult, error) {
	if m.lifecycleCtx.Err() != nil {
		return EnqueueResult{}, ErrPlaybackClosed
	}
	if gp.isResetPreempted(myResetGen) {
		return EnqueueResult{}, ErrPlaybackResetInProgress
	}

	src, err := m.openTrackBounded(ctx, gp, track.Spec, myResetGen)
	if err != nil {
		return EnqueueResult{}, err
	}

	if m.lifecycleCtx.Err() != nil {
		_ = src.Close()
		return EnqueueResult{}, ErrPlaybackClosed
	}
	if gp.isResetPreempted(myResetGen) {
		_ = src.Close()
		return EnqueueResult{}, ErrPlaybackResetInProgress
	}

	gp.mu.Lock()
	if gp.resettingCount > 0 || gp.resetGen != myResetGen {
		gp.mu.Unlock()
		_ = src.Close()
		return EnqueueResult{}, ErrPlaybackResetInProgress
	}
	sourceGen := gp.prepareSourceInstallLocked(track.ID)
	gp.mu.Unlock()

	installedSrc := wrapSourceWithGen(src, 0, sourceGen)
	if err := m.voice.SetSourceWithID(m.lifecycleCtx, guildID, track.ID, installedSrc); err != nil {
		gp.mu.Lock()
		if gp.activeSourceGen == sourceGen {
			gp.abortSourceInstallLocked()
		}
		gp.mu.Unlock()
		_ = installedSrc.Close()
		return EnqueueResult{}, err
	}

	gp.mu.Lock()
	gp.commitSourceInstallLocked(track, PlaybackPlaying, sourceGen)
	prepCancel, prepSrc := gp.ensureNextPreparedLocked()
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)

	return EnqueueResult{
		Track:      track,
		StartedNow: true,
		Position:   0,
	}, nil
}

func (m *PlaybackManager) playFromQueueHead(ctx context.Context, gp *GuildPlayback, guildID snowflake.ID, submitted QueueTrack, myResetGen uint64) (EnqueueResult, error) {
	for {
		if m.lifecycleCtx.Err() != nil {
			return EnqueueResult{}, ErrPlaybackClosed
		}
		if gp.isResetPreempted(myResetGen) {
			return EnqueueResult{}, ErrPlaybackResetInProgress
		}
		if ctx.Err() != nil {
			return EnqueueResult{}, ctx.Err()
		}

		cand, hasNext := gp.popNextLocked()
		if !hasNext {
			return EnqueueResult{}, ErrInvalidTrack
		}

		src, openErr := m.openTrackBounded(ctx, gp, cand.Spec, myResetGen)
		if openErr != nil {
			if errors.Is(openErr, ErrPlaybackClosed) {
				return EnqueueResult{}, ErrPlaybackClosed
			}
			if errors.Is(openErr, ErrTrackOpenCanceled) || gp.isResetPreempted(myResetGen) {
				return EnqueueResult{}, ErrPlaybackResetInProgress
			}
			if errors.Is(openErr, ErrTrackOpenInProgress) {
				gp.prependLocked(cand)
				gp.mu.Lock()
				gp.state = PlaybackIdle
				pos := len(gp.queue)
				gp.mu.Unlock()
				return EnqueueResult{
					Track:      submitted,
					StartedNow: false,
					Position:   pos,
				}, nil
			}
			if cand.ID == submitted.ID {
				gp.mu.Lock()
				gp.state = PlaybackIdle
				gp.mu.Unlock()
				return EnqueueResult{}, openErr
			}
			m.logger.Warn("failed to open queued track ahead of new play request",
				slog.Uint64("guild_id", uint64(guildID)),
				slog.String("track", cand.Spec.DisplayName),
				slog.Any("err", openErr),
			)
			continue
		}

		if m.lifecycleCtx.Err() != nil {
			_ = src.Close()
			return EnqueueResult{}, ErrPlaybackClosed
		}
		if gp.isResetPreempted(myResetGen) {
			_ = src.Close()
			return EnqueueResult{}, ErrPlaybackResetInProgress
		}

		gp.mu.Lock()
		if gp.resettingCount > 0 || gp.resetGen != myResetGen {
			gp.mu.Unlock()
			_ = src.Close()
			return EnqueueResult{}, ErrPlaybackResetInProgress
		}
		sourceGen := gp.prepareSourceInstallLocked(cand.ID)
		gp.mu.Unlock()

		installedSrc := wrapSourceWithGen(src, 0, sourceGen)
		if err := m.voice.SetSourceWithID(m.lifecycleCtx, guildID, cand.ID, installedSrc); err != nil {
			_ = installedSrc.Close()
			gp.mu.Lock()
			if gp.activeSourceGen == sourceGen {
				gp.abortSourceInstallLocked()
			}
			gp.state = PlaybackIdle
			gp.mu.Unlock()
			return EnqueueResult{}, err
		}

		gp.mu.Lock()
		gp.commitSourceInstallLocked(cand, PlaybackPlaying, sourceGen)
		pos := len(gp.queue)
		prepCancel, prepSrc := gp.ensureNextPreparedLocked()
		gp.mu.Unlock()
		closeDetachedPrep(prepCancel, prepSrc)

		if cand.ID == submitted.ID {
			return EnqueueResult{
				Track:      submitted,
				StartedNow: true,
				Position:   0,
			}, nil
		}
		return EnqueueResult{
			Track:      submitted,
			StartedNow: false,
			Position:   pos,
		}, nil
	}
}

// Skip stops the current track and starts the next playable track (resuming if paused),
// or transitions to idle if no pending track can be opened.
func (m *PlaybackManager) Skip(ctx context.Context, guildID snowflake.ID) (*QueueTrack, *QueueTrack, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return nil, nil, err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return nil, nil, nil
	}
	if err := gp.lockOp(ctx); err != nil {
		return nil, nil, err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	if gp.resettingCount > 0 {
		gp.mu.Unlock()
		return nil, nil, ErrPlaybackResetInProgress
	}
	if gp.current == nil {
		gp.mu.Unlock()
		return nil, nil, nil
	}
	myResetGen := gp.resetGen
	skipped := copyTrack(gp.current)
	skippedElapsed := gp.elapsedLocked(m.nowFn())
	wasPaused := gp.state == PlaybackPaused
	gp.mu.Unlock()

	var lastOpenErr error
	for {
		if ctx.Err() != nil {
			lastOpenErr = ctx.Err()
			break
		}
		if gp.isResetPreempted(myResetGen) {
			return nil, nil, ErrPlaybackResetInProgress
		}
		popped := gp.popNextForConsumeLocked()
		if !popped.hasNext {
			break
		}
		cand := popped.track
		if m.lifecycleCtx.Err() != nil {
			if popped.prepResult != nil && popped.prepResult.src != nil {
				_ = popped.prepResult.src.Close()
			}
			if popped.prepState == prepInFlight {
				gp.cancelClaimedPrep(cand.ID)
			}
			return nil, nil, ErrPlaybackClosed
		}

		var (
			src              audio.TrackSource
			openErr          error
			prepHit          bool
			clearedOldSource bool
			prepWaitDur      time.Duration
			openDur          time.Duration
		)

		switch popped.prepState {
		case prepReady:
			if popped.prepResult != nil && popped.prepResult.src != nil {
				src = popped.prepResult.src
				prepHit = true
			}
		case prepInFlight:
			// Immediately stop/clear the skipped track before waiting on in-flight preparation.
			clearErr := m.voice.ClearSource(m.lifecycleCtx, guildID)
			if clearErr != nil && !isNoSessionErr(clearErr) {
				gp.cancelClaimedPrep(cand.ID)
				return nil, nil, clearErr
			}
			if isNoSessionErr(clearErr) {
				gp.cancelClaimedPrep(cand.ID)
				gp.mu.Lock()
				gp.clearCurrentLocked(PlaybackIdle)
				gp.recordSkipLocked(skipped.ID, skippedElapsed)
				gp.mu.Unlock()
				m.notifyStateChanged(PlaybackStateEvent{
					GuildID: guildID,
					Kind:    PlaybackEventSkip,
					State:   PlaybackIdle,
				})
				return nil, nil, clearErr
			}
			clearedOldSource = true
			prepWaitStart := m.nowFn()
			select {
			case <-popped.prepDone:
				prepWaitDur = m.nowFn().Sub(prepWaitStart)
			case <-ctx.Done():
				gp.cancelClaimedPrep(cand.ID)
				lastOpenErr = ctx.Err()
			case <-m.lifecycleCtx.Done():
				gp.cancelClaimedPrep(cand.ID)
				return nil, nil, ErrPlaybackClosed
			}
			if ctx.Err() != nil {
				gp.cancelClaimedPrep(cand.ID)
				lastOpenErr = ctx.Err()
				break
			}
			if gp.isResetPreempted(myResetGen) {
				gp.cancelClaimedPrep(cand.ID)
				return nil, nil, ErrPlaybackResetInProgress
			}
			if res := gp.takeClaimedPrepResult(cand.ID, myResetGen); res != nil {
				if res.err == nil && res.src != nil {
					src = res.src
					prepHit = true
				} else if res.err != nil {
					m.logger.Warn("in-flight next-track preparation failed during skip; falling back",
						slog.Uint64("guild_id", uint64(guildID)),
						slog.Uint64("track_id", cand.ID),
						slog.String("track", cand.Spec.DisplayName),
						slog.Any("err", res.err),
					)
				}
			}
		case prepFailed:
			if popped.prepResult != nil && popped.prepResult.err != nil {
				m.logger.Warn("prepared next track failed earlier; falling back during skip",
					slog.Uint64("guild_id", uint64(guildID)),
					slog.Uint64("track_id", cand.ID),
					slog.String("track", cand.Spec.DisplayName),
					slog.Any("err", popped.prepResult.err),
				)
			}
		}

		if ctx.Err() != nil {
			lastOpenErr = ctx.Err()
			break
		}

		if src == nil {
			openStart := m.nowFn()
			src, openErr = m.openTrackBounded(ctx, gp, cand.Spec, myResetGen)
			openDur = m.nowFn().Sub(openStart)
		}
		if openErr != nil {
			lastOpenErr = openErr
			m.logger.Warn("failed to open next queued track during skip",
				slog.Uint64("guild_id", uint64(guildID)),
				slog.String("track", cand.Spec.DisplayName),
				slog.Int64("open_ms", openDur.Milliseconds()),
				slog.Any("err", openErr),
			)
			if errors.Is(openErr, ErrPlaybackClosed) {
				return nil, nil, ErrPlaybackClosed
			}
			if errors.Is(openErr, ErrTrackOpenCanceled) || gp.isResetPreempted(myResetGen) {
				return nil, nil, ErrPlaybackResetInProgress
			}
			if errors.Is(openErr, ErrTrackOpenInProgress) {
				gp.prependLocked(cand)
				break
			}
			continue
		}
		if m.lifecycleCtx.Err() != nil {
			_ = src.Close()
			return nil, nil, ErrPlaybackClosed
		}
		if gp.isResetPreempted(myResetGen) {
			_ = src.Close()
			return nil, nil, ErrPlaybackResetInProgress
		}

		gp.mu.Lock()
		if gp.resettingCount > 0 || gp.resetGen != myResetGen {
			gp.mu.Unlock()
			_ = src.Close()
			return nil, nil, ErrPlaybackResetInProgress
		}
		prevProgress := gp.snapshotProgressLocked()
		sourceGen := gp.prepareSourceInstallLocked(cand.ID)
		gp.mu.Unlock()

		installedSrc := wrapSourceWithGen(src, 0, sourceGen)
		setStart := m.nowFn()
		if err := m.voice.SetSourceWithID(m.lifecycleCtx, guildID, cand.ID, installedSrc); err != nil {
			_ = installedSrc.Close()
			gp.mu.Lock()
			if isNoSessionErr(err) || clearedOldSource {
				gp.clearCurrentLocked(PlaybackIdle)
				gp.recordSkipLocked(skipped.ID, skippedElapsed)
				gp.mu.Unlock()
				m.notifyStateChanged(PlaybackStateEvent{
					GuildID: guildID,
					Kind:    PlaybackEventSkip,
					State:   PlaybackIdle,
				})
				return nil, nil, err
			} else if gp.activeSourceGen == sourceGen {
				if gp.resettingCount == 0 && gp.resetGen == myResetGen &&
					prevProgress.trackID != 0 && gp.current != nil && gp.current.ID == prevProgress.trackID {
					gp.restoreProgressLocked(prevProgress)
				} else {
					gp.abortSourceInstallLocked()
				}
			}
			gp.mu.Unlock()
			return nil, nil, err
		}
		setDur := m.nowFn().Sub(setStart)

		gp.mu.Lock()
		gp.commitSourceInstallLocked(cand, PlaybackPlaying, sourceGen)
		gp.recordSkipLocked(skipped.ID, skippedElapsed)
		prepCancel, prepSrc := gp.ensureNextPreparedLocked()
		gp.mu.Unlock()
		closeDetachedPrep(prepCancel, prepSrc)

		m.logger.Info("playback skipped to next track",
			slog.Uint64("guild_id", uint64(guildID)),
			slog.Uint64("prev_track_id", skipped.ID),
			slog.Uint64("track_id", cand.ID),
			slog.Bool("prep_hit", prepHit),
			slog.Int64("prep_wait_ms", prepWaitDur.Milliseconds()),
			slog.Int64("open_ms", openDur.Milliseconds()),
			slog.Int64("set_source_ms", setDur.Milliseconds()),
		)

		if wasPaused {
			if err := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); err != nil {
				gp.mu.Lock()
				gp.state = PlaybackPaused
				gp.freezeProgressLocked(m.nowFn())
				gp.mu.Unlock()
				m.notifyStateChanged(PlaybackStateEvent{
					GuildID: guildID,
					Kind:    PlaybackEventSkip,
					State:   PlaybackPaused,
					TrackID: cand.ID,
				})
				nextCopy := copyTrack(&cand)
				return skipped, nextCopy, err
			}
		}

		m.notifyStateChanged(PlaybackStateEvent{
			GuildID: guildID,
			Kind:    PlaybackEventSkip,
			State:   PlaybackPlaying,
			TrackID: cand.ID,
		})
		return skipped, copyTrack(&cand), nil
	}

	clearErr := m.voice.ClearSource(m.lifecycleCtx, guildID)
	if clearErr != nil && !isNoSessionErr(clearErr) {
		return nil, nil, errors.Join(clearErr, lastOpenErr)
	}

	if wasPaused && clearErr == nil {
		if unpauseErr := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); unpauseErr != nil {
			gp.mu.Lock()
			gp.clearCurrentLocked(PlaybackPaused)
			gp.recordSkipLocked(skipped.ID, skippedElapsed)
			gp.mu.Unlock()
			m.notifyStateChanged(PlaybackStateEvent{
				GuildID: guildID,
				Kind:    PlaybackEventSkip,
				State:   PlaybackPaused,
			})
			return skipped, nil, errors.Join(unpauseErr, lastOpenErr)
		}
	}

	gp.mu.Lock()
	gp.clearCurrentLocked(PlaybackIdle)
	gp.recordSkipLocked(skipped.ID, skippedElapsed)
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventSkip,
		State:   PlaybackIdle,
	})
	return skipped, nil, lastOpenErr
}

// Pause pauses active playback without clearing the current track or pending queue.
func (m *PlaybackManager) Pause(ctx context.Context, guildID snowflake.ID) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return false, err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return false, nil
	}
	if err := gp.lockOp(ctx); err != nil {
		return false, err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	if gp.resettingCount > 0 {
		gp.mu.Unlock()
		return false, ErrPlaybackResetInProgress
	}
	if gp.current == nil || gp.state != PlaybackPlaying {
		gp.mu.Unlock()
		return false, nil
	}
	gp.mu.Unlock()

	if err := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, true); err != nil {
		return false, err
	}

	gp.mu.Lock()
	gp.state = PlaybackPaused
	gp.freezeProgressLocked(m.nowFn())
	var curID uint64
	if gp.current != nil {
		curID = gp.current.ID
	}
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventPause,
		State:   PlaybackPaused,
		TrackID: curID,
	})
	return true, nil
}

// Resume resumes paused playback from the existing source.
func (m *PlaybackManager) Resume(ctx context.Context, guildID snowflake.ID) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return false, err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return false, nil
	}
	if err := gp.lockOp(ctx); err != nil {
		return false, err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	if gp.resettingCount > 0 {
		gp.mu.Unlock()
		return false, ErrPlaybackResetInProgress
	}
	if gp.current == nil || gp.state != PlaybackPaused {
		gp.mu.Unlock()
		return false, nil
	}
	gp.mu.Unlock()

	if err := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); err != nil {
		return false, err
	}

	gp.mu.Lock()
	gp.state = PlaybackPlaying
	gp.resumeProgressLocked(m.nowFn())
	var curID uint64
	if gp.current != nil {
		curID = gp.current.ID
	}
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventResume,
		State:   PlaybackPlaying,
		TrackID: curID,
	})
	return true, nil
}

// Clear removes all pending tracks for guildID while preserving the current track and state.
func (m *PlaybackManager) Clear(ctx context.Context, guildID snowflake.ID) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return 0, err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return 0, nil
	}
	if err := gp.lockOp(ctx); err != nil {
		return 0, err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	if gp.resettingCount > 0 {
		gp.mu.Unlock()
		return 0, ErrPlaybackResetInProgress
	}
	cleared := len(gp.queue)
	gp.queue = nil
	curState := gp.state
	var curID uint64
	if gp.current != nil {
		curID = gp.current.ID
	}
	prepCancel, prepSrc := gp.invalidatePrepLocked()
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)
	if cleared > 0 {
		m.notifyStateChanged(PlaybackStateEvent{
			GuildID: guildID,
			Kind:    PlaybackEventClear,
			State:   curState,
			TrackID: curID,
		})
	}
	return cleared, nil
}

// Stop clears the pending queue and stops the currently playing track.
func (m *PlaybackManager) Stop(ctx context.Context, guildID snowflake.ID) error {
	return m.resetGuild(ctx, guildID, true)
}

// HandleLeave clears the pending queue and active track upon explicit !leave.
func (m *PlaybackManager) HandleLeave(ctx context.Context, guildID snowflake.ID) error {
	return m.resetGuild(ctx, guildID, false)
}

// HandleExternalDisconnect clears the pending queue and active track when Discord
// disconnects the identity externally so state is never stranded after Release.
func (m *PlaybackManager) HandleExternalDisconnect(ctx context.Context, guildID snowflake.ID) error {
	return m.resetGuild(ctx, guildID, false)
}

func (m *PlaybackManager) resetGuild(ctx context.Context, guildID snowflake.ID, recordStop bool) error {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return nil
	}
	cancelOpen := gp.beginReset()
	defer gp.endReset()
	if cancelOpen != nil {
		cancelOpen()
	}
	if err := gp.lockOp(ctx); err != nil {
		return err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	hadQueue := len(gp.queue) > 0
	gp.queue = nil
	wasPaused := gp.state == PlaybackPaused
	hasCurrent := gp.current != nil
	var stoppedTrackID uint64
	var stoppedElapsed time.Duration
	if hasCurrent && recordStop {
		stoppedTrackID = gp.current.ID
		stoppedElapsed = gp.elapsedLocked(m.nowFn())
	}
	gp.mu.Unlock()

	if !hasCurrent {
		if wasPaused {
			if unpauseErr := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); unpauseErr != nil && !isNoSessionErr(unpauseErr) {
				return unpauseErr
			}
			gp.mu.Lock()
			gp.state = PlaybackIdle
			gp.mu.Unlock()
		}
		if hadQueue || wasPaused {
			m.notifyStateChanged(PlaybackStateEvent{
				GuildID: guildID,
				Kind:    PlaybackEventStop,
				State:   PlaybackIdle,
			})
		}
		return nil
	}

	clearErr := m.voice.ClearSource(m.lifecycleCtx, guildID)
	if clearErr != nil && !isNoSessionErr(clearErr) {
		return clearErr
	}

	if wasPaused && clearErr == nil {
		if unpauseErr := m.voice.SetPlaybackPaused(m.lifecycleCtx, guildID, false); unpauseErr != nil && !isNoSessionErr(unpauseErr) {
			gp.mu.Lock()
			gp.clearCurrentLocked(PlaybackPaused)
			if recordStop {
				gp.recordStopLocked(stoppedTrackID, stoppedElapsed)
			}
			gp.mu.Unlock()
			return unpauseErr
		}
	}

	gp.mu.Lock()
	gp.clearCurrentLocked(PlaybackIdle)
	if recordStop {
		gp.recordStopLocked(stoppedTrackID, stoppedElapsed)
	}
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventStop,
		State:   PlaybackIdle,
	})
	return nil
}

// ForceResetGuild clears in-memory queue and current track state for guildID after
// confirming the underlying voice session/sender is no longer retaining a TrackSource.
func (m *PlaybackManager) ForceResetGuild(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	doneOp, err := m.admitOp()
	if err != nil {
		return err
	}
	defer doneOp()

	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return nil
	}
	cancelOpen := gp.beginReset()
	defer gp.endReset()
	if cancelOpen != nil {
		cancelOpen()
	}
	if err := gp.lockOp(ctx); err != nil {
		return err
	}
	defer gp.unlockOp()

	gp.mu.Lock()
	gp.queue = nil
	gp.clearCurrentLocked(PlaybackIdle)
	gp.mu.Unlock()
	m.notifyStateChanged(PlaybackStateEvent{
		GuildID: guildID,
		Kind:    PlaybackEventForceReset,
		State:   PlaybackIdle,
	})
	return nil
}

// MaxQueueLen returns the configured maximum number of pending tracks per guild.
func (m *PlaybackManager) MaxQueueLen() int {
	if m == nil || m.maxQueueLen <= 0 {
		return DefaultMaxQueueLen
	}
	return m.maxQueueLen
}

// Snapshot returns a concurrency-safe deep copy of guildID's playback state.
func (m *PlaybackManager) Snapshot(guildID snowflake.ID) PlaybackSnapshot {
	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return PlaybackSnapshot{
			GuildID: guildID,
			State:   PlaybackIdle,
		}
	}
	gp.mu.Lock()
	defer gp.mu.Unlock()

	var qCopy []QueueTrack
	if len(gp.queue) > 0 {
		qCopy = make([]QueueTrack, len(gp.queue))
		copy(qCopy, gp.queue)
	}
	var skipsCopy []SkippedTrackRecord
	if len(gp.pendingSkips) > 0 {
		skipsCopy = make([]SkippedTrackRecord, len(gp.pendingSkips))
		copy(skipsCopy, gp.pendingSkips)
	}
	var stopsCopy []StoppedTrackRecord
	if len(gp.pendingStops) > 0 {
		stopsCopy = make([]StoppedTrackRecord, len(gp.pendingStops))
		copy(stopsCopy, gp.pendingStops)
	}
	return PlaybackSnapshot{
		GuildID:       guildID,
		State:         gp.state,
		Current:       copyTrack(gp.current),
		Queue:         qCopy,
		Elapsed:       gp.elapsedLocked(m.nowFn()),
		LastEndReason: gp.lastEndReason,
		LastEndErr:    gp.lastEndErr,
		PendingSkips:  skipsCopy,
		PendingStops:  stopsCopy,
	}
}

// AckSkips discards pending skip records up to and including upToTrackID for guildID.
func (m *PlaybackManager) AckSkips(guildID snowflake.ID, upToTrackID uint64) {
	if m == nil || guildID == 0 || upToTrackID == 0 || m.closedAtomic.Load() {
		return
	}
	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return
	}
	gp.mu.Lock()
	if len(gp.pendingSkips) > 0 {
		n := 0
		for _, rec := range gp.pendingSkips {
			if rec.TrackID > upToTrackID {
				gp.pendingSkips[n] = rec
				n++
			}
		}
		if n == 0 {
			gp.pendingSkips = nil
		} else {
			gp.pendingSkips = gp.pendingSkips[:n]
		}
	}
	gp.mu.Unlock()
}

// AckStops discards pending stop records up to and including upToTrackID for guildID.
func (m *PlaybackManager) AckStops(guildID snowflake.ID, upToTrackID uint64) {
	if m == nil || guildID == 0 || upToTrackID == 0 || m.closedAtomic.Load() {
		return
	}
	gp, ok := m.lookupGuild(guildID)
	if !ok {
		return
	}
	gp.mu.Lock()
	if len(gp.pendingStops) > 0 {
		n := 0
		for _, rec := range gp.pendingStops {
			if rec.TrackID > upToTrackID {
				gp.pendingStops[n] = rec
				n++
			}
		}
		if n == 0 {
			gp.pendingStops = nil
		} else {
			gp.pendingStops = gp.pendingStops[:n]
		}
	}
	gp.mu.Unlock()
}

// Shutdown rejects new operations, cancels in-flight source openings and waits, and
// drains all admitted operations and advancement workers within ctx.
func (m *PlaybackManager) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.shutdownDone != nil {
		done := m.shutdownDone
		m.mu.Unlock()
		select {
		case <-done:
			m.mu.Lock()
			err := m.shutdownErr
			m.mu.Unlock()
			return err
		case <-ctx.Done():
			return errors.Join(ErrPlaybackTimeout, ctx.Err())
		}
	}
	done := make(chan struct{})
	m.closed = true
	m.closedAtomic.Store(true)
	m.shutdownDone = done
	m.lifecycleCancel()
	if m.eventStopCh != nil {
		close(m.eventStopCh)
	}
	m.mu.Unlock()

	drained := make(chan struct{})
	go func() {
		m.opWG.Wait()
		m.workerWG.Wait()
		m.openWG.Wait()
		m.prepWG.Wait()
		m.guilds.Range(func(_, v any) bool {
			gp := v.(*GuildPlayback)
			gp.mu.Lock()
			prepCancel, prepSrc := gp.invalidatePrepLocked()
			gp.mu.Unlock()
			closeDetachedPrep(prepCancel, prepSrc)
			return true
		})
		m.eventWG.Wait()
		close(drained)
	}()

	var err error
	select {
	case <-drained:
	case <-ctx.Done():
		err = errors.Join(ErrPlaybackTimeout, ctx.Err())
	}

	m.mu.Lock()
	m.shutdownErr = err
	m.mu.Unlock()
	close(done)
	return err
}

// ======================================================================================
// GuildPlayback
// ======================================================================================

// GuildPlayback serializes queue mutations and natural track advancement for one guild.
type GuildPlayback struct {
	guildID snowflake.ID
	mgr     *PlaybackManager
	opSem   chan struct{}
	wakeCh  chan struct{}

	latestEnd atomic.Pointer[trackEndEvent]
	opening   atomic.Bool

	mu               sync.Mutex
	state            PlaybackState
	current          *QueueTrack
	queue            []QueueTrack
	nextTrackID      uint64
	lastEndReason    voice.TrackEndReason
	lastEndErr       error
	pendingSkips     []SkippedTrackRecord
	pendingStops     []StoppedTrackRecord
	resetGen            uint64
	resettingCount      int
	openSeq             uint64
	activeOpenSeq       uint64
	activeOpenCancel    context.CancelFunc
	nextSourceGen       uint64
	activeSourceGen     uint64
	pendingTrackID      uint64
	firstFrameTrackID   uint64
	firstFrameSourceGen uint64
	activeElapsed       time.Duration
	playingSince        time.Time
	prepGen             uint64
	prepState           prepStatus
	prepTrackID         uint64
	prepResetGen        uint64
	prepClaimed         bool
	prepCancel          context.CancelFunc
	prepDone            chan struct{}
	prepResult          *preparedTrack
}

type prepStatus uint8

const (
	prepNone prepStatus = iota
	prepInFlight
	prepReady
	prepFailed
)

type preparedTrack struct {
	trackID  uint64
	resetGen uint64
	src      audio.TrackSource
	err      error
}

func closeDetachedPrep(cancel context.CancelFunc, src audio.TrackSource) {
	if cancel != nil {
		cancel()
	}
	if src != nil {
		_ = src.Close()
	}
}

func (gp *GuildPlayback) invalidatePrepLocked() (context.CancelFunc, audio.TrackSource) {
	gp.prepGen++
	cancel := gp.prepCancel
	gp.prepCancel = nil
	var src audio.TrackSource
	if gp.prepResult != nil {
		src = gp.prepResult.src
		gp.prepResult.src = nil
	}
	gp.prepState = prepNone
	gp.prepTrackID = 0
	gp.prepResetGen = 0
	gp.prepClaimed = false
	gp.prepDone = nil
	gp.prepResult = nil
	return cancel, src
}

func (gp *GuildPlayback) ensureNextPreparedLocked() (context.CancelFunc, audio.TrackSource) {
	if gp.mgr.closedAtomic.Load() || gp.mgr.lifecycleCtx.Err() != nil || gp.resettingCount > 0 || gp.current == nil || len(gp.queue) == 0 {
		if gp.prepState != prepNone {
			return gp.invalidatePrepLocked()
		}
		return nil, nil
	}
	next := gp.queue[0]
	if !isYouTubeTrackSpec(next.Spec) {
		if gp.prepState != prepNone {
			return gp.invalidatePrepLocked()
		}
		return nil, nil
	}
	if gp.prepState != prepNone && gp.prepTrackID == next.ID && gp.prepResetGen == gp.resetGen {
		return nil, nil
	}
	cancelPrev, srcPrev := gp.invalidatePrepLocked()
	gp.prepGen++
	myPrepGen := gp.prepGen
	myResetGen := gp.resetGen
	myTrackID := next.ID
	prepCtx, prepCancel := context.WithTimeout(gp.mgr.lifecycleCtx, gp.mgr.openTimeoutForSpec(next.Spec))
	prepDone := make(chan struct{})
	gp.prepState = prepInFlight
	gp.prepTrackID = myTrackID
	gp.prepResetGen = myResetGen
	gp.prepClaimed = false
	gp.prepCancel = prepCancel
	gp.prepDone = prepDone
	spec := next.Spec
	if spec.Startup == nil {
		spec.Startup = audio.NewStartupTrace("youtube", uint64(gp.guildID), gp.mgr.logger)
		spec.Startup.SetTrackID(myTrackID)
	}
	gp.mgr.prepWG.Add(1)
	go gp.runPrepare(prepCtx, prepCancel, prepDone, spec, myTrackID, myResetGen, myPrepGen)
	return cancelPrev, srcPrev
}

func (gp *GuildPlayback) runPrepare(
	prepCtx context.Context,
	prepCancel context.CancelFunc,
	prepDone chan struct{},
	spec TrackSpec,
	trackID uint64,
	resetGen uint64,
	prepGen uint64,
) {
	defer gp.mgr.prepWG.Done()
	defer close(prepDone)
	defer prepCancel()

	src, err := gp.mgr.openTrack(prepCtx, spec)

	gp.mu.Lock()
	valid := gp.mgr.lifecycleCtx.Err() == nil &&
		!gp.mgr.closedAtomic.Load() &&
		gp.resettingCount == 0 &&
		gp.resetGen == resetGen &&
		gp.prepGen == prepGen &&
		gp.prepState == prepInFlight &&
		gp.prepTrackID == trackID &&
		(gp.prepClaimed || (len(gp.queue) > 0 && gp.queue[0].ID == trackID))

	if !valid {
		gp.mu.Unlock()
		if err == nil && src != nil {
			_ = src.Close()
		}
		return
	}

	gp.prepCancel = nil
	if err != nil {
		gp.prepState = prepFailed
		gp.prepResult = &preparedTrack{
			trackID:  trackID,
			resetGen: resetGen,
			err:      err,
		}
		gp.mu.Unlock()
		return
	}
	if src == nil {
		gp.prepState = prepFailed
		gp.prepResult = &preparedTrack{
			trackID:  trackID,
			resetGen: resetGen,
			err:      audio.ErrNilSource,
		}
		gp.mu.Unlock()
		return
	}

	gp.prepState = prepReady
	gp.prepResult = &preparedTrack{
		trackID:  trackID,
		resetGen: resetGen,
		src:      src,
	}
	gp.mu.Unlock()
}

func (gp *GuildPlayback) resetProgressLocked() {
	gp.firstFrameTrackID = 0
	gp.firstFrameSourceGen = 0
	gp.activeElapsed = 0
	gp.playingSince = time.Time{}
}

type progressSnapshot struct {
	trackID             uint64
	activeSourceGen     uint64
	firstFrameTrackID   uint64
	firstFrameSourceGen uint64
	activeElapsed       time.Duration
	playingSince        time.Time
}

func (gp *GuildPlayback) snapshotProgressLocked() progressSnapshot {
	var tid uint64
	if gp.current != nil {
		tid = gp.current.ID
	}
	return progressSnapshot{
		trackID:             tid,
		activeSourceGen:     gp.activeSourceGen,
		firstFrameTrackID:   gp.firstFrameTrackID,
		firstFrameSourceGen: gp.firstFrameSourceGen,
		activeElapsed:       gp.activeElapsed,
		playingSince:        gp.playingSince,
	}
}

func (gp *GuildPlayback) restoreProgressLocked(snap progressSnapshot) {
	gp.pendingTrackID = 0
	gp.activeSourceGen = snap.activeSourceGen
	gp.firstFrameTrackID = snap.firstFrameTrackID
	gp.firstFrameSourceGen = snap.firstFrameSourceGen
	gp.activeElapsed = snap.activeElapsed
	gp.playingSince = snap.playingSince
}

func (gp *GuildPlayback) prepareSourceInstallLocked(trackID uint64) uint64 {
	gp.nextSourceGen++
	gp.activeSourceGen = gp.nextSourceGen
	gp.pendingTrackID = trackID
	gp.resetProgressLocked()
	return gp.activeSourceGen
}

func (gp *GuildPlayback) abortSourceInstallLocked() {
	gp.pendingTrackID = 0
	gp.activeSourceGen = 0
	gp.resetProgressLocked()
}

func (gp *GuildPlayback) commitSourceInstallLocked(track QueueTrack, state PlaybackState, sourceGen uint64) {
	gp.current = &track
	gp.pendingTrackID = 0
	gp.state = state
	if gp.firstFrameTrackID == track.ID && gp.firstFrameSourceGen == sourceGen && state == PlaybackPlaying && gp.playingSince.IsZero() {
		gp.playingSince = gp.mgr.nowFn()
	}
}

func (gp *GuildPlayback) recordSkipLocked(trackID uint64, elapsed time.Duration) {
	if trackID == 0 || len(gp.pendingSkips) >= maxPendingSkipsPerGuild {
		return
	}
	if elapsed < 0 {
		elapsed = 0
	}
	gp.pendingSkips = append(gp.pendingSkips, SkippedTrackRecord{
		TrackID: trackID,
		Elapsed: elapsed,
	})
}

// recordStopLocked retains an explicit Stop transition until SessionThreadManager
// acknowledges it via AckStops. When maxPendingStopsPerGuild unacknowledged records
// are already retained, newer records are dropped so older unacknowledged records
// are never evicted.
func (gp *GuildPlayback) recordStopLocked(trackID uint64, elapsed time.Duration) {
	if trackID == 0 || len(gp.pendingStops) >= maxPendingStopsPerGuild {
		return
	}
	if elapsed < 0 {
		elapsed = 0
	}
	gp.pendingStops = append(gp.pendingStops, StoppedTrackRecord{
		TrackID: trackID,
		Elapsed: elapsed,
	})
}

func (gp *GuildPlayback) clearCurrentLocked(state PlaybackState) {
	gp.current = nil
	gp.pendingTrackID = 0
	gp.activeSourceGen = 0
	gp.state = state
	gp.resetProgressLocked()
}

func (gp *GuildPlayback) freezeProgressLocked(now time.Time) {
	if !gp.playingSince.IsZero() {
		if d := now.Sub(gp.playingSince); d > 0 {
			gp.activeElapsed += d
		}
		gp.playingSince = time.Time{}
	}
}

func (gp *GuildPlayback) resumeProgressLocked(now time.Time) {
	if gp.current != nil && gp.firstFrameTrackID == gp.current.ID && gp.firstFrameSourceGen == gp.activeSourceGen && gp.playingSince.IsZero() {
		gp.playingSince = now
	}
}

func (gp *GuildPlayback) elapsedLocked(now time.Time) time.Duration {
	total := gp.activeElapsed
	if gp.state == PlaybackPlaying && !gp.playingSince.IsZero() {
		if d := now.Sub(gp.playingSince); d > 0 {
			total += d
		}
	}
	if total < 0 {
		return 0
	}
	return total
}

func (gp *GuildPlayback) beginReset() context.CancelFunc {
	gp.mu.Lock()
	gp.resetGen++
	gp.resettingCount++
	gp.pendingSkips = nil
	cancel := gp.activeOpenCancel
	gp.activeOpenCancel = nil
	prepCancel, prepSrc := gp.invalidatePrepLocked()
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)
	return cancel
}

func (gp *GuildPlayback) endReset() {
	gp.mu.Lock()
	gp.resettingCount--
	gp.mu.Unlock()
}

func (gp *GuildPlayback) isResetting() bool {
	gp.mu.Lock()
	resetting := gp.resettingCount > 0
	gp.mu.Unlock()
	return resetting
}

func (gp *GuildPlayback) isResetPreempted(expectedResetGen uint64) bool {
	gp.mu.Lock()
	preempted := gp.resettingCount > 0 || gp.resetGen != expectedResetGen
	gp.mu.Unlock()
	return preempted
}

func (gp *GuildPlayback) lockOp(ctx context.Context) error {
	select {
	case gp.opSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-gp.mgr.lifecycleCtx.Done():
		return ErrPlaybackClosed
	}
}

func (gp *GuildPlayback) unlockOp() {
	<-gp.opSem
}

type poppedTrack struct {
	track      QueueTrack
	hasNext    bool
	prepState  prepStatus
	prepDone   chan struct{}
	prepResult *preparedTrack
}

func (gp *GuildPlayback) popNextForConsumeLocked() poppedTrack {
	gp.mu.Lock()
	if len(gp.queue) == 0 {
		gp.mu.Unlock()
		return poppedTrack{}
	}
	next := gp.queue[0]
	copy(gp.queue, gp.queue[1:])
	gp.queue[len(gp.queue)-1] = QueueTrack{}
	gp.queue = gp.queue[:len(gp.queue)-1]

	if gp.prepState != prepNone && gp.prepTrackID == next.ID && gp.prepResetGen == gp.resetGen {
		switch gp.prepState {
		case prepReady, prepFailed:
			state := gp.prepState
			res := gp.prepResult
			gp.prepGen++
			gp.prepState = prepNone
			gp.prepTrackID = 0
			gp.prepResetGen = 0
			gp.prepClaimed = false
			gp.prepDone = nil
			gp.prepResult = nil
			gp.mu.Unlock()
			return poppedTrack{
				track:      next,
				hasNext:    true,
				prepState:  state,
				prepResult: res,
			}
		case prepInFlight:
			gp.prepClaimed = true
			doneCh := gp.prepDone
			gp.mu.Unlock()
			return poppedTrack{
				track:     next,
				hasNext:   true,
				prepState: prepInFlight,
				prepDone:  doneCh,
			}
		}
	}

	var (
		prepCancel context.CancelFunc
		prepSrc    audio.TrackSource
	)
	if gp.prepState != prepNone {
		prepCancel, prepSrc = gp.invalidatePrepLocked()
	}
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)
	return poppedTrack{
		track:   next,
		hasNext: true,
	}
}

func (gp *GuildPlayback) takeClaimedPrepResult(trackID, resetGen uint64) *preparedTrack {
	gp.mu.Lock()
	defer gp.mu.Unlock()
	if gp.prepTrackID != trackID || gp.prepResetGen != resetGen || gp.prepState == prepNone {
		return nil
	}
	res := gp.prepResult
	gp.prepGen++
	gp.prepState = prepNone
	gp.prepTrackID = 0
	gp.prepResetGen = 0
	gp.prepClaimed = false
	gp.prepDone = nil
	gp.prepResult = nil
	return res
}

func (gp *GuildPlayback) cancelClaimedPrep(trackID uint64) {
	gp.mu.Lock()
	var (
		prepCancel context.CancelFunc
		prepSrc    audio.TrackSource
	)
	if gp.prepState != prepNone && gp.prepTrackID == trackID {
		prepCancel, prepSrc = gp.invalidatePrepLocked()
	}
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)
}

func (gp *GuildPlayback) popNextLocked() (QueueTrack, bool) {
	gp.mu.Lock()
	if len(gp.queue) == 0 {
		gp.mu.Unlock()
		return QueueTrack{}, false
	}
	next := gp.queue[0]
	copy(gp.queue, gp.queue[1:])
	gp.queue[len(gp.queue)-1] = QueueTrack{}
	gp.queue = gp.queue[:len(gp.queue)-1]
	var (
		prepCancel context.CancelFunc
		prepSrc    audio.TrackSource
	)
	if gp.prepState != prepNone {
		prepCancel, prepSrc = gp.invalidatePrepLocked()
	}
	gp.mu.Unlock()
	closeDetachedPrep(prepCancel, prepSrc)
	return next, true
}

func (gp *GuildPlayback) prependLocked(track QueueTrack) {
	gp.mu.Lock()
	gp.queue = append([]QueueTrack{track}, gp.queue...)
	gp.mu.Unlock()
}

func (gp *GuildPlayback) advanceLoop() {
	defer gp.mgr.workerWG.Done()
	for {
		select {
		case <-gp.mgr.lifecycleCtx.Done():
			return
		case <-gp.wakeCh:
		}
		if gp.mgr.lifecycleCtx.Err() != nil {
			return
		}
		if err := gp.lockOp(gp.mgr.lifecycleCtx); err != nil {
			return
		}
		gp.handleTrackEnded()
		gp.unlockOp()
	}
}

func (gp *GuildPlayback) handleTrackEnded() {
	ev := gp.latestEnd.Swap(nil)
	if ev == nil {
		return
	}

	gp.mu.Lock()
	if gp.resettingCount > 0 || gp.current == nil || gp.current.ID != ev.trackID {
		gp.mu.Unlock()
		return
	}
	myResetGen := gp.resetGen
	gp.lastEndReason = ev.reason
	gp.lastEndErr = ev.err
	gp.clearCurrentLocked(gp.state)
	gp.mu.Unlock()

	queueWaitDur := gp.mgr.nowFn().Sub(ev.notifyAt)
	attempts := 0

	for {
		if gp.isResetPreempted(myResetGen) {
			return
		}
		popped := gp.popNextForConsumeLocked()
		if !popped.hasNext {
			gp.mu.Lock()
			gp.state = PlaybackIdle
			gp.mu.Unlock()
			gp.mgr.notifyStateChanged(PlaybackStateEvent{
				GuildID: gp.guildID,
				Kind:    PlaybackEventTrackEnded,
				State:   PlaybackIdle,
			})
			return
		}
		cand := popped.track
		if gp.mgr.lifecycleCtx.Err() != nil {
			if popped.prepResult != nil && popped.prepResult.src != nil {
				_ = popped.prepResult.src.Close()
			}
			if popped.prepState == prepInFlight {
				gp.cancelClaimedPrep(cand.ID)
			}
			return
		}
		attempts++
		var (
			src         audio.TrackSource
			err         error
			prepHit     bool
			prepWaitDur time.Duration
			openDur     time.Duration
		)

		switch popped.prepState {
		case prepReady:
			if popped.prepResult != nil && popped.prepResult.src != nil {
				src = popped.prepResult.src
				prepHit = true
			}
		case prepInFlight:
			prepWaitStart := gp.mgr.nowFn()
			select {
			case <-popped.prepDone:
				prepWaitDur = gp.mgr.nowFn().Sub(prepWaitStart)
			case <-gp.mgr.lifecycleCtx.Done():
				gp.cancelClaimedPrep(cand.ID)
				return
			}
			if gp.isResetPreempted(myResetGen) {
				gp.cancelClaimedPrep(cand.ID)
				return
			}
			if res := gp.takeClaimedPrepResult(cand.ID, myResetGen); res != nil {
				if res.err == nil && res.src != nil {
					src = res.src
					prepHit = true
				} else if res.err != nil {
					gp.mgr.logger.Warn("in-flight next-track preparation failed during advancement; falling back",
						slog.Uint64("guild_id", uint64(gp.guildID)),
						slog.Uint64("prev_track_id", ev.trackID),
						slog.Uint64("track_id", cand.ID),
						slog.String("track", cand.Spec.DisplayName),
						slog.Any("err", res.err),
					)
				}
			}
		case prepFailed:
			if popped.prepResult != nil && popped.prepResult.err != nil {
				gp.mgr.logger.Warn("prepared next track failed earlier; falling back during advancement",
					slog.Uint64("guild_id", uint64(gp.guildID)),
					slog.Uint64("prev_track_id", ev.trackID),
					slog.Uint64("track_id", cand.ID),
					slog.String("track", cand.Spec.DisplayName),
					slog.Any("err", popped.prepResult.err),
				)
			}
		}

		if src == nil {
			openStart := gp.mgr.nowFn()
			src, err = gp.mgr.openTrackBounded(gp.mgr.lifecycleCtx, gp, cand.Spec, myResetGen)
			openDur = gp.mgr.nowFn().Sub(openStart)
		}
		if err != nil {
			gp.mgr.logger.Warn("failed to open next queued track during advancement",
				slog.Uint64("guild_id", uint64(gp.guildID)),
				slog.Uint64("prev_track_id", ev.trackID),
				slog.Uint64("track_id", cand.ID),
				slog.Int64("advance_queue_wait_ms", queueWaitDur.Milliseconds()),
				slog.Int64("advance_open_ms", openDur.Milliseconds()),
				slog.Int("attempt", attempts),
				slog.String("track", cand.Spec.DisplayName),
				slog.Any("err", err),
			)
			if errors.Is(err, ErrTrackOpenCanceled) || gp.isResetPreempted(myResetGen) {
				return
			}
			if errors.Is(err, ErrTrackOpenInProgress) {
				gp.prependLocked(cand)
				gp.mu.Lock()
				gp.state = PlaybackIdle
				gp.mu.Unlock()
				gp.mgr.notifyStateChanged(PlaybackStateEvent{
					GuildID: gp.guildID,
					Kind:    PlaybackEventTrackEnded,
					State:   PlaybackIdle,
				})
				return
			}
			continue
		}
		if gp.mgr.lifecycleCtx.Err() != nil {
			_ = src.Close()
			return
		}
		if gp.isResetPreempted(myResetGen) {
			_ = src.Close()
			return
		}
		gp.mu.Lock()
		if gp.resettingCount > 0 || gp.resetGen != myResetGen {
			gp.mu.Unlock()
			_ = src.Close()
			return
		}
		sourceGen := gp.prepareSourceInstallLocked(cand.ID)
		gp.mu.Unlock()

		installedSrc := wrapSourceWithGen(src, ev.trackID, sourceGen)
		setStart := gp.mgr.nowFn()
		err = gp.mgr.voice.SetSourceWithID(gp.mgr.lifecycleCtx, gp.guildID, cand.ID, installedSrc)
		setDur := gp.mgr.nowFn().Sub(setStart)
		if err != nil {
			_ = installedSrc.Close()
			gp.mu.Lock()
			if gp.activeSourceGen == sourceGen {
				gp.abortSourceInstallLocked()
			}
			gp.mu.Unlock()
			gp.mgr.logger.Warn("failed to install next queued track during advancement",
				slog.Uint64("guild_id", uint64(gp.guildID)),
				slog.Uint64("prev_track_id", ev.trackID),
				slog.Uint64("track_id", cand.ID),
				slog.Int64("advance_queue_wait_ms", queueWaitDur.Milliseconds()),
				slog.Int64("advance_open_ms", openDur.Milliseconds()),
				slog.Int64("set_source_ms", setDur.Milliseconds()),
				slog.Int("attempt", attempts),
				slog.String("track", cand.Spec.DisplayName),
				slog.Any("err", err),
			)
			if isNoSessionErr(err) || gp.mgr.lifecycleCtx.Err() != nil || gp.isResetPreempted(myResetGen) || errors.Is(err, context.Canceled) {
				gp.mu.Lock()
				gp.state = PlaybackIdle
				gp.mu.Unlock()
				gp.mgr.notifyStateChanged(PlaybackStateEvent{
					GuildID: gp.guildID,
					Kind:    PlaybackEventTrackEnded,
					State:   PlaybackIdle,
				})
				return
			}
			continue
		}

		gp.mu.Lock()
		gp.commitSourceInstallLocked(cand, PlaybackPlaying, sourceGen)
		prepCancel, prepSrc := gp.ensureNextPreparedLocked()
		gp.mu.Unlock()
		closeDetachedPrep(prepCancel, prepSrc)
		gp.mgr.logger.Info("playback advanced to next track",
			slog.Uint64("guild_id", uint64(gp.guildID)),
			slog.Uint64("prev_track_id", ev.trackID),
			slog.Uint64("track_id", cand.ID),
			slog.Bool("prep_hit", prepHit),
			slog.Int64("prep_wait_ms", prepWaitDur.Milliseconds()),
			slog.Int64("advance_queue_wait_ms", queueWaitDur.Milliseconds()),
			slog.Int64("advance_open_ms", openDur.Milliseconds()),
			slog.Int64("set_source_ms", setDur.Milliseconds()),
			slog.Int("attempts", attempts),
		)
		gp.mgr.notifyStateChanged(PlaybackStateEvent{
			GuildID: gp.guildID,
			Kind:    PlaybackEventTrackEnded,
			State:   PlaybackPlaying,
			TrackID: cand.ID,
		})
		return
	}
}

type openTrackResult struct {
	src audio.TrackSource
	err error
}

func isYouTubeTrackSpec(spec TrackSpec) bool {
	return strings.EqualFold(strings.TrimSpace(spec.Metadata.Provider), "youtube")
}

func (m *PlaybackManager) openTimeoutForSpec(spec TrackSpec) time.Duration {
	if isYouTubeTrackSpec(spec) {
		return m.youtubeOpenTimeout
	}
	return m.openTimeout
}

func (m *PlaybackManager) openTrackBounded(callerCtx context.Context, gp *GuildPlayback, spec TrackSpec, expectedResetGen uint64) (audio.TrackSource, error) {
	if spec.Startup == nil && isYouTubeTrackSpec(spec) {
		spec.Startup = audio.NewStartupTrace("youtube", uint64(gp.guildID), m.logger)
	}
	if m.lifecycleCtx.Err() != nil {
		return nil, ErrPlaybackClosed
	}
	if callerCtx != nil && callerCtx.Err() != nil {
		return nil, callerCtx.Err()
	}
	if gp.isResetPreempted(expectedResetGen) {
		return nil, ErrTrackOpenCanceled
	}
	if !gp.opening.CompareAndSwap(false, true) {
		return nil, ErrTrackOpenInProgress
	}

	openCtx, openCancel := context.WithTimeout(m.lifecycleCtx, m.openTimeoutForSpec(spec))
	gp.mu.Lock()
	if gp.resettingCount > 0 || gp.resetGen != expectedResetGen {
		gp.mu.Unlock()
		openCancel()
		gp.opening.Store(false)
		return nil, ErrTrackOpenCanceled
	}
	gp.openSeq++
	myOpenSeq := gp.openSeq
	gp.activeOpenSeq = myOpenSeq
	gp.activeOpenCancel = openCancel
	gp.mu.Unlock()

	var callerStopDone chan struct{}
	if callerCtx != nil && callerCtx != m.lifecycleCtx && callerCtx.Done() != nil {
		callerStopDone = make(chan struct{})
		go func() {
			select {
			case <-callerCtx.Done():
				openCancel()
			case <-callerStopDone:
			}
		}()
	}
	cleanupCtx := func() {
		if callerStopDone != nil {
			close(callerStopDone)
		}
		openCancel()
		gp.mu.Lock()
		if gp.activeOpenSeq == myOpenSeq {
			gp.activeOpenCancel = nil
		}
		gp.mu.Unlock()
	}

	var claimed atomic.Bool
	resCh := make(chan openTrackResult, 1)
	goroutineDone := make(chan struct{})

	m.openWG.Add(1)
	go func() {
		defer close(goroutineDone)
		defer m.openWG.Done()
		defer gp.opening.Store(false)
		src, err := m.openTrack(openCtx, spec)
		if claimed.CompareAndSwap(false, true) {
			resCh <- openTrackResult{src: src, err: err}
			return
		}
		if err == nil && src != nil {
			_ = src.Close()
		}
	}()

	waitCooperativeExit := func() {
		t := time.NewTimer(10 * time.Millisecond)
		defer t.Stop()
		select {
		case <-goroutineDone:
		case <-t.C:
		}
	}

	normalizeResult := func(res openTrackResult) (audio.TrackSource, error) {
		if m.lifecycleCtx.Err() != nil {
			if res.err == nil && res.src != nil {
				_ = res.src.Close()
			}
			return nil, ErrPlaybackClosed
		}
		if gp.isResetPreempted(expectedResetGen) {
			if res.err == nil && res.src != nil {
				_ = res.src.Close()
			}
			return nil, ErrTrackOpenCanceled
		}
		if callerCtx != nil && callerCtx.Err() != nil {
			if res.err == nil && res.src != nil {
				_ = res.src.Close()
			}
			return nil, callerCtx.Err()
		}
		if res.err != nil && errors.Is(res.err, context.DeadlineExceeded) && errors.Is(openCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrTrackOpenTimeout, res.err)
		}
		return res.src, res.err
	}

	select {
	case res := <-resCh:
		cleanupCtx()
		waitCooperativeExit()
		return normalizeResult(res)
	case <-openCtx.Done():
		if !claimed.CompareAndSwap(false, true) {
			res := <-resCh
			cleanupCtx()
			waitCooperativeExit()
			return normalizeResult(res)
		}
		cleanupCtx()
		waitCooperativeExit()
		if m.lifecycleCtx.Err() != nil {
			return nil, ErrPlaybackClosed
		}
		if gp.isResetPreempted(expectedResetGen) {
			return nil, ErrTrackOpenCanceled
		}
		if callerCtx != nil && callerCtx.Err() != nil {
			return nil, callerCtx.Err()
		}
		return nil, fmt.Errorf("%w: %w", ErrTrackOpenTimeout, openCtx.Err())
	}
}

func copyTrack(t *QueueTrack) *QueueTrack {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func isNoSessionErr(err error) bool {
	return errors.Is(err, voice.ErrSessionNotFound) ||
		errors.Is(err, voice.ErrSessionClosed) ||
		errors.Is(err, voice.ErrManagerClosed) ||
		errors.Is(err, voice.ErrSenderClosed) ||
		errors.Is(err, voice.ErrSenderNotStarted)
}
