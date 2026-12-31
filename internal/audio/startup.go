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

package audio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

var startupSeq atomic.Uint64

// StartupTrace correlates monotonic startup-stage timing measurements across
// command resolution, voice connection, extractor/decoder startup, and first
// audio packet transmission without logging URLs or sensitive data.
type StartupTrace struct {
	playbackID       string
	provider         string
	guildID          uint64
	commandStartedAt time.Time
	logger           *slog.Logger

	trackID            atomic.Uint64
	decodeOffsetNs     atomic.Int64
	firstFrameOffsetNs atomic.Int64
}

// NewStartupTrace creates a new StartupTrace anchored at the current monotonic time.
func NewStartupTrace(provider string, guildID uint64, logger *slog.Logger) *StartupTrace {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	seq := startupSeq.Add(1)
	return &StartupTrace{
		playbackID:       fmt.Sprintf("pb-%d", seq),
		provider:         provider,
		guildID:          guildID,
		commandStartedAt: time.Now(),
		logger:           logger,
	}
}

// PlaybackID returns the correlation identifier for this playback startup.
func (t *StartupTrace) PlaybackID() string {
	if t == nil {
		return ""
	}
	return t.playbackID
}

// Provider returns the media provider associated with this startup trace.
func (t *StartupTrace) Provider() string {
	if t == nil {
		return ""
	}
	return t.provider
}

// SetTrackID records the queue track ID once assigned by PlaybackManager.
func (t *StartupTrace) SetTrackID(id uint64) {
	if t == nil {
		return
	}
	t.trackID.Store(id)
}

// TrackID returns the assigned queue track ID, or 0 if not yet assigned.
func (t *StartupTrace) TrackID() uint64 {
	if t == nil {
		return 0
	}
	return t.trackID.Load()
}

// Elapsed returns the monotonic duration since the playback command started.
func (t *StartupTrace) Elapsed() time.Duration {
	if t == nil {
		return 0
	}
	return time.Since(t.commandStartedAt)
}

// MarkDecodeStart records the monotonic offset when PCM decoding begins.
func (t *StartupTrace) MarkDecodeStart() {
	if t == nil {
		return
	}
	t.decodeOffsetNs.Store(int64(time.Since(t.commandStartedAt)))
}

// DecodeElapsed returns the monotonic duration since MarkDecodeStart.
func (t *StartupTrace) DecodeElapsed() time.Duration {
	if t == nil {
		return 0
	}
	startNs := t.decodeOffsetNs.Load()
	curNs := int64(time.Since(t.commandStartedAt))
	if curNs < startNs {
		return 0
	}
	return time.Duration(curNs - startNs)
}

// MarkFirstFrame records the monotonic offset when the first decoded frame is observed.
func (t *StartupTrace) MarkFirstFrame() {
	if t == nil {
		return
	}
	t.firstFrameOffsetNs.Store(int64(time.Since(t.commandStartedAt)))
}

// SinceFirstFrame returns the monotonic duration since MarkFirstFrame.
func (t *StartupTrace) SinceFirstFrame() time.Duration {
	if t == nil {
		return 0
	}
	firstNs := t.firstFrameOffsetNs.Load()
	if firstNs <= 0 {
		return 0
	}
	curNs := int64(time.Since(t.commandStartedAt))
	if curNs < firstNs {
		return 0
	}
	return time.Duration(curNs - firstNs)
}

// LogStage emits a structured slog event for one startup stage.
func (t *StartupTrace) LogStage(logger *slog.Logger, stage, status string, duration time.Duration, err error, extra ...slog.Attr) {
	if t == nil {
		return
	}
	if logger == nil {
		logger = t.logger
	}
	if logger == nil {
		return
	}

	attrs := make([]slog.Attr, 0, 8+len(extra))
	attrs = append(attrs,
		slog.String("playback_id", t.playbackID),
		slog.String("provider", t.provider),
		slog.String("stage", stage),
		slog.String("status", status),
		slog.Int64("duration_ms", duration.Milliseconds()),
		slog.Int64("elapsed_ms", t.Elapsed().Milliseconds()),
	)
	if t.guildID != 0 {
		attrs = append(attrs, slog.Uint64("guild_id", t.guildID))
	}
	if tid := t.trackID.Load(); tid != 0 {
		attrs = append(attrs, slog.Uint64("track_id", tid))
	}
	attrs = append(attrs, extra...)

	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelWarn
		errMsg := err.Error()
		var logErr interface{ LogError() string }
		if errors.As(err, &logErr) {
			errMsg = logErr.LogError()
		}
		attrs = append(attrs, slog.String("err", errMsg))
	}
	logger.LogAttrs(context.Background(), level, "youtube startup stage", attrs...)
}

// StartupTrackSource wraps a TrackSource to record the first decoded/encoded
// frame without per-frame locking or logging overhead.
type StartupTrackSource struct {
	inner     TrackSource
	trace     *StartupTrace
	firstOnce sync.Once
	done      atomic.Bool
}

var _ TrackSource = (*StartupTrackSource)(nil)

// NewStartupTrackSource wraps inner with first-frame startup timing instrumentation.
func NewStartupTrackSource(inner TrackSource, trace *StartupTrace) TrackSource {
	if inner == nil || trace == nil {
		return inner
	}
	return &StartupTrackSource{
		inner: inner,
		trace: trace,
	}
}

// StartupTrace returns the associated StartupTrace.
func (s *StartupTrackSource) StartupTrace() *StartupTrace {
	return s.trace
}

// NextFrame delegates to the underlying TrackSource and logs the first-frame
// decode completion exactly once.
func (s *StartupTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	if s.done.Load() {
		return s.inner.NextFrame(ctx)
	}
	pkt, err := s.inner.NextFrame(ctx)
	s.firstOnce.Do(func() {
		s.done.Store(true)
		dur := s.trace.DecodeElapsed()
		s.trace.MarkFirstFrame()
		status := "ok"
		if err != nil {
			status = "error"
		}
		s.trace.LogStage(nil, "first_pcm_frame", status, dur, err)
	})
	return pkt, err
}

// Close closes the underlying TrackSource.
func (s *StartupTrackSource) Close() error {
	return s.inner.Close()
}
