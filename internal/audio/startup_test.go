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
	"log/slog"
	"sync"
	"testing"
	"time"
)

type startupStageEvent struct {
	Level   slog.Level
	Message string
	Attrs   map[string]any
}

type startupSlogHandler struct {
	mu     sync.Mutex
	events []startupStageEvent
}

func (h *startupSlogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *startupSlogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.events = append(h.events, startupStageEvent{
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *startupSlogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *startupSlogHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *startupSlogHandler) Events() []startupStageEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]startupStageEvent, len(h.events))
	copy(out, h.events)
	return out
}

type stubTrackSource struct {
	frames int
	idx    int
	err    error
}

func (s *stubTrackSource) NextFrame(_ context.Context) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.idx >= s.frames {
		return nil, ErrSourceClosed
	}
	s.idx++
	return []byte{0xF8, 0xFF, 0xFE}, nil
}

func (s *stubTrackSource) Close() error { return nil }

func TestStartupTraceAndTrackSource(t *testing.T) {
	handler := &startupSlogHandler{}
	logger := slog.New(handler)

	trace := NewStartupTrace("youtube", 42, logger)
	if trace.PlaybackID() == "" {
		t.Fatal("expected non-empty PlaybackID")
	}
	trace.SetTrackID(9)
	trace.MarkDecodeStart()

	src := NewStartupTrackSource(&stubTrackSource{frames: 5}, trace)
	for i := 0; i < 5; i++ {
		if _, err := src.NextFrame(context.Background()); err != nil {
			t.Fatalf("NextFrame(%d) error: %v", i, err)
		}
	}

	events := handler.Events()
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 first_pcm_frame event across 5 frames, got %d: %+v", len(events), events)
	}
	ev := events[0]
	if ev.Attrs["stage"] != "first_pcm_frame" || ev.Attrs["status"] != "ok" {
		t.Fatalf("unexpected stage event: %+v", ev)
	}
	if ev.Attrs["playback_id"] != trace.PlaybackID() {
		t.Fatalf("playback_id = %v, want %s", ev.Attrs["playback_id"], trace.PlaybackID())
	}
	if ev.Attrs["track_id"] != uint64(9) {
		t.Fatalf("track_id = %v, want 9", ev.Attrs["track_id"])
	}
	if ev.Attrs["guild_id"] != uint64(42) {
		t.Fatalf("guild_id = %v, want 42", ev.Attrs["guild_id"])
	}
	if durMs, ok := ev.Attrs["duration_ms"].(int64); !ok || durMs < 0 {
		t.Fatalf("unexpected duration_ms: %v", ev.Attrs["duration_ms"])
	}
	if elMs, ok := ev.Attrs["elapsed_ms"].(int64); !ok || elMs < 0 {
		t.Fatalf("unexpected elapsed_ms: %v", ev.Attrs["elapsed_ms"])
	}

	// Failure on first frame logs status=error once.
	errHandler := &startupSlogHandler{}
	errTrace := NewStartupTrace("youtube", 43, slog.New(errHandler))
	errTrace.MarkDecodeStart()
	time.Sleep(time.Millisecond)
	errSrc := NewStartupTrackSource(&stubTrackSource{err: errors.New("decode failed")}, errTrace)
	if _, err := errSrc.NextFrame(context.Background()); err == nil {
		t.Fatal("expected error from NextFrame")
	}
	errEvents := errHandler.Events()
	if len(errEvents) != 1 || errEvents[0].Attrs["status"] != "error" || errEvents[0].Level != slog.LevelWarn {
		t.Fatalf("unexpected error stage event: %+v", errEvents)
	}
}
