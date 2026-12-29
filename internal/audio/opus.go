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

// Package audio provides pure-Go PCM and Opus audio source contracts and encoding
// primitives for Cadence.
package audio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/pion/opus"
)

const (
	// SampleRate is the Discord voice PCM sample rate in Hz.
	SampleRate = 48000
	// Channels is the Discord voice channel count (stereo).
	Channels = 2
	// FrameSamples is the number of samples per channel in one 20 ms frame.
	FrameSamples = 960
	// FrameDuration is the fixed 20 ms Discord voice frame duration.
	FrameDuration = 20 * time.Millisecond
	// BytesPerSample is the byte width of one signed 16-bit PCM sample.
	BytesPerSample = 2
	// PCMFrameBytes is the exact byte size of one 20 ms stereo s16le 48 kHz PCM frame.
	PCMFrameBytes = FrameSamples * Channels * BytesPerSample
	// DefaultBitrate is the default Opus encoder target bitrate in bits per second.
	DefaultBitrate = 96000
	// MaxOpusPacketBytes bounds the per-frame Opus output buffer size.
	MaxOpusPacketBytes = 4000
)

var (
	// ErrNilSource indicates that a nil audio source was supplied.
	ErrNilSource = errors.New("audio: source is nil")
	// ErrSourceClosed indicates that NextPCMFrame or NextFrame was called after Close.
	ErrSourceClosed = errors.New("audio: source closed")
	// ErrInvalidPCMFrame indicates a PCM frame whose length is not PCMFrameBytes.
	ErrInvalidPCMFrame = errors.New("audio: invalid PCM frame size")
	// ErrEmptyOpusFrame indicates that encoding produced an empty Opus packet.
	ErrEmptyOpusFrame = errors.New("audio: empty Opus frame")
)

// ======================================================================================
// PCMFrameSource & TrackSource
// ======================================================================================
// PCMFrameSource produces owned 20 ms stereo 48 kHz s16le PCM frames (PCMFrameBytes bytes).
// Implementations must return an independent byte slice per call and return io.EOF
// when the stream ends cleanly.
type PCMFrameSource interface {
	NextPCMFrame(ctx context.Context) ([]byte, error)
	io.Closer
}

// TrackSource produces owned, non-empty Opus-encoded packets for Discord voice delivery.
// Implementations must return an independent byte slice per call and return io.EOF
// when the stream ends cleanly.
type TrackSource interface {
	NextFrame(ctx context.Context) ([]byte, error)
	io.Closer
}

// ======================================================================================
// PCMEncoderOptions
// ======================================================================================
// PCMEncoderOptions configures a PCMEncoderSource.
type PCMEncoderOptions struct {
	Bitrate int
	VBR     bool
}

// ======================================================================================
// PCMEncoderSource
// ======================================================================================
// PCMEncoderSource adapts a PCMFrameSource into an Opus TrackSource using the
// pure-Go Pion Opus encoder.
type PCMEncoderSource struct {
	pcm PCMFrameSource

	mu     sync.Mutex
	enc    *opus.Encoder
	outBuf [MaxOpusPacketBytes]byte
	closed bool

	closeOnce sync.Once
	closeErr  error
}

var _ TrackSource = (*PCMEncoderSource)(nil)

// NewPCMEncoderSource constructs an Opus-encoding TrackSource backed by pcm.
func NewPCMEncoderSource(pcm PCMFrameSource, opts PCMEncoderOptions) (*PCMEncoderSource, error) {
	if pcm == nil {
		return nil, ErrNilSource
	}
	bitrate := opts.Bitrate
	if bitrate == 0 {
		bitrate = DefaultBitrate
	}

	enc, err := opus.NewEncoder(
		opus.WithSampleRate(SampleRate),
		opus.WithChannels(Channels),
		opus.WithBitrate(bitrate),
		opus.WithApplication(opus.ApplicationAudio),
	)
	if err != nil {
		return nil, fmt.Errorf("create opus encoder: %w", err)
	}
	enc.SetVBR(opts.VBR)

	return &PCMEncoderSource{
		pcm: pcm,
		enc: enc,
	}, nil
}

// NextFrame reads one 20 ms s16le PCM frame from the underlying source, encodes it
// into an independent Opus packet slice, and returns it.
func (s *PCMEncoderSource) NextFrame(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, ErrSourceClosed
	}

	pcmFrame, err := s.pcm.NextPCMFrame(ctx)
	if err != nil {
		return nil, err
	}
	if len(pcmFrame) != PCMFrameBytes {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidPCMFrame, len(pcmFrame), PCMFrameBytes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrSourceClosed
	}

	n, err := s.enc.Encode(pcmFrame, s.outBuf[:])
	if err != nil {
		return nil, fmt.Errorf("encode opus frame: %w", err)
	}
	if n <= 0 {
		return nil, ErrEmptyOpusFrame
	}

	packet := make([]byte, n)
	copy(packet, s.outBuf[:n])
	return packet, nil
}

// Close closes the encoder source and its underlying PCMFrameSource at most once.
func (s *PCMEncoderSource) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.closeErr = s.pcm.Close()
	})
	return s.closeErr
}
