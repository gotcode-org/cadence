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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
)

const (
	defaultToneFrequencyHz = 440.0
	defaultToneAmplitude   = 0.2
)

var (
	// ErrInvalidToneOptions indicates invalid ToneSource frequency, amplitude, or frame limit.
	ErrInvalidToneOptions = errors.New("audio: invalid tone options")
)

// ======================================================================================
// ToneOptions
// ======================================================================================
// ToneOptions configures a deterministic stereo PCM ToneSource.
type ToneOptions struct {
	FrequencyHz float64
	Amplitude   float64
	MaxFrames   int
}

// ======================================================================================
// ToneSource
// ======================================================================================
// ToneSource generates deterministic 48 kHz stereo s16le 20 ms PCM frames for
// offline encoding and transport verification.
type ToneSource struct {
	freqHz    float64
	amplitude float64
	maxFrames int

	mu          sync.Mutex
	phase       float64
	framesCount int
	closed      bool
}

var _ PCMFrameSource = (*ToneSource)(nil)

// NewToneSource constructs a deterministic ToneSource.
func NewToneSource(opts ToneOptions) (*ToneSource, error) {
	freq := opts.FrequencyHz
	if freq == 0 {
		freq = defaultToneFrequencyHz
	}
	if math.IsNaN(freq) || math.IsInf(freq, 0) || freq <= 0 || freq >= float64(SampleRate)/2 {
		return nil, fmt.Errorf("%w: frequency %v Hz", ErrInvalidToneOptions, freq)
	}

	amp := opts.Amplitude
	if amp == 0 {
		amp = defaultToneAmplitude
	}
	if math.IsNaN(amp) || math.IsInf(amp, 0) || amp <= 0 || amp > 1.0 {
		return nil, fmt.Errorf("%w: amplitude %v", ErrInvalidToneOptions, amp)
	}

	if opts.MaxFrames < 0 {
		return nil, fmt.Errorf("%w: max frames %d", ErrInvalidToneOptions, opts.MaxFrames)
	}

	return &ToneSource{
		freqHz:    freq,
		amplitude: amp,
		maxFrames: opts.MaxFrames,
	}, nil
}

// NextPCMFrame generates one owned 20 ms stereo s16le PCM frame or returns io.EOF
// when MaxFrames is reached.
func (s *ToneSource) NextPCMFrame(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrSourceClosed
	}
	if s.maxFrames > 0 && s.framesCount >= s.maxFrames {
		return nil, io.EOF
	}

	frame := make([]byte, PCMFrameBytes)
	phaseStep := 2 * math.Pi * s.freqHz / float64(SampleRate)
	scale := s.amplitude * 32767.0

	for i := 0; i < FrameSamples; i++ {
		val := int16(math.Round(math.Sin(s.phase) * scale))
		u := uint16(val)
		offset := i * Channels * BytesPerSample
		binary.LittleEndian.PutUint16(frame[offset:], u)
		binary.LittleEndian.PutUint16(frame[offset+BytesPerSample:], u)
		s.phase += phaseStep
		if s.phase >= 2*math.Pi {
			s.phase -= 2 * math.Pi
		}
	}

	s.framesCount++
	return frame, nil
}

// Close marks the ToneSource closed idempotently.
func (s *ToneSource) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}
