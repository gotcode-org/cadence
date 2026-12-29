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
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
)

type stubPCMFrameSource struct {
	frames     [][]byte
	idx        int
	errAtEOF   error
	closeErr   error
	closeCount atomic.Int32
}

func (s *stubPCMFrameSource) NextPCMFrame(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.idx >= len(s.frames) {
		if s.errAtEOF != nil {
			return nil, s.errAtEOF
		}
		return nil, io.EOF
	}
	f := s.frames[s.idx]
	s.idx++
	return f, nil
}

func (s *stubPCMFrameSource) Close() error {
	s.closeCount.Add(1)
	return s.closeErr
}

// ======================================================================================
// TestToneSourceDeterminismAndValidation
// ======================================================================================
// TestToneSourceDeterminismAndValidation verifies ToneSource option validation,
// deterministic PCM generation, EOF, cancellation, independent slices, and Close.
func TestToneSourceDeterminismAndValidation(t *testing.T) {
	for _, opts := range []ToneOptions{
		{FrequencyHz: -10},
		{FrequencyHz: SampleRate},
		{Amplitude: 1.5},
		{MaxFrames: -1},
	} {
		if _, err := NewToneSource(opts); !errors.Is(err, ErrInvalidToneOptions) {
			t.Fatalf("NewToneSource(%+v) = %v, want ErrInvalidToneOptions", opts, err)
		}
	}

	t1, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, MaxFrames: 3})
	if err != nil {
		t.Fatalf("NewToneSource(t1) error: %v", err)
	}
	t2, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, MaxFrames: 3})
	if err != nil {
		t.Fatalf("NewToneSource(t2) error: %v", err)
	}

	for i := 0; i < 3; i++ {
		f1, err := t1.NextPCMFrame(context.Background())
		if err != nil {
			t.Fatalf("t1.NextPCMFrame[%d] error: %v", i, err)
		}
		f2, err := t2.NextPCMFrame(context.Background())
		if err != nil {
			t.Fatalf("t2.NextPCMFrame[%d] error: %v", i, err)
		}
		if len(f1) != PCMFrameBytes {
			t.Fatalf("len(f1) = %d, want %d", len(f1), PCMFrameBytes)
		}
		if !bytes.Equal(f1, f2) {
			t.Fatalf("frame %d differs between identical ToneSources", i)
		}
		// Mutate f1 to ensure caller owns its buffer and cannot affect t1/t2.
		for j := range f1 {
			f1[j] = 0xAA
		}
	}

	if _, err := t1.NextPCMFrame(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("t1 after MaxFrames = %v, want io.EOF", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := t2.NextPCMFrame(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("t2(canceled) = %v, want context.Canceled", err)
	}

	if err := t1.Close(); err != nil {
		t.Fatalf("t1.Close() error: %v", err)
	}
	if _, err := t1.NextPCMFrame(context.Background()); !errors.Is(err, ErrSourceClosed) {
		t.Fatalf("t1.NextPCMFrame after Close = %v, want ErrSourceClosed", err)
	}
}

// ======================================================================================
// TestPCMEncoderSourceEncodingAndBuffers
// ======================================================================================
// TestPCMEncoderSourceEncodingAndBuffers verifies valid 20 ms stereo PCM-to-Opus
// encoding, independent output packet ownership, EOF, and idempotent Close.
func TestPCMEncoderSourceEncodingAndBuffers(t *testing.T) {
	if _, err := NewPCMEncoderSource(nil, PCMEncoderOptions{}); !errors.Is(err, ErrNilSource) {
		t.Fatalf("NewPCMEncoderSource(nil) = %v, want ErrNilSource", err)
	}
	tone, err := NewToneSource(ToneOptions{MaxFrames: 3})
	if err != nil {
		t.Fatalf("NewToneSource() error: %v", err)
	}
	if _, err := NewPCMEncoderSource(tone, PCMEncoderOptions{Bitrate: 100}); err == nil {
		t.Fatal("expected error for out-of-range Opus bitrate")
	}

	enc, err := NewPCMEncoderSource(tone, PCMEncoderOptions{Bitrate: 96000})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource() error: %v", err)
	}

	var packets [][]byte
	for i := 0; i < 3; i++ {
		pkt, err := enc.NextFrame(context.Background())
		if err != nil {
			t.Fatalf("NextFrame[%d] error: %v", i, err)
		}
		if len(pkt) == 0 {
			t.Fatalf("NextFrame[%d] returned empty Opus packet", i)
		}
		saved := append([]byte(nil), pkt...)
		// Mutating pkt must not corrupt subsequent packets or encoder buffers.
		for j := range pkt {
			pkt[j] ^= 0xFF
		}
		packets = append(packets, saved)
	}
	if len(packets) != 3 {
		t.Fatalf("encoded %d packets, want 3", len(packets))
	}

	if _, err := enc.NextFrame(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("NextFrame after EOF = %v, want io.EOF", err)
	}

	if err := enc.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("second Close() error: %v", err)
	}
	if _, err := enc.NextFrame(context.Background()); !errors.Is(err, ErrSourceClosed) {
		t.Fatalf("NextFrame after Close = %v, want ErrSourceClosed", err)
	}
}

// ======================================================================================
// TestPCMEncoderSourceValidationAndErrors
// ======================================================================================
// TestPCMEncoderSourceValidationAndErrors verifies invalid/empty PCM rejection,
// context cancellation, source error propagation, and single underlying Close.
func TestPCMEncoderSourceValidationAndErrors(t *testing.T) {
	t.Run("InvalidAndEmptyPCMFrames", func(t *testing.T) {
		stub := &stubPCMFrameSource{
			frames: [][]byte{
				{},
				make([]byte, PCMFrameBytes-2),
				make([]byte, PCMFrameBytes+2),
			},
		}
		enc, err := NewPCMEncoderSource(stub, PCMEncoderOptions{})
		if err != nil {
			t.Fatalf("NewPCMEncoderSource() error: %v", err)
		}
		defer func() { _ = enc.Close() }()

		for i := 0; i < 3; i++ {
			if _, err := enc.NextFrame(context.Background()); !errors.Is(err, ErrInvalidPCMFrame) {
				t.Fatalf("NextFrame[%d] = %v, want ErrInvalidPCMFrame", i, err)
			}
		}
	})

	t.Run("SourceErrorCancellationAndClose", func(t *testing.T) {
		readBoom := errors.New("pcm read failed")
		closeBoom := errors.New("pcm close failed")
		stub := &stubPCMFrameSource{
			errAtEOF: readBoom,
			closeErr: closeBoom,
		}
		enc, err := NewPCMEncoderSource(stub, PCMEncoderOptions{})
		if err != nil {
			t.Fatalf("NewPCMEncoderSource() error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := enc.NextFrame(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("NextFrame(canceled) = %v, want context.Canceled", err)
		}
		if _, err := enc.NextFrame(context.Background()); !errors.Is(err, readBoom) {
			t.Fatalf("NextFrame(err) = %v, want readBoom", err)
		}
		if err := enc.Close(); !errors.Is(err, closeBoom) {
			t.Fatalf("Close() = %v, want closeBoom", err)
		}
		if err := enc.Close(); !errors.Is(err, closeBoom) {
			t.Fatalf("repeated Close() = %v, want closeBoom", err)
		}
		if stub.closeCount.Load() != 1 {
			t.Fatalf("underlying Close count = %d, want 1", stub.closeCount.Load())
		}
	})
}
