package audio

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/opus"
)

func decodePCMInt16Pairs(t *testing.T, buf []byte) [][2]int16 {
	t.Helper()
	if len(buf) != PCMFrameBytes {
		t.Fatalf("PCM frame length = %d, want %d", len(buf), PCMFrameBytes)
	}
	pairs := make([][2]int16, FrameSamplesPerChannel)
	for i := range FrameSamplesPerChannel {
		off := i * 4
		pairs[i][0] = int16(binary.LittleEndian.Uint16(buf[off : off+2]))
		pairs[i][1] = int16(binary.LittleEndian.Uint16(buf[off+2 : off+4]))
	}
	return pairs
}

func estimateFreqHz(samples []int16, sampleRate int) float64 {
	if len(samples) < 2 {
		return 0
	}
	var crossings int
	for i := 1; i < len(samples); i++ {
		if (samples[i-1] <= 0 && samples[i] > 0) || (samples[i-1] > 0 && samples[i] <= 0) {
			crossings++
		}
	}
	cycles := float64(crossings) / 2.0
	durationSec := float64(len(samples)) / float64(sampleRate)
	return cycles / durationSec
}

func TestPCMFormatSizingInterleavingAndAmplitude(t *testing.T) {
	if SampleRate != 48000 || Channels != 2 || FrameDuration != 20*time.Millisecond || FrameSamplesPerChannel != 960 || PCMFrameBytes != 3840 {
		t.Fatalf("unexpected format constants")
	}

	for _, amp := range []float64{0.25, 1.0} {
		src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: amp})
		if err != nil {
			t.Fatalf("NewToneSource(amp=%v) error: %v", amp, err)
		}

		// Short buffer must be rejected cleanly.
		if _, err := src.NextPCMFrame(make([]byte, PCMFrameBytes-1)); !errors.Is(err, ErrBufferTooSmall) {
			t.Fatalf("expected ErrBufferTooSmall, got %v", err)
		}

		buf := make([]byte, PCMFrameBytes)
		n, err := src.NextPCMFrame(buf)
		if err != nil || n != PCMFrameBytes {
			t.Fatalf("NextPCMFrame() = (%d, %v), want (%d, nil)", n, err, PCMFrameBytes)
		}

		pairs := decodePCMInt16Pairs(t, buf)
		maxSeen := 0
		for i, p := range pairs {
			if p[0] != p[1] {
				t.Fatalf("sample %d stereo mismatch L=%d R=%d", i, p[0], p[1])
			}
			absVal := int(math.Abs(float64(p[0])))
			if absVal > maxSeen {
				maxSeen = absVal
			}
		}

		wantPeak := int(math.Round(amp * math.MaxInt16))
		if maxSeen < wantPeak-2 || maxSeen > wantPeak {
			t.Fatalf("amp=%v peak = %d, want ~%d", amp, maxSeen, wantPeak)
		}
		_ = src.Close()
	}
}

func TestInvalidOptions(t *testing.T) {
	cases := []struct {
		name string
		opts ToneOptions
	}{
		{name: "freq too low", opts: ToneOptions{FrequencyHz: 19}},
		{name: "freq too high", opts: ToneOptions{FrequencyHz: 20001}},
		{name: "freq NaN", opts: ToneOptions{FrequencyHz: math.NaN()}},
		{name: "freq +Inf", opts: ToneOptions{FrequencyHz: math.Inf(1)}},
		{name: "freq -Inf", opts: ToneOptions{FrequencyHz: math.Inf(-1)}},
		{name: "amp negative", opts: ToneOptions{Amplitude: -0.01}},
		{name: "amp > 1", opts: ToneOptions{Amplitude: 1.01}},
		{name: "amp NaN", opts: ToneOptions{Amplitude: math.NaN()}},
		{name: "amp Inf", opts: ToneOptions{Amplitude: math.Inf(1)}},
		{name: "silence bad amp", opts: ToneOptions{Silence: true, Amplitude: 1.5}},
		{name: "silence bad freq", opts: ToneOptions{Silence: true, FrequencyHz: 10}},
		{name: "bitrate too low", opts: ToneOptions{BitrateBps: 5999}},
		{name: "bitrate too high", opts: ToneOptions{BitrateBps: 510001}},
		{name: "negative max frames", opts: ToneOptions{MaxFrames: -1}},
		{name: "negative beep interval", opts: ToneOptions{BeepInterval: -1 * time.Millisecond}},
		{name: "sub-frame beep interval", opts: ToneOptions{BeepInterval: 10 * time.Millisecond}},
		{name: "bad beep freq", opts: ToneOptions{BeepInterval: time.Second, BeepFrequencyHz: 15}},
		{name: "bad unused beep freq", opts: ToneOptions{BeepFrequencyHz: 25000}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewToneSource(tc.opts); err == nil {
				t.Fatalf("expected NewToneSource error for %s", tc.name)
			}
		})
	}
}

func TestDeterministicOutputAndCadenceBeep(t *testing.T) {
	opts := ToneOptions{
		FrequencyHz:     440,
		Amplitude:       0.25,
		BeepInterval:    1 * time.Second, // every 50 frames
		BeepFrequencyHz: 1000,
		BitrateBps:      96000,
	}

	a, err := NewToneSource(opts)
	if err != nil {
		t.Fatalf("NewToneSource(a) error: %v", err)
	}
	b, err := NewToneSource(opts)
	if err != nil {
		t.Fatalf("NewToneSource(b) error: %v", err)
	}
	plain, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewToneSource(plain) error: %v", err)
	}
	defer func() {
		_ = a.Close()
		_ = b.Close()
		_ = plain.Close()
	}()

	pcmA := make([]byte, PCMFrameBytes)
	pcmB := make([]byte, PCMFrameBytes)
	pcmPlain := make([]byte, PCMFrameBytes)

	for i := range 60 {
		if _, err := a.NextPCMFrame(pcmA); err != nil {
			t.Fatalf("a.NextPCMFrame(%d) error: %v", i, err)
		}
		if _, err := b.NextPCMFrame(pcmB); err != nil {
			t.Fatalf("b.NextPCMFrame(%d) error: %v", i, err)
		}
		if _, err := plain.NextPCMFrame(pcmPlain); err != nil {
			t.Fatalf("plain.NextPCMFrame(%d) error: %v", i, err)
		}

		if !bytes.Equal(pcmA, pcmB) {
			t.Fatalf("PCM frame %d differed between identical ToneSources", i)
		}
		isBeepFrame := (i % 50) < defaultBeepDurationFrame
		if isBeepFrame && bytes.Equal(pcmA, pcmPlain) {
			t.Fatalf("frame %d expected cadence beep marker", i)
		}
		if !isBeepFrame && !bytes.Equal(pcmA, pcmPlain) {
			t.Fatalf("frame %d unexpected cadence beep difference", i)
		}
	}

	// Deterministic Opus output across two identical instances.
	opusA, err := NewToneSource(opts)
	if err != nil {
		t.Fatalf("NewToneSource(opusA) error: %v", err)
	}
	opusB, err := NewToneSource(opts)
	if err != nil {
		t.Fatalf("NewToneSource(opusB) error: %v", err)
	}
	defer func() {
		_ = opusA.Close()
		_ = opusB.Close()
	}()

	for i := range 60 {
		fa, err := opusA.NextFrame()
		if err != nil {
			t.Fatalf("opusA.NextFrame(%d) error: %v", i, err)
		}
		fb, err := opusB.NextFrame()
		if err != nil {
			t.Fatalf("opusB.NextFrame(%d) error: %v", i, err)
		}
		if !bytes.Equal(fa, fb) {
			t.Fatalf("Opus frame %d differed between identical ToneSources", i)
		}
	}
}

func TestSinePhaseContinuityAcrossFrames(t *testing.T) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.5})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	buf := make([]byte, PCMFrameBytes)
	var prevLast int16
	hasPrev := false

	maxStepAt := func(freq float64) int {
		return int(math.Ceil(0.5*math.MaxInt16*2*math.Pi*freq/SampleRate)) + 2
	}

	for i := range 50 {
		if i == 25 {
			if err := src.SetFrequency(660); err != nil {
				t.Fatalf("SetFrequency error: %v", err)
			}
		}
		if _, err := src.NextPCMFrame(buf); err != nil {
			t.Fatalf("NextPCMFrame(%d) error: %v", i, err)
		}
		pairs := decodePCMInt16Pairs(t, buf)
		maxStep := maxStepAt(440)
		if i >= 25 {
			maxStep = maxStepAt(660)
		}
		if hasPrev {
			diff := int(math.Abs(float64(pairs[0][0]) - float64(prevLast)))
			if diff > maxStep {
				t.Fatalf("frame %d boundary discontinuity: prev=%d next=%d diff=%d > maxStep=%d",
					i, prevLast, pairs[0][0], diff, maxStep)
			}
		}
		prevLast = pairs[len(pairs)-1][0]
		hasPrev = true
	}
}

func TestFrequencyChangePreservesEncoder(t *testing.T) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	encPtr := src.encoder

	if err := src.SetFrequency(660); err != nil {
		t.Fatalf("SetFrequency(660) error: %v", err)
	}
	if src.encoder != encPtr {
		t.Fatalf("SetFrequency replaced Opus encoder instance")
	}

	if err := src.SetFrequency(10); err == nil {
		t.Fatalf("expected error for invalid SetFrequency(10)")
	}
	if src.freqHz != 660 {
		t.Fatalf("invalid SetFrequency mutated freqHz to %v", src.freqHz)
	}

	if err := src.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	if err := src.SetFrequency(550); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestPauseAndResumeSemantics(t *testing.T) {
	ref, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25})
	if err != nil {
		t.Fatalf("NewToneSource(ref) error: %v", err)
	}
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, MaxFrames: 8})
	if err != nil {
		t.Fatalf("NewToneSource(src) error: %v", err)
	}
	defer func() {
		_ = ref.Close()
		_ = src.Close()
	}()

	pcmRef := make([]byte, PCMFrameBytes)
	pcmSrc := make([]byte, PCMFrameBytes)

	for range 5 {
		if _, err := ref.NextPCMFrame(pcmRef); err != nil {
			t.Fatalf("ref.NextPCMFrame error: %v", err)
		}
		if _, err := src.NextPCMFrame(pcmSrc); err != nil {
			t.Fatalf("src.NextPCMFrame error: %v", err)
		}
	}

	src.SetPaused(true)
	if !src.Paused() {
		t.Fatalf("Paused() = false, want true")
	}
	for range 5 {
		f, err := src.NextFrame()
		if f != nil || err != nil {
			t.Fatalf("paused NextFrame() = (%v, %v), want (nil, nil)", f, err)
		}
		n, err := src.NextPCMFrame(pcmSrc)
		if n != 0 || err != nil {
			t.Fatalf("paused NextPCMFrame() = (%d, %v), want (0, nil)", n, err)
		}
	}

	src.SetPaused(false)
	if src.Paused() {
		t.Fatalf("Paused() = true, want false")
	}

	// Resuming must continue from exact phase without losing MaxFrames budget while paused.
	if _, err := ref.NextPCMFrame(pcmRef); err != nil {
		t.Fatalf("ref.NextPCMFrame resume error: %v", err)
	}
	if _, err := src.NextPCMFrame(pcmSrc); err != nil {
		t.Fatalf("src.NextPCMFrame resume error: %v", err)
	}
	if !bytes.Equal(pcmRef, pcmSrc) {
		t.Fatalf("resumed PCM frame did not match reference phase continuity")
	}

	// Remaining 2 frames of MaxFrames=8 should still succeed, then EOF.
	for range 2 {
		if _, err := src.NextFrame(); err != nil {
			t.Fatalf("expected remaining frame before EOF, got %v", err)
		}
	}
	if f, err := src.NextFrame(); f != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("expected (nil, io.EOF) at MaxFrames, got (%v, %v)", f, err)
	}
}

func TestSilencePCMAndOpusEncoding(t *testing.T) {
	src, err := NewToneSource(ToneOptions{Silence: true, BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewToneSource(Silence) error: %v", err)
	}
	defer func() { _ = src.Close() }()

	pcm := make([]byte, PCMFrameBytes)
	n, err := src.NextPCMFrame(pcm)
	if err != nil || n != PCMFrameBytes {
		t.Fatalf("NextPCMFrame = (%d, %v), want (%d, nil)", n, err, PCMFrameBytes)
	}
	for i, b := range pcm {
		if b != 0 {
			t.Fatalf("silence PCM byte %d = %d, want 0", i, b)
		}
	}

	dec, err := opus.NewDecoderWithOutput(SampleRate, Channels)
	if err != nil {
		t.Fatalf("NewDecoderWithOutput error: %v", err)
	}
	decoded := make([]int16, FrameSamples)

	for i := range 5 {
		pkt, err := src.NextFrame()
		if err != nil {
			t.Fatalf("silence NextFrame(%d) error: %v", i, err)
		}
		if len(pkt) == 0 || len(pkt) > MaxOpusFrameBytes {
			t.Fatalf("silence Opus packet %d len = %d out of bounds", i, len(pkt))
		}
		samplesPerCh, err := dec.DecodeToInt16(pkt, decoded)
		if err != nil {
			t.Fatalf("DecodeToInt16(%d) error: %v", i, err)
		}
		if samplesPerCh != FrameSamplesPerChannel {
			t.Fatalf("decoded samples/ch = %d, want %d", samplesPerCh, FrameSamplesPerChannel)
		}
		for j, s := range decoded {
			if s < -8 || s > 8 {
				t.Fatalf("decoded silence sample %d = %d, expected near zero", j, s)
			}
		}
	}
}

func TestOpusRoundTripAndFrequencyShift(t *testing.T) {
	src, err := NewToneSource(ToneOptions{
		FrequencyHz: 440,
		Amplitude:   0.35,
		BitrateBps:  96000,
	})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	dec, err := opus.NewDecoderWithOutput(SampleRate, Channels)
	if err != nil {
		t.Fatalf("NewDecoderWithOutput error: %v", err)
	}
	decCheck, err := opus.NewDecoderWithOutput(SampleRate, Channels)
	if err != nil {
		t.Fatalf("NewDecoderWithOutput(check) error: %v", err)
	}

	measureStage := func(frames int, skipWarmup int) float64 {
		var left []int16
		var sumSq float64
		var count int
		pcmOut := make([]int16, FrameSamples)
		pcmBytes := make([]byte, PCMFrameBytes)

		for i := range frames {
			pkt, err := src.NextFrame()
			if err != nil {
				t.Fatalf("NextFrame(%d) error: %v", i, err)
			}
			bw, isStereo, err := decCheck.Decode(pkt, pcmBytes)
			if err != nil {
				t.Fatalf("Decode(%d) error: %v", i, err)
			}
			if bw != opus.BandwidthFullband || !isStereo {
				t.Fatalf("frame %d decoded bw=%v stereo=%t, want Fullband stereo", i, bw, isStereo)
			}

			samplesPerCh, err := dec.DecodeToInt16(pkt, pcmOut)
			if err != nil {
				t.Fatalf("DecodeToInt16(%d) error: %v", i, err)
			}
			if samplesPerCh != FrameSamplesPerChannel {
				t.Fatalf("frame %d samplesPerCh=%d, want %d", i, samplesPerCh, FrameSamplesPerChannel)
			}

			if i >= skipWarmup {
				for chIdx := 0; chIdx < FrameSamples; chIdx += 2 {
					s := pcmOut[chIdx]
					left = append(left, s)
					sumSq += float64(s) * float64(s)
					count++
				}
			}
		}

		rms := math.Sqrt(sumSq / float64(count))
		if rms < 3000 {
			t.Fatalf("decoded RMS too low: %.1f", rms)
		}
		return estimateFreqHz(left, SampleRate)
	}

	freq1 := measureStage(50, 5)
	if math.Abs(freq1-440.0) > 22.0 {
		t.Fatalf("decoded stage 1 frequency = %.2f Hz, want ~440 Hz", freq1)
	}

	if err := src.SetFrequency(660); err != nil {
		t.Fatalf("SetFrequency(660) error: %v", err)
	}

	freq2 := measureStage(50, 5)
	if math.Abs(freq2-660.0) > 33.0 {
		t.Fatalf("decoded stage 2 frequency = %.2f Hz, want ~660 Hz", freq2)
	}
}

func TestCBRVBRAndHighBitrateBounds(t *testing.T) {
	cases := []struct {
		name    string
		bitrate int
		vbr     bool
		maxSize int
	}{
		{name: "CBR 96k", bitrate: 96000, vbr: false, maxSize: 250},
		{name: "VBR 96k", bitrate: 96000, vbr: true, maxSize: MaxOpusFrameBytes},
		{name: "CBR 510k", bitrate: 510000, vbr: false, maxSize: MaxOpusFrameBytes},
		{name: "VBR 510k", bitrate: 510000, vbr: true, maxSize: MaxOpusFrameBytes},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src, err := NewToneSource(ToneOptions{
				FrequencyHz: 440,
				Amplitude:   0.5,
				BitrateBps:  tc.bitrate,
				VBR:         tc.vbr,
			})
			if err != nil {
				t.Fatalf("NewToneSource error: %v", err)
			}
			defer func() { _ = src.Close() }()

			dec, err := opus.NewDecoderWithOutput(SampleRate, Channels)
			if err != nil {
				t.Fatalf("NewDecoderWithOutput error: %v", err)
			}
			pcmOut := make([]int16, FrameSamples)

			var cbrSizes map[int]struct{}
			if !tc.vbr {
				cbrSizes = make(map[int]struct{})
			}

			for i := range 25 {
				pkt, err := src.NextFrame()
				if err != nil {
					t.Fatalf("NextFrame(%d) error: %v", i, err)
				}
				if len(pkt) == 0 || len(pkt) > tc.maxSize || len(pkt) > MaxOpusFrameBytes {
					t.Fatalf("frame %d len=%d exceeds bounds (max %d)", i, len(pkt), tc.maxSize)
				}
				if cbrSizes != nil {
					cbrSizes[len(pkt)] = struct{}{}
				}
				if _, err := dec.DecodeToInt16(pkt, pcmOut); err != nil {
					t.Fatalf("DecodeToInt16(%d) error: %v", i, err)
				}
			}

			if cbrSizes != nil && len(cbrSizes) > 2 {
				t.Fatalf("expected tight CBR packet size variance, got %d distinct sizes: %v", len(cbrSizes), cbrSizes)
			}
		})
	}
}

func TestFiniteExhaustionAndUnlimitedOperation(t *testing.T) {
	finite, err := NewToneSource(ToneOptions{MaxFrames: 10})
	if err != nil {
		t.Fatalf("NewToneSource(finite) error: %v", err)
	}
	defer func() { _ = finite.Close() }()

	for i := range 10 {
		pkt, err := finite.NextFrame()
		if err != nil || len(pkt) == 0 {
			t.Fatalf("finite NextFrame(%d) = (%d, %v), want non-empty frame", i, len(pkt), err)
		}
	}
	for range 3 {
		if pkt, err := finite.NextFrame(); pkt != nil || !errors.Is(err, io.EOF) {
			t.Fatalf("after MaxFrames NextFrame() = (%v, %v), want (nil, io.EOF)", pkt, err)
		}
		if n, err := finite.NextPCMFrame(make([]byte, PCMFrameBytes)); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("after MaxFrames NextPCMFrame() = (%d, %v), want (0, io.EOF)", n, err)
		}
	}

	unlimited, err := NewToneSource(ToneOptions{MaxFrames: 0})
	if err != nil {
		t.Fatalf("NewToneSource(unlimited) error: %v", err)
	}
	defer func() { _ = unlimited.Close() }()

	for i := range 200 {
		pkt, err := unlimited.NextFrame()
		if err != nil || len(pkt) == 0 {
			t.Fatalf("unlimited NextFrame(%d) = (%d, %v), want non-empty frame", i, len(pkt), err)
		}
	}
}

func TestIdempotentClose(t *testing.T) {
	src, err := NewToneSource(ToneOptions{})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("first Close error: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("second Close error: %v", err)
	}
	if pkt, err := src.NextFrame(); pkt != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("closed NextFrame() = (%v, %v), want (nil, io.EOF)", pkt, err)
	}
	if n, err := src.NextPCMFrame(make([]byte, PCMFrameBytes)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("closed NextPCMFrame() = (%d, %v), want (0, io.EOF)", n, err)
	}
}

func TestReturnedFrameOwnership(t *testing.T) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	frames := make([][]byte, 10)
	snapshots := make([][]byte, 10)
	for i := range 10 {
		pkt, err := src.NextFrame()
		if err != nil {
			t.Fatalf("NextFrame(%d) error: %v", i, err)
		}
		frames[i] = pkt
		snapshots[i] = bytes.Clone(pkt)
	}

	for i := range 10 {
		if !bytes.Equal(frames[i], snapshots[i]) {
			t.Fatalf("previously returned frame %d was mutated by subsequent NextFrame calls", i)
		}
	}
}

func TestConcurrentOperationsAndIndependentInstances(t *testing.T) {
	a, err := NewToneSource(ToneOptions{FrequencyHz: 440})
	if err != nil {
		t.Fatalf("NewToneSource(a) error: %v", err)
	}
	b, err := NewToneSource(ToneOptions{FrequencyHz: 660})
	if err != nil {
		t.Fatalf("NewToneSource(b) error: %v", err)
	}
	defer func() {
		_ = a.Close()
		_ = b.Close()
	}()

	var wg sync.WaitGroup
	runWorker := func(src *ToneSource, f1, f2 float64, closeMidway bool) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 60 {
				if i%15 == 0 {
					_ = src.SetFrequency(f2)
				} else if i%15 == 7 {
					_ = src.SetFrequency(f1)
				}
				if i == 20 {
					src.SetPaused(true)
				} else if i == 25 {
					src.SetPaused(false)
				}
				if closeMidway && i == 40 {
					_ = src.Close()
				}
				pkt, err := src.NextFrame()
				if err != nil && !errors.Is(err, io.EOF) {
					t.Errorf("unexpected error from concurrent NextFrame: %v", err)
					return
				}
				if pkt != nil && len(pkt) > MaxOpusFrameBytes {
					t.Errorf("frame length %d > MaxOpusFrameBytes", len(pkt))
					return
				}
			}
		}()
	}

	// Two goroutines driving A (including concurrent close), one driving independent B.
	runWorker(a, 440, 550, false)
	runWorker(a, 440, 550, true)
	runWorker(b, 660, 770, false)
	wg.Wait()

	// Closing A must not disturb independent instance B.
	pkt, err := b.NextFrame()
	if err != nil || len(pkt) == 0 {
		t.Fatalf("instance B affected by instance A close: (%d, %v)", len(pkt), err)
	}
}

func TestPCMZeroAlloc(t *testing.T) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	dst := make([]byte, PCMFrameBytes)
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := src.NextPCMFrame(dst); err != nil {
			t.Fatalf("NextPCMFrame error: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("NextPCMFrame allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkToneSourceNextPCMFrame(b *testing.B) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25})
	if err != nil {
		b.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	dst := make([]byte, PCMFrameBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := src.NextPCMFrame(dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkToneSourceNextFrame(b *testing.B) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, BitrateBps: 96000, VBR: false})
	if err != nil {
		b.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := src.NextFrame(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkToneSourceNextFrameVBR(b *testing.B) {
	src, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.25, BitrateBps: 96000, VBR: true})
	if err != nil {
		b.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = src.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := src.NextFrame(); err != nil {
			b.Fatal(err)
		}
	}
}

func makePCMBufferFromSamples(samples []int16) []byte {
	buf := make([]byte, PCMFrameBytes)
	for i := 0; i < FrameSamples && i < len(samples); i++ {
		binary.LittleEndian.PutUint16(buf[i*2:i*2+2], uint16(samples[i]))
	}
	return buf
}

func decodePCMBufferSamples(buf []byte) []int16 {
	samples := make([]int16, len(buf)/2)
	for i := range samples {
		samples[i] = int16(binary.LittleEndian.Uint16(buf[i*2 : i*2+2]))
	}
	return samples
}

func TestGainProcessorValidationAndProcessing(t *testing.T) {
	invalidGains := []float64{-0.001, -1, -100, math.NaN(), math.Inf(1), math.Inf(-1)}
	for _, g := range invalidGains {
		if _, err := NewGainProcessor(g, 1.0); !errors.Is(err, ErrInvalidGain) {
			t.Fatalf("NewGainProcessor(%v, 1.0) err = %v, want ErrInvalidGain", g, err)
		}
		if _, err := NewGainProcessor(1.0, g); !errors.Is(err, ErrInvalidGain) {
			t.Fatalf("NewGainProcessor(1.0, %v) err = %v, want ErrInvalidGain", g, err)
		}
	}

	gp, err := NewGainProcessor(1.0, 0.75)
	if err != nil {
		t.Fatalf("NewGainProcessor error: %v", err)
	}
	for _, g := range invalidGains {
		if err := gp.SetGlobalGain(g); !errors.Is(err, ErrInvalidGain) {
			t.Fatalf("SetGlobalGain(%v) err = %v, want ErrInvalidGain", g, err)
		}
		if got := gp.GlobalGain(); got != 0.75 {
			t.Fatalf("invalid SetGlobalGain mutated globalGain to %v, want 0.75", got)
		}
	}

	// Gain 0.0 (via SetGlobalGain) produces exact silence.
	if err := gp.SetGlobalGain(0.0); err != nil {
		t.Fatalf("SetGlobalGain(0) error: %v", err)
	}
	silenceBuf := makePCMBufferFromSamples([]int16{12000, -12000, math.MaxInt16, math.MinInt16})
	gp.ProcessPCM(silenceBuf)
	for i, b := range silenceBuf {
		if b != 0 {
			t.Fatalf("zero gain byte %d = %d, want 0", i, b)
		}
	}

	// Zero static trackGain also produces silence even with non-zero global gain.
	zeroTrack, err := NewGainProcessor(0.0, 1.5)
	if err != nil {
		t.Fatalf("NewGainProcessor(0, 1.5) error: %v", err)
	}
	silenceBuf2 := makePCMBufferFromSamples([]int16{1000, -1000})
	zeroTrack.ProcessPCM(silenceBuf2)
	if s := decodePCMBufferSamples(silenceBuf2); s[0] != 0 || s[1] != 0 {
		t.Fatalf("zero trackGain samples = (%d, %d), want (0, 0)", s[0], s[1])
	}

	// Gain 0.5 scales positive and negative samples cleanly.
	if err := gp.SetGlobalGain(0.5); err != nil {
		t.Fatalf("SetGlobalGain(0.5) error: %v", err)
	}
	halfBuf := makePCMBufferFromSamples([]int16{20000, -20000, 1, -1})
	gp.ProcessPCM(halfBuf)
	if s := decodePCMBufferSamples(halfBuf); s[0] != 10000 || s[1] != -10000 || s[2] != 1 || s[3] != -1 {
		t.Fatalf("gain 0.5 samples = %v, want [10000 -10000 1 -1]", s[:4])
	}

	// Gain 1.0 is a bit-exact pass-through, including extrema.
	if err := gp.SetGlobalGain(1.0); err != nil {
		t.Fatalf("SetGlobalGain(1.0) error: %v", err)
	}
	orig := makePCMBufferFromSamples([]int16{0, 1, -1, 12345, -12345, math.MaxInt16, math.MinInt16})
	origCopy := bytes.Clone(orig)
	gp.ProcessPCM(orig)
	if !bytes.Equal(orig, origCopy) {
		t.Fatalf("gain 1.0 was not a bit-exact pass-through")
	}

	// Gain > 1.0 clamps safely to [math.MinInt16, math.MaxInt16] without wraparound.
	over, err := NewGainProcessor(1.5, 2.0) // effective 3.0
	if err != nil {
		t.Fatalf("NewGainProcessor(1.5, 2.0) error: %v", err)
	}
	if over.TrackGain() != 1.5 || over.GlobalGain() != 2.0 || over.EffectiveGain() != 3.0 {
		t.Fatalf("unexpected getters: track=%v global=%v effective=%v",
			over.TrackGain(), over.GlobalGain(), over.EffectiveGain())
	}
	clampBuf := makePCMBufferFromSamples([]int16{0, 1000, -1000, 20000, -20000, math.MaxInt16, math.MinInt16})
	over.ProcessPCM(clampBuf)
	if s := decodePCMBufferSamples(clampBuf); s[0] != 0 || s[1] != 3000 || s[2] != -3000 ||
		s[3] != math.MaxInt16 || s[4] != math.MinInt16 || s[5] != math.MaxInt16 || s[6] != math.MinInt16 {
		t.Fatalf("gain 3.0 clamping samples = %v", s[:7])
	}

	// Extreme finite multipliers whose product overflows float64 (+Inf) still clamp safely.
	huge, err := NewGainProcessor(1e300, 1e300)
	if err != nil {
		t.Fatalf("NewGainProcessor(1e300, 1e300) error: %v", err)
	}
	hugeBuf := makePCMBufferFromSamples([]int16{0, 1, -1, math.MaxInt16, math.MinInt16})
	huge.ProcessPCM(hugeBuf)
	if s := decodePCMBufferSamples(hugeBuf); s[0] != 0 || s[1] != math.MaxInt16 || s[2] != math.MinInt16 ||
		s[3] != math.MaxInt16 || s[4] != math.MinInt16 {
		t.Fatalf("overflow +Inf clamping samples = %v", s[:5])
	}

	// Negative zero (-0.0) canonicalizes to +0.0 without error or negative sign bit.
	negZero := math.Copysign(0, -1)
	nzProc, err := NewGainProcessor(negZero, 1.0)
	if err != nil {
		t.Fatalf("NewGainProcessor(-0.0, 1.0) error: %v", err)
	}
	if math.Signbit(nzProc.TrackGain()) {
		t.Fatalf("TrackGain() kept negative sign bit on -0.0")
	}
	nzProc2, err := NewGainProcessor(1.0, negZero)
	if err != nil {
		t.Fatalf("NewGainProcessor(1.0, -0.0) error: %v", err)
	}
	if math.Signbit(nzProc2.GlobalGain()) {
		t.Fatalf("NewGainProcessor GlobalGain() kept negative sign bit on -0.0")
	}
	if err := over.SetGlobalGain(negZero); err != nil {
		t.Fatalf("SetGlobalGain(-0.0) error: %v", err)
	}
	if math.Signbit(over.GlobalGain()) {
		t.Fatalf("SetGlobalGain(-0.0) kept negative sign bit")
	}
	nzBuf := makePCMBufferFromSamples([]int16{5000, -5000, math.MaxInt16, math.MinInt16})
	over.ProcessPCM(nzBuf)
	for i, b := range nzBuf {
		if b != 0 {
			t.Fatalf("canonicalized zero gain byte %d = %d, want 0", i, b)
		}
	}

	// Verify zero allocations on ProcessPCM.
	allocBuf := makePCMBufferFromSamples([]int16{1000, -1000})
	allocs := testing.AllocsPerRun(50, func() {
		over.ProcessPCM(allocBuf)
	})
	if allocs != 0 {
		t.Fatalf("ProcessPCM allocs/op = %v, want 0", allocs)
	}
}

func TestGainProcessorConcurrentUpdatesAndProcessing(t *testing.T) {
	gp, err := NewGainProcessor(0.8, 1.0)
	if err != nil {
		t.Fatalf("NewGainProcessor error: %v", err)
	}

	var wg sync.WaitGroup
	// Concurrent volume writers (both valid and invalid updates).
	for w := range 3 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 500 {
				switch (i + id) % 5 {
				case 0:
					_ = gp.SetGlobalGain(0.0)
				case 1:
					_ = gp.SetGlobalGain(0.5)
				case 2:
					_ = gp.SetGlobalGain(1.0)
				case 3:
					_ = gp.SetGlobalGain(2.5)
				case 4:
					_ = gp.SetGlobalGain(-1.0) // invalid, ignored
				}
			}
		}(w)
	}

	// Sequential-style PCM processor reader/mutator goroutine with interleaved +15000 / -15000 samples.
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, PCMFrameBytes)
		posSample := int16(15000)
		negSample := int16(-15000)
		for range 500 {
			for j := 0; j < FrameSamples; j += 2 {
				binary.LittleEndian.PutUint16(buf[j*2:j*2+2], uint16(posSample))
				binary.LittleEndian.PutUint16(buf[j*2+2:j*2+4], uint16(negSample))
			}
			gp.ProcessPCM(buf)
			samples := decodePCMBufferSamples(buf)
			wantPos, wantNeg := samples[0], samples[1]
			if wantPos < 0 || wantNeg > 0 {
				t.Errorf("concurrent scaling wrapped sign: pos=%d neg=%d", wantPos, wantNeg)
				return
			}
			for j := 0; j < len(samples); j += 2 {
				// All samples within one ProcessPCM call must observe a single atomic gain snapshot.
				if samples[j] != wantPos || samples[j+1] != wantNeg {
					t.Errorf("inconsistent mid-frame gain at sample %d: (%d, %d) != (%d, %d)",
						j, samples[j], samples[j+1], wantPos, wantNeg)
					return
				}
			}
		}
	}()

	wg.Wait()
}

type fakePCMFrameSource struct {
	mu          sync.Mutex
	onNext      func(ctx context.Context, dst []byte) (int, error)
	onClose     func() error
	closeCount  atomic.Int32
	closed      atomic.Bool
	closeCh     chan struct{}
	closeOnce   sync.Once
	framesLeft  int
	shortBytes  int
	sampleValue int16
}

func newFakePCMFrameSource(frames int, sample int16) *fakePCMFrameSource {
	return &fakePCMFrameSource{
		framesLeft:  frames,
		sampleValue: sample,
		closeCh:     make(chan struct{}),
	}
}

func (f *fakePCMFrameSource) NextPCMFrame(ctx context.Context, dst []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if f.closed.Load() {
		return 0, io.EOF
	}
	if f.onNext != nil {
		return f.onNext(ctx, dst)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.shortBytes > 0 {
		n := f.shortBytes
		f.shortBytes = 0
		return n, nil
	}
	if f.framesLeft == 0 {
		return 0, io.EOF
	}
	if f.framesLeft > 0 {
		f.framesLeft--
	}
	for i := range FrameSamples {
		binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(f.sampleValue))
	}
	return PCMFrameBytes, nil
}

func (f *fakePCMFrameSource) Close() error {
	f.closed.Store(true)
	f.closeCount.Add(1)
	f.closeOnce.Do(func() {
		close(f.closeCh)
	})
	if f.onClose != nil {
		return f.onClose()
	}
	return nil
}

func TestPCMEncoderSourceEncodingProcessorsAndIsolation(t *testing.T) {
	if _, err := NewPCMEncoderSource(nil, PCMEncoderOptions{}); !errors.Is(err, ErrNilPCMSource) {
		t.Fatalf("NewPCMEncoderSource(nil) err = %v, want ErrNilPCMSource", err)
	}
	dummyPCM := newFakePCMFrameSource(1, 0)
	if _, err := NewPCMEncoderSource(dummyPCM, PCMEncoderOptions{BitrateBps: 5000}); err == nil {
		t.Fatalf("expected error for out-of-range bitrate")
	}

	gp, err := NewGainProcessor(1.0, 1.0)
	if err != nil {
		t.Fatalf("NewGainProcessor error: %v", err)
	}
	toneA, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.4})
	if err != nil {
		t.Fatalf("NewToneSource(a) error: %v", err)
	}
	toneB, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.4})
	if err != nil {
		t.Fatalf("NewToneSource(b) error: %v", err)
	}

	encA, err := NewPCMEncoderSource(toneA.AsPCMFrameSource(), PCMEncoderOptions{
		BitrateBps: 96000,
		Processors: []PCMProcessor{nil, gp},
	})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(A) error: %v", err)
	}
	defer func() { _ = encA.Close() }()

	encB, err := NewPCMEncoderSource(toneB.AsPCMFrameSource(), PCMEncoderOptions{
		BitrateBps: 96000,
		Processors: []PCMProcessor{gp},
	})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(B) error: %v", err)
	}
	defer func() { _ = encB.Close() }()

	// Each PCMEncoderSource must own a distinct private Opus encoder.
	if encA.encoder == nil || encB.encoder == nil || encA.encoder == encB.encoder {
		t.Fatalf("expected distinct private Opus encoders per PCMEncoderSource")
	}

	dec, err := opus.NewDecoderWithOutput(SampleRate, Channels)
	if err != nil {
		t.Fatalf("NewDecoderWithOutput error: %v", err)
	}
	pcmOut := make([]int16, FrameSamples)
	pcmRaw := make([]byte, PCMFrameBytes)

	measureRMS := func(frames int, skip int) float64 {
		var sumSq float64
		var count int
		for i := range frames {
			pktA, err := encA.NextFrame(context.Background())
			if err != nil {
				t.Fatalf("encA.NextFrame(%d) error: %v", i, err)
			}
			pktB, err := encB.NextFrame(context.Background())
			if err != nil {
				t.Fatalf("encB.NextFrame(%d) error: %v", i, err)
			}
			if !bytes.Equal(pktA, pktB) {
				t.Fatalf("frame %d differed between independent identical PCMEncoderSources", i)
			}
			bw, stereo, err := dec.Decode(pktA, pcmRaw)
			if err != nil {
				t.Fatalf("Decode(%d) error: %v", i, err)
			}
			if bw != opus.BandwidthFullband || !stereo {
				t.Fatalf("frame %d bw=%v stereo=%t, want Fullband stereo", i, bw, stereo)
			}
			samplesPerCh, err := dec.DecodeToInt16(pktA, pcmOut)
			if err != nil || samplesPerCh != FrameSamplesPerChannel {
				t.Fatalf("DecodeToInt16(%d) = (%d, %v), want %d", i, samplesPerCh, err, FrameSamplesPerChannel)
			}
			if i >= skip {
				for _, s := range pcmOut {
					sumSq += float64(s) * float64(s)
					count++
				}
			}
		}
		return math.Sqrt(sumSq / float64(count))
	}

	if rms := measureRMS(15, 5); rms < 3000 {
		t.Fatalf("initial decoded RMS = %.1f, want audible signal", rms)
	}

	// Dropping global gain to 0 produces near-zero decoded Opus audio.
	if err := gp.SetGlobalGain(0.0); err != nil {
		t.Fatalf("SetGlobalGain(0.0) error: %v", err)
	}
	if rms := measureRMS(15, 5); rms > 20 {
		t.Fatalf("muted decoded RMS = %.1f, want near silence", rms)
	}

	// Restoring global gain restores audible signal.
	if err := gp.SetGlobalGain(1.0); err != nil {
		t.Fatalf("SetGlobalGain(1.0) error: %v", err)
	}
	if rms := measureRMS(15, 5); rms < 3000 {
		t.Fatalf("restored decoded RMS = %.1f, want audible signal", rms)
	}

	// Returned frame slice ownership check.
	f1, err := encA.NextFrame(context.Background())
	if err != nil {
		t.Fatalf("NextFrame f1 error: %v", err)
	}
	f1Copy := bytes.Clone(f1)
	if _, err := encA.NextFrame(context.Background()); err != nil {
		t.Fatalf("NextFrame f2 error: %v", err)
	}
	if !bytes.Equal(f1, f1Copy) {
		t.Fatalf("previously returned Opus slice was mutated")
	}

	// Short PCM read returns explicit error rather than corrupting Opus output.
	shortPCM := newFakePCMFrameSource(1, 0)
	shortPCM.shortBytes = 100
	shortEnc, err := NewPCMEncoderSource(shortPCM, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(short) error: %v", err)
	}
	defer func() { _ = shortEnc.Close() }()
	if pkt, err := shortEnc.NextFrame(context.Background()); err == nil || pkt != nil {
		t.Fatalf("short PCM NextFrame = (%v, %v), want error", pkt, err)
	}

	// Encoder isolation with deliberately divergent input histories:
	// prime encA with loud 880 Hz audio, then prove fresh encB matches untouched ref on 440 Hz.
	divTone, err := NewToneSource(ToneOptions{FrequencyHz: 880, Amplitude: 0.9})
	if err != nil {
		t.Fatalf("NewToneSource(div) error: %v", err)
	}
	divEnc, err := NewPCMEncoderSource(divTone.AsPCMFrameSource(), PCMEncoderOptions{BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(div) error: %v", err)
	}
	for i := range 20 {
		if _, err := divEnc.NextFrame(context.Background()); err != nil {
			t.Fatalf("divEnc.NextFrame(%d) error: %v", i, err)
		}
	}
	_ = divEnc.Close()

	t1, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.3})
	if err != nil {
		t.Fatalf("NewToneSource(t1) error: %v", err)
	}
	t2, err := NewToneSource(ToneOptions{FrequencyHz: 440, Amplitude: 0.3})
	if err != nil {
		t.Fatalf("NewToneSource(t2) error: %v", err)
	}
	e1, err := NewPCMEncoderSource(t1.AsPCMFrameSource(), PCMEncoderOptions{BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(e1) error: %v", err)
	}
	defer func() { _ = e1.Close() }()
	e2, err := NewPCMEncoderSource(t2.AsPCMFrameSource(), PCMEncoderOptions{BitrateBps: 96000})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(e2) error: %v", err)
	}
	defer func() { _ = e2.Close() }()
	for i := range 10 {
		p1, err := e1.NextFrame(context.Background())
		if err != nil {
			t.Fatalf("e1.NextFrame(%d) error: %v", i, err)
		}
		p2, err := e2.NextFrame(context.Background())
		if err != nil {
			t.Fatalf("e2.NextFrame(%d) error: %v", i, err)
		}
		if !bytes.Equal(p1, p2) {
			t.Fatalf("frame %d leaked prior encoder state across instances", i)
		}
	}
}

func TestPCMEncoderSourceCancellationErrorsAndConcurrentClose(t *testing.T) {
	// 1. Pre-canceled context returns ctx.Err() without calling underlying source.
	var called atomic.Bool
	src1 := newFakePCMFrameSource(1, 100)
	src1.onNext = func(ctx context.Context, dst []byte) (int, error) {
		called.Store(true)
		return PCMFrameBytes, nil
	}
	enc1, err := NewPCMEncoderSource(src1, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource error: %v", err)
	}
	canceledCtx, cancel1 := context.WithCancel(context.Background())
	cancel1()
	if _, err := enc1.NextFrame(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled NextFrame err = %v, want context.Canceled", err)
	}
	if called.Load() {
		t.Fatalf("underlying NextPCMFrame called despite canceled ctx")
	}

	// 2. Context cancellation unblocks a pending NextPCMFrame read.
	entered := make(chan struct{})
	src2 := newFakePCMFrameSource(1, 100)
	src2.onNext = func(ctx context.Context, dst []byte) (int, error) {
		close(entered)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	enc2, err := NewPCMEncoderSource(src2, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(2) error: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	resCh := make(chan error, 1)
	go func() {
		_, err := enc2.NextFrame(ctx2)
		resCh <- err
	}()
	<-entered
	cancel2()
	if err := <-resCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled in-flight NextFrame err = %v, want context.Canceled", err)
	}

	// 3. Concurrent Close unblocks an in-flight NextPCMFrame cleanly without deadlock.
	entered3 := make(chan struct{})
	src3 := newFakePCMFrameSource(1, 100)
	src3.onNext = func(ctx context.Context, dst []byte) (int, error) {
		close(entered3)
		select {
		case <-src3.closeCh:
			return 0, io.EOF
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	enc3, err := NewPCMEncoderSource(src3, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(3) error: %v", err)
	}
	resCh3 := make(chan error, 1)
	go func() {
		_, err := enc3.NextFrame(context.Background())
		resCh3 <- err
	}()
	<-entered3
	if err := enc3.Close(); err != nil {
		t.Fatalf("concurrent Close error: %v", err)
	}
	if err := <-resCh3; !errors.Is(err, io.EOF) {
		t.Fatalf("closed in-flight NextFrame err = %v, want io.EOF", err)
	}
	if pkt, err := enc3.NextFrame(context.Background()); pkt != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("post-close NextFrame = (%v, %v), want (nil, io.EOF)", pkt, err)
	}

	// 4. Error propagation and idempotent Close error caching.
	wantErr := errors.New("decoder boom")
	wantCloseErr := errors.New("close boom")
	src4 := newFakePCMFrameSource(1, 100)
	src4.onNext = func(ctx context.Context, dst []byte) (int, error) {
		return 0, wantErr
	}
	src4.onClose = func() error {
		return wantCloseErr
	}
	enc4, err := NewPCMEncoderSource(src4, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(4) error: %v", err)
	}
	if _, err := enc4.NextFrame(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("NextFrame error = %v, want %v", err, wantErr)
	}
	if err := enc4.Close(); !errors.Is(err, wantCloseErr) {
		t.Fatalf("first Close error = %v, want %v", err, wantCloseErr)
	}
	if err := enc4.Close(); !errors.Is(err, wantCloseErr) {
		t.Fatalf("second Close error = %v, want %v", err, wantCloseErr)
	}
	if got := src4.closeCount.Load(); got != 1 {
		t.Fatalf("underlying Close called %d times, want 1", got)
	}
}

func TestToneSourceTrackAndPCMAdapters(t *testing.T) {
	tone, err := NewToneSource(ToneOptions{FrequencyHz: 440, MaxFrames: 2})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	ts := tone.AsTrackSource()

	ctx, cancel := context.WithCancel(context.Background())
	pkt, err := ts.NextFrame(ctx)
	if err != nil || len(pkt) == 0 {
		t.Fatalf("AsTrackSource NextFrame(1) = (%d, %v), want frame", len(pkt), err)
	}

	cancel()
	if pkt, err := ts.NextFrame(ctx); pkt != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled AsTrackSource NextFrame = (%v, %v), want context.Canceled", pkt, err)
	}

	// nil context treated as Background; second remaining frame succeeds, third hits io.EOF.
	//nolint:staticcheck // intentionally testing nil context handling
	pkt, err = ts.NextFrame(nil)
	if err != nil || len(pkt) == 0 {
		t.Fatalf("AsTrackSource NextFrame(nil) = (%d, %v), want frame", len(pkt), err)
	}
	if pkt, err := ts.NextFrame(context.Background()); pkt != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("exhausted AsTrackSource NextFrame = (%v, %v), want (nil, io.EOF)", pkt, err)
	}
	if err := ts.Close(); err != nil {
		t.Fatalf("AsTrackSource Close error: %v", err)
	}

	// PCM adapter check.
	tonePCM, err := NewToneSource(ToneOptions{FrequencyHz: 550, MaxFrames: 1})
	if err != nil {
		t.Fatalf("NewToneSource(PCM) error: %v", err)
	}
	ps := tonePCM.AsPCMFrameSource()
	dst := make([]byte, PCMFrameBytes)
	if n, err := ps.NextPCMFrame(ctx, dst); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled NextPCMFrame = (%d, %v), want context.Canceled", n, err)
	}
	//nolint:staticcheck // intentionally testing nil context handling
	if n, err := ps.NextPCMFrame(nil, dst); n != PCMFrameBytes || err != nil {
		t.Fatalf("NextPCMFrame(nil) = (%d, %v), want (%d, nil)", n, err, PCMFrameBytes)
	}
	if n, err := ps.NextPCMFrame(context.Background(), dst); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("exhausted NextPCMFrame = (%d, %v), want (0, io.EOF)", n, err)
	}
	if err := ps.Close(); err != nil {
		t.Fatalf("AsPCMFrameSource Close error: %v", err)
	}
}

type spyPCMProcessor struct {
	called atomic.Bool
}

func (p *spyPCMProcessor) ProcessPCM(pcm []byte) {
	p.called.Store(true)
}

func TestPCMEncoderSourceEmptyFrameRejection(t *testing.T) {
	var calls atomic.Int32
	src := newFakePCMFrameSource(1, 1000)
	src.onNext = func(ctx context.Context, dst []byte) (int, error) {
		if calls.Add(1) == 1 {
			for i := range FrameSamples {
				binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(int16(1234)))
			}
			return PCMFrameBytes, nil
		}
		// Contract violation: return (0, nil) without writing dst.
		return 0, nil
	}
	spy := &spyPCMProcessor{}
	enc, err := NewPCMEncoderSource(src, PCMEncoderOptions{Processors: []PCMProcessor{spy}})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource error: %v", err)
	}
	defer func() { _ = enc.Close() }()

	if pkt, err := enc.NextFrame(context.Background()); err != nil || len(pkt) == 0 {
		t.Fatalf("initial NextFrame = (%d, %v), want valid frame", len(pkt), err)
	}
	spy.called.Store(false)

	pkt, err := enc.NextFrame(context.Background())
	if pkt != nil || !errors.Is(err, ErrEmptyPCMFrame) {
		t.Fatalf("empty PCM NextFrame = (%v, %v), want (nil, ErrEmptyPCMFrame)", pkt, err)
	}
	if spy.called.Load() {
		t.Fatalf("processor invoked on stale buffer after (0, nil)")
	}
}

func TestPCMEncoderSourceCloseNormalizationAndStaleGuards(t *testing.T) {
	// 1. Concurrent Close unblocking NextPCMFrame with os.ErrClosed normalizes to io.EOF.
	for _, tc := range []struct {
		name     string
		closeErr error
	}{
		{name: "os.ErrClosed", closeErr: os.ErrClosed},
		{name: "net.ErrClosed", closeErr: net.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			src := newFakePCMFrameSource(1, 500)
			src.onNext = func(ctx context.Context, dst []byte) (int, error) {
				close(entered)
				<-src.closeCh
				return 0, tc.closeErr
			}
			enc, err := NewPCMEncoderSource(src, PCMEncoderOptions{})
			if err != nil {
				t.Fatalf("NewPCMEncoderSource error: %v", err)
			}

			errCh := make(chan error, 1)
			go func() {
				_, err := enc.NextFrame(context.Background())
				errCh <- err
			}()
			<-entered
			if err := enc.Close(); err != nil {
				t.Fatalf("Close error: %v", err)
			}
			if got := <-errCh; !errors.Is(got, io.EOF) {
				t.Fatalf("NextFrame after concurrent Close (%v) = %v, want io.EOF", tc.closeErr, got)
			}
		})
	}

	// 2. Caller cancellation racing with Close must still report ctx.Err() (distinguishable from Close).
	enteredCancel := make(chan struct{})
	releaseCancel := make(chan struct{})
	srcCancel := newFakePCMFrameSource(1, 500)
	srcCancel.onNext = func(ctx context.Context, dst []byte) (int, error) {
		close(enteredCancel)
		<-releaseCancel
		return 0, os.ErrClosed
	}
	encCancel, err := NewPCMEncoderSource(srcCancel, PCMEncoderOptions{})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(cancel-race) error: %v", err)
	}
	ctxCancel, cancel := context.WithCancel(context.Background())
	errCancelCh := make(chan error, 1)
	go func() {
		_, err := encCancel.NextFrame(ctxCancel)
		errCancelCh <- err
	}()
	<-enteredCancel
	cancel()
	_ = encCancel.Close()
	close(releaseCancel)
	if got := <-errCancelCh; !errors.Is(got, context.Canceled) {
		t.Fatalf("canceled+closed race returned %v, want context.Canceled", got)
	}

	// 3. Post-read Close guard discards already-produced PCM rather than encoding/returning stale frame.
	enteredStaleClose := make(chan struct{})
	srcStaleClose := newFakePCMFrameSource(1, 500)
	srcStaleClose.onNext = func(ctx context.Context, dst []byte) (int, error) {
		close(enteredStaleClose)
		<-srcStaleClose.closeCh
		for i := range FrameSamples {
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(int16(1000)))
		}
		return PCMFrameBytes, nil
	}
	spyClose := &spyPCMProcessor{}
	encStaleClose, err := NewPCMEncoderSource(srcStaleClose, PCMEncoderOptions{Processors: []PCMProcessor{spyClose}})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(stale-close) error: %v", err)
	}
	staleCloseRes := make(chan error, 1)
	go func() {
		pkt, err := encStaleClose.NextFrame(context.Background())
		if pkt != nil {
			t.Errorf("expected nil packet after post-read Close, got len=%d", len(pkt))
		}
		staleCloseRes <- err
	}()
	<-enteredStaleClose
	_ = encStaleClose.Close()
	if got := <-staleCloseRes; !errors.Is(got, io.EOF) {
		t.Fatalf("post-read Close err = %v, want io.EOF", got)
	}
	if spyClose.called.Load() {
		t.Fatalf("processor ran despite Close firing before read completed")
	}

	// 4. Post-read cancel guard discards already-produced PCM rather than encoding/returning stale frame.
	enteredStaleCancel := make(chan struct{})
	releaseStaleCancel := make(chan struct{})
	srcStaleCancel := newFakePCMFrameSource(1, 500)
	srcStaleCancel.onNext = func(ctx context.Context, dst []byte) (int, error) {
		close(enteredStaleCancel)
		<-releaseStaleCancel
		for i := range FrameSamples {
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(int16(1000)))
		}
		return PCMFrameBytes, nil
	}
	spyCancel := &spyPCMProcessor{}
	encStaleCancel, err := NewPCMEncoderSource(srcStaleCancel, PCMEncoderOptions{Processors: []PCMProcessor{spyCancel}})
	if err != nil {
		t.Fatalf("NewPCMEncoderSource(stale-cancel) error: %v", err)
	}
	ctxPostCancel, cancelPost := context.WithCancel(context.Background())
	staleCancelRes := make(chan error, 1)
	go func() {
		pkt, err := encStaleCancel.NextFrame(ctxPostCancel)
		if pkt != nil {
			t.Errorf("expected nil packet after post-read Cancel, got len=%d", len(pkt))
		}
		staleCancelRes <- err
	}()
	<-enteredStaleCancel
	cancelPost()
	close(releaseStaleCancel)
	if got := <-staleCancelRes; !errors.Is(got, context.Canceled) {
		t.Fatalf("post-read Cancel err = %v, want context.Canceled", got)
	}
	if spyCancel.called.Load() {
		t.Fatalf("processor ran despite ctx cancel before read completed")
	}
}

func TestToneSourcePausedAdaptersBlockWithoutBusyLoop(t *testing.T) {
	tone, err := NewToneSource(ToneOptions{FrequencyHz: 440})
	if err != nil {
		t.Fatalf("NewToneSource error: %v", err)
	}
	defer func() { _ = tone.Close() }()

	ts := tone.AsTrackSource()
	ps := tone.AsPCMFrameSource()
	tone.SetPaused(true)

	// Legacy FrameSource still returns (nil, nil) non-blockingly when paused.
	if pkt, err := tone.NextFrame(); pkt != nil || err != nil {
		t.Fatalf("legacy ToneSource.NextFrame while paused = (%v, %v), want (nil, nil)", pkt, err)
	}

	// 1. TrackSource adapter blocks while paused and resumes cleanly on SetPaused(false).
	trackRes := make(chan struct {
		pkt []byte
		err error
	}, 1)
	go func() {
		pkt, err := ts.NextFrame(context.Background())
		trackRes <- struct {
			pkt []byte
			err error
		}{pkt: pkt, err: err}
	}()

	select {
	case r := <-trackRes:
		t.Fatalf("AsTrackSource returned prematurely while paused: (%d, %v)", len(r.pkt), r.err)
	case <-time.After(30 * time.Millisecond):
	}

	tone.SetPaused(false)
	select {
	case r := <-trackRes:
		if r.err != nil || len(r.pkt) == 0 {
			t.Fatalf("AsTrackSource after resume = (%d, %v), want valid frame", len(r.pkt), r.err)
		}
	case <-time.After(time.Second):
		t.Fatal("AsTrackSource did not unblock after SetPaused(false)")
	}

	// 2. PCMFrameSource adapter blocks while paused and unblocks on context cancellation.
	tone.SetPaused(true)
	ctx, cancel := context.WithCancel(context.Background())
	pcmRes := make(chan error, 1)
	go func() {
		_, err := ps.NextPCMFrame(ctx, make([]byte, PCMFrameBytes))
		pcmRes <- err
	}()

	select {
	case err := <-pcmRes:
		t.Fatalf("AsPCMFrameSource returned prematurely while paused: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-pcmRes:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AsPCMFrameSource after cancel = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AsPCMFrameSource did not unblock after cancel")
	}

	// 3. Paused TrackSource adapter unblocks with io.EOF on Close().
	closeRes := make(chan error, 1)
	go func() {
		_, err := ts.NextFrame(context.Background())
		closeRes <- err
	}()
	select {
	case err := <-closeRes:
		t.Fatalf("AsTrackSource returned prematurely before Close: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	_ = tone.Close()
	select {
	case err := <-closeRes:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("AsTrackSource after Close = %v, want io.EOF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AsTrackSource did not unblock after Close")
	}
}
