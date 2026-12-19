package audio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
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
