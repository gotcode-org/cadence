// Package audio provides deterministic, pull-based PCM tone generation and
// pure-Go Opus frame encoding for the Discord voice POC.
package audio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/opus"
)

const (
	// SampleRate is the target Discord PCM/Opus sample rate in Hz.
	SampleRate = 48000
	// Channels is the target stereo channel count.
	Channels = 2
	// FrameDuration is the fixed 20 ms Opus frame duration.
	FrameDuration = 20 * time.Millisecond
	// FrameSamplesPerChannel is the number of samples per channel in one 20 ms frame at 48 kHz.
	FrameSamplesPerChannel = 960
	// FrameSamples is the total interleaved sample count in one 20 ms stereo frame.
	FrameSamples = FrameSamplesPerChannel * Channels
	// PCMFrameBytes is the exact byte length of one 20 ms 48 kHz stereo S16LE PCM frame.
	PCMFrameBytes = FrameSamples * 2
	// MaxOpusFrameBytes is the maximum RFC 6716 Opus packet size for a single 20 ms frame.
	MaxOpusFrameBytes = 1275

	// DefaultFrequencyHz is used when ToneOptions.FrequencyHz is zero on a non-silent source.
	DefaultFrequencyHz = 440.0
	// DefaultAmplitude is used when ToneOptions.Amplitude is zero on a non-silent source.
	DefaultAmplitude = 0.25
	// DefaultBeepFrequencyHz is used when cadence beeps are enabled and BeepFrequencyHz is zero.
	DefaultBeepFrequencyHz = 1000.0
	// DefaultBitrateBps is the default Opus target bitrate in bits per second.
	DefaultBitrateBps = 96000

	minFreqHz                = 20.0
	maxFreqHz                = 20000.0
	minBitrateBps            = 6000
	maxBitrateBps            = 510000
	defaultComplexity        = 5
	defaultBeepDurationFrame = 2
)

var (
	// ErrClosed indicates a control operation was attempted on a closed ToneSource.
	ErrClosed = errors.New("audio source closed")
	// ErrBufferTooSmall indicates a caller-supplied PCM buffer is smaller than PCMFrameBytes.
	ErrBufferTooSmall = errors.New("destination buffer smaller than PCM frame size")
	// ErrInvalidGain indicates a negative, NaN, or infinite audio gain multiplier.
	ErrInvalidGain = errors.New("audio gain must be a finite non-negative number")
	// ErrNilPCMSource indicates a nil PCMFrameSource was supplied to PCMEncoderSource.
	ErrNilPCMSource = errors.New("PCM frame source is nil")
	// ErrEmptyPCMFrame indicates a PCMFrameSource violated its contract by returning (0, nil).
	ErrEmptyPCMFrame = errors.New("PCM frame source returned empty frame without error")
)

// FrameSource produces encoded 20 ms Opus frames on demand.
//
// NextFrame returns a fresh, caller-owned Opus frame on each active call.
// When paused, NextFrame returns (nil, nil) to indicate no source frame is available.
// When closed or exhausted after MaxFrames, NextFrame returns (nil, io.EOF).
type FrameSource interface {
	NextFrame() ([]byte, error)
	Close() error
}

// TrackSource produces complete 20 ms Opus frames for a single track with context cancellation.
//
// Contract:
//   - NextFrame MUST block until a complete 20 ms Opus frame is ready, ctx is done,
//     the track reaches end of stream (io.EOF), or another error occurs.
//   - Normal (nil, nil) returns are prohibited.
//   - Whenever returning a non-nil error (including io.EOF), the returned frame MUST be nil.
//     A final complete frame MUST be returned with err == nil, with io.EOF reported on the
//     subsequent call.
//   - A nil ctx is treated as context.Background().
//   - Returned frame slices are caller-owned and must not be aliased or mutated
//     by subsequent NextFrame calls.
//   - NextFrame is called sequentially by at most one reader/pump goroutine at a time.
//   - Close is idempotent, MUST be safe to call concurrently with one in-flight
//     NextFrame(ctx) call, and implementations wrapping blocking I/O or external
//     subprocesses MUST unblock any pending NextFrame(ctx) call promptly on Close().
type TrackSource interface {
	NextFrame(ctx context.Context) ([]byte, error)
	Close() error
}

// PCMFrameSource produces complete 20 ms 48 kHz stereo S16LE PCM frames (PCMFrameBytes bytes)
// into a caller-supplied buffer with context cancellation.
//
// Contract:
//   - NextPCMFrame MUST block until a complete PCMFrameBytes (3,840-byte) frame is written
//     into dst and return (PCMFrameBytes, nil), or until ctx is done, io.EOF, or another error occurs.
//   - Normal (0, nil) returns are prohibited.
//   - If len(dst) < PCMFrameBytes, NextPCMFrame returns (0, ErrBufferTooSmall).
//   - Whenever returning a non-nil error (including io.EOF, ctx.Err()), implementations MUST
//     return n == 0. A final complete frame MUST be returned as (PCMFrameBytes, nil), with
//     (0, io.EOF) reported on the subsequent call.
//   - A nil ctx is treated as context.Background().
//   - NextPCMFrame is called sequentially by at most one reader/pump goroutine at a time.
//   - Close is idempotent, MUST be safe to call concurrently with one in-flight
//     NextPCMFrame(ctx) call, and implementations wrapping blocking I/O or external
//     subprocesses MUST unblock any pending NextPCMFrame(ctx) call promptly on Close().
type PCMFrameSource interface {
	NextPCMFrame(ctx context.Context, dst []byte) (int, error)
	Close() error
}

// PCMProcessor transforms one 20 ms 48 kHz stereo S16LE PCM frame in place.
//
// Contract:
//   - ProcessPCM mutates pcm[:PCMFrameBytes] (or any even-length signed 16-bit LE buffer)
//     in place without retaining references to pcm.
//   - ProcessPCM is called sequentially on a track's pump goroutine, while configuration
//     updates (such as live global gain changes) may occur concurrently and must be safe.
type PCMProcessor interface {
	ProcessPCM(pcm []byte)
}

// GainProcessor applies a static per-track multiplier (e.g. loudness normalization)
// combined with an atomically updatable live global volume multiplier in place on
// 48 kHz stereo S16LE PCM frames, clamping safely to [math.MinInt16, math.MaxInt16].
//
// Composition:
//
// TrackGain and GlobalGain are multiplied together in float64 once per frame before
// saturating to int16. Callers should combine static track gain and live global gain in
// one GainProcessor rather than chaining separate GainProcessors whenever intermediate
// gain > 1.0 followed by attenuation < 1.0 would introduce avoidable intermediate clipping.
type GainProcessor struct {
	trackGain  float64
	globalGain atomic.Uint64
}

var _ PCMProcessor = (*GainProcessor)(nil)

// NewGainProcessor validates trackGain and globalGain and constructs a GainProcessor.
// Negative, NaN, or infinite gains are rejected with ErrInvalidGain.
func NewGainProcessor(trackGain, globalGain float64) (*GainProcessor, error) {
	tg, err := validateGain("track gain", trackGain)
	if err != nil {
		return nil, err
	}
	gg, err := validateGain("global gain", globalGain)
	if err != nil {
		return nil, err
	}
	p := &GainProcessor{trackGain: tg}
	p.globalGain.Store(math.Float64bits(gg))
	return p, nil
}

// TrackGain returns the immutable static per-track gain multiplier.
func (p *GainProcessor) TrackGain() float64 {
	return p.trackGain
}

// GlobalGain atomically loads and returns the current live global gain multiplier.
func (p *GainProcessor) GlobalGain() float64 {
	return math.Float64frombits(p.globalGain.Load())
}

// SetGlobalGain validates gain and atomically updates the live global gain multiplier.
// Invalid values (negative, NaN, +Inf, -Inf) return ErrInvalidGain without altering the prior gain.
func (p *GainProcessor) SetGlobalGain(gain float64) error {
	gg, err := validateGain("global gain", gain)
	if err != nil {
		return err
	}
	p.globalGain.Store(math.Float64bits(gg))
	return nil
}

// EffectiveGain returns TrackGain() * GlobalGain().
func (p *GainProcessor) EffectiveGain() float64 {
	return p.trackGain * p.GlobalGain()
}

// ProcessPCM scales S16LE PCM samples in place by TrackGain() * GlobalGain().
//
// Gain 1.0 is a bit-exact pass-through, gain 0.0 zeroes all samples, and gains
// exceeding 1.0 saturate cleanly to [math.MinInt16, math.MaxInt16] without wraparound.
func (p *GainProcessor) ProcessPCM(pcm []byte) {
	gain := p.trackGain * math.Float64frombits(p.globalGain.Load())
	if gain == 1.0 {
		return
	}
	if gain == 0.0 {
		clear(pcm[:len(pcm)&^1])
		return
	}

	overflowInf := math.IsInf(gain, 1)
	for off := 0; off+1 < len(pcm); off += 2 {
		sample := int16(binary.LittleEndian.Uint16(pcm[off : off+2]))
		var out int16
		if overflowInf {
			if sample > 0 {
				out = math.MaxInt16
			} else if sample < 0 {
				out = math.MinInt16
			}
		} else {
			scaled := math.Round(float64(sample) * gain)
			if scaled > math.MaxInt16 {
				out = math.MaxInt16
			} else if scaled < math.MinInt16 {
				out = math.MinInt16
			} else {
				out = int16(scaled)
			}
		}
		binary.LittleEndian.PutUint16(pcm[off:off+2], uint16(out))
	}
}

func validateGain(name string, gain float64) (float64, error) {
	if math.IsNaN(gain) || math.IsInf(gain, 0) || gain < 0 {
		return 0, fmt.Errorf("%w (%s): got %v", ErrInvalidGain, name, gain)
	}
	if gain == 0 {
		// Canonicalize -0.0 to +0.0.
		return 0.0, nil
	}
	return gain, nil
}

// PCMEncoderOptions configures a per-track PCMEncoderSource.
type PCMEncoderOptions struct {
	BitrateBps int
	VBR        bool
	Processors []PCMProcessor
}

// PCMEncoderSource wraps a PCMFrameSource, applies optional in-place PCMProcessors
// (such as loudness normalization and global volume scaling), and encodes 20 ms
// Opus frames using a private per-source Opus encoder.
//
// Concurrency:
//   - NextFrame must be called sequentially by at most one reader/pump goroutine.
//   - Close is idempotent and safe concurrently with NextFrame; it marks the
//     encoder source closed and delegates to the underlying PCMFrameSource.Close()
//     without holding locks across the call. Whether an in-flight NextPCMFrame
//     read unblocks promptly depends on the underlying PCMFrameSource honoring
//     its concurrent Close contract; PCMEncoderSource cannot forcibly interrupt
//     a non-cooperative source.
//   - If Close or ctx cancellation completes before or races with an already
//     finished NextPCMFrame read, NextFrame discards the buffer before encoding
//     and returns io.EOF (for Close) or ctx.Err() (for cancellation). If Close
//     occurs after that pre-encode check while Opus encoding is already running,
//     that already-read frame is encoded and returned, and subsequent calls
//     return io.EOF.
type PCMEncoderSource struct {
	pcm        PCMFrameSource
	encoder    *opus.Encoder
	processors []PCMProcessor
	pcmBuf     [PCMFrameBytes]byte
	opusBuf    [MaxOpusFrameBytes]byte
	closed     atomic.Bool
	closeOnce  sync.Once
	closeErr   error
}

var _ TrackSource = (*PCMEncoderSource)(nil)

// NewPCMEncoderSource validates opts and constructs a PCMEncoderSource with an
// isolated Opus encoder instance dedicated exclusively to this source.
func NewPCMEncoderSource(pcm PCMFrameSource, opts PCMEncoderOptions) (*PCMEncoderSource, error) {
	if pcm == nil {
		return nil, ErrNilPCMSource
	}
	bitrate := opts.BitrateBps
	if bitrate == 0 {
		bitrate = DefaultBitrateBps
	}
	if bitrate < minBitrateBps || bitrate > maxBitrateBps {
		return nil, fmt.Errorf("bitrate must be between %d and %d bps, got %d", minBitrateBps, maxBitrateBps, bitrate)
	}

	enc, err := opus.NewEncoder(
		opus.WithSampleRate(SampleRate),
		opus.WithChannels(Channels),
		opus.WithBitrate(bitrate),
		opus.WithVBR(opts.VBR),
		opus.WithComplexity(defaultComplexity),
	)
	if err != nil {
		return nil, fmt.Errorf("create opus encoder: %w", err)
	}

	var procs []PCMProcessor
	for _, p := range opts.Processors {
		if p != nil {
			procs = append(procs, p)
		}
	}

	return &PCMEncoderSource{
		pcm:        pcm,
		encoder:    enc,
		processors: procs,
	}, nil
}

// NextFrame reads one 20 ms PCM frame from the underlying source, runs configured
// PCMProcessors, encodes the processed PCM into Opus, and returns a fresh,
// caller-owned Opus packet slice.
func (s *PCMEncoderSource) NextFrame(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, io.EOF
	}

	n, err := s.pcm.NextPCMFrame(ctx, s.pcmBuf[:])
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
			return nil, err
		}
		if s.closed.Load() {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, io.EOF
		}
		return nil, err
	}
	if n == 0 {
		return nil, ErrEmptyPCMFrame
	}
	if n != PCMFrameBytes {
		return nil, fmt.Errorf("unexpected PCM frame size: got %d, want %d", n, PCMFrameBytes)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, io.EOF
	}

	pcmFrame := s.pcmBuf[:PCMFrameBytes]
	for _, proc := range s.processors {
		proc.ProcessPCM(pcmFrame)
	}

	encodedLen, err := s.encoder.Encode(pcmFrame, s.opusBuf[:])
	if err != nil {
		return nil, fmt.Errorf("encode opus frame: %w", err)
	}

	out := make([]byte, encodedLen)
	copy(out, s.opusBuf[:encodedLen])
	return out, nil
}

// Close marks this source closed and idempotently closes its underlying PCMFrameSource.
// Safe to invoke concurrently with an in-flight NextFrame call.
func (s *PCMEncoderSource) Close() error {
	s.closed.Store(true)
	s.closeOnce.Do(func() {
		s.closeErr = s.pcm.Close()
	})
	return s.closeErr
}

// ToneOptions configures a deterministic ToneSource instance.
type ToneOptions struct {
	FrequencyHz     float64
	Amplitude       float64
	Silence         bool
	BeepInterval    time.Duration
	BeepFrequencyHz float64
	BitrateBps      int
	VBR             bool
	MaxFrames       int
}

// ToneSource is a concurrency-safe, pull-based deterministic stereo 48 kHz tone
// generator and Opus encoder. Each instance owns its own state and Opus encoder.
type ToneSource struct {
	mu                 sync.Mutex
	encoder            *opus.Encoder
	freqHz             float64
	amplitude          float64
	beepFreqHz         float64
	silence            bool
	beepEveryFrames    int
	beepDurationFrames int
	maxFrames          int
	framesProduced     int
	phase              float64
	beepPhase          float64
	paused             bool
	closed             bool
	stateCh            chan struct{}
	pcmBuf             [PCMFrameBytes]byte
	opusBuf            [MaxOpusFrameBytes]byte
}

var _ FrameSource = (*ToneSource)(nil)

// NewToneSource validates opts and constructs a pull-based ToneSource with a private Opus encoder.
func NewToneSource(opts ToneOptions) (*ToneSource, error) {
	norm, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}

	enc, err := opus.NewEncoder(
		opus.WithSampleRate(SampleRate),
		opus.WithChannels(Channels),
		opus.WithBitrate(norm.BitrateBps),
		opus.WithVBR(norm.VBR),
		opus.WithComplexity(defaultComplexity),
	)
	if err != nil {
		return nil, fmt.Errorf("create opus encoder: %w", err)
	}

	var beepEvery, beepDuration int
	if norm.BeepInterval > 0 {
		beepEvery = int(norm.BeepInterval / FrameDuration)
		beepDuration = min(defaultBeepDurationFrame, beepEvery)
	}

	return &ToneSource{
		encoder:            enc,
		freqHz:             norm.FrequencyHz,
		amplitude:          norm.Amplitude,
		beepFreqHz:         norm.BeepFrequencyHz,
		silence:            norm.Silence,
		beepEveryFrames:    beepEvery,
		beepDurationFrames: beepDuration,
		maxFrames:          norm.MaxFrames,
		stateCh:            make(chan struct{}),
	}, nil
}

// NextPCMFrame writes one 20 ms 48 kHz stereo S16LE PCM frame into dst.
// While paused, it returns (0, nil) without advancing phase or frame count.
// When closed or exhausted, it returns (0, io.EOF).
func (s *ToneSource) NextPCMFrame(dst []byte) (int, error) {
	if len(dst) < PCMFrameBytes {
		return 0, ErrBufferTooSmall
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if ready, err := s.canProduceLocked(); !ready {
		return 0, err
	}

	s.fillPCMFrameLocked(dst[:PCMFrameBytes])
	return PCMFrameBytes, nil
}

// NextFrame generates the next 20 ms stereo PCM frame and encodes it into a fresh,
// caller-owned Opus packet slice.
//
// While paused, NextFrame returns (nil, nil) to indicate no source frame is available.
// When closed or exhausted after MaxFrames, NextFrame returns (nil, io.EOF).
func (s *ToneSource) NextFrame() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if ready, err := s.canProduceLocked(); !ready {
		return nil, err
	}

	return s.encodeNextFrameLocked()
}

func (s *ToneSource) encodeNextFrameLocked() ([]byte, error) {
	s.fillPCMFrameLocked(s.pcmBuf[:])
	n, err := s.encoder.Encode(s.pcmBuf[:], s.opusBuf[:])
	if err != nil {
		return nil, fmt.Errorf("encode opus frame: %w", err)
	}

	out := make([]byte, n)
	copy(out, s.opusBuf[:n])
	return out, nil
}

// SetFrequency updates the active tone frequency in Hz without recreating the Opus
// encoder or resetting phase continuity.
func (s *ToneSource) SetFrequency(hz float64) error {
	if err := validateFrequency("frequency", hz); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}
	s.freqHz = hz
	return nil
}

// SetPaused pauses or resumes frame generation while preserving phase continuity.
func (s *ToneSource) SetPaused(paused bool) {
	s.mu.Lock()
	if s.paused != paused {
		s.paused = paused
		s.notifyStateLocked()
	}
	s.mu.Unlock()
}

// Paused reports whether the source is currently paused.
func (s *ToneSource) Paused() bool {
	s.mu.Lock()
	paused := s.paused
	s.mu.Unlock()
	return paused
}

// Close marks the source closed so subsequent NextFrame/NextPCMFrame calls return io.EOF.
// Close is idempotent and non-blocking.
func (s *ToneSource) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.notifyStateLocked()
	}
	s.mu.Unlock()
	return nil
}

func (s *ToneSource) notifyStateLocked() {
	if s.stateCh != nil {
		close(s.stateCh)
		s.stateCh = make(chan struct{})
	}
}

// NextPCMFrameContext checks ctx, blocks cleanly while paused (without busy polling),
// and produces the next 20 ms stereo PCM frame into dst.
// A nil ctx is treated as context.Background().
func (s *ToneSource) NextPCMFrameContext(ctx context.Context, dst []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(dst) < PCMFrameBytes {
		return 0, ErrBufferTooSmall
	}

	n, _, err := s.waitAndProduceContext(ctx, func() (int, []byte, error) {
		s.fillPCMFrameLocked(dst[:PCMFrameBytes])
		return PCMFrameBytes, nil, nil
	})
	return n, err
}

// NextFrameContext checks ctx, blocks cleanly while paused (without busy polling),
// and produces and encodes the next 20 ms Opus frame.
// A nil ctx is treated as context.Background().
func (s *ToneSource) NextFrameContext(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_, pkt, err := s.waitAndProduceContext(ctx, func() (int, []byte, error) {
		pkt, encErr := s.encodeNextFrameLocked()
		return 0, pkt, encErr
	})
	return pkt, err
}

func (s *ToneSource) waitAndProduceContext(ctx context.Context, fn func() (int, []byte, error)) (int, []byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}

		s.mu.Lock()
		ready, err := s.canProduceLocked()
		if err != nil {
			s.mu.Unlock()
			return 0, nil, err
		}
		if ready {
			n, pkt, runErr := fn()
			s.mu.Unlock()
			return n, pkt, runErr
		}
		if s.stateCh == nil {
			s.stateCh = make(chan struct{})
		}
		ch := s.stateCh
		s.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
}

// AsTrackSource returns a TrackSource view backed by s while keeping ToneSource's
// existing FrameSource API intact.
func (s *ToneSource) AsTrackSource() TrackSource {
	return toneTrackAdapter{s: s}
}

// AsPCMFrameSource returns a PCMFrameSource view backed by s.
func (s *ToneSource) AsPCMFrameSource() PCMFrameSource {
	return tonePCMAdapter{s: s}
}

type toneTrackAdapter struct {
	s *ToneSource
}

func (a toneTrackAdapter) NextFrame(ctx context.Context) ([]byte, error) {
	return a.s.NextFrameContext(ctx)
}

func (a toneTrackAdapter) Close() error {
	return a.s.Close()
}

type tonePCMAdapter struct {
	s *ToneSource
}

func (a tonePCMAdapter) NextPCMFrame(ctx context.Context, dst []byte) (int, error) {
	return a.s.NextPCMFrameContext(ctx, dst)
}

func (a tonePCMAdapter) Close() error {
	return a.s.Close()
}

func (s *ToneSource) canProduceLocked() (bool, error) {
	if s.closed {
		return false, io.EOF
	}
	if s.paused {
		return false, nil
	}
	if s.maxFrames > 0 && s.framesProduced >= s.maxFrames {
		return false, io.EOF
	}
	return true, nil
}

func (s *ToneSource) fillPCMFrameLocked(dst []byte) {
	if s.silence {
		clear(dst[:PCMFrameBytes])
		s.framesProduced++
		return
	}

	const twoPi = 2.0 * math.Pi
	phaseStep := twoPi * s.freqHz / SampleRate
	beepStep := twoPi * s.beepFreqHz / SampleRate
	beepActive := s.beepEveryFrames > 0 && (s.framesProduced%s.beepEveryFrames) < s.beepDurationFrames

	for i := range FrameSamplesPerChannel {
		val := math.Sin(s.phase)
		if beepActive {
			val = 0.7*val + 0.3*math.Sin(s.beepPhase)
			s.beepPhase += beepStep
			if s.beepPhase >= twoPi {
				s.beepPhase -= twoPi
			}
		}

		scaled := math.Round(val * s.amplitude * math.MaxInt16)
		if scaled > math.MaxInt16 {
			scaled = math.MaxInt16
		} else if scaled < -math.MaxInt16 {
			scaled = -math.MaxInt16
		}
		sample := uint16(int16(scaled))

		off := i * 4
		binary.LittleEndian.PutUint16(dst[off:off+2], sample)
		binary.LittleEndian.PutUint16(dst[off+2:off+4], sample)

		s.phase += phaseStep
		if s.phase >= twoPi {
			s.phase -= twoPi
		}
	}

	s.framesProduced++
}

func normalizeOptions(opts ToneOptions) (ToneOptions, error) {
	if !opts.Silence {
		if opts.FrequencyHz == 0 {
			opts.FrequencyHz = DefaultFrequencyHz
		}
		if opts.Amplitude == 0 {
			opts.Amplitude = DefaultAmplitude
		}
	}

	if !opts.Silence || opts.FrequencyHz != 0 {
		if err := validateFrequency("frequency", opts.FrequencyHz); err != nil {
			return ToneOptions{}, err
		}
	}
	if err := validateAmplitude(opts.Amplitude); err != nil {
		return ToneOptions{}, err
	}

	if opts.BeepInterval < 0 || (opts.BeepInterval > 0 && opts.BeepInterval < FrameDuration) {
		return ToneOptions{}, fmt.Errorf("beep interval must be 0 or >= %s, got %s", FrameDuration, opts.BeepInterval)
	}
	if opts.BeepInterval > 0 {
		if opts.BeepFrequencyHz == 0 {
			opts.BeepFrequencyHz = DefaultBeepFrequencyHz
		}
		if err := validateFrequency("beep frequency", opts.BeepFrequencyHz); err != nil {
			return ToneOptions{}, err
		}
	} else if opts.BeepFrequencyHz != 0 {
		if err := validateFrequency("beep frequency", opts.BeepFrequencyHz); err != nil {
			return ToneOptions{}, err
		}
	}

	if opts.BitrateBps == 0 {
		opts.BitrateBps = DefaultBitrateBps
	}
	if opts.BitrateBps < minBitrateBps || opts.BitrateBps > maxBitrateBps {
		return ToneOptions{}, fmt.Errorf("bitrate must be between %d and %d bps, got %d", minBitrateBps, maxBitrateBps, opts.BitrateBps)
	}
	if opts.MaxFrames < 0 {
		return ToneOptions{}, fmt.Errorf("max frames must be non-negative, got %d", opts.MaxFrames)
	}

	return opts, nil
}

func validateFrequency(name string, hz float64) error {
	if math.IsNaN(hz) || math.IsInf(hz, 0) || hz < minFreqHz || hz > maxFreqHz {
		return fmt.Errorf("%s must be between %.0f and %.0f Hz, got %v", name, minFreqHz, maxFreqHz, hz)
	}
	return nil
}

func validateAmplitude(amp float64) error {
	if math.IsNaN(amp) || math.IsInf(amp, 0) || amp < 0 || amp > 1 {
		return fmt.Errorf("amplitude must be in [0, 1], got %v", amp)
	}
	return nil
}
