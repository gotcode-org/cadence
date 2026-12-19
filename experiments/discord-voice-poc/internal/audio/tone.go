// Package audio provides deterministic, pull-based PCM tone generation and
// pure-Go Opus frame encoding for the Discord voice POC.
package audio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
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
	s.paused = paused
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
	s.closed = true
	s.mu.Unlock()
	return nil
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
