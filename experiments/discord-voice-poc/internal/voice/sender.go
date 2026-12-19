// Package voice implements the POC-owned real-time Discord audio delivery pipeline.
package voice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

const (
	// DefaultFrameInterval is the fixed 20 ms pacing interval expected by Discord voice.
	DefaultFrameInterval = audio.FrameDuration
	// DefaultResyncThreshold is the lateness threshold above which the sender resyncs without bursting.
	DefaultResyncThreshold = 3 * DefaultFrameInterval
	// DefaultSilenceTrailFrames is the number of 20 ms silence packets sent after speech ends.
	DefaultSilenceTrailFrames = 5
	// DefaultWriteTimeout bounds individual transport Opus writes.
	DefaultWriteTimeout = 100 * time.Millisecond
	// DefaultSpeakTimeout bounds speaking-flag gateway updates.
	DefaultSpeakTimeout = 1 * time.Second
	// DefaultMaxConsecutiveSourceErrors bounds consecutive non-EOF source errors before terminating.
	DefaultMaxConsecutiveSourceErrors = 5
)

var (
	// ErrNilSource indicates a nil audio.FrameSource was supplied.
	ErrNilSource = errors.New("audio source is nil")
	// ErrNilTransport indicates a nil Transport was supplied.
	ErrNilTransport = errors.New("voice transport is nil")
	// ErrNilConn indicates a nil disgo voice.Conn was supplied.
	ErrNilConn = errors.New("disgo voice conn is nil")
	// ErrAlreadyStarted indicates Start was called more than once on an AudioSender.
	ErrAlreadyStarted = errors.New("audio sender already started")
	// ErrSenderClosed indicates an operation was attempted on a stopped or closed AudioSender.
	ErrSenderClosed = errors.New("audio sender closed")
)

func discordSilenceFrame() []byte {
	return []byte{0xF8, 0xFF, 0xFE}
}

// Transport abstracts the DisGo voice connection surface needed by AudioSender.
type Transport interface {
	DAVEReady() bool
	SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error
	WriteOpus(ctx context.Context, frame []byte) error
}

// DisGoTransport adapts a DisGo voice.Conn to the narrow Transport interface.
type DisGoTransport struct {
	conn         disgovoice.Conn
	writeTimeout time.Duration
}

var _ Transport = (*DisGoTransport)(nil)

// NewDisGoTransport wraps conn with bounded UDP write deadlines.
func NewDisGoTransport(conn disgovoice.Conn, writeTimeout time.Duration) (*DisGoTransport, error) {
	if conn == nil {
		return nil, ErrNilConn
	}
	if writeTimeout < 0 {
		return nil, fmt.Errorf("write timeout must be non-negative, got %s", writeTimeout)
	}
	if writeTimeout == 0 {
		writeTimeout = DefaultWriteTimeout
	}
	return &DisGoTransport{
		conn:         conn,
		writeTimeout: writeTimeout,
	}, nil
}

// DAVEReady reports whether the underlying DisGo DAVE session is ready to send audio.
func (t *DisGoTransport) DAVEReady() bool {
	dave := t.conn.DAVE()
	return dave != nil && dave.Ready()
}

// SetSpeaking sends a Discord voice speaking-state update.
func (t *DisGoTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	return t.conn.SetSpeaking(ctx, flags)
}

// WriteOpus applies a bounded write deadline and writes an encoded Opus frame to UDP.
func (t *DisGoTransport) WriteOpus(ctx context.Context, frame []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	udp := t.conn.UDP()
	if udp == nil {
		return net.ErrClosed
	}

	deadline := time.Now().Add(t.writeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := udp.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err := udp.Write(frame)
	return err
}

type senderClock interface {
	Now() time.Time
	NewTimer(d time.Duration) senderTimer
}

type senderTimer interface {
	C() <-chan time.Time
	Stop() bool
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) senderTimer {
	return realTimer{t: time.NewTimer(d)}
}

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool          { return r.t.Stop() }

// SenderOptions configures an AudioSender instance.
type SenderOptions struct {
	FrameInterval              time.Duration
	ResyncThreshold            time.Duration
	SilenceTrailFrames         int
	WriteTimeout               time.Duration
	SpeakTimeout               time.Duration
	MaxConsecutiveSourceErrors int
	Metrics                    *observe.SenderMetrics
	clock                      senderClock
}

// AudioSender pulls Opus frames from a single audio.FrameSource on a monotonic 20 ms
// schedule and delivers them to a Transport without unbounded queues or catch-up bursts.
type AudioSender struct {
	mu              sync.Mutex
	source          audio.FrameSource
	transport       Transport
	opts            SenderOptions
	metrics         *observe.SenderMetrics
	clock           senderClock
	started         bool
	stopped         bool
	closed          bool
	cancel          context.CancelFunc
	done            chan struct{}
	closeDoneOnce   sync.Once
	closeSourceOnce sync.Once
	closeSourceErr  error
	termErr         error
}

// NewAudioSender validates inputs and creates a new single-guild AudioSender.
func NewAudioSender(source audio.FrameSource, transport Transport, opts SenderOptions) (*AudioSender, error) {
	if source == nil {
		return nil, ErrNilSource
	}
	if transport == nil {
		return nil, ErrNilTransport
	}
	norm, err := normalizeSenderOptions(opts)
	if err != nil {
		return nil, err
	}

	return &AudioSender{
		source:    source,
		transport: transport,
		opts:      norm,
		metrics:   norm.Metrics,
		clock:     norm.clock,
		done:      make(chan struct{}),
	}, nil
}

// Start launches the sender's single pacing goroutine bound to ctx.
func (s *AudioSender) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrSenderClosed
	}
	if s.started {
		return ErrAlreadyStarted
	}

	runCtx, cancel := context.WithCancel(ctx)
	s.started = true
	s.cancel = cancel

	go s.run(ctx, runCtx)
	return nil
}

// Stop cancels the sender goroutine and waits for it to exit without closing source.
// Stop is idempotent and safe to call before Start.
func (s *AudioSender) Stop() {
	s.mu.Lock()
	if !s.started {
		s.stopped = true
		s.closed = true
		s.closeDone()
		s.mu.Unlock()
		return
	}
	s.stopped = true
	cancel := s.cancel
	done := s.done
	s.mu.Unlock()

	cancel()
	<-done
}

// Close stops the sender goroutine and closes the underlying audio.FrameSource.
// Close is idempotent.
func (s *AudioSender) Close() error {
	s.Stop()

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	s.closeSourceOnce.Do(func() {
		s.closeSourceErr = s.source.Close()
	})
	return s.closeSourceErr
}

// Done returns a channel closed when the sender goroutine exits.
func (s *AudioSender) Done() <-chan struct{} {
	return s.done
}

// Err returns the terminal error that ended the sender loop, if any.
func (s *AudioSender) Err() error {
	s.mu.Lock()
	err := s.termErr
	s.mu.Unlock()
	return err
}

// Metrics returns the per-instance observe.SenderMetrics collector.
func (s *AudioSender) Metrics() *observe.SenderMetrics {
	return s.metrics
}

// Stats returns an immutable snapshot of this sender's metrics.
func (s *AudioSender) Stats() observe.SenderStatsSnapshot {
	return s.metrics.Snapshot()
}

func (s *AudioSender) closeDone() {
	s.closeDoneOnce.Do(func() {
		close(s.done)
	})
}

func (s *AudioSender) run(parentCtx, runCtx context.Context) {
	err := s.loop(runCtx)

	s.mu.Lock()
	if err != nil {
		s.termErr = err
	} else if !s.stopped && parentCtx.Err() != nil {
		s.termErr = parentCtx.Err()
	}
	s.closeDone()
	s.mu.Unlock()
}

func (s *AudioSender) loop(runCtx context.Context) error {
	speaking := false
	silenceRemaining := 0
	sourceEOF := false
	consecutiveSourceErrs := 0
	nextTick := s.clock.Now()

	for {
		if runCtx.Err() != nil {
			return nil
		}

		now := s.clock.Now()
		if wait := nextTick.Sub(now); wait > 0 {
			timer := s.clock.NewTimer(wait)
			select {
			case <-runCtx.Done():
				timer.Stop()
				return nil
			case <-timer.C():
			}
			now = s.clock.Now()
		}

		lateness := now.Sub(nextTick)
		if lateness < 0 {
			lateness = 0
		}
		if lateness > s.opts.ResyncThreshold {
			s.metrics.RecordResync()
			s.metrics.RecordDroppedFrame()
			nextTick = now
		}

		if !s.transport.DAVEReady() {
			s.metrics.RecordDAVEHeld()
			nextTick = nextTick.Add(s.opts.FrameInterval)
			continue
		}

		var frame []byte
		if !sourceEOF {
			var err error
			frame, err = s.source.NextFrame()
			if errors.Is(err, io.EOF) {
				sourceEOF = true
				frame = nil
			} else if err != nil {
				s.metrics.RecordEncodeError()
				s.metrics.RecordDroppedFrame()
				consecutiveSourceErrs++
				if consecutiveSourceErrs > s.opts.MaxConsecutiveSourceErrors {
					return err
				}
				nextTick = nextTick.Add(s.opts.FrameInterval)
				continue
			}
		}

		if !sourceEOF && len(frame) > 0 {
			consecutiveSourceErrs = 0
			if !speaking {
				if err := s.sendSpeaking(runCtx, disgovoice.SpeakingFlagMicrophone); err != nil {
					if exit, outErr := s.handleTransportErr(runCtx, err); exit {
						return outErr
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				speaking = true
			}
			silenceRemaining = s.opts.SilenceTrailFrames

			if err := s.sendOpus(runCtx, frame); err != nil {
				if exit, outErr := s.handleTransportErr(runCtx, err); exit {
					return outErr
				}
			} else {
				s.metrics.RecordFrameSent(lateness)
			}
		} else {
			if speaking {
				if silenceRemaining > 0 {
					if err := s.sendOpus(runCtx, discordSilenceFrame()); err != nil {
						if exit, outErr := s.handleTransportErr(runCtx, err); exit {
							return outErr
						}
						nextTick = nextTick.Add(s.opts.FrameInterval)
						continue
					}
					s.metrics.RecordSilenceFrame()
					silenceRemaining--
				}
				if silenceRemaining == 0 {
					if err := s.sendSpeaking(runCtx, disgovoice.SpeakingFlagNone); err != nil {
						if exit, outErr := s.handleTransportErr(runCtx, err); exit {
							return outErr
						}
						nextTick = nextTick.Add(s.opts.FrameInterval)
						continue
					}
					speaking = false
					if sourceEOF {
						return nil
					}
				}
			} else if sourceEOF {
				return nil
			}
		}

		nextTick = nextTick.Add(s.opts.FrameInterval)
	}
}

func (s *AudioSender) sendSpeaking(runCtx context.Context, flags disgovoice.SpeakingFlags) error {
	ctx, cancel := context.WithTimeout(runCtx, s.opts.SpeakTimeout)
	defer cancel()
	return s.transport.SetSpeaking(ctx, flags)
}

func (s *AudioSender) sendOpus(runCtx context.Context, frame []byte) error {
	ctx, cancel := context.WithTimeout(runCtx, s.opts.WriteTimeout)
	defer cancel()
	return s.transport.WriteOpus(ctx, frame)
}

func (s *AudioSender) handleTransportErr(runCtx context.Context, err error) (bool, error) {
	if runCtx.Err() != nil {
		return true, nil
	}
	s.metrics.RecordWriteError()
	s.metrics.RecordDroppedFrame()
	if isTerminalTransportErr(err) {
		return true, err
	}
	return false, nil
}

func isTerminalTransportErr(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, disgovoice.ErrGatewayNotConnected)
}

func normalizeSenderOptions(opts SenderOptions) (SenderOptions, error) {
	if opts.FrameInterval < 0 {
		return SenderOptions{}, fmt.Errorf("frame interval must be non-negative, got %s", opts.FrameInterval)
	}
	if opts.FrameInterval == 0 {
		opts.FrameInterval = DefaultFrameInterval
	}

	if opts.ResyncThreshold < 0 {
		return SenderOptions{}, fmt.Errorf("resync threshold must be non-negative, got %s", opts.ResyncThreshold)
	}
	if opts.ResyncThreshold == 0 {
		opts.ResyncThreshold = DefaultResyncThreshold
	}

	if opts.SilenceTrailFrames < 0 {
		return SenderOptions{}, fmt.Errorf("silence trail frames must be non-negative, got %d", opts.SilenceTrailFrames)
	}
	if opts.SilenceTrailFrames == 0 {
		opts.SilenceTrailFrames = DefaultSilenceTrailFrames
	}

	if opts.WriteTimeout < 0 {
		return SenderOptions{}, fmt.Errorf("write timeout must be non-negative, got %s", opts.WriteTimeout)
	}
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = DefaultWriteTimeout
	}

	if opts.SpeakTimeout < 0 {
		return SenderOptions{}, fmt.Errorf("speak timeout must be non-negative, got %s", opts.SpeakTimeout)
	}
	if opts.SpeakTimeout == 0 {
		opts.SpeakTimeout = DefaultSpeakTimeout
	}

	if opts.MaxConsecutiveSourceErrors < 0 {
		return SenderOptions{}, fmt.Errorf("max consecutive source errors must be non-negative, got %d", opts.MaxConsecutiveSourceErrors)
	}
	if opts.MaxConsecutiveSourceErrors == 0 {
		opts.MaxConsecutiveSourceErrors = DefaultMaxConsecutiveSourceErrors
	}

	if opts.Metrics == nil {
		opts.Metrics = observe.NewSenderMetrics()
	}
	if opts.clock == nil {
		opts.clock = realClock{}
	}
	return opts, nil
}
