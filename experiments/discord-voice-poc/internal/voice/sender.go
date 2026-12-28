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
	// ErrNotPersistentSender indicates a persistent-stream command was called on a legacy AudioSender.
	ErrNotPersistentSender = errors.New("operation requires a persistent audio sender")
	// ErrSenderNotStarted indicates a persistent-stream command was called before Start.
	ErrSenderNotStarted = errors.New("audio sender not started")
	// ErrNilTrackStream indicates a nil TrackStream was passed to SetStream.
	ErrNilTrackStream = errors.New("track stream is nil")
	// ErrNilRetirementLease indicates a nil RetirementLease was passed to SetStream.
	ErrNilRetirementLease = errors.New("retirement lease is nil")
	// ErrCompletionPending indicates SetStream was attempted while an unacknowledged TrackCompletion is pending.
	ErrCompletionPending = errors.New("unacknowledged track completion pending")
)

// DetachedStream holds a TrackStream detached from a persistent AudioSender
// together with its pre-reserved RetirementLease so the caller can transfer
// ownership to StreamRetirer via Lease.Consume(Stream).
type DetachedStream struct {
	Stream *TrackStream
	Lease  *RetirementLease
}

// TrackCompletion describes an authoritative, naturally ended TrackStream
// observed by a persistent AudioSender when its Frames() channel closed.
//
// Ownership and Retirement Contract:
//   - When Frames() closes, the sender immediately stops consuming Stream, captures
//     Err = Stream.Err(), detaches Stream from active playback, starts the silence
//     trail (if speaking), and retains (Stream, Lease, Err) in a single-slot pending
//     completion state until acknowledged via AckCompletion.
//   - While a completion is pending, SetStream returns ErrCompletionPending so no
//     completion can ever be silently overwritten or lost.
//   - Lease remains reserved in StreamRetirer across the stream's active lifetime
//     and pending-completion window, preserving reserved + len(retiring) <= maxRetiring.
//   - AckCompletion transfers ownership of (Stream, Lease) to the caller, which must
//     call Lease.Consume(Stream) so even a naturally completed stream whose
//     source.Close() hangs is accounted for by StreamRetirer and WaitAll.
type TrackCompletion struct {
	Stream *TrackStream
	Lease  *RetirementLease
	Err    error
}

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
	// beforeTransportSend is a package-internal test hook invoked synchronously on
	// loopPersistent outside sender/transport locks. Callbacks must not invoke
	// synchronous AudioSender command methods (SetStream/DetachStream/Pause/Resume),
	// which would self-deadlock loopPersistent.
	beforeTransportSend func(op string)
}

type senderCmdKind uint8

const (
	cmdSetStream senderCmdKind = iota + 1
	cmdDetachStream
	cmdPause
	cmdResume
)

type senderCmdReply struct {
	detached DetachedStream
	err      error
}

type senderCommand struct {
	kind   senderCmdKind
	stream *TrackStream
	lease  *RetirementLease
	reply  chan senderCmdReply
}

type persistentState struct {
	activeStream   *TrackStream
	activeLease    *RetirementLease
	pendingFrame   []byte
	transportEpoch uint64
	paused         bool
	speaking       bool
	silenceRem     int
}

// AudioSender pulls Opus frames on a monotonic 20 ms schedule and delivers them
// to a Transport without unbounded queues or catch-up bursts.
//
// Legacy instances created by NewAudioSender pull from a single audio.FrameSource
// and exit when the source finishes. Persistent instances created by
// NewPersistentAudioSender run one long-lived pacing loop that attaches, pauses,
// resumes, detaches, and replaces isolated TrackStreams across track boundaries
// without closing the voice transport.
type AudioSender struct {
	mu                sync.Mutex
	persistent        bool
	source            audio.FrameSource
	transport         Transport
	opts              SenderOptions
	metrics           *observe.SenderMetrics
	clock             senderClock
	started           bool
	stopped           bool
	closed            bool
	cancel            context.CancelFunc
	done              chan struct{}
	closeDoneOnce     sync.Once
	closeSourceOnce   sync.Once
	closeSourceErr    error
	termErr           error
	cmdCh             chan senderCommand
	completionSignal  chan struct{}
	pendingCompletion *TrackCompletion
}

// NewAudioSender validates inputs and creates a new single-guild legacy AudioSender.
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

// NewPersistentAudioSender validates inputs and creates a long-lived single-guild
// AudioSender capable of attaching, detaching, pausing, resuming, and replacing
// TrackStreams without tearing down transport.
func NewPersistentAudioSender(transport Transport, opts SenderOptions) (*AudioSender, error) {
	if transport == nil {
		return nil, ErrNilTransport
	}
	norm, err := normalizeSenderOptions(opts)
	if err != nil {
		return nil, err
	}

	return &AudioSender{
		persistent:       true,
		transport:        transport,
		opts:             norm,
		metrics:          norm.Metrics,
		clock:            norm.clock,
		done:             make(chan struct{}),
		cmdCh:            make(chan senderCommand),
		completionSignal: make(chan struct{}, 1),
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

// Close stops the sender goroutine and closes the underlying legacy audio.FrameSource,
// or retires any unacknowledged pending TrackCompletion on a persistent sender.
// Close is idempotent.
func (s *AudioSender) Close() error {
	s.Stop()

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	if s.persistent {
		if comp, ok := s.AckCompletion(); ok && comp.Lease != nil {
			_ = comp.Lease.Consume(comp.Stream)
		}
		return nil
	}

	s.closeSourceOnce.Do(func() {
		s.closeSourceErr = s.source.Close()
	})
	return s.closeSourceErr
}

// SetStream synchronously attaches stream (with its pre-reserved lease) to a
// persistent AudioSender, atomically detaching and returning any previously active
// stream and lease. Fails with ErrCompletionPending if a prior completion has not
// been acknowledged via AckCompletion.
func (s *AudioSender) SetStream(ctx context.Context, stream *TrackStream, lease *RetirementLease) (DetachedStream, error) {
	if !s.persistent {
		return DetachedStream{}, ErrNotPersistentSender
	}
	if stream == nil {
		return DetachedStream{}, ErrNilTrackStream
	}
	if lease == nil {
		return DetachedStream{}, ErrNilRetirementLease
	}
	reply := s.sendCommand(ctx, senderCommand{
		kind:   cmdSetStream,
		stream: stream,
		lease:  lease,
	})
	return reply.detached, reply.err
}

// DetachStream synchronously detaches the active TrackStream (if any) from a
// persistent AudioSender and returns it together with its RetirementLease.
// Once DetachStream returns, no further frames from the detached stream will be written.
func (s *AudioSender) DetachStream(ctx context.Context) (DetachedStream, error) {
	reply := s.sendCommand(ctx, senderCommand{kind: cmdDetachStream})
	return reply.detached, reply.err
}

// Pause synchronously pauses frame consumption from the active TrackStream without
// detaching it or destroying its buffered position.
func (s *AudioSender) Pause(ctx context.Context) error {
	return s.sendCommand(ctx, senderCommand{kind: cmdPause}).err
}

// Resume synchronously resumes frame consumption from the active TrackStream from
// its next available frame without catch-up bursts.
func (s *AudioSender) Resume(ctx context.Context) error {
	return s.sendCommand(ctx, senderCommand{kind: cmdResume}).err
}

// CompletionReady returns a level-triggered notification channel signaled when a
// persistent AudioSender records a TrackCompletion. Returns nil on legacy senders.
func (s *AudioSender) CompletionReady() <-chan struct{} {
	return s.completionSignal
}

// PendingCompletion inspects the unacknowledged TrackCompletion without clearing
// it or transferring ownership.
func (s *AudioSender) PendingCompletion() (TrackCompletion, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingCompletion == nil {
		return TrackCompletion{}, false
	}
	return *s.pendingCompletion, true
}

// AckCompletion atomically claims and clears the pending TrackCompletion,
// transferring ownership of (Stream, Lease) to the caller.
func (s *AudioSender) AckCompletion() (TrackCompletion, bool) {
	s.mu.Lock()
	if s.pendingCompletion == nil {
		s.mu.Unlock()
		return TrackCompletion{}, false
	}
	comp := *s.pendingCompletion
	s.pendingCompletion = nil
	if s.completionSignal != nil {
		select {
		case <-s.completionSignal:
		default:
		}
	}
	s.mu.Unlock()
	return comp, true
}

func (s *AudioSender) sendCommand(ctx context.Context, cmd senderCommand) senderCmdReply {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.persistent {
		s.mu.Unlock()
		return senderCmdReply{err: ErrNotPersistentSender}
	}
	if s.closed || s.stopped {
		s.mu.Unlock()
		return senderCmdReply{err: ErrSenderClosed}
	}
	if !s.started {
		s.mu.Unlock()
		return senderCmdReply{err: ErrSenderNotStarted}
	}
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return senderCmdReply{err: err}
	}

	cmd.reply = make(chan senderCmdReply, 1)
	select {
	case s.cmdCh <- cmd:
	case <-s.done:
		return senderCmdReply{err: ErrSenderClosed}
	case <-ctx.Done():
		return senderCmdReply{err: ctx.Err()}
	}

	// Once accepted by the pacing loop, never abandon the reply so ownership of
	// any attached or detached (Stream, Lease) pair cannot be lost.
	select {
	case reply := <-cmd.reply:
		return reply
	case <-s.done:
		select {
		case reply := <-cmd.reply:
			return reply
		default:
			return senderCmdReply{err: ErrSenderClosed}
		}
	}
}

func (s *AudioSender) hasPendingCompletion() bool {
	s.mu.Lock()
	pending := s.pendingCompletion != nil
	s.mu.Unlock()
	return pending
}

func (s *AudioSender) publishCompletion(comp TrackCompletion) {
	s.mu.Lock()
	if s.pendingCompletion != nil {
		// Defensive guard: single-slot invariant guarantees SetStream refuses new streams
		// while a completion is pending, so a second completion cannot normally occur.
		s.mu.Unlock()
		if comp.Lease != nil {
			_ = comp.Lease.Consume(comp.Stream)
		}
		return
	}
	s.pendingCompletion = &comp
	if s.completionSignal != nil {
		select {
		case s.completionSignal <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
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
	var err error
	if s.persistent {
		err = s.loopPersistent(runCtx)
	} else {
		err = s.loop(runCtx)
	}

	s.mu.Lock()
	if err != nil {
		s.termErr = err
	} else if !s.stopped && parentCtx.Err() != nil {
		s.termErr = parentCtx.Err()
	}
	s.closeDone()
	s.mu.Unlock()
}

func (s *AudioSender) handleCommand(state *persistentState, cmd senderCommand) {
	switch cmd.kind {
	case cmdSetStream:
		if s.hasPendingCompletion() {
			cmd.reply <- senderCmdReply{err: ErrCompletionPending}
			return
		}
		detached := DetachedStream{
			Stream: state.activeStream,
			Lease:  state.activeLease,
		}
		state.activeStream = cmd.stream
		state.activeLease = cmd.lease
		state.pendingFrame = nil
		state.paused = false
		cmd.reply <- senderCmdReply{detached: detached}
	case cmdDetachStream:
		detached := DetachedStream{
			Stream: state.activeStream,
			Lease:  state.activeLease,
		}
		state.activeStream = nil
		state.activeLease = nil
		state.pendingFrame = nil
		state.paused = false
		cmd.reply <- senderCmdReply{detached: detached}
	case cmdPause:
		if state.activeStream != nil {
			state.paused = true
		}
		cmd.reply <- senderCmdReply{}
	case cmdResume:
		if state.activeStream != nil {
			state.paused = false
		}
		cmd.reply <- senderCmdReply{}
	default:
		cmd.reply <- senderCmdReply{}
	}
}

func (s *AudioSender) loopPersistent(runCtx context.Context) error {
	var state persistentState
	var nextTick time.Time

	defer func() {
		if state.activeLease != nil {
			_ = state.activeLease.Consume(state.activeStream)
		} else if state.activeStream != nil {
			state.activeStream.Cancel()
		}
		state.activeStream = nil
		state.activeLease = nil
		state.pendingFrame = nil
	}()

	for {
		if runCtx.Err() != nil {
			return nil
		}

		if state.activeStream == nil && !state.speaking {
			select {
			case <-runCtx.Done():
				return nil
			case cmd := <-s.cmdCh:
				s.handleCommand(&state, cmd)
				if state.activeStream != nil {
					nextTick = s.clock.Now()
				}
			}
			continue
		}

	waitLoop:
		for {
			if runCtx.Err() != nil {
				return nil
			}
			wait := nextTick.Sub(s.clock.Now())
			if wait <= 0 {
				select {
				case <-runCtx.Done():
					return nil
				case cmd := <-s.cmdCh:
					s.handleCommand(&state, cmd)
					if state.activeStream == nil && !state.speaking {
						break waitLoop
					}
					continue waitLoop
				default:
					break waitLoop
				}
			}

			timer := s.clock.NewTimer(wait)
			select {
			case <-runCtx.Done():
				timer.Stop()
				return nil
			case cmd := <-s.cmdCh:
				timer.Stop()
				s.handleCommand(&state, cmd)
				if state.activeStream == nil && !state.speaking {
					break waitLoop
				}
			case <-timer.C():
			}
		}

		if state.activeStream == nil && !state.speaking {
			continue
		}

		now := s.clock.Now()
		lateness := now.Sub(nextTick)
		if lateness < 0 {
			lateness = 0
		}
		if lateness > s.opts.ResyncThreshold {
			s.metrics.RecordResync()
			s.metrics.RecordDroppedFrame()
			nextTick = now
		}

		curEpoch, daveReady, readyErr := s.transportReady()
		if readyErr != nil {
			if exit, outErr := s.handleTransportErr(runCtx, readyErr); exit {
				return outErr
			}
			nextTick = nextTick.Add(s.opts.FrameInterval)
			continue
		}
		if curEpoch != state.transportEpoch {
			state.transportEpoch = curEpoch
			state.speaking = false
			state.silenceRem = 0
		}
		if state.activeStream == nil && !state.speaking {
			continue
		}
		if !daveReady {
			s.metrics.RecordDAVEHeld()
			nextTick = nextTick.Add(s.opts.FrameInterval)
			continue
		}

		var frame []byte
		if state.activeStream != nil && !state.paused {
			if len(state.pendingFrame) > 0 {
				frame = state.pendingFrame
				state.pendingFrame = nil
			} else {
				select {
				case pkt, ok := <-state.activeStream.Frames():
					if !ok {
						termErr := state.activeStream.Err()
						s.publishCompletion(TrackCompletion{
							Stream: state.activeStream,
							Lease:  state.activeLease,
							Err:    termErr,
						})
						if termErr != nil && !errors.Is(termErr, context.Canceled) && !errors.Is(termErr, context.DeadlineExceeded) {
							s.metrics.RecordEncodeError()
						}
						state.activeStream = nil
						state.activeLease = nil
						state.paused = false
					} else {
						frame = pkt
					}
				default:
					s.metrics.RecordUnderrun()
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
			}
		}

		if len(frame) > 0 {
			if !state.speaking {
				s.notifyBeforeTransportSend("speak_on")
				if err := s.sendSpeaking(runCtx, state.transportEpoch, disgovoice.SpeakingFlagMicrophone); err != nil {
					if isTransportHandoffErr(err) {
						state.resetTransportState()
						state.pendingFrame = frame
						nextTick = nextTick.Add(s.opts.FrameInterval)
						continue
					}
					if exit, outErr := s.handleTransportErr(runCtx, err); exit {
						return outErr
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				state.speaking = true
			}
			state.silenceRem = s.opts.SilenceTrailFrames

			s.notifyBeforeTransportSend("write_opus")
			if err := s.sendOpus(runCtx, state.transportEpoch, frame); err != nil {
				if isTransportHandoffErr(err) {
					state.resetTransportState()
					if !errors.Is(err, errTransportDetachInterrupted) {
						state.pendingFrame = frame
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				if exit, outErr := s.handleTransportErr(runCtx, err); exit {
					return outErr
				}
			} else {
				s.metrics.RecordFrameSent(lateness)
			}
		} else if state.speaking {
			if state.silenceRem > 0 {
				s.notifyBeforeTransportSend("write_silence")
				if err := s.sendOpus(runCtx, state.transportEpoch, discordSilenceFrame()); err != nil {
					if isTransportHandoffErr(err) {
						state.resetTransportState()
						nextTick = nextTick.Add(s.opts.FrameInterval)
						continue
					}
					if exit, outErr := s.handleTransportErr(runCtx, err); exit {
						return outErr
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				s.metrics.RecordSilenceFrame()
				state.silenceRem--
			}
			if state.silenceRem == 0 {
				s.notifyBeforeTransportSend("speak_off")
				if err := s.sendSpeaking(runCtx, state.transportEpoch, disgovoice.SpeakingFlagNone); err != nil {
					if isTransportHandoffErr(err) {
						state.resetTransportState()
						nextTick = nextTick.Add(s.opts.FrameInterval)
						continue
					}
					if exit, outErr := s.handleTransportErr(runCtx, err); exit {
						return outErr
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				state.speaking = false
			}
		}

		nextTick = nextTick.Add(s.opts.FrameInterval)
	}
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

		_, daveReady, readyErr := s.transportReady()
		if readyErr != nil {
			if exit, outErr := s.handleTransportErr(runCtx, readyErr); exit {
				return outErr
			}
			nextTick = nextTick.Add(s.opts.FrameInterval)
			continue
		}
		if !daveReady {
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
				if err := s.sendSpeaking(runCtx, 0, disgovoice.SpeakingFlagMicrophone); err != nil {
					if exit, outErr := s.handleTransportErr(runCtx, err); exit {
						return outErr
					}
					nextTick = nextTick.Add(s.opts.FrameInterval)
					continue
				}
				speaking = true
			}
			silenceRemaining = s.opts.SilenceTrailFrames

			if err := s.sendOpus(runCtx, 0, frame); err != nil {
				if exit, outErr := s.handleTransportErr(runCtx, err); exit {
					return outErr
				}
			} else {
				s.metrics.RecordFrameSent(lateness)
			}
		} else {
			if speaking {
				if silenceRemaining > 0 {
					if err := s.sendOpus(runCtx, 0, discordSilenceFrame()); err != nil {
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
					if err := s.sendSpeaking(runCtx, 0, disgovoice.SpeakingFlagNone); err != nil {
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

func (st *persistentState) resetTransportState() {
	st.transportEpoch = 0
	st.speaking = false
	st.silenceRem = 0
}

func (s *AudioSender) notifyBeforeTransportSend(op string) {
	if s.opts.beforeTransportSend != nil {
		s.opts.beforeTransportSend(op)
	}
}

func (s *AudioSender) transportReady() (uint64, bool, error) {
	if et, ok := s.transport.(epochTransport); ok {
		return et.DAVEReadyEpoch()
	}
	return 0, s.transport.DAVEReady(), nil
}

func (s *AudioSender) sendSpeaking(runCtx context.Context, expectedEpoch uint64, flags disgovoice.SpeakingFlags) error {
	ctx, cancel := context.WithTimeout(runCtx, s.opts.SpeakTimeout)
	defer cancel()
	if et, ok := s.transport.(epochTransport); ok {
		return et.SetSpeakingEpoch(ctx, expectedEpoch, flags)
	}
	return s.transport.SetSpeaking(ctx, flags)
}

func (s *AudioSender) sendOpus(runCtx context.Context, expectedEpoch uint64, frame []byte) error {
	ctx, cancel := context.WithTimeout(runCtx, s.opts.WriteTimeout)
	defer cancel()
	if et, ok := s.transport.(epochTransport); ok {
		return et.WriteOpusEpoch(ctx, expectedEpoch, frame)
	}
	return s.transport.WriteOpus(ctx, frame)
}

func isTransportHandoffErr(err error) bool {
	return errors.Is(err, ErrTransportDetached) || errors.Is(err, ErrTransportEpochMismatch)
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
