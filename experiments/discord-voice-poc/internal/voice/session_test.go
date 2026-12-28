package voice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
)

type fakeVoiceConn struct {
	id      int
	guildID snowflake.ID

	daveReady        atomic.Bool
	closed           atomic.Bool
	writesAfterClose atomic.Int64
	expectAck        bool
	stillRegistered  atomic.Bool

	mu         sync.Mutex
	channelID  *snowflake.ID
	openCount  int
	closeCount int
	writes     int
	frames     [][]byte
	speaking   []disgovoice.SpeakingFlags
	openFn     func(ctx context.Context, ch snowflake.ID) error
	writeFn    func(ctx context.Context, frame []byte) error
	closeFn    func(ctx context.Context)
	writeCh    chan struct{}
}

func newFakeVoiceConn(id int, guildID snowflake.ID) *fakeVoiceConn {
	c := &fakeVoiceConn{
		id:      id,
		guildID: guildID,
		writeCh: make(chan struct{}, 256),
	}
	c.daveReady.Store(true)
	return c
}

func (c *fakeVoiceConn) SetDAVEReady(ready bool) {
	c.daveReady.Store(ready)
}

func (c *fakeVoiceConn) DAVEReady() bool {
	return c.daveReady.Load()
}

func (c *fakeVoiceConn) SetSpeaking(_ context.Context, flags disgovoice.SpeakingFlags) error {
	c.mu.Lock()
	c.speaking = append(c.speaking, flags)
	c.mu.Unlock()
	return nil
}

func (c *fakeVoiceConn) WriteOpus(ctx context.Context, frame []byte) error {
	if c.closed.Load() {
		c.writesAfterClose.Add(1)
		return net.ErrClosed
	}

	c.mu.Lock()
	fn := c.writeFn
	c.mu.Unlock()

	if fn != nil {
		if err := fn(ctx, frame); err != nil {
			return err
		}
	}

	if c.closed.Load() {
		c.writesAfterClose.Add(1)
		return net.ErrClosed
	}

	c.mu.Lock()
	c.writes++
	c.frames = append(c.frames, bytes.Clone(frame))
	c.mu.Unlock()

	select {
	case c.writeCh <- struct{}{}:
	default:
	}
	return nil
}

func (c *fakeVoiceConn) Open(ctx context.Context, channelID snowflake.ID, _, _ bool) error {
	c.mu.Lock()
	c.openCount++
	fn := c.openFn
	c.mu.Unlock()

	if fn != nil {
		if err := fn(ctx, channelID); err != nil {
			return err
		}
	}

	c.mu.Lock()
	ch := channelID
	c.channelID = &ch
	c.mu.Unlock()
	return nil
}

func (c *fakeVoiceConn) Close(ctx context.Context) {
	c.closed.Store(true)
	c.mu.Lock()
	c.closeCount++
	c.channelID = nil
	fn := c.closeFn
	c.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}

func (c *fakeVoiceConn) ChannelID() *snowflake.ID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.channelID == nil {
		return nil
	}
	ch := *c.channelID
	return &ch
}

func (c *fakeVoiceConn) expectsDisconnectAck() bool {
	return c.expectAck
}

func (c *fakeVoiceConn) removedFromManager() bool {
	return !c.stillRegistered.Load()
}

func (c *fakeVoiceConn) WriteCount() int {
	c.mu.Lock()
	n := c.writes
	c.mu.Unlock()
	return n
}

func (c *fakeVoiceConn) OpenCount() int {
	c.mu.Lock()
	n := c.openCount
	c.mu.Unlock()
	return n
}

func (c *fakeVoiceConn) CloseCount() int {
	c.mu.Lock()
	n := c.closeCount
	c.mu.Unlock()
	return n
}

func (c *fakeVoiceConn) OpusFrames() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.frames))
	for i, f := range c.frames {
		out[i] = bytes.Clone(f)
	}
	return out
}

func (c *fakeVoiceConn) SpeakingHistory() []disgovoice.SpeakingFlags {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]disgovoice.SpeakingFlags(nil), c.speaking...)
}

func (c *fakeVoiceConn) WaitWrites(t *testing.T, target int, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		if c.WriteCount() >= target {
			return
		}
		select {
		case <-c.writeCh:
		case <-timer.C:
			t.Fatalf("conn %d timed out waiting for %d writes (got %d)", c.id, target, c.WriteCount())
		}
	}
}

type fakeConnHub struct {
	mu      sync.Mutex
	nextID  int
	conns   map[snowflake.ID][]*fakeVoiceConn
	onCreat func(c *fakeVoiceConn)
}

func newFakeConnHub() *fakeConnHub {
	return &fakeConnHub{conns: make(map[snowflake.ID][]*fakeVoiceConn)}
}

func (h *fakeConnHub) Factory() ConnFactory {
	return func(guildID snowflake.ID) (VoiceConn, error) {
		h.mu.Lock()
		h.nextID++
		c := newFakeVoiceConn(h.nextID, guildID)
		if h.onCreat != nil {
			h.onCreat(c)
		}
		h.conns[guildID] = append(h.conns[guildID], c)
		h.mu.Unlock()
		return c, nil
	}
}

func (h *fakeConnHub) Conns(guildID snowflake.ID) []*fakeVoiceConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*fakeVoiceConn(nil), h.conns[guildID]...)
}

func (h *fakeConnHub) AssertZeroWritesAfterClose(t *testing.T) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for gid, list := range h.conns {
		for _, c := range list {
			if n := c.writesAfterClose.Load(); n > 0 {
				t.Fatalf("guild %s conn %d had %d WriteOpus calls after Close()", gid, c.id, n)
			}
		}
	}
}

type closeErrSource struct {
	*audio.ToneSource
	closeErr error
}

func (s *closeErrSource) Close() error {
	_ = s.ToneSource.Close()
	return s.closeErr
}

func TestSessionValidationAndIllegalTransitions(t *testing.T) {
	hub := newFakeConnHub()
	if _, err := NewGuildSession(0, hub.Factory(), SessionOptions{}); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("expected ErrInvalidGuildID, got %v", err)
	}
	if _, err := NewGuildSession(1, nil, SessionOptions{}); !errors.Is(err, ErrNilConnFactory) {
		t.Fatalf("expected ErrNilConnFactory, got %v", err)
	}
	if _, err := NewGuildSession(1, hub.Factory(), SessionOptions{MoveStrategy: "bogus"}); !errors.Is(err, ErrUnsupportedMoveStrategy) {
		t.Fatalf("expected ErrUnsupportedMoveStrategy, got %v", err)
	}
	if _, err := NewGuildSession(1, hub.Factory(), SessionOptions{CloseTimeout: -time.Second}); err == nil {
		t.Fatalf("expected negative CloseTimeout error")
	}

	sess, err := NewGuildSession(100, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	if sess.State() != StateIdle {
		t.Fatalf("initial state = %s, want idle", sess.State())
	}

	if err := sess.Join(context.Background(), 0); !errors.Is(err, ErrInvalidChannelID) {
		t.Fatalf("Join(0) expected ErrInvalidChannelID, got %v", err)
	}
	if err := sess.Move(context.Background(), 0); !errors.Is(err, ErrInvalidChannelID) {
		t.Fatalf("Move(0) expected ErrInvalidChannelID, got %v", err)
	}
	if err := sess.Pause(); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Pause from Idle expected ErrNotConnected, got %v", err)
	}
	if err := sess.Resume(); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Resume from Idle expected ErrNotConnected, got %v", err)
	}
	if err := sess.Skip(550); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Skip from Idle expected ErrNotConnected, got %v", err)
	}
	if err := sess.Move(context.Background(), 200); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Move from Idle expected ErrNotConnected, got %v", err)
	}

	// Connecting guard rejects concurrent Join/Move with ErrOperationInProgress.
	openEntered := make(chan struct{})
	releaseOpen := make(chan struct{})
	hub.mu.Lock()
	hub.onCreat = func(c *fakeVoiceConn) {
		c.openFn = func(ctx context.Context, _ snowflake.ID) error {
			select {
			case <-openEntered:
			default:
				close(openEntered)
			}
			select {
			case <-releaseOpen:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	hub.mu.Unlock()

	joinDone := make(chan error, 1)
	go func() {
		joinDone <- sess.Join(context.Background(), 200)
	}()
	<-openEntered

	if err := sess.Join(context.Background(), 200); !errors.Is(err, ErrOperationInProgress) {
		t.Fatalf("concurrent Join expected ErrOperationInProgress, got %v", err)
	}
	if err := sess.Move(context.Background(), 201); !errors.Is(err, ErrOperationInProgress) {
		t.Fatalf("concurrent Move expected ErrOperationInProgress, got %v", err)
	}
	close(releaseOpen)
	if err := <-joinDone; err != nil {
		t.Fatalf("Join failed: %v", err)
	}

	// Join to different channel while connected rejects with ErrAlreadyConnected.
	if err := sess.Join(context.Background(), 201); !errors.Is(err, ErrAlreadyConnected) {
		t.Fatalf("Join to other channel expected ErrAlreadyConnected, got %v", err)
	}

	// Close transitions to Closed and rejects all subsequent operations.
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("idempotent Close error: %v", err)
	}
	if sess.State() != StateClosed {
		t.Fatalf("state = %s, want closed", sess.State())
	}
	for name, opErr := range map[string]error{
		"Join":   sess.Join(context.Background(), 200),
		"Move":   sess.Move(context.Background(), 201),
		"Pause":  sess.Pause(),
		"Resume": sess.Resume(),
		"Skip":   sess.Skip(500),
		"Leave":  sess.Leave(context.Background()),
	} {
		if !errors.Is(opErr, ErrSessionClosed) {
			t.Fatalf("%s after Close expected ErrSessionClosed, got %v", name, opErr)
		}
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionJoinSuccessFailureAndCancellation(t *testing.T) {
	t.Run("open failure closes conn and reverts to Idle", func(t *testing.T) {
		hub := newFakeConnHub()
		errDial := errors.New("voice dial failed")
		hub.onCreat = func(c *fakeVoiceConn) {
			c.openFn = func(context.Context, snowflake.ID) error { return errDial }
		}

		sess, err := NewGuildSession(1, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()
		if err := sess.Join(context.Background(), 10); !errors.Is(err, errDial) {
			t.Fatalf("Join expected %v, got %v", errDial, err)
		}
		if sess.State() != StateIdle {
			t.Fatalf("state = %s, want idle", sess.State())
		}
		conns := hub.Conns(1)
		if len(conns) != 1 || conns[0].CloseCount() != 1 || conns[0].WriteCount() != 0 {
			t.Fatalf("failed conn cleanup invalid: %+v", conns)
		}
	})

	t.Run("canceled Join context cancels Open and reverts state", func(t *testing.T) {
		hub := newFakeConnHub()
		openStarted := make(chan struct{})
		hub.onCreat = func(c *fakeVoiceConn) {
			c.openFn = func(ctx context.Context, _ snowflake.ID) error {
				close(openStarted)
				<-ctx.Done()
				return ctx.Err()
			}
		}

		sess, err := NewGuildSession(2, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- sess.Join(ctx, 20) }()
		<-openStarted
		cancel()

		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Join expected context.Canceled, got %v", err)
		}
		if sess.State() != StateIdle {
			t.Fatalf("state = %s, want idle", sess.State())
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("Leave interrupts in-flight Open cleanly", func(t *testing.T) {
		hub := newFakeConnHub()
		openStarted := make(chan struct{})
		hub.onCreat = func(c *fakeVoiceConn) {
			c.openFn = func(ctx context.Context, _ snowflake.ID) error {
				close(openStarted)
				<-ctx.Done()
				return ctx.Err()
			}
		}

		sess, err := NewGuildSession(3, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()
		joinErr := make(chan error, 1)
		go func() { joinErr <- sess.Join(context.Background(), 30) }()
		<-openStarted

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave during Open error: %v", err)
		}
		if err := <-joinErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("preempted Join expected context.Canceled, got %v", err)
		}
		if sess.State() != StateIdle {
			t.Fatalf("state = %s, want idle", sess.State())
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

func TestSessionPauseResumeSkipAndDuplicates(t *testing.T) {
	hub := newFakeConnHub()
	sess, err := NewGuildSession(10, hub.Factory(), SessionOptions{
		Tone: audio.ToneOptions{FrequencyHz: 440},
	})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Idempotent Leave on Idle.
	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("Leave on Idle error: %v", err)
	}

	if err := sess.Join(context.Background(), 1001); err != nil {
		t.Fatalf("Join error: %v", err)
	}
	// Duplicate Join same channel is idempotent.
	if err := sess.Join(context.Background(), 1001); err != nil {
		t.Fatalf("duplicate Join error: %v", err)
	}
	// Duplicate Move same channel is idempotent.
	if err := sess.Move(context.Background(), 1001); err != nil {
		t.Fatalf("duplicate Move error: %v", err)
	}

	conns := hub.Conns(10)
	if len(conns) != 1 {
		t.Fatalf("conn count = %d, want 1", len(conns))
	}
	conns[0].WaitWrites(t, 2, 2*time.Second)

	if err := sess.Skip(550); err != nil {
		t.Fatalf("Skip error: %v", err)
	}
	if err := sess.Skip(5); err == nil {
		t.Fatalf("expected invalid frequency error on Skip(5)")
	}
	if snap := sess.Snapshot(); snap.FrequencyHz != 550 {
		t.Fatalf("FrequencyHz = %v, want 550", snap.FrequencyHz)
	}

	if err := sess.Pause(); err != nil {
		t.Fatalf("Pause error: %v", err)
	}
	if err := sess.Pause(); err != nil {
		t.Fatalf("idempotent Pause error: %v", err)
	}
	if sess.State() != StatePaused {
		t.Fatalf("state = %s, want paused", sess.State())
	}

	if err := sess.Resume(); err != nil {
		t.Fatalf("Resume error: %v", err)
	}
	if err := sess.Resume(); err != nil {
		t.Fatalf("idempotent Resume error: %v", err)
	}
	if sess.State() != StatePlaying {
		t.Fatalf("state = %s, want playing", sess.State())
	}
	if len(hub.Conns(10)) != 1 {
		t.Fatalf("Skip/Pause/Resume must not recreate VoiceConn")
	}

	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("Leave error: %v", err)
	}
	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("idempotent Leave error: %v", err)
	}
	if sess.State() != StateIdle {
		t.Fatalf("state = %s, want idle", sess.State())
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionMoveRejoinAndRejectInPlace(t *testing.T) {
	t.Run("rejoin move preserves frequency and pause state with strict teardown order", func(t *testing.T) {
		hub := newFakeConnHub()
		sess, err := NewGuildSession(20, hub.Factory(), SessionOptions{
			MoveStrategy: config.MoveStrategyRejoin,
			Tone:         audio.ToneOptions{FrequencyHz: 440},
		})
		if err != nil {
			t.Fatalf("NewGuildSession error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 2001); err != nil {
			t.Fatalf("Join error: %v", err)
		}
		conns := hub.Conns(20)
		conns[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Skip(550); err != nil {
			t.Fatalf("Skip error: %v", err)
		}
		if err := sess.Move(context.Background(), 2002); err != nil {
			t.Fatalf("Move while playing error: %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StatePlaying || snap.ChannelID != 2002 || snap.FrequencyHz != 550 {
			t.Fatalf("unexpected snapshot after Move: %+v", snap)
		}

		conns = hub.Conns(20)
		if len(conns) != 2 || conns[0].CloseCount() != 1 {
			t.Fatalf("expected old conn closed and new conn opened, conns=%d close0=%d", len(conns), conns[0].CloseCount())
		}
		conns[1].WaitWrites(t, 2, 2*time.Second)

		// Move while Paused must preserve StatePaused and FrequencyHz.
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause error: %v", err)
		}
		if err := sess.Move(context.Background(), 2003); err != nil {
			t.Fatalf("Move while paused error: %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StatePaused || snap.ChannelID != 2003 || snap.FrequencyHz != 550 {
			t.Fatalf("unexpected paused snapshot after Move: %+v", snap)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("MoveStrategyInPlace is explicitly rejected", func(t *testing.T) {
		hub := newFakeConnHub()
		sess, err := NewGuildSession(21, hub.Factory(), SessionOptions{
			MoveStrategy: config.MoveStrategyInPlace,
		})
		if err != nil {
			t.Fatalf("NewGuildSession error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 2101); err != nil {
			t.Fatalf("Join error: %v", err)
		}
		if err := sess.Move(context.Background(), 2102); !errors.Is(err, ErrUnsupportedMoveStrategy) {
			t.Fatalf("Move with MoveStrategyInPlace expected ErrUnsupportedMoveStrategy, got %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StatePlaying || snap.ChannelID != 2101 {
			t.Fatalf("rejected Move must leave active session intact: %+v", snap)
		}
	})
}

func TestSessionExternalDisconnectAndRecovery(t *testing.T) {
	hub := newFakeConnHub()
	sess, err := NewGuildSession(30, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 3001); err != nil {
		t.Fatalf("Join error: %v", err)
	}
	conns := hub.Conns(30)
	conns[0].WaitWrites(t, 2, 2*time.Second)

	// External disconnect (channel_id = nil) is idempotent and transitions to Disconnected.
	sess.OnVoiceStateUpdate(nil)
	sess.OnVoiceStateUpdate(nil)

	snap := sess.Snapshot()
	if snap.State != StateDisconnected || snap.ChannelID != 0 || !errors.Is(snap.LastErr, ErrExternalDisconnect) {
		t.Fatalf("unexpected snapshot after external disconnect: %+v", snap)
	}
	if conns[0].CloseCount() != 1 {
		t.Fatalf("expected old conn closed once, got %d", conns[0].CloseCount())
	}

	// Explicit Join after external disconnect recovers cleanly with a new VoiceConn.
	if err := sess.Join(context.Background(), 3002); err != nil {
		t.Fatalf("re-Join after external disconnect failed: %v", err)
	}
	conns = hub.Conns(30)
	if len(conns) != 2 {
		t.Fatalf("expected 2 conns after rejoin, got %d", len(conns))
	}
	conns[1].WaitWrites(t, 2, 2*time.Second)
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionTerminalSenderError(t *testing.T) {
	hub := newFakeConnHub()
	var failOnce sync.Once
	hub.onCreat = func(c *fakeVoiceConn) {
		if c.id == 1 {
			c.writeFn = func(context.Context, []byte) error {
				var err error
				failOnce.Do(func() {
					err = disgovoice.ErrGatewayNotConnected
				})
				return err
			}
		}
	}

	sess, err := NewGuildSession(40, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	watcherExited := make(chan struct{})
	var exitOnce sync.Once
	sess.mu.Lock()
	sess.onWatcherExit = func() {
		exitOnce.Do(func() { close(watcherExited) })
	}
	sess.mu.Unlock()

	if err := sess.Join(context.Background(), 4001); err != nil {
		t.Fatalf("Join error: %v", err)
	}

	waitChan(t, watcherExited, "terminal sender watcher exit")

	snap := sess.Snapshot()
	if snap.State != StateDisconnected || !errors.Is(snap.LastErr, disgovoice.ErrGatewayNotConnected) {
		t.Fatalf("expected Disconnected with ErrGatewayNotConnected, got %+v", snap)
	}
	if conns := hub.Conns(40); conns[0].CloseCount() != 1 {
		t.Fatalf("expected conn closed after terminal sender error, got %d", conns[0].CloseCount())
	}

	// Re-Join must work cleanly after terminal sender exit.
	if err := sess.Join(context.Background(), 4002); err != nil {
		t.Fatalf("re-Join after terminal sender error failed: %v", err)
	}
	hub.Conns(40)[1].WaitWrites(t, 2, 2*time.Second)
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionFiniteSourceEOF(t *testing.T) {
	hub := newFakeConnHub()
	sess, err := NewGuildSession(50, hub.Factory(), SessionOptions{
		Tone: audio.ToneOptions{MaxFrames: 3},
	})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 5001); err != nil {
		t.Fatalf("Join error: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if snap := sess.Snapshot(); snap.State == StatePaused && snap.SourceEOF && snap.Stats.SilenceFramesSent == DefaultSilenceTrailFrames {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	snap := sess.Snapshot()
	if snap.State != StatePaused || !snap.SourceEOF || snap.LastErr != nil || snap.ChannelID != 5001 {
		t.Fatalf("expected StatePaused with SourceEOF=true and retained channel, got %+v", snap)
	}
	if snap.Stats.FramesSent != 3 || snap.Stats.SilenceFramesSent != 5 {
		t.Fatalf("expected 3 active + 5 silence frames before EOF pause, got %+v", snap.Stats)
	}

	conns := hub.Conns(50)
	if conns[0].CloseCount() != 0 || conns[0].ChannelID() == nil {
		t.Fatalf("VoiceConn must stay open on finite-source EOF")
	}

	if err := sess.Resume(); !errors.Is(err, ErrSourceExhausted) {
		t.Fatalf("Resume after EOF expected ErrSourceExhausted, got %v", err)
	}
	if err := sess.Skip(660); !errors.Is(err, ErrSourceExhausted) {
		t.Fatalf("Skip after EOF expected ErrSourceExhausted, got %v", err)
	}

	// Explicit Leave still tears down the retained VoiceConn cleanly.
	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("Leave after EOF error: %v", err)
	}
	if conns[0].CloseCount() != 1 || sess.State() != StateIdle {
		t.Fatalf("expected retained conn closed and StateIdle after Leave")
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionStaleSenderWatcherProtection(t *testing.T) {
	hub := newFakeConnHub()
	var failConn2 atomic.Bool
	var connSeq atomic.Int32
	hub.onCreat = func(c *fakeVoiceConn) {
		if connSeq.Add(1) == 2 {
			c.writeFn = func(context.Context, []byte) error {
				if failConn2.Load() {
					return disgovoice.ErrGatewayNotConnected
				}
				return nil
			}
		}
	}

	sess, err := NewGuildSession(60, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 6001); err != nil {
		t.Fatalf("Join error: %v", err)
	}
	hub.Conns(60)[0].WaitWrites(t, 2, 2*time.Second)

	sess.mu.Lock()
	oldTransport := sess.transport
	oldSender := sess.sender
	oldRetirer := sess.retirer
	oldCtrl := sess.controller
	oldPipeGen := sess.pipeGen
	oldWatchDone := sess.watchDone
	sess.mu.Unlock()

	if err := sess.Move(context.Background(), 6002); err != nil {
		t.Fatalf("Move error: %v", err)
	}

	sess.mu.Lock()
	if sess.transport != oldTransport || sess.sender != oldSender || sess.retirer != oldRetirer || sess.controller != oldCtrl || sess.pipeGen != oldPipeGen {
		sess.mu.Unlock()
		t.Fatalf("Move recreated persistent pipeline unexpectedly")
	}
	sess.mu.Unlock()

	// Induce terminal sender failure on conn2 and recover with a fresh Join (new pipeGen/sender).
	failConn2.Store(true)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sess.State() != StateDisconnected {
		time.Sleep(5 * time.Millisecond)
	}
	if sess.State() != StateDisconnected {
		t.Fatalf("expected StateDisconnected after terminal sender error, got %s", sess.State())
	}

	if err := sess.Join(context.Background(), 6003); err != nil {
		t.Fatalf("recovery Join error: %v", err)
	}
	hub.Conns(60)[2].WaitWrites(t, 2, 2*time.Second)

	// Directly invoke stale watcher callback from oldSender/oldPipeGen; must be ignored.
	sess.onSenderExited(oldSender, oldPipeGen, net.ErrClosed, oldWatchDone)

	snap := sess.Snapshot()
	if snap.State != StatePlaying || snap.ChannelID != 6003 || snap.LastErr != nil {
		t.Fatalf("stale watcher callback affected newer sender: %+v", snap)
	}
	if conns := hub.Conns(60); conns[2].CloseCount() != 0 {
		t.Fatalf("stale watcher callback closed active VoiceConn")
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionDAVEGatewayAndVoiceServerEvents(t *testing.T) {
	hub := newFakeConnHub()
	sess, err := NewGuildSession(70, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 7001); err != nil {
		t.Fatalf("Join error: %v", err)
	}
	conn := hub.Conns(70)[0]
	conn.WaitWrites(t, 2, 2*time.Second)

	conn.SetDAVEReady(false)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && sess.Stats().DAVEHeldTicks == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if sess.Stats().DAVEHeldTicks == 0 {
		t.Fatalf("expected DAVEHeldTicks > 0 while unready")
	}
	conn.SetDAVEReady(true)

	sess.OnGatewayReconnect(true)
	sess.OnGatewayReconnect(false)
	sess.OnVoiceServerUpdate("us-east-1.discord.media")

	snap := sess.Snapshot()
	if snap.State != StatePlaying ||
		snap.GatewayReconnects != 2 ||
		snap.GatewayResumes != 1 ||
		snap.VoiceServerUpdates != 1 ||
		snap.VoiceServerEndpoint != "us-east-1.discord.media" {
		t.Fatalf("unexpected event tracking snapshot: %+v", snap)
	}
	if conn.CloseCount() != 0 {
		t.Fatalf("gateway/voice-server/DAVE events must not tear down healthy connection")
	}
}

func TestDisGoConnFactoryValidation(t *testing.T) {
	if _, err := NewDisGoConnFactory(nil, 0); !errors.Is(err, ErrNilVoiceManager) {
		t.Fatalf("expected ErrNilVoiceManager, got %v", err)
	}
	// Passing a dummy non-nil interface is verified in build; negative writeTimeout checked before use.
	var mgr disgovoice.Manager = disgovoice.NewManager(func(context.Context, snowflake.ID, *snowflake.ID, bool, bool) error {
		return nil
	}, 123)
	if _, err := NewDisGoConnFactory(mgr, -time.Millisecond); err == nil {
		t.Fatalf("expected negative writeTimeout error")
	}
	factory, err := NewDisGoConnFactory(mgr, 0)
	if err != nil {
		t.Fatalf("NewDisGoConnFactory error: %v", err)
	}
	vc, err := factory(999)
	if err != nil || vc == nil {
		t.Fatalf("factory(999) = (%v, %v), want non-nil VoiceConn", vc, err)
	}
}

type hookedSource struct {
	SessionSource
	nextFn     func() ([]byte, error)
	onClose    func() error
	closeCount atomic.Int32
}

func (s *hookedSource) NextFrame() ([]byte, error) {
	if s.nextFn != nil {
		return s.nextFn()
	}
	return s.SessionSource.NextFrame()
}

func (s *hookedSource) Close() error {
	s.closeCount.Add(1)
	var err error
	if s.onClose != nil {
		err = s.onClose()
	}
	if s.SessionSource != nil {
		if baseErr := s.SessionSource.Close(); err == nil {
			err = baseErr
		}
	}
	return err
}

func waitChan(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func assertPending[T any](t *testing.T, ch <-chan T, label string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("%s completed unexpectedly early with %v", label, v)
	default:
	}
}

func TestSessionTeardownWaitsForWatcherBeforeClosingResources(t *testing.T) {
	t.Run("Close", func(t *testing.T) {
		hub := newFakeConnHub()
		var orderMu sync.Mutex
		var order []string
		record := func(step string) {
			orderMu.Lock()
			order = append(order, step)
			orderMu.Unlock()
		}

		var sourceClosed atomic.Bool
		var connClosed atomic.Bool
		opts := SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				return &hookedSource{
					SessionSource: base,
					onClose: func() error {
						sourceClosed.Store(true)
						record("source")
						return nil
					},
				}, nil
			},
		}

		var firstConn atomic.Pointer[fakeVoiceConn]
		hub.onCreat = func(c *fakeVoiceConn) {
			if firstConn.CompareAndSwap(nil, c) {
				c.closeFn = func(context.Context) {
					connClosed.Store(true)
					record("conn")
				}
			}
		}

		sess, err := NewGuildSession(100, hub.Factory(), opts)
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		watcherEntered := make(chan struct{})
		releaseWatcher := make(chan struct{})
		var watcherCount atomic.Int32
		sess.mu.Lock()
		sess.onWatcherExit = func() {
			if watcherCount.Add(1) == 1 {
				close(watcherEntered)
				<-releaseWatcher
				record("watcher")
			}
		}
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 200); err != nil {
			t.Fatalf("Join: %v", err)
		}
		c1 := hub.Conns(100)[0]
		c1.WaitWrites(t, 2, time.Second)

		triggerErr := make(chan error, 1)
		go func() {
			triggerErr <- sess.Close(context.Background())
		}()

		waitChan(t, watcherEntered, "Close watcherEntered")
		if connClosed.Load() {
			close(releaseWatcher)
			t.Fatalf("Close closed conn before watcher exited")
		}
		assertPending(t, triggerErr, "Close triggerErr")

		close(releaseWatcher)
		if err := <-triggerErr; err != nil {
			t.Fatalf("Close error: %v", err)
		}

		orderMu.Lock()
		got := append([]string(nil), order...)
		orderMu.Unlock()
		if len(got) != 3 || !sourceClosed.Load() || !connClosed.Load() || got[len(got)-1] != "conn" {
			t.Fatalf("Close teardown order = %v, want source and watcher before conn", got)
		}
		if c1.CloseCount() != 1 {
			t.Fatalf("Close conn1 CloseCount = %d, want 1", c1.CloseCount())
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	runTempTeardown := func(t *testing.T, action string, trigger func(s *GuildSession) error) {
		t.Helper()
		hub := newFakeConnHub()
		var orderMu sync.Mutex
		var order []string
		record := func(step string) {
			orderMu.Lock()
			order = append(order, step)
			orderMu.Unlock()
		}

		var sourceClosed atomic.Bool
		var connClosed atomic.Bool
		srcClosing := make(chan struct{})
		allowSrcClose := make(chan struct{})
		opts := SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				return &hookedSource{
					SessionSource: base,
					onClose: func() error {
						close(srcClosing)
						<-allowSrcClose
						sourceClosed.Store(true)
						record("source")
						return nil
					},
				}, nil
			},
		}

		var firstConn atomic.Pointer[fakeVoiceConn]
		hub.onCreat = func(c *fakeVoiceConn) {
			if firstConn.CompareAndSwap(nil, c) {
				c.closeFn = func(context.Context) {
					connClosed.Store(true)
					record("conn")
				}
			}
		}

		sess, err := NewGuildSession(100, hub.Factory(), opts)
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		var watcherExited atomic.Bool
		sess.mu.Lock()
		sess.onWatcherExit = func() {
			watcherExited.Store(true)
		}
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 200); err != nil {
			t.Fatalf("Join: %v", err)
		}
		c1 := hub.Conns(100)[0]
		c1.WaitWrites(t, 2, time.Second)

		triggerErr := make(chan error, 1)
		go func() {
			triggerErr <- trigger(sess)
		}()

		waitChan(t, srcClosing, action+" srcClosing")
		if connClosed.Load() {
			close(allowSrcClose)
			t.Fatalf("%s closed conn before source retirement completed", action)
		}
		assertPending(t, triggerErr, action+" triggerErr")

		close(allowSrcClose)
		if err := <-triggerErr; err != nil {
			t.Fatalf("%s error: %v", action, err)
		}
		if watcherExited.Load() {
			t.Fatalf("%s unexpectedly exited persistent sender watcher", action)
		}

		orderMu.Lock()
		got := append([]string(nil), order...)
		orderMu.Unlock()
		if len(got) != 2 || got[0] != "source" || got[1] != "conn" {
			t.Fatalf("%s teardown order = %v, want [source conn]", action, got)
		}
		if c1.CloseCount() != 1 {
			t.Fatalf("%s conn1 CloseCount = %d, want 1", action, c1.CloseCount())
		}
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("cleanup Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	}

	t.Run("Leave", func(t *testing.T) {
		runTempTeardown(t, "Leave", func(s *GuildSession) error { return s.Leave(context.Background()) })
	})
	t.Run("ExternalDisconnect", func(t *testing.T) {
		runTempTeardown(t, "ExternalDisconnect", func(s *GuildSession) error {
			s.OnVoiceStateUpdate(nil)
			return nil
		})
	})

	t.Run("Move", func(t *testing.T) {
		hub := newFakeConnHub()
		var sourceClosed atomic.Bool
		opts := SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				return &hookedSource{
					SessionSource: base,
					onClose: func() error {
						sourceClosed.Store(true)
						return nil
					},
				}, nil
			},
		}
		sess, err := NewGuildSession(100, hub.Factory(), opts)
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		var watcherExited atomic.Bool
		sess.mu.Lock()
		sess.onWatcherExit = func() {
			watcherExited.Store(true)
		}
		sess.mu.Unlock()
		if err := sess.Join(context.Background(), 200); err != nil {
			t.Fatalf("Join: %v", err)
		}
		c1 := hub.Conns(100)[0]
		c1.WaitWrites(t, 2, time.Second)
		if err := sess.Move(context.Background(), 300); err != nil {
			t.Fatalf("Move: %v", err)
		}
		if sourceClosed.Load() || watcherExited.Load() {
			t.Fatalf("Move unexpectedly closed source (%v) or exited watcher (%v)", sourceClosed.Load(), watcherExited.Load())
		}
		if c1.CloseCount() != 1 {
			t.Fatalf("Move old conn CloseCount = %d, want 1", c1.CloseCount())
		}
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("cleanup Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

func TestSessionLeaveFollowedImmediatelyByJoin(t *testing.T) {
	hub := newFakeConnHub()
	leaveClosingStarted := make(chan struct{})
	allowLeaveClose := make(chan struct{})
	var conn1Closed atomic.Bool
	var conn2OpenedBeforeConn1Done atomic.Bool

	var connSeq atomic.Int32
	hub.onCreat = func(c *fakeVoiceConn) {
		n := connSeq.Add(1)
		if n == 1 {
			c.closeFn = func(context.Context) {
				close(leaveClosingStarted)
				<-allowLeaveClose
				conn1Closed.Store(true)
			}
			return
		}
		c.openFn = func(context.Context, snowflake.ID) error {
			if !conn1Closed.Load() {
				conn2OpenedBeforeConn1Done.Store(true)
			}
			return nil
		}
	}

	sess, err := NewGuildSession(101, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}
	if err := sess.Join(context.Background(), 201); err != nil {
		t.Fatalf("Join1: %v", err)
	}
	hub.Conns(101)[0].WaitWrites(t, 2, time.Second)

	leaveDone := make(chan error, 1)
	go func() {
		leaveDone <- sess.Leave(context.Background())
	}()
	waitChan(t, leaveClosingStarted, "leaveClosingStarted")

	// A Join with a cancelled context while Leave cleanup is active returns ctx.Err().
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sess.Join(canceledCtx, 202); !errors.Is(err, context.Canceled) {
		close(allowLeaveClose)
		t.Fatalf("Join(canceledCtx) while Leave pending = %v, want context.Canceled", err)
	}

	joinWaiting := make(chan struct{})
	var joinWaitOnce sync.Once
	sess.mu.Lock()
	sess.onWaitCleanup = func(point string) {
		if point == "join_pending_cleanup" {
			joinWaitOnce.Do(func() { close(joinWaiting) })
		}
	}
	sess.mu.Unlock()

	// A concurrent Join must block until Leave's cleanup finishes before opening conn2.
	joinDone := make(chan error, 1)
	go func() {
		joinDone <- sess.Join(context.Background(), 202)
	}()
	waitChan(t, joinWaiting, "joinWaiting")
	assertPending(t, joinDone, "joinDone")

	close(allowLeaveClose)
	if err := <-leaveDone; err != nil {
		t.Fatalf("Leave error: %v", err)
	}
	if err := <-joinDone; err != nil {
		t.Fatalf("Join2 error: %v", err)
	}
	if conn2OpenedBeforeConn1Done.Load() {
		t.Fatalf("Join2 opened conn2 before Leave completed conn1 cleanup")
	}

	// Rapid sequential Leave -> Join cycles under -race must never panic or overlap.
	for i := range 10 {
		ch := snowflake.ID(300 + i)
		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("rapid Leave #%d: %v", i, err)
		}
		if err := sess.Join(context.Background(), ch); err != nil {
			t.Fatalf("rapid Join #%d: %v", i, err)
		}
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionConcurrentLeaveAndClose(t *testing.T) {
	t.Run("CloseFirstThenConcurrentLeaveAndClose", func(t *testing.T) {
		hub := newFakeConnHub()
		closeStarted := make(chan struct{})
		allowClose := make(chan struct{})
		var closeFinished atomic.Bool

		hub.onCreat = func(c *fakeVoiceConn) {
			c.closeFn = func(context.Context) {
				close(closeStarted)
				<-allowClose
				closeFinished.Store(true)
			}
		}

		errBoom := errors.New("boom source close")
		sess, err := NewGuildSession(102, hub.Factory(), SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				return &closeErrSource{ToneSource: base, closeErr: errBoom}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		if err := sess.Join(context.Background(), 202); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(102)[0].WaitWrites(t, 2, time.Second)

		close2Waiting := make(chan struct{})
		leaveWaiting := make(chan struct{})
		var close2Once, leaveOnce sync.Once
		sess.mu.Lock()
		sess.onWaitCleanup = func(point string) {
			switch point {
			case "close_wait_done":
				close2Once.Do(func() { close(close2Waiting) })
			case "leave_close_done":
				leaveOnce.Do(func() { close(leaveWaiting) })
			}
		}
		sess.mu.Unlock()

		close1Err := make(chan error, 1)
		go func() { close1Err <- sess.Close(context.Background()) }()
		waitChan(t, closeStarted, "closeStarted")

		close2ReturnedEarly := atomic.Bool{}
		close2Err := make(chan error, 1)
		go func() {
			err := sess.Close(context.Background())
			if !closeFinished.Load() {
				close2ReturnedEarly.Store(true)
			}
			close2Err <- err
		}()

		leaveReturnedEarly := atomic.Bool{}
		leaveErr := make(chan error, 1)
		go func() {
			err := sess.Leave(context.Background())
			if !closeFinished.Load() {
				leaveReturnedEarly.Store(true)
			}
			leaveErr <- err
		}()

		waitChan(t, close2Waiting, "close2Waiting")
		waitChan(t, leaveWaiting, "leaveWaiting")
		assertPending(t, close2Err, "close2Err")
		assertPending(t, leaveErr, "leaveErr")

		close(allowClose)
		if err := <-close1Err; !errors.Is(err, errBoom) {
			t.Fatalf("Close1 = %v, want %v", err, errBoom)
		}
		if err := <-close2Err; !errors.Is(err, errBoom) {
			t.Fatalf("Close2 = %v, want %v", err, errBoom)
		}
		if err := <-leaveErr; !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("Leave = %v, want ErrSessionClosed", err)
		}
		if close2ReturnedEarly.Load() || leaveReturnedEarly.Load() {
			t.Fatalf("concurrent Close/Leave returned before Close finished teardown")
		}
		// Subsequent Close also observes the stored Option B error.
		if err := sess.Close(context.Background()); !errors.Is(err, errBoom) {
			t.Fatalf("subsequent Close = %v, want %v", err, errBoom)
		}
	})

	t.Run("LeaveFirstThenConcurrentClose", func(t *testing.T) {
		hub := newFakeConnHub()
		leaveStarted := make(chan struct{})
		allowLeave := make(chan struct{})
		var leaveFinished atomic.Bool

		hub.onCreat = func(c *fakeVoiceConn) {
			c.closeFn = func(context.Context) {
				close(leaveStarted)
				<-allowLeave
				leaveFinished.Store(true)
			}
		}

		sess, err := NewGuildSession(103, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		if err := sess.Join(context.Background(), 203); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(103)[0].WaitWrites(t, 2, time.Second)

		closeWaiting := make(chan struct{})
		var closeWaitOnce sync.Once
		sess.mu.Lock()
		sess.onWaitCleanup = func(point string) {
			if point == "close_wait_prior" {
				closeWaitOnce.Do(func() { close(closeWaiting) })
			}
		}
		sess.mu.Unlock()

		leaveErr := make(chan error, 1)
		go func() { leaveErr <- sess.Leave(context.Background()) }()
		waitChan(t, leaveStarted, "leaveStarted")

		closeReturnedEarly := atomic.Bool{}
		closeErr := make(chan error, 1)
		go func() {
			err := sess.Close(context.Background())
			if !leaveFinished.Load() {
				closeReturnedEarly.Store(true)
			}
			closeErr <- err
		}()

		waitChan(t, closeWaiting, "closeWaiting")
		assertPending(t, closeErr, "closeErr")

		close(allowLeave)
		if err := <-leaveErr; err != nil {
			t.Fatalf("Leave = %v", err)
		}
		if err := <-closeErr; err != nil {
			t.Fatalf("Close = %v", err)
		}
		if closeReturnedEarly.Load() {
			t.Fatalf("concurrent Close returned before Leave finished teardown")
		}
	})
}

func TestSessionTerminalWatcherRacingWithLeave(t *testing.T) {
	hub := newFakeConnHub()
	srcClosing := make(chan struct{})
	allowSrcClose := make(chan struct{})
	var connClosedDone atomic.Bool
	var srcCloseCalls atomic.Int32
	var src *hookedSource

	hub.onCreat = func(c *fakeVoiceConn) {
		c.writeFn = func(context.Context, []byte) error {
			return disgovoice.ErrGatewayNotConnected
		}
		c.closeFn = func(context.Context) {
			connClosedDone.Store(true)
		}
	}

	sess, err := NewGuildSession(104, hub.Factory(), SessionOptions{
		SourceFactory: func(freq float64) (SessionSource, error) {
			base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
			if err != nil {
				return nil, err
			}
			src = &hookedSource{
				SessionSource: base,
				onClose: func() error {
					if srcCloseCalls.Add(1) == 1 {
						close(srcClosing)
						<-allowSrcClose
					}
					return nil
				},
			}
			return src, nil
		},
	})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}
	if err := sess.Join(context.Background(), 204); err != nil {
		t.Fatalf("Join: %v", err)
	}

	waitChan(t, srcClosing, "terminal watcher srcClosing")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sess.State() != StateDisconnected {
		time.Sleep(5 * time.Millisecond)
	}
	if sess.State() != StateDisconnected {
		t.Fatalf("expected StateDisconnected before Leave race, got %s", sess.State())
	}

	leaveWaiting := make(chan struct{})
	var leaveWaitOnce sync.Once
	sess.mu.Lock()
	sess.onWaitCleanup = func(point string) {
		if point == "leave_fast_prior" {
			leaveWaitOnce.Do(func() { close(leaveWaiting) })
		}
	}
	sess.mu.Unlock()

	leaveReturnedEarly := atomic.Bool{}
	leaveDone := make(chan error, 1)
	go func() {
		err := sess.Leave(context.Background())
		if !connClosedDone.Load() {
			leaveReturnedEarly.Store(true)
		}
		leaveDone <- err
	}()

	waitChan(t, leaveWaiting, "leaveWaiting")
	assertPending(t, leaveDone, "leaveDone")

	close(allowSrcClose)
	if err := <-leaveDone; err != nil {
		t.Fatalf("Leave = %v, want nil", err)
	}
	if leaveReturnedEarly.Load() {
		t.Fatalf("Leave returned before terminal watcher closed conn")
	}
	c := hub.Conns(104)[0]
	if c.CloseCount() != 1 || src.closeCount.Load() != 1 {
		t.Fatalf("duplicate closes: conn=%d src=%d", c.CloseCount(), src.closeCount.Load())
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

func TestSessionCleanEOFRacingWithLeave(t *testing.T) {
	hub := newFakeConnHub()
	var eventsMu sync.Mutex
	var events []string
	record := func(e string) {
		eventsMu.Lock()
		events = append(events, e)
		eventsMu.Unlock()
	}

	srcClosing := make(chan struct{})
	allowSrcClose := make(chan struct{})
	var frameCalls atomic.Int32
	var src *hookedSource

	hub.onCreat = func(c *fakeVoiceConn) {
		c.closeFn = func(context.Context) {
			record("conn_close")
		}
	}

	sess, err := NewGuildSession(105, hub.Factory(), SessionOptions{
		SourceFactory: func(freq float64) (SessionSource, error) {
			base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
			if err != nil {
				return nil, err
			}
			src = &hookedSource{
				SessionSource: base,
				nextFn: func() ([]byte, error) {
					if frameCalls.Add(1) == 1 {
						return base.NextFrame()
					}
					return nil, io.EOF
				},
				onClose: func() error {
					close(srcClosing)
					<-allowSrcClose
					record("source_close")
					return nil
				},
			}
			return src, nil
		},
	})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}

	if err := sess.Join(context.Background(), 205); err != nil {
		t.Fatalf("Join: %v", err)
	}

	waitChan(t, srcClosing, "clean EOF srcClosing")

	leaveWaiting := make(chan struct{})
	var leaveWaitOnce sync.Once
	sess.mu.Lock()
	sess.onWaitCleanup = func(point string) {
		if point == "leave_wait" {
			leaveWaitOnce.Do(func() { close(leaveWaiting) })
		}
	}
	sess.mu.Unlock()

	leaveErr := make(chan error, 1)
	go func() {
		leaveErr <- sess.Leave(context.Background())
	}()

	waitChan(t, leaveWaiting, "leaveWaiting")
	assertPending(t, leaveErr, "leaveErr")

	close(allowSrcClose)
	if err := <-leaveErr; err != nil {
		t.Fatalf("Leave = %v", err)
	}
	if sess.State() != StateIdle {
		t.Fatalf("State = %s, want idle", sess.State())
	}

	eventsMu.Lock()
	got := append([]string(nil), events...)
	eventsMu.Unlock()
	if len(got) != 2 || got[0] != "source_close" || got[1] != "conn_close" {
		t.Fatalf("EOF + Leave event order = %v, want [source_close conn_close]", got)
	}
	if c := hub.Conns(105)[0]; c.CloseCount() != 1 || src.closeCount.Load() != 1 {
		t.Fatalf("expected single close for conn (%d) and src (%d)", c.CloseCount(), src.closeCount.Load())
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

func TestSessionDuplicateExternalDisconnectWaitsForCleanup(t *testing.T) {
	hub := newFakeConnHub()
	discStarted := make(chan struct{})
	allowDisc := make(chan struct{})
	var connClosedDone atomic.Bool

	hub.onCreat = func(c *fakeVoiceConn) {
		c.closeFn = func(context.Context) {
			close(discStarted)
			<-allowDisc
			connClosedDone.Store(true)
		}
	}

	sess, err := NewGuildSession(106, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}
	if err := sess.Join(context.Background(), 206); err != nil {
		t.Fatalf("Join: %v", err)
	}
	hub.Conns(106)[0].WaitWrites(t, 2, time.Second)

	dupWaiting := make(chan struct{})
	var dupWaitOnce sync.Once
	sess.mu.Lock()
	sess.onWaitCleanup = func(point string) {
		if point == "disconnect_wait" {
			dupWaitOnce.Do(func() { close(dupWaiting) })
		}
	}
	sess.mu.Unlock()

	firstDone := make(chan struct{})
	go func() {
		sess.OnVoiceStateUpdate(nil)
		close(firstDone)
	}()
	waitChan(t, discStarted, "discStarted")

	dupReturnedEarly := atomic.Bool{}
	dupDone := make(chan struct{})
	go func() {
		sess.OnVoiceStateUpdate(nil)
		if !connClosedDone.Load() {
			dupReturnedEarly.Store(true)
		}
		close(dupDone)
	}()

	waitChan(t, dupWaiting, "dupWaiting")
	assertPending(t, dupDone, "dupDone")

	close(allowDisc)
	waitChan(t, firstDone, "first OnVoiceStateUpdate")
	waitChan(t, dupDone, "duplicate OnVoiceStateUpdate")

	if dupReturnedEarly.Load() {
		t.Fatalf("duplicate OnVoiceStateUpdate returned before cleanup finished")
	}
	if c := hub.Conns(106)[0]; c.CloseCount() != 1 {
		t.Fatalf("CloseCount = %d, want 1", c.CloseCount())
	}
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

func TestSessionPreemptedJoinAndMoveAllowSubsequentJoin(t *testing.T) {
	t.Run("LeaveInterruptsInFlightJoinThenRejoin", func(t *testing.T) {
		hub := newFakeConnHub()
		openStarted := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 1 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(openStarted)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}

		sess, err := NewGuildSession(107, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		join1Err := make(chan error, 1)
		go func() { join1Err <- sess.Join(context.Background(), 207) }()
		waitChan(t, openStarted, "join1 openStarted")

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave during Join1: %v", err)
		}
		if err := <-join1Err; !errors.Is(err, context.Canceled) {
			t.Fatalf("Join1 err = %v, want context.Canceled", err)
		}

		if err := sess.Join(context.Background(), 208); err != nil {
			t.Fatalf("subsequent Join2 failed after preempted Join1: %v", err)
		}
		if sess.State() != StatePlaying {
			t.Fatalf("State = %s, want playing", sess.State())
		}
		conns := hub.Conns(107)
		if len(conns) != 2 {
			t.Fatalf("expected 2 conns, got %d", len(conns))
		}
		conns[1].WaitWrites(t, 2, time.Second)
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("ExternalDisconnectInterruptsInFlightJoinThenRejoin", func(t *testing.T) {
		hub := newFakeConnHub()
		openStarted := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 1 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(openStarted)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}

		sess, err := NewGuildSession(108, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		join1Err := make(chan error, 1)
		go func() { join1Err <- sess.Join(context.Background(), 209) }()
		waitChan(t, openStarted, "join1 openStarted")

		sess.OnVoiceStateUpdate(nil)
		if err := <-join1Err; !errors.Is(err, context.Canceled) {
			t.Fatalf("Join1 err = %v, want context.Canceled", err)
		}
		if sess.State() != StateDisconnected {
			t.Fatalf("State = %s, want disconnected", sess.State())
		}

		if err := sess.Join(context.Background(), 210); err != nil {
			t.Fatalf("subsequent Join2 failed after disconnected Join1: %v", err)
		}
		conns := hub.Conns(108)
		if len(conns) != 2 {
			t.Fatalf("expected 2 conns, got %d", len(conns))
		}
		conns[1].WaitWrites(t, 2, time.Second)
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("LeaveInterruptsInFlightMoveThenRejoin", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Started := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(open2Started)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}

		sess, err := NewGuildSession(109, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 211); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(109)[0].WaitWrites(t, 2, time.Second)

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 212) }()
		waitChan(t, open2Started, "move open2Started")

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave during Move: %v", err)
		}
		if err := <-moveErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("Move err = %v, want context.Canceled", err)
		}

		if err := sess.Join(context.Background(), 213); err != nil {
			t.Fatalf("subsequent Join failed after preempted Move: %v", err)
		}
		conns := hub.Conns(109)
		if len(conns) != 3 {
			t.Fatalf("expected 3 conns, got %d", len(conns))
		}
		conns[2].WaitWrites(t, 2, time.Second)
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("ExternalDisconnectInterruptsInFlightMoveThenRejoin", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Started := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(open2Started)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}

		sess, err := NewGuildSession(110, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 214); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(110)[0].WaitWrites(t, 2, time.Second)

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 215) }()
		waitChan(t, open2Started, "move open2Started")

		sess.OnVoiceStateUpdate(nil)
		if err := <-moveErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("Move err = %v, want context.Canceled", err)
		}
		if sess.State() != StateDisconnected {
			t.Fatalf("State = %s, want disconnected", sess.State())
		}

		if err := sess.Join(context.Background(), 216); err != nil {
			t.Fatalf("subsequent Join failed after disconnected Move: %v", err)
		}
		conns := hub.Conns(110)
		if len(conns) != 3 {
			t.Fatalf("expected 3 conns, got %d", len(conns))
		}
		conns[2].WaitWrites(t, 2, time.Second)
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

func TestSessionCloseRacingWithMove(t *testing.T) {
	t.Run("DuringOpen", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Started := make(chan struct{})
		var conn2Closed atomic.Bool
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(open2Started)
					<-ctx.Done()
					return ctx.Err()
				}
				c.closeFn = func(context.Context) {
					conn2Closed.Store(true)
				}
			}
		}

		sess, err := NewGuildSession(111, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		if err := sess.Join(context.Background(), 217); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(111)[0].WaitWrites(t, 2, time.Second)

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 218) }()
		waitChan(t, open2Started, "open2Started")

		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close during Move.Open: %v", err)
		}
		if !conn2Closed.Load() {
			t.Fatalf("Close returned before preempted Move closed conn2")
		}
		if err := <-moveErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("Move err = %v, want context.Canceled", err)
		}
		if sess.State() != StateClosed {
			t.Fatalf("State = %s, want closed", sess.State())
		}
		for i, c := range hub.Conns(111) {
			if c.CloseCount() != 1 {
				t.Fatalf("conn[%d] CloseCount = %d, want 1", i, c.CloseCount())
			}
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("DuringOldTeardown", func(t *testing.T) {
		hub := newFakeConnHub()
		close1Started := make(chan struct{})
		allowClose1 := make(chan struct{})
		var conn1Finished atomic.Bool

		hub.onCreat = func(c *fakeVoiceConn) {
			c.closeFn = func(context.Context) {
				close(close1Started)
				<-allowClose1
				conn1Finished.Store(true)
			}
		}

		sess, err := NewGuildSession(112, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		if err := sess.Join(context.Background(), 219); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(112)[0].WaitWrites(t, 2, time.Second)

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 220) }()
		waitChan(t, close1Started, "close1Started")

		closeWaiting := make(chan struct{})
		var closeWaitOnce sync.Once
		sess.mu.Lock()
		sess.onWaitCleanup = func(point string) {
			if point == "close_wait_prior" {
				closeWaitOnce.Do(func() { close(closeWaiting) })
			}
		}
		sess.mu.Unlock()

		closeReturnedEarly := atomic.Bool{}
		closeErr := make(chan error, 1)
		go func() {
			err := sess.Close(context.Background())
			if !conn1Finished.Load() {
				closeReturnedEarly.Store(true)
			}
			closeErr <- err
		}()

		waitChan(t, closeWaiting, "closeWaiting")
		assertPending(t, closeErr, "closeErr")

		close(allowClose1)
		if err := <-closeErr; err != nil {
			t.Fatalf("Close error: %v", err)
		}
		if err := <-moveErr; !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("Move err = %v, want ErrSessionClosed", err)
		}
		if closeReturnedEarly.Load() {
			t.Fatalf("Close returned before Move finished old teardown")
		}
		conns := hub.Conns(112)
		if len(conns) != 1 || conns[0].CloseCount() != 1 {
			t.Fatalf("unexpected conns after Close during Move teardown: len=%d", len(conns))
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

func TestSessionLeaveFastPathStateAndLastErr(t *testing.T) {
	t.Run("ClearsLastErrFromDisconnected", func(t *testing.T) {
		hub := newFakeConnHub()
		sess, err := NewGuildSession(113, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 221); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(113)[0].WaitWrites(t, 2, time.Second)

		sess.OnVoiceStateUpdate(nil)
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrExternalDisconnect) {
			t.Fatalf("unexpected disconnected snapshot: %+v", snap)
		}

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave error: %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StateIdle || snap.LastErr != nil {
			t.Fatalf("Leave from Disconnected did not reset state/lastErr: %+v", snap)
		}
	})

	t.Run("ResumingFastPathLeaveDoesNotOverwriteNewerDisconnect", func(t *testing.T) {
		hub := newFakeConnHub()
		leave1InClose := make(chan struct{})
		allowLeave1Close := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 1 {
				c.closeFn = func(context.Context) {
					close(leave1InClose)
					<-allowLeave1Close
				}
			}
		}

		sess, err := NewGuildSession(114, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 222); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(114)[0].WaitWrites(t, 2, time.Second)

		leave1Err := make(chan error, 1)
		go func() { leave1Err <- sess.Leave(context.Background()) }()
		waitChan(t, leave1InClose, "leave1InClose")

		leave2Waiting := make(chan struct{})
		leave2AfterWait := make(chan struct{})
		allowLeave2Resume := make(chan struct{})
		var waitOnce, afterOnce sync.Once
		sess.mu.Lock()
		sess.onWaitCleanup = func(point string) {
			if point == "leave_fast_prior" {
				waitOnce.Do(func() { close(leave2Waiting) })
			}
		}
		sess.onAfterWaitCleanup = func(point string) {
			if point == "leave_fast_after_wait" {
				afterOnce.Do(func() { close(leave2AfterWait) })
				<-allowLeave2Resume
			}
		}
		sess.mu.Unlock()

		leave2Err := make(chan error, 1)
		go func() { leave2Err <- sess.Leave(context.Background()) }()
		waitChan(t, leave2Waiting, "leave2Waiting")
		assertPending(t, leave2Err, "leave2Err")

		// Clear onWaitCleanup so Join2/disconnect aren't intercepted, then let Leave1 complete.
		sess.mu.Lock()
		sess.onWaitCleanup = nil
		sess.mu.Unlock()
		close(allowLeave1Close)
		if err := <-leave1Err; err != nil {
			t.Fatalf("Leave1 error: %v", err)
		}

		// Wait until fast-path Leave2 has woken from waitAll(prior) and is paused right before returning.
		waitChan(t, leave2AfterWait, "leave2AfterWait")
		sess.mu.Lock()
		sess.onAfterWaitCleanup = nil
		sess.mu.Unlock()

		// Start a new lifecycle and externally disconnect it while Leave2 is paused after waiting.
		if err := sess.Join(context.Background(), 223); err != nil {
			close(allowLeave2Resume)
			t.Fatalf("Join2 error: %v", err)
		}
		hub.Conns(114)[1].WaitWrites(t, 2, time.Second)
		sess.OnVoiceStateUpdate(nil)

		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrExternalDisconnect) {
			close(allowLeave2Resume)
			t.Fatalf("expected StateDisconnected with ErrExternalDisconnect, got %+v", snap)
		}

		close(allowLeave2Resume)
		if err := <-leave2Err; err != nil {
			t.Fatalf("Leave2 error: %v", err)
		}

		snap := sess.Snapshot()
		if snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrExternalDisconnect) {
			t.Fatalf("resuming fast-path Leave overwrote newer lifecycle state: %+v", snap)
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

type inspectableFakeVoiceConn struct {
	*fakeVoiceConn
	mu        sync.Mutex
	daveSnap  dave.Snapshot
	daveAvail bool
	code      string
	codeErr   error
	waitDur   time.Duration
	waitErr   error
}

func (c *inspectableFakeVoiceConn) DAVESnapshot() (dave.Snapshot, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.daveSnap, c.daveAvail
}

func (c *inspectableFakeVoiceConn) EpochCode(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.code, c.codeErr
}

func (c *inspectableFakeVoiceConn) WaitDAVEReady(ctx context.Context) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waitDur, c.waitErr
}

type stubDisGoConn struct {
	disgovoice.Conn
	daveSess   godave.Session
	closeCalls atomic.Int32
}

func (c *stubDisGoConn) DAVE() godave.Session { return c.daveSess }
func (c *stubDisGoConn) Close(context.Context) {
	c.closeCalls.Add(1)
	if c.daveSess != nil {
		_ = c.daveSess.Close()
	}
}

type noopCallbacks struct{}

func (noopCallbacks) SendMLSKeyPackage([]byte) error        { return nil }
func (noopCallbacks) SendMLSCommitWelcome([]byte) error     { return nil }
func (noopCallbacks) SendReadyForTransition(uint16) error   { return nil }
func (noopCallbacks) SendInvalidCommitWelcome(uint16) error { return nil }

func TestSessionAndManagerDAVEObservabilityAndCleanup(t *testing.T) {
	t.Run("NewDisGoConnFactoryWithDAVE validation", func(t *testing.T) {
		f, err := dave.NewFactory(dave.FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}
		defer func() { _ = f.WaitAllShutdown(context.Background()) }()

		if _, err := NewDisGoConnFactoryWithDAVE(nil, 0, f); !errors.Is(err, ErrNilVoiceManager) {
			t.Fatalf("nil VoiceManager = %v, want ErrNilVoiceManager", err)
		}
		if _, err := NewDisGoConnFactoryWithDAVE(disgovoice.NewManager(nil, 1), -time.Millisecond, f); err == nil {
			t.Fatalf("expected negative writeTimeout error")
		}
		if _, err := NewDisGoConnFactoryWithDAVE(disgovoice.NewManager(nil, 1), 0, nil); !errors.Is(err, ErrNilDAVEFactory) {
			t.Fatalf("nil daveFactory = %v, want ErrNilDAVEFactory", err)
		}
	})

	t.Run("GuildSession and SessionManager DAVE inspection semantics", func(t *testing.T) {
		// Non-inspectable fakeVoiceConn reports DAVEAvailable=false and ErrNotInspectable.
		plainHub := newFakeConnHub()
		plainSess, err := NewGuildSession(10, plainHub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		if err := plainSess.Join(context.Background(), 20); err != nil {
			t.Fatalf("Join(plain): %v", err)
		}
		if snap := plainSess.Snapshot(); snap.DAVEAvailable {
			t.Fatalf("expected DAVEAvailable=false on non-inspectable conn, got true")
		}
		if _, err := plainSess.EpochCode(context.Background()); !errors.Is(err, dave.ErrNotInspectable) {
			t.Fatalf("EpochCode(plain) = %v, want ErrNotInspectable", err)
		}
		if _, err := plainSess.WaitDAVEReady(context.Background()); !errors.Is(err, dave.ErrNotInspectable) {
			t.Fatalf("WaitDAVEReady(plain) = %v, want ErrNotInspectable", err)
		}
		_ = plainSess.Close(context.Background())

		// Inspectable conn through SessionManager.
		var created *inspectableFakeVoiceConn
		mgr, err := NewSessionManager(func(guildID snowflake.ID) (VoiceConn, error) {
			created = &inspectableFakeVoiceConn{
				fakeVoiceConn: newFakeVoiceConn(1, guildID),
				daveAvail:     true,
				code:          "11111 22222 33333 44444 55555 66666",
				waitDur:       15 * time.Millisecond,
			}
			return created, nil
		}, ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		// Unknown guild errors cleanly.
		if _, err := mgr.EpochCode(context.Background(), 404); !errors.Is(err, ErrSessionNotFound) {
			t.Fatalf("EpochCode(unknown) = %v, want ErrSessionNotFound", err)
		}
		if _, err := mgr.WaitDAVEReady(context.Background(), 404); !errors.Is(err, ErrSessionNotFound) {
			t.Fatalf("WaitDAVEReady(unknown) = %v, want ErrSessionNotFound", err)
		}

		// Disconnected/Idle session returns ErrNotConnected.
		sess, err := mgr.GetOrCreate(50)
		if err != nil {
			t.Fatalf("GetOrCreate: %v", err)
		}
		if _, err := mgr.EpochCode(context.Background(), 50); !errors.Is(err, ErrNotConnected) {
			t.Fatalf("EpochCode(idle) = %v, want ErrNotConnected", err)
		}
		if _, err := mgr.WaitDAVEReady(context.Background(), 50); !errors.Is(err, ErrNotConnected) {
			t.Fatalf("WaitDAVEReady(idle) = %v, want ErrNotConnected", err)
		}

		if err := mgr.Join(context.Background(), 50, 60); err != nil {
			t.Fatalf("Join: %v", err)
		}

		// Verify E2EE readiness distinctions via Snapshot: v0, v1 epoch-0 (sole member), v1 epoch >= 1.
		for _, tc := range []struct {
			name     string
			snap     dave.Snapshot
			wantE2EE bool
		}{
			{
				name:     "v0 transport-only",
				snap:     dave.Snapshot{ProtocolReady: true, E2EEActive: false, ProtocolVersion: 0, EpochID: 0},
				wantE2EE: false,
			},
			{
				name:     "v1 sole-member epoch 0",
				snap:     dave.Snapshot{ProtocolReady: true, E2EEActive: false, ProtocolVersion: 1, EpochID: 0},
				wantE2EE: false,
			},
			{
				name:     "v1 active epoch >= 1",
				snap:     dave.Snapshot{ProtocolReady: true, E2EEActive: true, ProtocolVersion: 1, EpochID: 1},
				wantE2EE: true,
			},
		} {
			created.mu.Lock()
			created.daveSnap = tc.snap
			created.mu.Unlock()
			got := sess.Snapshot()
			if !got.DAVEAvailable || got.DAVE.E2EEActive != tc.wantE2EE || got.DAVE.ProtocolVersion != tc.snap.ProtocolVersion {
				t.Fatalf("%s snapshot = %+v, want E2EEActive=%v", tc.name, got.DAVE, tc.wantE2EE)
			}
		}

		code, err := mgr.EpochCode(context.Background(), 50)
		if err != nil || code != created.code {
			t.Fatalf("EpochCode = (%q, %v), want %q", code, err, created.code)
		}
		dur, err := mgr.WaitDAVEReady(context.Background(), 50)
		if err != nil || dur != created.waitDur {
			t.Fatalf("WaitDAVEReady = (%s, %v), want %s", dur, err, created.waitDur)
		}

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := mgr.EpochCode(canceledCtx, 50); !errors.Is(err, context.Canceled) {
			t.Fatalf("EpochCode(canceled) = %v, want context.Canceled", err)
		}
		if _, err := mgr.WaitDAVEReady(canceledCtx, 50); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitDAVEReady(canceled) = %v, want context.Canceled", err)
		}

		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if _, err := sess.EpochCode(context.Background()); !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("EpochCode(closed sess) = %v, want ErrSessionClosed", err)
		}
		if _, err := sess.WaitDAVEReady(context.Background()); !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("WaitDAVEReady(closed sess) = %v, want ErrSessionClosed", err)
		}
		if _, err := mgr.EpochCode(context.Background(), 50); !errors.Is(err, ErrManagerClosed) {
			t.Fatalf("EpochCode(closed mgr) = %v, want ErrManagerClosed", err)
		}
		if _, err := mgr.WaitDAVEReady(context.Background(), 50); !errors.Is(err, ErrManagerClosed) {
			t.Fatalf("WaitDAVEReady(closed mgr) = %v, want ErrManagerClosed", err)
		}
	})

	t.Run("DisGoVoiceConn Close closes and prunes exact guild DAVE session idempotently", func(t *testing.T) {
		f, err := dave.NewFactory(dave.FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}
		defer func() {
			if err := f.WaitAllShutdown(context.Background()); err != nil {
				t.Fatalf("WaitAllShutdown: %v", err)
			}
		}()

		s1 := f.CreateFunc()(nil, godave.UserID("101"), noopCallbacks{})
		s2 := f.CreateFunc()(nil, godave.UserID("102"), noopCallbacks{})
		if f.TrackedCount() != 2 {
			t.Fatalf("TrackedCount = %d, want 2", f.TrackedCount())
		}

		stub1 := &stubDisGoConn{daveSess: s1}
		stub2 := &stubDisGoConn{daveSess: s2}
		tr1, err := NewDisGoTransport(stub1, DefaultWriteTimeout)
		if err != nil {
			t.Fatalf("NewDisGoTransport(1): %v", err)
		}
		tr2, err := NewDisGoTransport(stub2, DefaultWriteTimeout)
		if err != nil {
			t.Fatalf("NewDisGoTransport(2): %v", err)
		}
		vc1 := &DisGoVoiceConn{DisGoTransport: tr1, conn: stub1, daveFactory: f}
		vc2 := &DisGoVoiceConn{DisGoTransport: tr2, conn: stub2, daveFactory: f}

		vc1.Close(context.Background())
		if f.TrackedCount() != 1 {
			t.Fatalf("TrackedCount after vc1.Close = %d, want 1", f.TrackedCount())
		}
		// Idempotent repeated close on vc1 leaves vc2 intact.
		vc1.Close(context.Background())
		if f.TrackedCount() != 1 {
			t.Fatalf("TrackedCount after repeated vc1.Close = %d, want 1", f.TrackedCount())
		}

		vc2.Close(context.Background())
		if f.TrackedCount() != 0 {
			t.Fatalf("TrackedCount after vc2.Close = %d, want 0", f.TrackedCount())
		}
	})
}

func TestSessionMoveDisconnectAckSynchronization(t *testing.T) {
	t.Run("SyncEchoDuringClosePreservesFreqAndState", func(t *testing.T) {
		hub := newFakeConnHub()
		var sess *GuildSession
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
			c.closeFn = func(_ context.Context) {
				if sess != nil && sess.State() == StateMoving {
					sess.OnVoiceStateUpdate(nil)
				}
			}
		}

		var err error
		sess, err = NewGuildSession(501, hub.Factory(), SessionOptions{
			MoveStrategy: config.MoveStrategyRejoin,
			Tone:         audio.ToneOptions{FrequencyHz: 440},
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5001); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(501)[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Skip(550); err != nil {
			t.Fatalf("Skip: %v", err)
		}
		if err := sess.Move(context.Background(), 5002); err != nil {
			t.Fatalf("Move while playing: %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StatePlaying || snap.ChannelID != 5002 || snap.FrequencyHz != 550 {
			t.Fatalf("snapshot after Move = %+v, want playing ch=5002 freq=550", snap)
		}
		conns := hub.Conns(501)
		if len(conns) != 2 || conns[0].CloseCount() != 1 {
			t.Fatalf("conns=%d close0=%d, want 2 and 1", len(conns), conns[0].CloseCount())
		}
		conns[1].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause: %v", err)
		}
		if err := sess.Move(context.Background(), 5003); err != nil {
			t.Fatalf("Move while paused: %v", err)
		}
		if snap := sess.Snapshot(); snap.State != StatePaused || snap.ChannelID != 5003 || snap.FrequencyHz != 550 {
			t.Fatalf("snapshot after paused Move = %+v, want paused ch=5003 freq=550", snap)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("AsyncEchoAfterCloseBlocksReplacementUntilAck", func(t *testing.T) {
		hub := newFakeConnHub()
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
		}

		sess, err := NewGuildSession(502, hub.Factory(), SessionOptions{
			MoveStrategy:          config.MoveStrategyRejoin,
			Tone:                  audio.ToneOptions{FrequencyHz: 440},
			MoveDisconnectTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5011); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(502)[0].WaitWrites(t, 2, 2*time.Second)
		if err := sess.Skip(660); err != nil {
			t.Fatalf("Skip: %v", err)
		}

		waitEntered := make(chan struct{})
		sess.mu.Lock()
		sess.onWaitMoveAck = func() { close(waitEntered) }
		sess.mu.Unlock()

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 5012) }()

		waitChan(t, waitEntered, "onWaitMoveAck")
		if got := len(hub.Conns(502)); got != 1 {
			t.Fatalf("replacement connection created before ack: conns=%d, want 1", got)
		}
		select {
		case err := <-moveErr:
			t.Fatalf("Move returned early before ack: %v", err)
		default:
		}

		sess.OnVoiceStateUpdate(nil)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move after async ack: %v", err)
		}
		conns := hub.Conns(502)
		if len(conns) != 2 {
			t.Fatalf("expected 2 conns after Move, got %d", len(conns))
		}
		conns[1].WaitWrites(t, 2, 2*time.Second)
		if snap := sess.Snapshot(); snap.State != StatePlaying || snap.ChannelID != 5012 || snap.FrequencyHz != 660 {
			t.Fatalf("snapshot after Move = %+v, want playing ch=5012 freq=660", snap)
		}
	})

	t.Run("GenuineExternalDisconnectDuringReplacementOpenStillPreemptsMove", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Started := make(chan struct{})
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
			if seq.Add(1) == 2 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					close(open2Started)
					<-ctx.Done()
					return ctx.Err()
				}
			}
		}

		sess, err := NewGuildSession(503, hub.Factory(), SessionOptions{
			MoveDisconnectTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5021); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(503)[0].WaitWrites(t, 2, 2*time.Second)

		waitEntered := make(chan struct{})
		sess.mu.Lock()
		sess.onWaitMoveAck = func() { close(waitEntered) }
		sess.mu.Unlock()

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 5022) }()

		waitChan(t, waitEntered, "onWaitMoveAck")
		// Expected Phase 1 ack unblocks replacement creation.
		sess.OnVoiceStateUpdate(nil)
		waitChan(t, open2Started, "replacement open2Started")

		// Second nil event during Phase 2 is a genuine external disconnect.
		sess.OnVoiceStateUpdate(nil)
		if err := <-moveErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("Move err = %v, want context.Canceled", err)
		}
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrExternalDisconnect) {
			t.Fatalf("snapshot after external disconnect = %+v, want disconnected/ErrExternalDisconnect", snap)
		}

		if err := sess.Join(context.Background(), 5023); err != nil {
			t.Fatalf("subsequent Join after external disconnect: %v", err)
		}
		hub.Conns(503)[2].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("LeaveDuringAckWaitCancelsMoveCleanly", func(t *testing.T) {
		hub := newFakeConnHub()
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
		}

		sess, err := NewGuildSession(504, hub.Factory(), SessionOptions{
			MoveDisconnectTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5031); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(504)[0].WaitWrites(t, 2, 2*time.Second)

		waitEntered := make(chan struct{})
		sess.mu.Lock()
		sess.onWaitMoveAck = func() { close(waitEntered) }
		sess.mu.Unlock()

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 5032) }()
		waitChan(t, waitEntered, "onWaitMoveAck")

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave during ack wait: %v", err)
		}
		if err := <-moveErr; !errors.Is(err, context.Canceled) {
			t.Fatalf("Move err = %v, want context.Canceled", err)
		}
		if len(hub.Conns(504)) != 1 {
			t.Fatalf("replacement conn must not be created after Leave during ack wait, got %d", len(hub.Conns(504)))
		}
		if sess.State() != StateIdle {
			t.Fatalf("State = %s, want idle", sess.State())
		}

		// Late ack after Leave is harmless; subsequent Join + Move work cleanly.
		sess.OnVoiceStateUpdate(nil)
		sess.mu.Lock()
		sess.onWaitMoveAck = nil
		sess.mu.Unlock()
		if err := sess.Join(context.Background(), 5033); err != nil {
			t.Fatalf("subsequent Join: %v", err)
		}
		hub.Conns(504)[1].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("CloseDuringAckWaitCompletesWithoutDeadlock", func(t *testing.T) {
		hub := newFakeConnHub()
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
		}

		sess, err := NewGuildSession(505, hub.Factory(), SessionOptions{
			MoveDisconnectTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}

		if err := sess.Join(context.Background(), 5041); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(505)[0].WaitWrites(t, 2, 2*time.Second)

		waitEntered := make(chan struct{})
		sess.mu.Lock()
		sess.onWaitMoveAck = func() { close(waitEntered) }
		sess.mu.Unlock()

		moveErr := make(chan error, 1)
		go func() { moveErr <- sess.Move(context.Background(), 5042) }()
		waitChan(t, waitEntered, "onWaitMoveAck")

		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close during ack wait: %v", err)
		}
		if err := <-moveErr; !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("Move err = %v, want ErrSessionClosed", err)
		}
		if len(hub.Conns(505)) != 1 || sess.State() != StateClosed {
			t.Fatalf("conns=%d state=%s, want 1 and closed", len(hub.Conns(505)), sess.State())
		}
	})

	t.Run("MissingAckTimesOutSafelyWithoutReplacementAndAllowsRecovery", func(t *testing.T) {
		hub := newFakeConnHub()
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
		}

		sess, err := NewGuildSession(506, hub.Factory(), SessionOptions{
			MoveDisconnectTimeout: 30 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5051); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(506)[0].WaitWrites(t, 2, 2*time.Second)

		err = sess.Move(context.Background(), 5052)
		if !errors.Is(err, ErrMoveDisconnectAckTimeout) {
			t.Fatalf("Move err = %v, want ErrMoveDisconnectAckTimeout", err)
		}
		if len(hub.Conns(506)) != 1 {
			t.Fatalf("replacement conn created on ack timeout: got %d, want 1", len(hub.Conns(506)))
		}
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrMoveDisconnectAckTimeout) || snap.ChannelID != 0 {
			t.Fatalf("unexpected snapshot after ack timeout: %+v", snap)
		}

		// Stale late disconnect event must not poison subsequent Join or Move.
		sess.OnVoiceStateUpdate(nil)
		if sess.TryAckMoveDisconnect() {
			t.Fatal("expected stale moveAck to be cleared after timeout")
		}
		if err := sess.Join(context.Background(), 5053); err != nil {
			t.Fatalf("Join after ack timeout: %v", err)
		}
		conns := hub.Conns(506)
		conns[1].WaitWrites(t, 2, 2*time.Second)
		conns[1].mu.Lock()
		conns[1].closeFn = func(_ context.Context) {
			sess.OnVoiceStateUpdate(nil)
		}
		conns[1].mu.Unlock()

		if err := sess.Move(context.Background(), 5054); err != nil {
			t.Fatalf("Move after recovery: %v", err)
		}
		hub.Conns(506)[2].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("OldConnStillRegisteredFailsSafelyWithoutReplacement", func(t *testing.T) {
		hub := newFakeConnHub()
		var sess *GuildSession
		hub.onCreat = func(c *fakeVoiceConn) {
			c.expectAck = true
			c.stillRegistered.Store(true)
			c.closeFn = func(_ context.Context) {
				if sess != nil && sess.State() == StateMoving {
					sess.OnVoiceStateUpdate(nil)
				}
			}
		}

		var err error
		sess, err = NewGuildSession(507, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 5061); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(507)[0].WaitWrites(t, 2, 2*time.Second)

		err = sess.Move(context.Background(), 5062)
		if !errors.Is(err, ErrOldConnStillRegistered) {
			t.Fatalf("Move err = %v, want ErrOldConnStillRegistered", err)
		}
		if len(hub.Conns(507)) != 1 {
			t.Fatalf("expected 1 conn when old conn still registered, got %d", len(hub.Conns(507)))
		}
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, ErrOldConnStillRegistered) {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}
	})
}

func TestSessionPersistentMovePreservesIdentityTrackAndZeroFalseEvents(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	hub := newFakeConnHub()

	trackFrames := make([][]byte, 8)
	for i := range trackFrames {
		trackFrames[i] = []byte{0x77, byte(i + 1)}
	}
	src, readyCh, releaseEOF := newGatedFakeTrackSource(t, trackFrames...)
	defer releaseEOF()

	prov := newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
		return src, nil
	})
	obsEnded := make(chan struct{}, 4)
	obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
		if ev.Type == PlaybackEventTrackEnded {
			obsEnded <- struct{}{}
		}
	})
	completionHandled := make(chan struct{}, 1)

	sess, err := NewGuildSession(701, hub.Factory(), SessionOptions{
		MoveStrategy:  config.MoveStrategyRejoin,
		TrackProvider: prov,
		Sender: SenderOptions{
			clock: clk,
		},
		Controller: ControllerOptions{
			Observer: obs,
			clock:    clk,
			hooks: &controllerTestHooks{
				afterCompletionHandled: func() {
					completionHandled <- struct{}{}
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Explicit track mode: Join connects without auto-playing a tone.
	if err := sess.Join(context.Background(), 7001); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if ps := sess.PlaybackSnapshot(); ps.State != PlaybackIdle {
		t.Fatalf("expected PlaybackIdle before explicit Play, got %+v", ps)
	}

	if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "persistent-track"}); err != nil {
		t.Fatalf("Controller.Play: %v", err)
	}
	waitForSignal(t, readyCh, "gated track frames buffered")

	conns := hub.Conns(701)
	if len(conns) != 1 {
		t.Fatalf("expected 1 conn after Join, got %d", len(conns))
	}
	sess.mu.Lock()
	origTransport := sess.transport
	origSender := sess.sender
	origRetirer := sess.retirer
	origCtrl := sess.controller
	sess.mu.Unlock()

	conn1 := conns[0]
	clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
	for conn1.WriteCount() < 3 {
		clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
		before := conn1.WriteCount()
		clk.Advance(DefaultFrameInterval)
		conn1.WaitWrites(t, before+1, 2*time.Second)
	}
	clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)

	origStreamID := sess.PlaybackSnapshot().ActiveStreamID
	if origStreamID == 0 {
		t.Fatal("expected non-zero ActiveStreamID during playback")
	}

	if err := sess.Move(context.Background(), 7002); err != nil {
		t.Fatalf("Move: %v", err)
	}

	sess.mu.Lock()
	sameIdentity := sess.transport == origTransport && sess.sender == origSender && sess.retirer == origRetirer && sess.controller == origCtrl
	sess.mu.Unlock()
	if !sameIdentity {
		t.Fatal("Move replaced one or more persistent pipeline components")
	}
	if gotStreamID := sess.PlaybackSnapshot().ActiveStreamID; gotStreamID != origStreamID {
		t.Fatalf("ActiveStreamID changed across Move: %d -> %d", origStreamID, gotStreamID)
	}

	conns = hub.Conns(701)
	if len(conns) != 2 {
		t.Fatalf("expected 2 conns after Move, got %d", len(conns))
	}
	conn2 := conns[1]

	// Finish remaining frames and let finite source hit EOF (including 5 silence frames + SpeakingFlagNone).
	wantTotalWrites := len(trackFrames) + DefaultSilenceTrailFrames
	for conn1.WriteCount()+conn2.WriteCount() < len(trackFrames) {
		clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
		before := conn2.WriteCount()
		clk.Advance(DefaultFrameInterval)
		conn2.WaitWrites(t, before+1, 2*time.Second)
	}
	releaseEOF()
	waitForSignal(t, src.closeCh, "TrackStream closed Frames() at EOF")
	for conn1.WriteCount()+conn2.WriteCount() < wantTotalWrites {
		clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
		before := conn2.WriteCount()
		clk.Advance(DefaultFrameInterval)
		conn2.WaitWrites(t, before+1, 2*time.Second)
	}
	if err := origSender.Pause(context.Background()); err != nil {
		t.Fatalf("sync Pause barrier error: %v", err)
	}
	waitForSignal(t, completionHandled, "controller completion handled")
	waitForSignal(t, obsEnded, "observer TrackEnded delivered")

	if conn1.CloseCount() != 1 || conn1.writesAfterClose.Load() != 0 {
		t.Fatalf("conn1 close=%d postCloseWrites=%d, want 1/0", conn1.CloseCount(), conn1.writesAfterClose.Load())
	}
	if hist := conn2.SpeakingHistory(); len(hist) < 2 || hist[0] != disgovoice.SpeakingFlagMicrophone || hist[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("conn2 speaking history = %v, want [Microphone, None]", hist)
	}

	got1 := conn1.OpusFrames()
	got2 := conn2.OpusFrames()
	if len(got1)+len(got2) < len(trackFrames) {
		t.Fatalf("combined writes=%d < trackFrames=%d", len(got1)+len(got2), len(trackFrames))
	}
	combined := append(got1, got2[:len(trackFrames)-len(got1)]...)
	for i := range trackFrames {
		if !bytes.Equal(combined[i], trackFrames[i]) {
			t.Fatalf("combined frame[%d] = %x, want %x", i, combined[i], trackFrames[i])
		}
	}

	// Verify pre-Move Pause state is preserved across Move.
	src2, ready2, rel2 := newGatedFakeTrackSource(t, []byte{0x88, 0x01}, []byte{0x88, 0x02}, []byte{0x88, 0x03})
	defer rel2()
	src = src2
	if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "pause-during-move"}); err != nil {
		t.Fatalf("Play2: %v", err)
	}
	waitForSignal(t, ready2, "src2 buffered")
	clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
	wantAfterPlay2 := len(trackFrames) + DefaultSilenceTrailFrames + 1 - len(got1)
	for conn2.WriteCount() < wantAfterPlay2 {
		clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
		before := conn2.WriteCount()
		clk.Advance(DefaultFrameInterval)
		conn2.WaitWrites(t, before+1, 2*time.Second)
	}
	clk.waitParkedOrDone(t, origSender.Done(), 2*time.Second)
	if err := sess.Pause(); err != nil {
		t.Fatalf("Pause before second Move: %v", err)
	}
	if err := sess.Move(context.Background(), 7003); err != nil {
		t.Fatalf("second Move while paused: %v", err)
	}
	if snap := sess.Snapshot(); snap.State != StatePaused || snap.ChannelID != 7003 {
		t.Fatalf("expected StatePaused ch=7003 after paused Move, got %+v", snap)
	}

	// First track emitted exactly TrackStarted + TrackEnded(finished); zero false lifecycle events during first Move.
	events := obs.Events()
	var startedCount int
	var finishedCount int
	for _, ev := range events {
		if ev.Type == PlaybackEventSenderFailed {
			t.Fatalf("unexpected SenderFailed event: %+v", ev)
		}
		if ev.Track != nil && ev.Track.TrackID == "persistent-track" {
			switch ev.Type {
			case PlaybackEventTrackStarted:
				startedCount++
			case PlaybackEventTrackEnded:
				if ev.EndReason != TrackEndFinished {
					t.Fatalf("unexpected EndReason for persistent-track: %s", ev.EndReason)
				}
				finishedCount++
			case PlaybackEventTrackPaused, PlaybackEventTrackResumed:
				t.Fatalf("unexpected Pause/Resume event on persistent-track during Move: %+v", ev)
			}
		}
	}
	if startedCount != 1 || finishedCount != 1 {
		t.Fatalf("expected 1 TrackStarted and 1 TrackEndFinished for persistent-track, got started=%d finished=%d (%+v)", startedCount, finishedCount, events)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionMoveFailureCleanupAndTransportReuse(t *testing.T) {
	t.Run("OpenFailureClosesNewConnOnceStopsTrackAndAllowsRecoveryJoin", func(t *testing.T) {
		hub := newFakeConnHub()
		errOpen := errors.New("replacement open boom")
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(context.Context, snowflake.ID) error { return errOpen }
			}
		}

		sess, err := NewGuildSession(710, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		sess.mu.Lock()
		origTransport := sess.transport
		origSender := sess.sender
		origCtrl := sess.controller
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 7101); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(710)[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Move(context.Background(), 7102); !errors.Is(err, errOpen) {
			t.Fatalf("Move = %v, want %v", err, errOpen)
		}
		if ps := sess.PlaybackSnapshot(); ps.State != PlaybackIdle {
			t.Fatalf("expected controller stopped to PlaybackIdle after failed Move, got %+v", ps)
		}
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, errOpen) {
			t.Fatalf("expected Disconnected with errOpen, got %+v", snap)
		}
		if origTransport.Attached() || origTransport.Draining() {
			t.Fatal("expected SwitchableTransport detached and not draining after failed Move")
		}

		conns := hub.Conns(710)
		if len(conns) != 2 || conns[0].CloseCount() != 1 || conns[1].CloseCount() != 1 {
			t.Fatalf("expected both conns closed once, got len=%d c0=%d c1=%d", len(conns), conns[0].CloseCount(), conns[1].CloseCount())
		}

		if err := sess.Join(context.Background(), 7103); err != nil {
			t.Fatalf("recovery Join after failed Move: %v", err)
		}
		hub.Conns(710)[2].WaitWrites(t, 2, 2*time.Second)

		sess.mu.Lock()
		same := sess.transport == origTransport && sess.sender == origSender && sess.controller == origCtrl
		sess.mu.Unlock()
		if !same {
			t.Fatal("expected same persistent pipeline reused after recoverable Move failure")
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("AttachFailureClosesNewConnOnce", func(t *testing.T) {
		hub := newFakeConnHub()
		var sess *GuildSession
		var seq atomic.Int32
		blocker := newFakeVoiceConn(999, 711)
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(context.Context, snowflake.ID) error {
					// Simulate unexpected occupied slot right before Move's Attach(newConn).
					return sess.transport.Attach(blocker)
				}
			}
		}

		var err error
		sess, err = NewGuildSession(711, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 7111); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(711)[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Move(context.Background(), 7112); !errors.Is(err, ErrTransportAlreadyAttached) {
			t.Fatalf("Move = %v, want ErrTransportAlreadyAttached", err)
		}
		conns := hub.Conns(711)
		if len(conns) != 2 || conns[1].CloseCount() != 1 {
			t.Fatalf("expected failed-attach newConn closed once, got conns=%d close1=%d", len(conns), conns[len(conns)-1].CloseCount())
		}
		if _, err := sess.transport.Detach(context.Background()); err != nil {
			t.Fatalf("cleanup Detach: %v", err)
		}
		if err := sess.Join(context.Background(), 7113); err != nil {
			t.Fatalf("recovery Join: %v", err)
		}
		hub.Conns(711)[2].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("ForcedTeardownAndReDrainContinuesMoveSafely", func(t *testing.T) {
		hub := newFakeConnHub()
		writeStuck := make(chan struct{})
		closeUnblock := make(chan struct{})
		var closeOnce sync.Once
		var stuckOnce sync.Once
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 1 {
				c.closeFn = func(context.Context) {
					closeOnce.Do(func() { close(closeUnblock) })
				}
				c.writeFn = func(context.Context, []byte) error {
					stuckOnce.Do(func() {
						close(writeStuck)
					})
					<-closeUnblock
					return net.ErrClosed
				}
			}
		}

		sess, err := NewGuildSession(712, hub.Factory(), SessionOptions{
			DetachTimeout: 25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		sess.mu.Lock()
		origTransport := sess.transport
		origSender := sess.sender
		origCtrl := sess.controller
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 7121); err != nil {
			t.Fatalf("Join: %v", err)
		}
		waitChan(t, writeStuck, "oldConn WriteOpus stuck ignoring ctx")

		if err := sess.Move(context.Background(), 7122); err != nil {
			t.Fatalf("Move across forced teardown: %v", err)
		}
		conns := hub.Conns(712)
		if len(conns) != 2 || conns[0].CloseCount() != 1 {
			t.Fatalf("expected 2 conns with old conn force-closed once, got len=%d close0=%d", len(conns), conns[0].CloseCount())
		}
		conns[1].WaitWrites(t, 2, 2*time.Second)

		sess.mu.Lock()
		same := sess.transport == origTransport && sess.sender == origSender && sess.controller == origCtrl
		sess.mu.Unlock()
		if !same || sess.State() != StatePlaying {
			t.Fatalf("expected same persistent pipeline in StatePlaying after forced-teardown Move, got same=%v state=%s", same, sess.State())
		}
	})
}

func TestSessionTerminalSenderFailureRebuildsPipelineOnRejoin(t *testing.T) {
	hub := newFakeConnHub()
	var seq atomic.Int32
	hub.onCreat = func(c *fakeVoiceConn) {
		if seq.Add(1) == 1 {
			c.writeFn = func(context.Context, []byte) error {
				return disgovoice.ErrGatewayNotConnected
			}
		}
	}

	sess, err := NewGuildSession(720, hub.Factory(), SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	sess.mu.Lock()
	origTransport := sess.transport
	origSender := sess.sender
	origRetirer := sess.retirer
	origCtrl := sess.controller
	sess.mu.Unlock()

	if err := sess.Join(context.Background(), 7201); err != nil {
		t.Fatalf("Join1: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sess.State() != StateDisconnected {
		time.Sleep(5 * time.Millisecond)
	}
	if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, disgovoice.ErrGatewayNotConnected) {
		t.Fatalf("expected StateDisconnected with ErrGatewayNotConnected, got %+v", snap)
	}

	if err := sess.Join(context.Background(), 7202); err != nil {
		t.Fatalf("re-Join after terminal sender failure: %v", err)
	}
	hub.Conns(720)[1].WaitWrites(t, 2, 2*time.Second)

	sess.mu.Lock()
	newTransport := sess.transport
	newSender := sess.sender
	newRetirer := sess.retirer
	newCtrl := sess.controller
	sess.mu.Unlock()

	if newTransport != origTransport {
		t.Fatal("expected SwitchableTransport preserved across terminal sender recovery")
	}
	if newSender == origSender || newRetirer == origRetirer || newCtrl == origCtrl {
		t.Fatal("expected fresh AudioSender, StreamRetirer, and PlaybackController after terminal sender recovery")
	}
	if sess.PlaybackSnapshot().State != PlaybackPlaying {
		t.Fatalf("expected PlaybackPlaying after rebuild, got %+v", sess.PlaybackSnapshot())
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestSessionCloseBoundedWhenWriteOpusRemainsStuckAfterForceClose(t *testing.T) {
	t.Run("SessionCloseAndConcurrentCloseBounded", func(t *testing.T) {
		hub := newFakeConnHub()
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var writeOnce sync.Once
		var unblocked atomic.Bool

		hub.onCreat = func(c *fakeVoiceConn) {
			c.writeFn = func(context.Context, []byte) error {
				writeOnce.Do(func() { close(writeEntered) })
				<-releaseWrite
				unblocked.Store(true)
				return net.ErrClosed
			}
		}

		sess, err := NewGuildSession(801, hub.Factory(), SessionOptions{
			DetachTimeout: 20 * time.Millisecond,
			CloseTimeout:  2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}

		sess.mu.Lock()
		origSender := sess.sender
		origWatchDone := sess.watchDone
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 8011); err != nil {
			close(releaseWrite)
			t.Fatalf("Join: %v", err)
		}
		waitChan(t, writeEntered, "wedged WriteOpus entered")

		closeErrCh1 := make(chan error, 1)
		closeErrCh2 := make(chan error, 1)
		close1Started := make(chan struct{})
		closeWait2 := make(chan struct{})
		var startOnce, wait2Once sync.Once
		sess.mu.Lock()
		sess.onWaitCleanup = func(point string) {
			switch point {
			case "close_wait_prior":
				startOnce.Do(func() { close(close1Started) })
			case "close_wait_done":
				wait2Once.Do(func() { close(closeWait2) })
			}
		}
		sess.mu.Unlock()

		start := time.Now()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer cancel()
			closeErrCh1 <- sess.Close(ctx)
		}()
		waitChan(t, close1Started, "primary Close started")
		go func() {
			closeErrCh2 <- sess.Close(context.Background())
		}()
		waitChan(t, closeWait2, "concurrent Close waiting on closeDone")

		var err1, err2 error
		select {
		case err1 = <-closeErrCh1:
		case <-time.After(1 * time.Second):
			close(releaseWrite)
			t.Fatalf("primary Close hung beyond bounded budget")
		}
		select {
		case err2 = <-closeErrCh2:
		case <-time.After(1 * time.Second):
			close(releaseWrite)
			t.Fatalf("concurrent Close hung beyond bounded budget")
		}
		elapsed := time.Since(start)
		if elapsed > 600*time.Millisecond {
			close(releaseWrite)
			t.Fatalf("Close exceeded expected shared budget: %s", elapsed)
		}

		if err1 == nil || !errors.Is(err1, ErrWatcherShutdownTimeout) || !errors.Is(err1, ErrTransportDetachTimeout) || !errors.Is(err1, ErrSenderShutdownTimeout) {
			close(releaseWrite)
			t.Fatalf("expected incomplete shutdown error wrapping watcher/detach/sender timeout, got %v", err1)
		}
		if err2 == nil || err2.Error() != err1.Error() {
			close(releaseWrite)
			t.Fatalf("concurrent Close error = %v, want exact cached %v", err2, err1)
		}
		if err := sess.waitClosed(context.Background()); err != nil {
			close(releaseWrite)
			t.Fatalf("closeDone not published: %v", err)
		}
		if conns := hub.Conns(801); len(conns) != 1 || conns[0].CloseCount() != 1 {
			close(releaseWrite)
			t.Fatalf("expected single VoiceConn closed once, got %v", len(conns))
		}

		// Cleanly release the wedged WriteOpus and verify sender + watcher exit cleanly.
		close(releaseWrite)
		waitChan(t, origSender.Done(), "sender Done after unblocking WriteOpus")
		waitChan(t, origWatchDone, "watcher done after unblocking WriteOpus")
		if !unblocked.Load() {
			t.Fatal("expected blocked WriteOpus to observe release")
		}
	})

	t.Run("ManagerShutdownBounded", func(t *testing.T) {
		hub := newFakeConnHub()
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var writeOnce sync.Once
		hub.onCreat = func(c *fakeVoiceConn) {
			c.writeFn = func(context.Context, []byte) error {
				writeOnce.Do(func() { close(writeEntered) })
				<-releaseWrite
				return net.ErrClosed
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				DetachTimeout: 20 * time.Millisecond,
				CloseTimeout:  120 * time.Millisecond,
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		if err := mgr.Join(context.Background(), 802, 8021); err != nil {
			close(releaseWrite)
			t.Fatalf("mgr.Join: %v", err)
		}
		sess, ok := mgr.Get(802)
		if !ok {
			close(releaseWrite)
			t.Fatal("expected session in manager")
		}
		sess.mu.Lock()
		origWatchDone := sess.watchDone
		sess.mu.Unlock()

		waitChan(t, writeEntered, "manager wedged WriteOpus entered")

		shutCtx, shutCancel := context.WithTimeout(context.Background(), 140*time.Millisecond)
		defer shutCancel()
		start := time.Now()
		shutErr := mgr.Shutdown(shutCtx)
		elapsed := time.Since(start)
		if shutErr == nil {
			close(releaseWrite)
			t.Fatal("expected non-nil bounded shutdown error")
		}
		if elapsed > 600*time.Millisecond {
			close(releaseWrite)
			t.Fatalf("mgr.Shutdown exceeded shared budget: %s", elapsed)
		}

		close(releaseWrite)
		waitChan(t, origWatchDone, "manager session watcher drained after unblock")
	})
}

func TestSessionAtMostOnceVoiceConnClose(t *testing.T) {
	t.Run("TerminalSenderExitDuringMoveBetweenClaimAndDetach", func(t *testing.T) {
		hub := newFakeConnHub()
		var failConn1 atomic.Bool
		hub.onCreat = func(c *fakeVoiceConn) {
			if c.id == 1 {
				c.writeFn = func(context.Context, []byte) error {
					if failConn1.Load() {
						return disgovoice.ErrGatewayNotConnected
					}
					return nil
				}
			}
		}

		sess, err := NewGuildSession(810, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8101); err != nil {
			t.Fatalf("Join1: %v", err)
		}
		hub.Conns(810)[0].WaitWrites(t, 2, 2*time.Second)

		beforeDetach := make(chan struct{})
		releaseDetach := make(chan struct{})
		watcherExited := make(chan struct{})
		var exitOnce sync.Once
		sess.mu.Lock()
		sess.onMoveBeforeDetach = func() {
			close(beforeDetach)
			<-releaseDetach
		}
		sess.onWatcherExit = func() {
			exitOnce.Do(func() { close(watcherExited) })
		}
		sess.mu.Unlock()

		moveErrCh := make(chan error, 1)
		go func() {
			moveErrCh <- sess.Move(context.Background(), 8102)
		}()

		waitChan(t, beforeDetach, "Move paused between claim and Detach")
		failConn1.Store(true)
		waitChan(t, watcherExited, "terminal sender watcher exited during Move")
		close(releaseDetach)

		moveErr := <-moveErrCh
		if !errors.Is(moveErr, disgovoice.ErrGatewayNotConnected) {
			t.Fatalf("Move err = %v, want ErrGatewayNotConnected", moveErr)
		}

		conns := hub.Conns(810)
		if len(conns) != 1 || conns[0].CloseCount() != 1 {
			t.Fatalf("expected exactly 1 conn closed once, got len=%d close0=%d", len(conns), conns[0].CloseCount())
		}
		if snap := sess.Snapshot(); snap.State != StateDisconnected || !errors.Is(snap.LastErr, disgovoice.ErrGatewayNotConnected) {
			t.Fatalf("expected Disconnected with ErrGatewayNotConnected, got %+v", snap)
		}

		sess.mu.Lock()
		sess.onMoveBeforeDetach = nil
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 8103); err != nil {
			t.Fatalf("recovery Join after Move terminal failure: %v", err)
		}
		hub.Conns(810)[1].WaitWrites(t, 2, 2*time.Second)
		hub.AssertZeroWritesAfterClose(t)
	})

	runForcedReDrainFail := func(t *testing.T, name string, action func(s *GuildSession)) {
		t.Helper()
		hub := newFakeConnHub()
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var enterOnce sync.Once
		hub.onCreat = func(c *fakeVoiceConn) {
			if c.id == 1 {
				c.writeFn = func(context.Context, []byte) error {
					enterOnce.Do(func() { close(writeEntered) })
					<-releaseWrite
					return net.ErrClosed
				}
			}
		}

		sess, err := NewGuildSession(811, hub.Factory(), SessionOptions{
			DetachTimeout: 20 * time.Millisecond,
			CloseTimeout:  120 * time.Millisecond,
		})
		if err != nil {
			close(releaseWrite)
			t.Fatalf("NewGuildSession: %v", err)
		}

		sess.mu.Lock()
		origWatchDone := sess.watchDone
		sess.mu.Unlock()

		if err := sess.Join(context.Background(), 8111); err != nil {
			close(releaseWrite)
			t.Fatalf("Join: %v", err)
		}
		waitChan(t, writeEntered, name+" stuck WriteOpus")

		moveErr := sess.Move(context.Background(), 8112)
		if !errors.Is(moveErr, ErrTransportDetachTimeout) {
			close(releaseWrite)
			t.Fatalf("%s Move err = %v, want ErrTransportDetachTimeout", name, moveErr)
		}

		action(sess)

		conns := hub.Conns(811)
		if len(conns) != 1 || conns[0].CloseCount() != 1 {
			close(releaseWrite)
			t.Fatalf("%s expected single old conn CloseCount == 1, got len=%d close0=%d", name, len(conns), conns[0].CloseCount())
		}

		close(releaseWrite)
		_ = sess.Close(context.Background())
		waitChan(t, origWatchDone, name+" watcher exited")
		if conns[0].CloseCount() != 1 {
			t.Fatalf("%s expected CloseCount == 1 after final cleanup, got %d", name, conns[0].CloseCount())
		}
	}

	t.Run("ForcedCloseFailedReDrainThenLeave", func(t *testing.T) {
		runForcedReDrainFail(t, "Leave", func(s *GuildSession) {
			_ = s.Leave(context.Background())
		})
	})

	t.Run("ForcedCloseFailedReDrainThenClose", func(t *testing.T) {
		runForcedReDrainFail(t, "Close", func(s *GuildSession) {
			_ = s.Close(context.Background())
		})
	})

	t.Run("ForcedCloseFailedReDrainThenExternalDisconnect", func(t *testing.T) {
		runForcedReDrainFail(t, "ExternalDisconnect", func(s *GuildSession) {
			s.OnVoiceStateUpdate(nil)
		})
	})

	t.Run("ConcurrentCleanupAttemptsOnOwnedVoiceConn", func(t *testing.T) {
		raw := newFakeVoiceConn(1, 812)
		closeEntered := make(chan struct{})
		releaseClose := make(chan struct{})
		var enterOnce sync.Once
		raw.closeFn = func(context.Context) {
			enterOnce.Do(func() { close(closeEntered) })
			<-releaseClose
		}
		owned := newOwnedVoiceConn(raw)

		const workers = 16
		var wg sync.WaitGroup
		unblockedEarly := atomic.Bool{}
		var released atomic.Bool
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				owned.Close(context.Background())
				if !released.Load() {
					unblockedEarly.Store(true)
				}
			}()
		}

		waitChan(t, closeEntered, "ownedVoiceConn Close entered")
		released.Store(true)
		close(releaseClose)
		wg.Wait()

		if unblockedEarly.Load() {
			t.Fatal("concurrent Close caller returned before single Close finished")
		}
		if raw.CloseCount() != 1 {
			t.Fatalf("expected raw CloseCount == 1, got %d", raw.CloseCount())
		}
	})
}

type failingToneSource struct {
	*audio.ToneSource
	failAfter int
	err       error
	calls     atomic.Int32
}

func (s *failingToneSource) NextFrame() ([]byte, error) {
	if int(s.calls.Add(1)) > s.failAfter {
		return nil, s.err
	}
	return s.ToneSource.NextFrame()
}

func TestSessionAuthoritativeStateIndependentOfObserver(t *testing.T) {
	t.Run("DownstreamObserverPanics", func(t *testing.T) {
		panicObs := PlaybackObserverFunc(func(_ context.Context, _ PlaybackEvent) {
			panic("boom downstream observer")
		})

		// Tone mode: finite EOF still updates GuildSession even when observer panics on every event.
		hubTone := newFakeConnHub()
		sessTone, err := NewGuildSession(820, hubTone.Factory(), SessionOptions{
			Tone: audio.ToneOptions{MaxFrames: 3},
			Controller: ControllerOptions{
				Observer: panicObs,
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession tone: %v", err)
		}
		defer func() { _ = sessTone.Close(context.Background()) }()

		if err := sessTone.Join(context.Background(), 8201); err != nil {
			t.Fatalf("Join tone: %v", err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap := sessTone.Snapshot()
			if snap.State == StatePaused && snap.SourceEOF && snap.Stats.SilenceFramesSent == DefaultSilenceTrailFrames {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if snap := sessTone.Snapshot(); snap.State != StatePaused || !snap.SourceEOF {
			t.Fatalf("tone EOF drifted under panicking observer: %+v", snap)
		}
		if err := sessTone.Resume(); !errors.Is(err, ErrSourceExhausted) {
			t.Fatalf("Resume after EOF = %v, want ErrSourceExhausted", err)
		}
		if err := sessTone.Skip(550); !errors.Is(err, ErrSourceExhausted) {
			t.Fatalf("Skip after EOF = %v, want ErrSourceExhausted", err)
		}

		// Explicit mode: Pause/Resume keep GuildSession authoritative even when observer panics.
		hubExp := newFakeConnHub()
		prov := newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			src, _, rel := newGatedFakeTrackSource(t, []byte{0x11}, []byte{0x12}, []byte{0x13})
			t.Cleanup(rel)
			return src, nil
		})
		sessExp, err := NewGuildSession(821, hubExp.Factory(), SessionOptions{
			TrackProvider: prov,
			Controller: ControllerOptions{
				Observer: panicObs,
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession explicit: %v", err)
		}
		defer func() { _ = sessExp.Close(context.Background()) }()

		if err := sessExp.Join(context.Background(), 8211); err != nil {
			t.Fatalf("Join explicit: %v", err)
		}
		if err := sessExp.Controller().Play(context.Background(), TrackDescriptor{TrackID: "obs-panic-explicit"}); err != nil {
			t.Fatalf("Play explicit: %v", err)
		}
		if err := sessExp.Pause(); err != nil {
			t.Fatalf("Pause explicit: %v", err)
		}
		if sessExp.State() != StatePaused || sessExp.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused, got %s/%s", sessExp.State(), sessExp.PlaybackSnapshot().State)
		}
		if err := sessExp.Resume(); err != nil {
			t.Fatalf("Resume explicit: %v", err)
		}
		if sessExp.State() != StatePlaying || sessExp.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected StatePlaying/PlaybackPlaying, got %s/%s", sessExp.State(), sessExp.PlaybackSnapshot().State)
		}
	})

	t.Run("ExplicitModePausePlayPause", func(t *testing.T) {
		hub := newFakeConnHub()
		prov := newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			src, _, rel := newGatedFakeTrackSource(t, []byte{0x21}, []byte{0x22}, []byte{0x23})
			t.Cleanup(rel)
			return src, nil
		})
		sess, err := NewGuildSession(822, hub.Factory(), SessionOptions{TrackProvider: prov})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8221); err != nil {
			t.Fatalf("Join: %v", err)
		}
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-A"}); err != nil {
			t.Fatalf("Play A: %v", err)
		}
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause A: %v", err)
		}
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-B"}); err != nil {
			t.Fatalf("Play B: %v", err)
		}
		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected StatePlaying/PlaybackPlaying after Play B, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause B must not no-op: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused after Pause B, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})

	t.Run("ExplicitModeStopPlayPause", func(t *testing.T) {
		hub := newFakeConnHub()
		prov := newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			src, _, rel := newGatedFakeTrackSource(t, []byte{0x31}, []byte{0x32}, []byte{0x33})
			t.Cleanup(rel)
			return src, nil
		})
		sess, err := NewGuildSession(823, hub.Factory(), SessionOptions{TrackProvider: prov})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8231); err != nil {
			t.Fatalf("Join: %v", err)
		}
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-A"}); err != nil {
			t.Fatalf("Play A: %v", err)
		}
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause A: %v", err)
		}
		if err := sess.Controller().Stop(context.Background()); err != nil {
			t.Fatalf("Controller.Stop: %v", err)
		}
		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackIdle {
			t.Fatalf("expected connected StatePlaying & PlaybackIdle after Stop, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-B"}); err != nil {
			t.Fatalf("Play B: %v", err)
		}
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause B after Stop: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused after Pause B, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})

	t.Run("DelayedToneEOFDeliveredAfterLeaveAndRejoin", func(t *testing.T) {
		hub := newFakeConnHub()
		eofObsEntered := make(chan struct{})
		releaseObs := make(chan struct{})
		obsReleased := make(chan struct{})
		var enterOnce, doneOnce sync.Once
		var maxFrames atomic.Int32
		maxFrames.Store(2)

		obs := PlaybackObserverFunc(func(_ context.Context, ev PlaybackEvent) {
			if ev.Type == PlaybackEventTrackEnded && ev.EndReason == TrackEndFinished {
				enterOnce.Do(func() { close(eofObsEntered) })
				<-releaseObs
				doneOnce.Do(func() { close(obsReleased) })
			}
		})

		sess, err := NewGuildSession(824, hub.Factory(), SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				return audio.NewToneSource(audio.ToneOptions{
					FrequencyHz: freq,
					MaxFrames:   int(maxFrames.Load()),
				})
			},
			Controller: ControllerOptions{
				Observer: obs,
			},
		})
		if err != nil {
			close(releaseObs)
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8241); err != nil {
			close(releaseObs)
			t.Fatalf("Join1: %v", err)
		}
		waitChan(t, eofObsEntered, "observer entered on tone1 EOF")
		if err := sess.Leave(context.Background()); err != nil {
			close(releaseObs)
			t.Fatalf("Leave: %v", err)
		}

		maxFrames.Store(0) // infinite tone for Join2
		if err := sess.Join(context.Background(), 8242); err != nil {
			close(releaseObs)
			t.Fatalf("Join2: %v", err)
		}
		hub.Conns(824)[1].WaitWrites(t, 2, 2*time.Second)

		close(releaseObs)
		waitChan(t, obsReleased, "delayed observer finished")

		snap := sess.Snapshot()
		if snap.State != StatePlaying || snap.SourceEOF {
			t.Fatalf("delayed tone1 EOF corrupted tone2: %+v", snap)
		}
		if err := sess.Skip(550); err != nil {
			t.Fatalf("Skip after delayed tone1 EOF: %v", err)
		}
	})

	t.Run("DelayedPauseEventFromEarlierTrack", func(t *testing.T) {
		hub := newFakeConnHub()
		pauseObsEntered := make(chan struct{})
		releasePauseObs := make(chan struct{})
		pauseObsDone := make(chan struct{})
		var enterOnce, doneOnce sync.Once

		obs := PlaybackObserverFunc(func(_ context.Context, ev PlaybackEvent) {
			if ev.Type == PlaybackEventTrackPaused {
				enterOnce.Do(func() { close(pauseObsEntered) })
				<-releasePauseObs
				doneOnce.Do(func() { close(pauseObsDone) })
			}
		})
		prov := newFakeTrackProvider(func(context.Context, TrackDescriptor) (audio.TrackSource, error) {
			src, _, rel := newGatedFakeTrackSource(t, []byte{0x41}, []byte{0x42}, []byte{0x43})
			t.Cleanup(rel)
			return src, nil
		})
		sess, err := NewGuildSession(825, hub.Factory(), SessionOptions{
			TrackProvider: prov,
			Controller: ControllerOptions{
				Observer: obs,
			},
		})
		if err != nil {
			close(releasePauseObs)
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8251); err != nil {
			close(releasePauseObs)
			t.Fatalf("Join: %v", err)
		}
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-A"}); err != nil {
			close(releasePauseObs)
			t.Fatalf("Play A: %v", err)
		}
		if err := sess.Pause(); err != nil {
			close(releasePauseObs)
			t.Fatalf("Pause A: %v", err)
		}
		waitChan(t, pauseObsEntered, "observer entered on TrackPaused A")

		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-B"}); err != nil {
			close(releasePauseObs)
			t.Fatalf("Play B: %v", err)
		}
		close(releasePauseObs)
		waitChan(t, pauseObsDone, "delayed TrackPaused observer exited")

		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected StatePlaying/PlaybackPlaying after delayed TrackPaused, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause B failed: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused after Pause B, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})

	t.Run("ToneSourceNonEOFFailure", func(t *testing.T) {
		hub := newFakeConnHub()
		errRead := errors.New("tone frame read failed")
		var seq atomic.Int32
		sess, err := NewGuildSession(826, hub.Factory(), SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				if seq.Add(1) == 1 {
					return &failingToneSource{ToneSource: base, failAfter: 2, err: errRead}, nil
				}
				return base, nil
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8261); err != nil {
			t.Fatalf("Join: %v", err)
		}

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap := sess.Snapshot()
			ps := sess.PlaybackSnapshot()
			if ps.State == PlaybackIdle && snap.State == StatePaused && snap.LastErr != nil {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		snap := sess.Snapshot()
		if snap.State != StatePaused || snap.SourceEOF || !errors.Is(snap.LastErr, errRead) {
			t.Fatalf("unexpected non-EOF tone failure snapshot: %+v", snap)
		}
		if ps := sess.PlaybackSnapshot(); ps.State != PlaybackIdle || !errors.Is(ps.LastErr, errRead) {
			t.Fatalf("unexpected controller snapshot after non-EOF tone failure: %+v", ps)
		}
		if err := sess.Pause(); !errors.Is(err, ErrNothingPlaying) {
			t.Fatalf("Pause = %v, want ErrNothingPlaying", err)
		}
		if err := sess.Resume(); !errors.Is(err, ErrNothingPlaying) {
			t.Fatalf("Resume = %v, want ErrNothingPlaying", err)
		}
		if err := sess.Skip(550); !errors.Is(err, ErrNothingPlaying) {
			t.Fatalf("Skip = %v, want ErrNothingPlaying", err)
		}

		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave after tone failure: %v", err)
		}
		if err := sess.Join(context.Background(), 8262); err != nil {
			t.Fatalf("recovery Join after tone failure: %v", err)
		}
		hub.Conns(826)[1].WaitWrites(t, 2, 2*time.Second)
		if snap := sess.Snapshot(); snap.State != StatePlaying || snap.LastErr != nil {
			t.Fatalf("unexpected snapshot after recovery Join: %+v", snap)
		}
	})

	t.Run("FailedToneJoinCleanup", func(t *testing.T) {
		hub := newFakeConnHub()
		errSrc := errors.New("source factory boom")
		var fail atomic.Bool
		fail.Store(true)

		sess, err := NewGuildSession(827, hub.Factory(), SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				if fail.Load() {
					return nil, errSrc
				}
				return audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8271); !errors.Is(err, errSrc) {
			t.Fatalf("Join err = %v, want %v", err, errSrc)
		}
		sess.mu.Lock()
		toneSrc := sess.activeToneSrc
		trackID := sess.activeToneTrackID
		sess.mu.Unlock()
		if toneSrc != nil || trackID != "" {
			t.Fatalf("expected cleared tone references after failed Join, got src=%v id=%q", toneSrc, trackID)
		}
		if conns := hub.Conns(827); len(conns) != 1 || conns[0].CloseCount() != 1 || sess.State() != StateIdle {
			t.Fatalf("unexpected state/conn after failed tone Join: state=%s conns=%d", sess.State(), len(conns))
		}

		fail.Store(false)
		if err := sess.Join(context.Background(), 8272); err != nil {
			t.Fatalf("recovery Join after failed tone Join: %v", err)
		}
		hub.Conns(827)[1].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("FailedMoveWithCloseErrSource", func(t *testing.T) {
		hub := newFakeConnHub()
		errClose := errors.New("stale close boom")
		errOpen := errors.New("move open fail")
		var connSeq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if connSeq.Add(1) == 2 {
				c.openFn = func(context.Context, snowflake.ID) error { return errOpen }
			}
		}

		sess, err := NewGuildSession(828, hub.Factory(), SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				base, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				return &closeErrSource{ToneSource: base, closeErr: errClose}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}

		if err := sess.Join(context.Background(), 8281); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(828)[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Move(context.Background(), 8282); !errors.Is(err, errOpen) {
			t.Fatalf("Move = %v, want %v", err, errOpen)
		}
		sess.mu.Lock()
		toneSrc := sess.activeToneSrc
		trackID := sess.activeToneTrackID
		sess.mu.Unlock()
		if toneSrc != nil || trackID != "" {
			t.Fatalf("expected activeToneSrc cleared after failed Move, got src=%v id=%q", toneSrc, trackID)
		}
		if ps := sess.PlaybackSnapshot(); ps.State != PlaybackIdle {
			t.Fatalf("expected PlaybackIdle after failed Move, got %+v", ps)
		}
		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave must not surface stale closeErr: %v", err)
		}
		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("Close must not surface stale closeErr: %v", err)
		}
	})
}

func TestSessionConcurrentPauseResumeDuringMove(t *testing.T) {
	t.Run("PauseDuringMoveThenResumeAfterMove", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Entered := make(chan struct{})
		releaseOpen2 := make(chan struct{})
		var openOnce sync.Once
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(context.Context, snowflake.ID) error {
					openOnce.Do(func() { close(open2Entered) })
					<-releaseOpen2
					return nil
				}
			}
		}

		sess, err := NewGuildSession(830, hub.Factory(), SessionOptions{})
		if err != nil {
			close(releaseOpen2)
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8301); err != nil {
			close(releaseOpen2)
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(830)[0].WaitWrites(t, 2, 2*time.Second)

		moveErr := make(chan error, 1)
		go func() {
			moveErr <- sess.Move(context.Background(), 8302)
		}()

		waitChan(t, open2Entered, "Move held in conn2.Open")
		if err := sess.Pause(); err != nil {
			close(releaseOpen2)
			t.Fatalf("Pause during Move: %v", err)
		}
		if ps := sess.PlaybackSnapshot(); ps.State != PlaybackPaused {
			close(releaseOpen2)
			t.Fatalf("expected PlaybackPaused during Move, got %+v", ps)
		}

		close(releaseOpen2)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused after Move, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}

		if err := sess.Resume(); err != nil {
			t.Fatalf("Resume after Move: %v", err)
		}
		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected StatePlaying/PlaybackPlaying after Resume, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})

	t.Run("ResumeDuringMoveThenPauseAfterMove", func(t *testing.T) {
		hub := newFakeConnHub()
		open2Entered := make(chan struct{})
		releaseOpen2 := make(chan struct{})
		var openOnce sync.Once
		var seq atomic.Int32
		hub.onCreat = func(c *fakeVoiceConn) {
			if seq.Add(1) == 2 {
				c.openFn = func(context.Context, snowflake.ID) error {
					openOnce.Do(func() { close(open2Entered) })
					<-releaseOpen2
					return nil
				}
			}
		}

		sess, err := NewGuildSession(831, hub.Factory(), SessionOptions{})
		if err != nil {
			close(releaseOpen2)
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8311); err != nil {
			close(releaseOpen2)
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(831)[0].WaitWrites(t, 2, 2*time.Second)

		if err := sess.Pause(); err != nil {
			close(releaseOpen2)
			t.Fatalf("pre-Move Pause: %v", err)
		}

		moveErr := make(chan error, 1)
		go func() {
			moveErr <- sess.Move(context.Background(), 8312)
		}()

		waitChan(t, open2Entered, "Move held in conn2.Open")
		if err := sess.Resume(); err != nil {
			close(releaseOpen2)
			t.Fatalf("Resume during Move: %v", err)
		}
		if ps := sess.PlaybackSnapshot(); ps.State != PlaybackPlaying {
			close(releaseOpen2)
			t.Fatalf("expected PlaybackPlaying during Move, got %+v", ps)
		}

		close(releaseOpen2)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move: %v", err)
		}
		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected StatePlaying/PlaybackPlaying after Move, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}

		if err := sess.Pause(); err != nil {
			t.Fatalf("Pause after Move: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected StatePaused/PlaybackPaused after Pause, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})

	t.Run("PauseAndResumeRacingMoveAttach", func(t *testing.T) {
		hub := newFakeConnHub()
		sess, err := NewGuildSession(832, hub.Factory(), SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 8321); err != nil {
			t.Fatalf("Join: %v", err)
		}
		hub.Conns(832)[0].WaitWrites(t, 2, 2*time.Second)

		// Race Pause directly against Move Step 5 Attach.
		attachEntered := make(chan struct{})
		releaseAttach := make(chan struct{})
		var attachOnce sync.Once
		sess.mu.Lock()
		sess.onMoveBeforeAttach = func() {
			attachOnce.Do(func() { close(attachEntered) })
			<-releaseAttach
		}
		sess.mu.Unlock()

		moveErr := make(chan error, 1)
		go func() {
			moveErr <- sess.Move(context.Background(), 8322)
		}()
		waitChan(t, attachEntered, "Move held before Attach")

		pauseErr := make(chan error, 1)
		go func() {
			pauseErr <- sess.Pause()
		}()
		close(releaseAttach)
		if err := <-moveErr; err != nil {
			t.Fatalf("Move 1: %v", err)
		}
		if err := <-pauseErr; err != nil {
			t.Fatalf("Pause racing Attach: %v", err)
		}
		if sess.State() != StatePaused || sess.PlaybackSnapshot().State != PlaybackPaused {
			t.Fatalf("expected agreed paused state after Pause vs Move race, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}

		// Race Resume directly against a second Move Step 5 Attach.
		attach2Entered := make(chan struct{})
		releaseAttach2 := make(chan struct{})
		var attach2Once sync.Once
		sess.mu.Lock()
		sess.onMoveBeforeAttach = func() {
			attach2Once.Do(func() { close(attach2Entered) })
			<-releaseAttach2
		}
		sess.mu.Unlock()

		move2Err := make(chan error, 1)
		go func() {
			move2Err <- sess.Move(context.Background(), 8323)
		}()
		waitChan(t, attach2Entered, "Move 2 held before Attach")

		resumeErr := make(chan error, 1)
		go func() {
			resumeErr <- sess.Resume()
		}()
		close(releaseAttach2)
		if err := <-move2Err; err != nil {
			t.Fatalf("Move 2: %v", err)
		}
		if err := <-resumeErr; err != nil {
			t.Fatalf("Resume racing Attach: %v", err)
		}
		if sess.State() != StatePlaying || sess.PlaybackSnapshot().State != PlaybackPlaying {
			t.Fatalf("expected agreed playing state after Resume vs Move race, got %s/%s", sess.State(), sess.PlaybackSnapshot().State)
		}
	})
}
