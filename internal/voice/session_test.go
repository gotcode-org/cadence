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

package voice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/dave"
)

type fakeVoiceConn struct {
	mu           sync.Mutex
	channelID    *snowflake.ID
	tr           Transport
	openFn       func(ctx context.Context, channelID snowflake.ID) error
	closeFn      func(ctx context.Context) error
	closeErr     error
	expectAck    bool
	removed      bool
	closeCount   atomic.Int32
	daveSnap     dave.Snapshot
	hasDAVE      bool
	epochCode    string
	epochErr     error
	waitReadyDur time.Duration
	waitReadyErr error
	openCount    int
	lastSelfMute bool
	lastSelfDeaf bool
}

func newFakeVoiceConn() *fakeVoiceConn {
	return &fakeVoiceConn{removed: true}
}

func (c *fakeVoiceConn) Open(ctx context.Context, channelID snowflake.ID, selfMute, selfDeaf bool) error {
	c.mu.Lock()
	c.openCount++
	c.lastSelfMute = selfMute
	c.lastSelfDeaf = selfDeaf
	fn := c.openFn
	c.mu.Unlock()
	if fn != nil {
		if err := fn(ctx, channelID); err != nil {
			return err
		}
	}
	c.mu.Lock()
	id := channelID
	c.channelID = &id
	c.mu.Unlock()
	return nil
}

func (c *fakeVoiceConn) Close(ctx context.Context) error {
	c.closeCount.Add(1)
	c.mu.Lock()
	fn := c.closeFn
	err := c.closeErr
	c.channelID = nil
	c.mu.Unlock()
	if fn != nil {
		if fnErr := fn(ctx); fnErr != nil {
			return fnErr
		}
	}
	return err
}

func (c *fakeVoiceConn) ChannelID() *snowflake.ID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.channelID
}

func (c *fakeVoiceConn) expectsDisconnectAck() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.expectAck
}

func (c *fakeVoiceConn) removedFromManager() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.removed
}

func (c *fakeVoiceConn) DAVESnapshot() (dave.Snapshot, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.daveSnap, c.hasDAVE
}

func (c *fakeVoiceConn) EpochCode(_ context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epochCode, c.epochErr
}

func (c *fakeVoiceConn) WaitDAVEReady(_ context.Context) (time.Duration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waitReadyDur, c.waitReadyErr
}

func (c *fakeVoiceConn) voiceTransport() Transport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tr
}

// ======================================================================================
// TestGuildSessionJoinAndRepeatedJoin
// ======================================================================================
// TestGuildSessionJoinAndRepeatedJoin verifies constructor validation, initial Join,
// idempotent same-channel Join, and rejection of conflicting channel Join.
func TestGuildSessionJoinAndRepeatedJoin(t *testing.T) {
	if _, err := NewGuildSession(0, func(snowflake.ID) (VoiceConn, error) { return nil, nil }, SessionOptions{}); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("NewGuildSession(0) = %v, want ErrInvalidGuildID", err)
	}
	if _, err := NewGuildSession(1, nil, SessionOptions{}); !errors.Is(err, ErrNilConnFactory) {
		t.Fatalf("NewGuildSession(nil factory) = %v, want ErrNilConnFactory", err)
	}
	if _, err := NewGuildSession(1, func(snowflake.ID) (VoiceConn, error) { return nil, nil }, SessionOptions{CloseTimeout: -time.Second}); !errors.Is(err, ErrInvalidTimeout) {
		t.Fatalf("NewGuildSession(negative timeout) = %v, want ErrInvalidTimeout", err)
	}

	var created []*fakeVoiceConn
	sess, err := NewGuildSession(100, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		created = append(created, c)
		return c, nil
	}, SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 0); !errors.Is(err, ErrInvalidChannelID) {
		t.Fatalf("Join(0) = %v, want ErrInvalidChannelID", err)
	}
	if err := sess.Join(context.Background(), 200); err != nil {
		t.Fatalf("Join(200) error: %v", err)
	}
	if sess.State() != StateConnected {
		t.Fatalf("State() = %s, want connected", sess.State())
	}

	// Repeated Join to the same channel is idempotent and does not open a second conn.
	if err := sess.Join(context.Background(), 200); err != nil {
		t.Fatalf("repeated Join(200) error: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("created connections = %d, want 1", len(created))
	}

	// Join to a different channel while connected returns ErrAlreadyConnected.
	if err := sess.Join(context.Background(), 201); !errors.Is(err, ErrAlreadyConnected) {
		t.Fatalf("Join(201) = %v, want ErrAlreadyConnected", err)
	}
}

// ======================================================================================
// TestGuildSessionMoveAndDisconnectEchoSync
// ======================================================================================
// TestGuildSessionMoveAndDisconnectEchoSync verifies Move disconnect-echo
// synchronization, timeout handling, manager-removal check, and failed Move rollback.
func TestGuildSessionMoveAndDisconnectEchoSync(t *testing.T) {
	t.Run("DelayedDisconnectEchoConsumed", func(t *testing.T) {
		var conns []*fakeVoiceConn
		sess, err := NewGuildSession(101, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.expectAck = true
			conns = append(conns, c)
			return c, nil
		}, SessionOptions{MoveDisconnectTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}

		waitingAck := make(chan struct{})
		sess.onWaitMoveAck = func() {
			close(waitingAck)
		}

		moveErr := make(chan error, 1)
		go func() {
			moveErr <- sess.Move(context.Background(), 20)
		}()

		<-waitingAck
		// Simulate delayed nil voice-state echo from the old connection.
		sess.OnVoiceStateUpdate(nil)

		if err := <-moveErr; err != nil {
			t.Fatalf("Move(20) error: %v", err)
		}
		if sess.State() != StateConnected || sess.Snapshot().ChannelID != 20 {
			t.Fatalf("post-Move snapshot = %+v, want connected on channel 20", sess.Snapshot())
		}
		if got := conns[0].closeCount.Load(); got != 1 {
			t.Fatalf("old conn closeCount = %d, want 1", got)
		}
	})

	t.Run("MissingDisconnectAckTimesOut", func(t *testing.T) {
		sess, err := NewGuildSession(102, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.expectAck = true
			return c, nil
		}, SessionOptions{MoveDisconnectTimeout: 20 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		if err := sess.Move(context.Background(), 20); !errors.Is(err, ErrMoveDisconnectAckTimeout) {
			t.Fatalf("Move(20) = %v, want ErrMoveDisconnectAckTimeout", err)
		}
		if sess.State() != StateDisconnected {
			t.Fatalf("State() after timeout = %s, want disconnected", sess.State())
		}
	})

	t.Run("OldConnStillRegistered", func(t *testing.T) {
		sess, err := NewGuildSession(103, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.removed = false
			return c, nil
		}, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		if err := sess.Move(context.Background(), 20); !errors.Is(err, ErrOldConnStillRegistered) {
			t.Fatalf("Move(20) = %v, want ErrOldConnStillRegistered", err)
		}
		if sess.State() != StateDisconnected {
			t.Fatalf("State() = %s, want disconnected", sess.State())
		}
	})

	t.Run("FailedMoveOpenRollsBackAndClosesReplacement", func(t *testing.T) {
		var conns []*fakeVoiceConn
		openBoom := errors.New("dial voice failed")
		sess, err := NewGuildSession(104, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			if len(conns) == 1 {
				c.openFn = func(context.Context, snowflake.ID) error { return openBoom }
			}
			conns = append(conns, c)
			return c, nil
		}, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		if err := sess.Move(context.Background(), 20); !errors.Is(err, openBoom) {
			t.Fatalf("Move(20) = %v, want openBoom", err)
		}
		if sess.State() != StateDisconnected || sess.Snapshot().ChannelID != 0 {
			t.Fatalf("post-failed-Move snapshot = %+v, want disconnected/0", sess.Snapshot())
		}
		if conns[1].closeCount.Load() != 1 {
			t.Fatalf("replacement conn closeCount = %d, want 1", conns[1].closeCount.Load())
		}
	})
}

// ======================================================================================
// TestGuildSessionLeaveFailedJoinAndExternalDisconnect
// ======================================================================================
// TestGuildSessionLeaveFailedJoinAndExternalDisconnect verifies Leave idempotency,
// failed Join cleanup, and external disconnect preemption of in-flight Join.
func TestGuildSessionLeaveFailedJoinAndExternalDisconnect(t *testing.T) {
	t.Run("LeaveAndRepeatedLeave", func(t *testing.T) {
		conn := newFakeVoiceConn()
		sess, err := NewGuildSession(105, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("Leave() error: %v", err)
		}
		if sess.State() != StateIdle || conn.closeCount.Load() != 1 {
			t.Fatalf("after Leave: state=%s closeCount=%d", sess.State(), conn.closeCount.Load())
		}
		if err := sess.Leave(context.Background()); err != nil {
			t.Fatalf("repeated Leave() error: %v", err)
		}
		if conn.closeCount.Load() != 1 {
			t.Fatalf("repeated Leave closed conn %d times, want 1", conn.closeCount.Load())
		}
	})

	t.Run("FailedJoinClosesConn", func(t *testing.T) {
		conn := newFakeVoiceConn()
		openErr := errors.New("udp failed")
		conn.openFn = func(context.Context, snowflake.ID) error { return openErr }
		sess, err := NewGuildSession(106, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); !errors.Is(err, openErr) {
			t.Fatalf("Join() = %v, want openErr", err)
		}
		if sess.State() != StateIdle || conn.closeCount.Load() != 1 {
			t.Fatalf("after failed Join: state=%s closeCount=%d", sess.State(), conn.closeCount.Load())
		}
	})

	t.Run("ExternalDisconnectPreemptsInFlightJoin", func(t *testing.T) {
		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		conn := newFakeVoiceConn()
		conn.openFn = func(ctx context.Context, _ snowflake.ID) error {
			close(openStarted)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-releaseOpen:
				return nil
			}
		}

		sess, err := NewGuildSession(107, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		joinErr := make(chan error, 1)
		go func() {
			joinErr <- sess.Join(context.Background(), 10)
		}()

		<-openStarted
		sess.OnVoiceStateUpdate(nil)
		close(releaseOpen)

		if err := <-joinErr; err == nil {
			t.Fatal("expected preempted Join to return error")
		}
		if sess.State() != StateDisconnected {
			t.Fatalf("State() = %s, want disconnected", sess.State())
		}
		if conn.closeCount.Load() != 1 {
			t.Fatalf("preempted Join conn closeCount = %d, want 1", conn.closeCount.Load())
		}
	})
}

// ======================================================================================
// TestGuildSessionConcurrencyBoundedCloseAndDAVE
// ======================================================================================
// TestGuildSessionConcurrencyBoundedCloseAndDAVE verifies concurrent operations,
// at-most-once closure, bounded Close timeout, and DAVE inspection/readiness.
func TestGuildSessionConcurrencyBoundedCloseAndDAVE(t *testing.T) {
	t.Run("ConcurrentOpsAndAtMostOnceClose", func(t *testing.T) {
		var (
			connsMu sync.Mutex
			conns   []*fakeVoiceConn
		)
		sess, err := NewGuildSession(108, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.hasDAVE = true
			c.daveSnap = dave.Snapshot{Ready: true, EpochID: 7, ProtocolVersion: 1}
			c.epochCode = "12345"
			c.waitReadyDur = 5 * time.Millisecond
			connsMu.Lock()
			conns = append(conns, c)
			connsMu.Unlock()
			return c, nil
		}, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}

		snap := sess.Snapshot()
		if !snap.HasDAVE || snap.DAVE.EpochID != 7 {
			t.Fatalf("Snapshot() DAVE = %+v, want EpochID 7", snap)
		}
		if code, err := sess.EpochCode(context.Background()); err != nil || code != "12345" {
			t.Fatalf("EpochCode() = (%q, %v), want (12345, nil)", code, err)
		}
		if dur, err := sess.WaitDAVEReady(context.Background()); err != nil || dur != 5*time.Millisecond {
			t.Fatalf("WaitDAVEReady() = (%s, %v), want (5ms, nil)", dur, err)
		}

		var wg sync.WaitGroup
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				switch idx % 4 {
				case 0:
					_ = sess.Join(context.Background(), 11)
				case 1:
					_ = sess.Move(context.Background(), 12)
				case 2:
					_ = sess.Leave(context.Background())
				case 3:
					_ = sess.Close(context.Background())
				}
			}(i)
		}
		wg.Wait()

		if err := sess.Close(context.Background()); err != nil {
			t.Fatalf("final Close() error: %v", err)
		}

		connsMu.Lock()
		defer connsMu.Unlock()
		if len(conns) == 0 {
			t.Fatal("expected at least one created connection")
		}
		for i, c := range conns {
			if got := c.closeCount.Load(); got != 1 {
				t.Fatalf("conn[%d] closeCount = %d, want 1", i, got)
			}
		}
	})

	t.Run("BoundedCloseWhenOpenStalls", func(t *testing.T) {
		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		defer close(releaseOpen)

		conn := newFakeVoiceConn()
		conn.openFn = func(_ context.Context, _ snowflake.ID) error {
			close(openStarted)
			<-releaseOpen
			return nil
		}

		sess, err := NewGuildSession(109, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{
			CloseTimeout: 25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}

		go func() {
			_ = sess.Join(context.Background(), 10)
		}()
		<-openStarted

		if err := sess.Close(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close(stalled Open) = %v, want DeadlineExceeded", err)
		}
	})
}

type fakeDAVESession struct {
	godave.Session
	closeErr error
}

func (s *fakeDAVESession) Close() error {
	return s.closeErr
}

type fakeDisGoConn struct {
	disgovoice.Conn
	daveSess godave.Session
}

func (c *fakeDisGoConn) Close(_ context.Context) {}
func (c *fakeDisGoConn) DAVE() godave.Session    { return c.daveSess }

// ======================================================================================
// TestGuildSessionCloseErrorAndTimeoutPropagation
// ======================================================================================
// TestGuildSessionCloseErrorAndTimeoutPropagation verifies that connection Close
// errors, deadlines, and DisGoVoiceConn DAVE CloseSession errors propagate to callers.
func TestGuildSessionCloseErrorAndTimeoutPropagation(t *testing.T) {
	t.Run("ConnCloseErrorPropagatesToConcurrentClose", func(t *testing.T) {
		closeBoom := errors.New("conn close failed")
		conn := newFakeVoiceConn()
		conn.closeErr = closeBoom
		sess, err := NewGuildSession(110, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}

		var wg sync.WaitGroup
		errs := make([]error, 3)
		for i := range errs {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = sess.Close(context.Background())
			}(i)
		}
		wg.Wait()
		for i, e := range errs {
			if !errors.Is(e, closeBoom) {
				t.Fatalf("Close[%d] = %v, want closeBoom", i, e)
			}
		}
		if !errors.Is(sess.Close(context.Background()), closeBoom) {
			t.Fatalf("repeated Close() did not return closeBoom")
		}
	})

	t.Run("ConnCloseTimeoutReturnsErrConnCloseTimeout", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		conn := newFakeVoiceConn()
		conn.closeFn = func(_ context.Context) error {
			<-release
			return nil
		}
		sess, err := NewGuildSession(111, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{
			CloseTimeout: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		if err := sess.Close(context.Background()); !errors.Is(err, ErrConnCloseTimeout) {
			t.Fatalf("Close(stalled conn) = %v, want ErrConnCloseTimeout", err)
		}
	})

	t.Run("DisGoVoiceConnPropagatesDAVECloseSessionError", func(t *testing.T) {
		daveErr := errors.New("dave close failed")
		f, err := dave.NewFactory(dave.FactoryOptions{})
		if err != nil {
			t.Fatalf("dave.NewFactory() error: %v", err)
		}
		dv := &DisGoVoiceConn{
			conn:        &fakeDisGoConn{daveSess: &fakeDAVESession{closeErr: daveErr}},
			daveFactory: f,
		}
		if err := dv.Close(context.Background()); !errors.Is(err, daveErr) {
			t.Fatalf("DisGoVoiceConn.Close() = %v, want daveErr", err)
		}
	})
}

// ======================================================================================
// TestGuildSessionLeaveDisconnectEchoBarrier
// ======================================================================================
// TestGuildSessionLeaveDisconnectEchoBarrier verifies that explicit Leave awaits
// Discord's disconnect echo while holding pendingCleanup, preventing delayed echoes
// from canceling a subsequent Join, and times out cleanly into a recoverable state.
func TestGuildSessionLeaveDisconnectEchoBarrier(t *testing.T) {
	t.Run("DelayedEchoConsumedBeforeSubsequentJoin", func(t *testing.T) {
		sess, err := NewGuildSession(112, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.expectAck = true
			return c, nil
		}, SessionOptions{MoveDisconnectTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}

		waitingAck := make(chan struct{})
		sess.onWaitMoveAck = func() {
			close(waitingAck)
		}

		leaveErr := make(chan error, 1)
		go func() {
			leaveErr <- sess.Leave(context.Background())
		}()
		<-waitingAck

		joinWaiting := make(chan struct{})
		sess.onWaitCleanup = func(point string) {
			if point == "join_pending_cleanup" {
				close(joinWaiting)
			}
		}

		joinErr := make(chan error, 1)
		go func() {
			joinErr <- sess.Join(context.Background(), 20)
		}()
		<-joinWaiting

		// Delayed disconnect echo arrives and is consumed by Leave, unblocking Join.
		sess.OnVoiceStateUpdate(nil)

		if err := <-leaveErr; err != nil {
			t.Fatalf("Leave() error: %v", err)
		}
		if err := <-joinErr; err != nil {
			t.Fatalf("subsequent Join(20) error: %v", err)
		}
		if sess.State() != StateConnected || sess.Snapshot().ChannelID != 20 {
			t.Fatalf("post-Join snapshot = %+v, want connected on channel 20", sess.Snapshot())
		}
	})

	t.Run("LeaveAckTimeoutLeavesRecoverableIdleState", func(t *testing.T) {
		sess, err := NewGuildSession(113, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.expectAck = true
			return c, nil
		}, SessionOptions{MoveDisconnectTimeout: 20 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		if err := sess.Leave(context.Background()); !errors.Is(err, ErrMoveDisconnectAckTimeout) {
			t.Fatalf("Leave() = %v, want ErrMoveDisconnectAckTimeout", err)
		}
		if sess.State() != StateIdle {
			t.Fatalf("State() after Leave ack timeout = %s, want idle", sess.State())
		}
		if err := sess.Join(context.Background(), 20); err != nil {
			t.Fatalf("subsequent Join(20) after Leave timeout error: %v", err)
		}
	})
}

// ======================================================================================
// TestGuildSessionMovePreemptedByCloseClosesOldConnOnce
// ======================================================================================
// TestGuildSessionMovePreemptedByCloseClosesOldConnOnce verifies that when Close
// cancels Move's opCtx before Move tears down oldConn, Move still completes
// oldConn.Close once within CloseTimeout before Close returns.
func TestGuildSessionMovePreemptedByCloseClosesOldConnOnce(t *testing.T) {
	var conns []*fakeVoiceConn
	sess, err := NewGuildSession(114, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		conns = append(conns, c)
		return c, nil
	}, SessionOptions{CloseTimeout: time.Second})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	if err := sess.Join(context.Background(), 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	beforeDetach := make(chan struct{})
	releaseMove := make(chan struct{})
	sess.onMoveBeforeDetach = func() {
		close(beforeDetach)
		<-releaseMove
	}
	sess.onWaitCleanup = func(point string) {
		if point == "close_wait_prior" {
			close(releaseMove)
		}
	}

	moveErr := make(chan error, 1)
	go func() {
		moveErr <- sess.Move(context.Background(), 20)
	}()
	<-beforeDetach

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if err := <-moveErr; !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("preempted Move() = %v, want ErrSessionClosed", err)
	}
	if len(conns) != 1 || conns[0].closeCount.Load() != 1 {
		t.Fatalf("old conn closeCount = %d (len=%d), want 1 before Close returns", conns[0].closeCount.Load(), len(conns))
	}
	if sess.State() != StateClosed {
		t.Fatalf("State() = %s, want closed", sess.State())
	}
}

// ======================================================================================
// TestGuildSessionAudioLifecycleMoveLeaveExternalDisconnect
// ======================================================================================
// TestGuildSessionAudioLifecycleMoveLeaveExternalDisconnect verifies that Move,
// Leave->Join, and external disconnect retain the AudioSender and TrackSource while
// isolating old transports.
func TestGuildSessionAudioLifecycleMoveLeaveExternalDisconnect(t *testing.T) {
	var trs []*fakeTransport
	sess, err := NewGuildSession(115, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		tr := newFakeTransport()
		c.tr = tr
		trs = append(trs, tr)
		return c, nil
	}, SessionOptions{DetachTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	var nextSeq atomic.Int32
	src := &fakeTrackSource{
		nextFn: func(ctx context.Context) ([]byte, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n := byte(nextSeq.Add(1))
			return []byte{n}, nil
		},
	}
	if err := sess.SetSource(context.Background(), src); err != nil {
		t.Fatalf("SetSource() error: %v", err)
	}
	if err := sess.Join(context.Background(), 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	// Wait for at least 1 audio frame on trs[0].
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(trs[0].Frames()) < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(trs[0].Frames()) == 0 {
		t.Fatal("expected frames on trs[0]")
	}

	// Move preserves source and resumes on trs[1].
	if err := sess.Move(context.Background(), 20); err != nil {
		t.Fatalf("Move(20) error: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(trs[1].Frames()) < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(trs[1].Frames()) == 0 {
		t.Fatal("expected frames on trs[1] after Move")
	}

	// Leave retains source; subsequent Join resumes on trs[2].
	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("Leave() error: %v", err)
	}
	if src.closeCount.Load() != 0 {
		t.Fatalf("Leave closed retained source")
	}
	if err := sess.Join(context.Background(), 30); err != nil {
		t.Fatalf("Join(30) after Leave error: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(trs[2].Frames()) < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(trs[2].Frames()) == 0 {
		t.Fatal("expected frames on trs[2] after Leave->Join")
	}

	// External disconnect retains source; subsequent Join resumes on trs[3].
	sess.OnVoiceStateUpdate(nil)
	if src.closeCount.Load() != 0 {
		t.Fatalf("external disconnect closed retained source")
	}
	if err := sess.Join(context.Background(), 40); err != nil {
		t.Fatalf("Join(40) after external disconnect error: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(trs[3].Frames()) < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(trs[3].Frames()) == 0 {
		t.Fatal("expected frames on trs[3] after external disconnect->Join")
	}
}

// ======================================================================================
// TestGuildSessionPauseTimeoutRecoveryAndWedgedClose
// ======================================================================================
// TestGuildSessionPauseTimeoutRecoveryAndWedgedClose verifies Move/Join recovery
// after PauseTransport timeout and GuildSession.Close unblocking a wedged WriteOpus.
func TestGuildSessionPauseTimeoutRecoveryAndWedgedClose(t *testing.T) {
	t.Run("MoveAndJoinRecoveryAfterPauseTimeout", func(t *testing.T) {
		var conns []*fakeVoiceConn
		sess, err := NewGuildSession(116, func(snowflake.ID) (VoiceConn, error) {
			c := newFakeVoiceConn()
			c.tr = newFakeTransport()
			conns = append(conns, c)
			return c, nil
		}, SessionOptions{DetachTimeout: 20 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		readEntered := make(chan struct{})
		releaseRead := make(chan struct{})
		var calls atomic.Int32
		src := &fakeTrackSource{
			nextFn: func(context.Context) ([]byte, error) {
				if calls.Add(1) == 1 {
					close(readEntered)
					<-releaseRead
				}
				return []byte{1}, nil
			},
		}
		if err := sess.SetSource(context.Background(), src); err != nil {
			t.Fatalf("SetSource() error: %v", err)
		}
		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		<-readEntered

		if err := sess.Move(context.Background(), 20); !errors.Is(err, ErrPauseTimeout) {
			t.Fatalf("Move() with wedged read = %v, want ErrPauseTimeout", err)
		}
		// No replacement conn should have been created.
		if len(conns) != 1 || conns[0].closeCount.Load() != 1 {
			t.Fatalf("unexpected conns after failed Move: len=%d closeCount=%d", len(conns), conns[0].closeCount.Load())
		}
		if src.closeCount.Load() != 0 {
			t.Fatalf("source was closed during active NextFrame")
		}

		// Retry Join waits for EnsureQuiescent until releaseRead unblocks NextFrame.
		waitingQuiescent := make(chan struct{})
		sess.onWaitQuiescent = func() {
			close(waitingQuiescent)
		}
		joinErr := make(chan error, 1)
		go func() {
			joinErr <- sess.Join(context.Background(), 30)
		}()
		<-waitingQuiescent
		close(releaseRead)

		if err := <-joinErr; err != nil {
			t.Fatalf("recovery Join(30) error: %v", err)
		}
		if sess.State() != StateConnected {
			t.Fatalf("State() after recovery Join = %s, want connected", sess.State())
		}
	})

	t.Run("CloseUnblocksWedgedWrite", func(t *testing.T) {
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var closeOnce sync.Once

		conn := newFakeVoiceConn()
		tr := newFakeTransport()
		tr.writeFn = func(context.Context, []byte) error {
			select {
			case <-writeEntered:
			default:
				close(writeEntered)
			}
			<-releaseWrite
			return errors.New("udp closed")
		}
		conn.tr = tr
		conn.closeFn = func(context.Context) error {
			closeOnce.Do(func() { close(releaseWrite) })
			return nil
		}

		sess, err := NewGuildSession(117, func(snowflake.ID) (VoiceConn, error) { return conn, nil }, SessionOptions{
			DetachTimeout: 20 * time.Millisecond,
			CloseTimeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("NewGuildSession() error: %v", err)
		}

		src := &fakeTrackSource{frames: [][]byte{{1}, {2}}}
		if err := sess.SetSource(context.Background(), src); err != nil {
			t.Fatalf("SetSource() error: %v", err)
		}
		if err := sess.Join(context.Background(), 10); err != nil {
			t.Fatalf("Join(10) error: %v", err)
		}
		<-writeEntered

		err = sess.Close(context.Background())
		if !errors.Is(err, ErrDetachTimeout) {
			t.Fatalf("Close(wedged write) = %v, want ErrDetachTimeout", err)
		}
		if conn.closeCount.Load() != 1 {
			t.Fatalf("conn closeCount = %d, want 1", conn.closeCount.Load())
		}
		if src.closeCount.Load() != 1 {
			t.Fatalf("src closeCount = %d, want 1", src.closeCount.Load())
		}
	})
}

// ======================================================================================
// TestGuildSessionSourceManagementAndPostCloseErrors
// ======================================================================================
// TestGuildSessionSourceManagementAndPostCloseErrors verifies GuildSession.SetSource
// replacement, ClearSource cleanup, and ErrSessionClosed after Close.
func TestGuildSessionSourceManagementAndPostCloseErrors(t *testing.T) {
	sess, err := NewGuildSession(118, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		c.tr = newFakeTransport()
		return c, nil
	}, SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	if err := sess.Join(context.Background(), 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	src1 := &fakeTrackSource{frames: [][]byte{{1}}}
	if err := sess.SetSource(context.Background(), src1); err != nil {
		t.Fatalf("SetSource(src1) error: %v", err)
	}
	src2 := &fakeTrackSource{frames: [][]byte{{2}}}
	if err := sess.SetSource(context.Background(), src2); err != nil {
		t.Fatalf("SetSource(src2) error: %v", err)
	}
	if src1.closeCount.Load() != 1 {
		t.Fatalf("src1 closeCount after replacement = %d, want 1", src1.closeCount.Load())
	}

	if err := sess.ClearSource(context.Background()); err != nil {
		t.Fatalf("ClearSource() error: %v", err)
	}
	if src2.closeCount.Load() != 1 {
		t.Fatalf("src2 closeCount after ClearSource = %d, want 1", src2.closeCount.Load())
	}

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	src3 := &fakeTrackSource{frames: [][]byte{{3}}}
	if err := sess.SetSource(context.Background(), src3); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("SetSource after Close = %v, want ErrSessionClosed", err)
	}
	if src3.closeCount.Load() != 0 {
		t.Fatalf("rejected src3 closeCount = %d, want 0", src3.closeCount.Load())
	}
	if err := sess.ClearSource(context.Background()); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("ClearSource after Close = %v, want ErrSessionClosed", err)
	}
}

// ======================================================================================
// TestGuildSessionJoinAndMoveSelfDeafFalse
// ======================================================================================
// TestGuildSessionJoinAndMoveSelfDeafFalse verifies that both Join and Move open
// Discord voice connections with selfMute=false and selfDeaf=false.
func TestGuildSessionJoinAndMoveSelfDeafFalse(t *testing.T) {
	var mu sync.Mutex
	var conns []*fakeVoiceConn
	sess, err := NewGuildSession(119, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		c.expectAck = true
		c.tr = newFakeTransport()
		mu.Lock()
		conns = append(conns, c)
		mu.Unlock()
		return c, nil
	}, SessionOptions{})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	moveDone := make(chan error, 1)
	go func() {
		moveDone <- sess.Move(context.Background(), 20)
	}()
	for !sess.TryAckMoveDisconnect() {
		time.Sleep(time.Millisecond)
	}
	if err := <-moveDone; err != nil {
		t.Fatalf("Move(20) error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(conns) != 2 {
		t.Fatalf("created %d conns, want 2", len(conns))
	}
	for i, c := range conns {
		c.mu.Lock()
		if c.openCount != 1 || c.lastSelfMute || c.lastSelfDeaf {
			t.Fatalf("conn[%d] openCount=%d selfMute=%v selfDeaf=%v, want 1/false/false",
				i, c.openCount, c.lastSelfMute, c.lastSelfDeaf)
		}
		c.mu.Unlock()
	}
}

// ======================================================================================
// TestGuildSessionPlaybackPauseSurvivesMoveAndLeaveJoin
// ======================================================================================
// TestGuildSessionPlaybackPauseSurvivesMoveAndLeaveJoin verifies that user playback pause
// persists across Move and Leave->Join transport transitions and that OnTrackEnded
// forwards the session's GuildID and trackID upon natural completion.
func TestGuildSessionPlaybackPauseSurvivesMoveAndLeaveJoin(t *testing.T) {
	type endedInfo struct {
		guildID snowflake.ID
		trackID uint64
		reason  TrackEndReason
	}
	endedCh := make(chan endedInfo, 4)

	sess, err := NewGuildSession(321, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		c.expectAck = true
		c.tr = newFakeTransport()
		return c, nil
	}, SessionOptions{
		OnTrackEnded: func(guildID snowflake.ID, trackID uint64, reason TrackEndReason, _ error) {
			endedCh <- endedInfo{guildID: guildID, trackID: trackID, reason: reason}
		},
	})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if err := sess.Join(context.Background(), 10); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	src := &fakeTrackSource{frames: [][]byte{{1}, {2}, {3}}}
	if err := sess.SetSourceWithID(context.Background(), 99, src); err != nil {
		t.Fatalf("SetSourceWithID() error: %v", err)
	}
	if err := sess.SetPlaybackPaused(context.Background(), true); err != nil {
		t.Fatalf("SetPlaybackPaused(true) error: %v", err)
	}
	if !sess.PlaybackPaused() {
		t.Fatal("PlaybackPaused() = false, want true")
	}

	// Move must preserve user playback pause even though ResumeTransport runs.
	moveDone := make(chan error, 1)
	go func() {
		moveDone <- sess.Move(context.Background(), 20)
	}()
	for !sess.TryAckMoveDisconnect() {
		time.Sleep(time.Millisecond)
	}
	if err := <-moveDone; err != nil {
		t.Fatalf("Move(20) error: %v", err)
	}
	if !sess.PlaybackPaused() {
		t.Fatal("PlaybackPaused() = false after Move, want true")
	}

	// Leave -> Join must also preserve user playback pause.
	leaveDone := make(chan error, 1)
	go func() {
		leaveDone <- sess.Leave(context.Background())
	}()
	for !sess.TryAckMoveDisconnect() {
		time.Sleep(time.Millisecond)
	}
	if err := <-leaveDone; err != nil {
		t.Fatalf("Leave() error: %v", err)
	}
	if err := sess.Join(context.Background(), 30); err != nil {
		t.Fatalf("Join(30) error: %v", err)
	}
	if !sess.PlaybackPaused() {
		t.Fatal("PlaybackPaused() = false after Leave->Join, want true")
	}
	if src.closeCount.Load() != 0 {
		t.Fatalf("source closed while playback paused (%d), want 0", src.closeCount.Load())
	}

	// Resuming playback completes the track and fires OnTrackEnded with (321, 99, TrackEndEOF).
	if err := sess.SetPlaybackPaused(context.Background(), false); err != nil {
		t.Fatalf("SetPlaybackPaused(false) error: %v", err)
	}
	select {
	case ev := <-endedCh:
		if ev.guildID != 321 || ev.trackID != 99 || ev.reason != TrackEndEOF {
			t.Fatalf("OnTrackEnded = %+v, want guild=321 track=99 TrackEndEOF", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnTrackEnded after resume")
	}
}

func TestGuildSessionChannelID(t *testing.T) {
	sess, err := NewGuildSession(119, func(snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		c.tr = newFakeTransport()
		return c, nil
	}, SessionOptions{DetachTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewGuildSession() error: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if got := sess.ChannelID(); got != 0 {
		t.Fatalf("initial ChannelID() = %d, want 0", got)
	}
	if err := sess.Join(context.Background(), 100); err != nil {
		t.Fatalf("Join(100) error: %v", err)
	}
	if got := sess.ChannelID(); got != 100 {
		t.Fatalf("after Join(100) ChannelID() = %d, want 100", got)
	}
	if err := sess.Move(context.Background(), 200); err != nil {
		t.Fatalf("Move(200) error: %v", err)
	}
	if got := sess.ChannelID(); got != 200 {
		t.Fatalf("after Move(200) ChannelID() = %d, want 200", got)
	}
	if err := sess.Leave(context.Background()); err != nil {
		t.Fatalf("Leave() error: %v", err)
	}
	if got := sess.ChannelID(); got != 0 {
		t.Fatalf("after Leave() ChannelID() = %d, want 0", got)
	}
}
