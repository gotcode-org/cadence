package voice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

func TestManagerTwoGuildsIndependentOperation(t *testing.T) {
	hub := newFakeConnHub()
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	const (
		guildA = snowflake.ID(1001)
		guildB = snowflake.ID(1002)
		chanA1 = snowflake.ID(2001)
		chanB1 = snowflake.ID(2002)
	)

	if err := mgr.Join(context.Background(), guildA, chanA1); err != nil {
		t.Fatalf("Join(A) error: %v", err)
	}
	if err := mgr.Join(context.Background(), guildB, chanB1); err != nil {
		t.Fatalf("Join(B) error: %v", err)
	}
	if err := mgr.Skip(guildB, 660); err != nil {
		t.Fatalf("Skip(B) error: %v", err)
	}

	connA := hub.Conns(guildA)[0]
	connB := hub.Conns(guildB)[0]
	connA.WaitWrites(t, 4, 2*time.Second)
	connB.WaitWrites(t, 4, 2*time.Second)

	// Skip, pause, and leave Guild A while Guild B keeps playing uninterrupted.
	if err := mgr.Skip(guildA, 550); err != nil {
		t.Fatalf("Skip(A) error: %v", err)
	}
	if err := mgr.Pause(guildA); err != nil {
		t.Fatalf("Pause(A) error: %v", err)
	}
	bBefore := connB.WriteCount()
	if err := mgr.Leave(context.Background(), guildA); err != nil {
		t.Fatalf("Leave(A) error: %v", err)
	}
	connB.WaitWrites(t, bBefore+4, 2*time.Second)

	rtSnap := observe.CollectRuntimeSnapshot(false, mgr.SenderStats())
	if len(rtSnap.Guilds) != 2 {
		t.Fatalf("SenderStats guild count = %d, want 2", len(rtSnap.Guilds))
	}
	bStats := rtSnap.Guilds[guildB.String()]
	if bStats.FramesSent < 8 || bStats.WriteErrors != 0 || bStats.EncodeErrors != 0 {
		t.Fatalf("Guild B disrupted by Guild A operations: %+v", bStats)
	}

	// Remove Guild A permanently; Guild B continues unaffected.
	if err := mgr.Remove(context.Background(), guildA); err != nil {
		t.Fatalf("Remove(A) error: %v", err)
	}
	bBefore2 := connB.WriteCount()
	connB.WaitWrites(t, bBefore2+3, 2*time.Second)

	statuses := mgr.Status()
	if len(statuses) != 1 || statuses[0].GuildID != guildB || statuses[0].State != StatePlaying || statuses[0].FrequencyHz != 660 {
		t.Fatalf("unexpected remaining Status(): %+v", statuses)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerGuildFailureAndSlowOpenIsolation(t *testing.T) {
	hub := newFakeConnHub()
	openStartedA := make(chan struct{})
	releaseOpenA := make(chan struct{})
	errDialA := errors.New("guild A dial failed")

	hub.onCreat = func(c *fakeVoiceConn) {
		if c.guildID == 101 {
			c.openFn = func(ctx context.Context, _ snowflake.ID) error {
				select {
				case <-openStartedA:
				default:
					close(openStartedA)
				}
				select {
				case <-releaseOpenA:
					return errDialA
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	joinAErr := make(chan error, 1)
	go func() {
		joinAErr <- mgr.Join(context.Background(), 101, 1001)
	}()
	<-openStartedA

	// While Guild A is blocked in Open, Guild B must Join, Skip, Pause, Resume, and report Status without blocking.
	if err := mgr.Join(context.Background(), 102, 1002); err != nil {
		t.Fatalf("Join(B) blocked or failed while A connecting: %v", err)
	}
	hub.Conns(102)[0].WaitWrites(t, 2, 2*time.Second)
	if err := mgr.Skip(102, 660); err != nil {
		t.Fatalf("Skip(B) failed while A connecting: %v", err)
	}
	if err := mgr.Pause(102); err != nil {
		t.Fatalf("Pause(B) failed while A connecting: %v", err)
	}
	if err := mgr.Resume(102); err != nil {
		t.Fatalf("Resume(B) failed while A connecting: %v", err)
	}
	if statuses := mgr.Status(); len(statuses) != 2 {
		t.Fatalf("Status() len = %d, want 2", len(statuses))
	}

	// Unblock A to fail; B must remain StatePlaying with zero errors.
	close(releaseOpenA)
	if err := <-joinAErr; !errors.Is(err, errDialA) {
		t.Fatalf("Join(A) expected %v, got %v", errDialA, err)
	}
	sessB, ok := mgr.Get(102)
	if !ok || sessB.State() != StatePlaying {
		t.Fatalf("Guild B affected by Guild A failure")
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerUnknownGuildAndDuplicateOperations(t *testing.T) {
	if _, err := NewSessionManager(nil, ManagerOptions{}); !errors.Is(err, ErrNilConnFactory) {
		t.Fatalf("expected ErrNilConnFactory, got %v", err)
	}

	hub := newFakeConnHub()
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	if _, err := mgr.GetOrCreate(0); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("GetOrCreate(0) expected ErrInvalidGuildID, got %v", err)
	}
	if sess, ok := mgr.Get(9999); ok || sess != nil {
		t.Fatalf("Get(unknown) = (%v, %t), want (nil, false)", sess, ok)
	}

	// Unknown Leave and Remove must return nil without error or panic.
	if err := mgr.Leave(context.Background(), 9999); err != nil {
		t.Fatalf("Leave(unknown) expected nil, got %v", err)
	}
	if err := mgr.Remove(context.Background(), 9999); err != nil {
		t.Fatalf("Remove(unknown) expected nil, got %v", err)
	}

	for name, opErr := range map[string]error{
		"Move":   mgr.Move(context.Background(), 9999, 1),
		"Skip":   mgr.Skip(9999, 440),
		"Pause":  mgr.Pause(9999),
		"Resume": mgr.Resume(9999),
	} {
		if !errors.Is(opErr, ErrSessionNotFound) {
			t.Fatalf("%s(unknown) expected ErrSessionNotFound, got %v", name, opErr)
		}
	}

	// Event routing for unknown guilds must be safe no-ops.
	mgr.HandleVoiceStateUpdate(9999, nil)
	mgr.HandleVoiceServerUpdate(9999, "unknown.discord.media")
	mgr.HandleGatewayReconnect(true)

	// Duplicate GetOrCreate / Join / Leave on same guild.
	s1, err := mgr.GetOrCreate(555)
	if err != nil {
		t.Fatalf("GetOrCreate(555) error: %v", err)
	}
	s2, err := mgr.GetOrCreate(555)
	if err != nil || s1 != s2 {
		t.Fatalf("duplicate GetOrCreate returned distinct session")
	}
	if err := mgr.Join(context.Background(), 555, 777); err != nil {
		t.Fatalf("Join error: %v", err)
	}
	if err := mgr.Join(context.Background(), 555, 777); err != nil {
		t.Fatalf("duplicate Join error: %v", err)
	}
	if err := mgr.Leave(context.Background(), 555); err != nil {
		t.Fatalf("Leave error: %v", err)
	}
	if err := mgr.Leave(context.Background(), 555); err != nil {
		t.Fatalf("duplicate Leave error: %v", err)
	}
}

func TestManagerConcurrentOperations(t *testing.T) {
	hub := newFakeConnHub()
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	var wg sync.WaitGroup
	for g := range 4 {
		gid := snowflake.ID(3000 + g)
		ch1 := snowflake.ID(4000 + g*10)
		ch2 := snowflake.ID(4001 + g*10)
		wg.Go(func() {
			for i := range 6 {
				_ = mgr.Join(context.Background(), gid, ch1)
				_ = mgr.Skip(gid, 440+float64(i*20))
				_ = mgr.Pause(gid)
				_ = mgr.Resume(gid)
				if i%2 == 0 {
					_ = mgr.Move(context.Background(), gid, ch2)
				}
				mgr.HandleVoiceServerUpdate(gid, "us-central.discord.media")
				_ = mgr.Leave(context.Background(), gid)
			}
			_ = mgr.Remove(context.Background(), gid)
		})
	}

	wg.Go(func() {
		for i := range 25 {
			mgr.HandleGatewayReconnect(i%2 == 0)
			_ = mgr.Status()
			_ = mgr.SenderStats()
			time.Sleep(2 * time.Millisecond)
		}
	})
	wg.Wait()
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerShutdownAndAggregatedErrors(t *testing.T) {
	hub := newFakeConnHub()
	errClose1 := errors.New("close err guild 1")
	errClose3 := errors.New("close err guild 3")

	var mu sync.Mutex
	var callIdx int
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
		Session: SessionOptions{
			SourceFactory: func(freqHz float64) (SessionSource, error) {
				ts, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freqHz})
				if err != nil {
					return nil, err
				}
				mu.Lock()
				callIdx++
				n := callIdx
				mu.Unlock()
				var cErr error
				switch n {
				case 1:
					cErr = errClose1
				case 3:
					cErr = errClose3
				}
				return &closeErrSource{ToneSource: ts, closeErr: cErr}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}

	for g := snowflake.ID(1); g <= 3; g++ {
		if err := mgr.Join(context.Background(), g, g*100); err != nil {
			t.Fatalf("Join(%d) error: %v", g, err)
		}
	}

	s1, _ := mgr.Get(1)
	s2, _ := mgr.Get(2)
	s3, _ := mgr.Get(3)

	shutdownErr := mgr.Shutdown(context.Background())
	if !errors.Is(shutdownErr, errClose1) || !errors.Is(shutdownErr, errClose3) {
		t.Fatalf("Shutdown expected joined errClose1 + errClose3, got %v", shutdownErr)
	}

	// All 3 sessions and their connections must be closed despite errors on 1 and 3.
	for _, s := range []*GuildSession{s1, s2, s3} {
		if s.State() != StateClosed {
			t.Fatalf("session %s state = %s, want closed", s.GuildID(), s.State())
		}
		conns := hub.Conns(s.GuildID())
		if len(conns) != 1 || conns[0].CloseCount() != 1 {
			t.Fatalf("guild %s conn not closed on Shutdown", s.GuildID())
		}
	}

	// Option B: subsequent Shutdown returns the same final stored error.
	if err := mgr.Shutdown(context.Background()); !errors.Is(err, errClose1) || !errors.Is(err, errClose3) {
		t.Fatalf("second Shutdown expected joined errClose1 + errClose3, got %v", err)
	}
	if _, err := mgr.GetOrCreate(99); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("GetOrCreate after Shutdown expected ErrManagerClosed, got %v", err)
	}
	if err := mgr.Join(context.Background(), 99, 100); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Join after Shutdown expected ErrManagerClosed, got %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerRepeatedCyclesGoroutineLeakCheck(t *testing.T) {
	// Warm up runtime and record goroutine baseline.
	runtime.GC()
	time.Sleep(15 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	hub := newFakeConnHub()
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager error: %v", err)
	}

	for cycle := range 20 {
		for g := range 2 {
			gid := snowflake.ID(8000 + g)
			ch := snowflake.ID(9000 + g)
			if err := mgr.Join(context.Background(), gid, ch); err != nil {
				t.Fatalf("cycle %d guild %d Join error: %v", cycle, g, err)
			}
			conns := hub.Conns(gid)
			conns[len(conns)-1].WaitWrites(t, 1, 2*time.Second)
			if err := mgr.Skip(gid, 440+float64(cycle*5)); err != nil {
				t.Fatalf("cycle %d guild %d Skip error: %v", cycle, g, err)
			}
			if cycle%2 == 0 {
				if err := mgr.Leave(context.Background(), gid); err != nil {
					t.Fatalf("cycle %d guild %d Leave error: %v", cycle, g, err)
				}
			} else {
				if err := mgr.Remove(context.Background(), gid); err != nil {
					t.Fatalf("cycle %d guild %d Remove error: %v", cycle, g, err)
				}
			}
		}
	}

	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)

	// Allow runtime finalizers/schedulers to settle and check baseline +/- 2.
	deadline := time.Now().Add(500 * time.Millisecond)
	var after int
	for {
		runtime.GC()
		after = runtime.NumGoroutine()
		if math.Abs(float64(after-baseline)) <= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after > baseline+2 {
		t.Fatalf("goroutine leak across 20 cycles: baseline=%d after=%d", baseline, after)
	}
}

func TestManagerRemoveRacingWithShutdown(t *testing.T) {
	hub := newFakeConnHub()
	remStarted := make(chan struct{})
	allowRem := make(chan struct{})
	c2Closed := make(chan struct{})
	var remClosedDone atomic.Bool

	hub.onCreat = func(c *fakeVoiceConn) {
		switch c.guildID {
		case 1:
			c.closeFn = func(context.Context) {
				close(remStarted)
				<-allowRem
				remClosedDone.Store(true)
			}
		case 2:
			c.closeFn = func(context.Context) {
				close(c2Closed)
			}
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}
	if err := mgr.Join(context.Background(), 2, 202); err != nil {
		t.Fatalf("Join(2): %v", err)
	}

	remErr := make(chan error, 1)
	go func() {
		remErr <- mgr.Remove(context.Background(), 1)
	}()
	waitChan(t, remStarted, "remStarted")

	shutdownReturnedEarly := atomic.Bool{}
	shutdownErr := make(chan error, 1)
	go func() {
		err := mgr.Shutdown(context.Background())
		if !remClosedDone.Load() {
			shutdownReturnedEarly.Store(true)
		}
		shutdownErr <- err
	}()

	// Guild 2 connection is closed by Shutdown while Guild 1 Remove is still active.
	waitChan(t, c2Closed, "c2Closed")
	assertPending(t, shutdownErr, "shutdownErr")

	close(allowRem)
	if err := <-remErr; err != nil {
		t.Fatalf("Remove(1) = %v", err)
	}
	if err := <-shutdownErr; err != nil {
		t.Fatalf("Shutdown = %v", err)
	}
	if shutdownReturnedEarly.Load() {
		t.Fatalf("Shutdown returned before outstanding Remove finished closing guild 1 conn")
	}
	if c1 := hub.Conns(1)[0]; c1.CloseCount() != 1 {
		t.Fatalf("guild 1 CloseCount = %d, want 1", c1.CloseCount())
	}
	if c2 := hub.Conns(2)[0]; c2.CloseCount() != 1 {
		t.Fatalf("guild 2 CloseCount = %d, want 1", c2.CloseCount())
	}
}

func TestManagerConcurrentShutdownCallersAndErrorPropagation(t *testing.T) {
	hub := newFakeConnHub()
	shutdownStarted := make(chan struct{})
	allowShutdown := make(chan struct{})
	var shutdownClosedDone atomic.Bool

	hub.onCreat = func(c *fakeVoiceConn) {
		if c.guildID == 1 {
			c.closeFn = func(context.Context) {
				close(shutdownStarted)
				<-allowShutdown
				shutdownClosedDone.Store(true)
			}
		}
	}

	errG1 := errors.New("guild 1 close error")
	errG2 := errors.New("guild 2 close error")
	var seq atomic.Int32
	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
		Session: SessionOptions{
			SourceFactory: func(freq float64) (SessionSource, error) {
				ts, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freq})
				if err != nil {
					return nil, err
				}
				n := seq.Add(1)
				cErr := errG1
				if n == 2 {
					cErr = errG2
				}
				return &closeErrSource{ToneSource: ts, closeErr: cErr}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}
	if err := mgr.Join(context.Background(), 2, 202); err != nil {
		t.Fatalf("Join(2): %v", err)
	}

	const waiters = 3
	var waitingCount atomic.Int32
	allWaitersReady := make(chan struct{})
	mgr.mu.Lock()
	mgr.onWait = func(point string) {
		if point == "shutdown_wait" && waitingCount.Add(1) == waiters {
			close(allWaitersReady)
		}
	}
	mgr.mu.Unlock()

	primaryErr := make(chan error, 1)
	go func() {
		primaryErr <- mgr.Shutdown(context.Background())
	}()
	waitChan(t, shutdownStarted, "shutdownStarted")

	waiterErrs := make([]chan error, waiters)
	var returnedEarly atomic.Bool
	for i := range waiters {
		ch := make(chan error, 1)
		waiterErrs[i] = ch
		go func() {
			err := mgr.Shutdown(context.Background())
			if !shutdownClosedDone.Load() {
				returnedEarly.Store(true)
			}
			ch <- err
		}()
	}

	waitChan(t, allWaitersReady, "allWaitersReady")
	for i, ch := range waiterErrs {
		assertPending(t, ch, "waiterErr["+string(rune('0'+i))+"]")
	}

	close(allowShutdown)
	if err := <-primaryErr; !errors.Is(err, errG1) || !errors.Is(err, errG2) {
		t.Fatalf("primary Shutdown = %v, want joined errG1 + errG2", err)
	}
	for i, ch := range waiterErrs {
		if err := <-ch; !errors.Is(err, errG1) || !errors.Is(err, errG2) {
			t.Fatalf("concurrent Shutdown #%d = %v, want joined errG1 + errG2", i, err)
		}
	}
	if returnedEarly.Load() {
		t.Fatalf("concurrent Shutdown caller returned before shutdown completed")
	}
	// Subsequent caller after completion also gets identical stored error.
	if err := mgr.Shutdown(context.Background()); !errors.Is(err, errG1) || !errors.Is(err, errG2) {
		t.Fatalf("post-completion Shutdown = %v, want joined errG1 + errG2", err)
	}
}

func TestManagerSameGuildRemoveFollowedByJoin(t *testing.T) {
	hub := newFakeConnHub()
	remStarted := make(chan struct{})
	allowRem := make(chan struct{})
	var conn1ClosedDone atomic.Bool
	var openedBeforeRemoveDone atomic.Bool

	var g1Seq atomic.Int32
	hub.onCreat = func(c *fakeVoiceConn) {
		if c.guildID != 1 {
			return
		}
		if g1Seq.Add(1) == 1 {
			c.closeFn = func(context.Context) {
				close(remStarted)
				<-allowRem
				conn1ClosedDone.Store(true)
			}
			return
		}
		c.openFn = func(context.Context, snowflake.ID) error {
			if !conn1ClosedDone.Load() {
				openedBeforeRemoveDone.Store(true)
			}
			return nil
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}
	firstSess, ok := mgr.Get(1)
	if !ok {
		t.Fatalf("expected guild 1 session")
	}

	remErr := make(chan error, 1)
	go func() {
		remErr <- mgr.Remove(context.Background(), 1)
	}()
	waitChan(t, remStarted, "remStarted")

	// Cancelled Join during Remove returns ctx.Err().
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Join(canceledCtx, 1, 102); !errors.Is(err, context.Canceled) {
		close(allowRem)
		t.Fatalf("Join(canceledCtx, 1) = %v, want context.Canceled", err)
	}

	// Another guild can Join independently without blocking on Guild 1 Remove.
	if err := mgr.Join(context.Background(), 2, 202); err != nil {
		close(allowRem)
		t.Fatalf("independent Join(2) while guild 1 removing failed: %v", err)
	}

	joinWaiting := make(chan struct{})
	var joinWaitOnce sync.Once
	mgr.mu.Lock()
	mgr.onWait = func(point string) {
		if point == "get_or_create_remove" {
			joinWaitOnce.Do(func() { close(joinWaiting) })
		}
	}
	mgr.mu.Unlock()

	joinErr := make(chan error, 1)
	go func() {
		joinErr <- mgr.Join(context.Background(), 1, 102)
	}()
	waitChan(t, joinWaiting, "joinWaiting")
	assertPending(t, joinErr, "joinErr")

	close(allowRem)
	if err := <-remErr; err != nil {
		t.Fatalf("Remove(1) = %v", err)
	}
	if err := <-joinErr; err != nil {
		t.Fatalf("Join(1) after Remove = %v", err)
	}
	if openedBeforeRemoveDone.Load() {
		t.Fatalf("replacement Join opened new conn before previous Remove finished")
	}
	secondSess, ok := mgr.Get(1)
	if !ok || secondSess == firstSess {
		t.Fatalf("expected fresh replacement session for guild 1")
	}
	if firstSess.State() != StateClosed {
		t.Fatalf("removed session state = %s, want closed", firstSess.State())
	}
}

func TestManagerRemoveDuringActiveShutdown(t *testing.T) {
	hub := newFakeConnHub()
	shutdownStarted := make(chan struct{})
	allowShutdown := make(chan struct{})
	var conn1ClosedDone atomic.Bool

	hub.onCreat = func(c *fakeVoiceConn) {
		if c.guildID == 1 {
			c.closeFn = func(context.Context) {
				close(shutdownStarted)
				<-allowShutdown
				conn1ClosedDone.Store(true)
			}
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}

	shutdownErr := make(chan error, 1)
	go func() {
		shutdownErr <- mgr.Shutdown(context.Background())
	}()
	waitChan(t, shutdownStarted, "shutdownStarted")

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Remove(canceledCtx, 1); !errors.Is(err, context.Canceled) {
		close(allowShutdown)
		t.Fatalf("Remove(canceledCtx) = %v, want context.Canceled", err)
	}

	remWaiting := make(chan struct{})
	var remWaitOnce sync.Once
	mgr.mu.Lock()
	mgr.onWait = func(point string) {
		if point == "remove_shutdown" {
			remWaitOnce.Do(func() { close(remWaiting) })
		}
	}
	mgr.mu.Unlock()

	remReturnedEarly := atomic.Bool{}
	remErr := make(chan error, 1)
	go func() {
		err := mgr.Remove(context.Background(), 1)
		if !conn1ClosedDone.Load() {
			remReturnedEarly.Store(true)
		}
		remErr <- err
	}()
	waitChan(t, remWaiting, "remWaiting")
	assertPending(t, remErr, "remErr")

	close(allowShutdown)
	if err := <-shutdownErr; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-remErr; err != nil {
		t.Fatalf("Remove(1) during Shutdown: %v", err)
	}
	if remReturnedEarly.Load() {
		t.Fatalf("Remove returned before Shutdown finished closing guild 1 conn")
	}
	// Remove on an already completed Shutdown returns nil immediately even with a cancelled ctx.
	if err := mgr.Remove(canceledCtx, 1); err != nil {
		t.Fatalf("post-Shutdown Remove(canceledCtx) = %v, want nil", err)
	}
}

func TestManagerDuplicateConcurrentRemove(t *testing.T) {
	hub := newFakeConnHub()
	remStarted := make(chan struct{})
	allowRem := make(chan struct{})
	var conn1ClosedDone atomic.Bool

	hub.onCreat = func(c *fakeVoiceConn) {
		c.closeFn = func(context.Context) {
			close(remStarted)
			<-allowRem
			conn1ClosedDone.Store(true)
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}

	rem1Err := make(chan error, 1)
	go func() { rem1Err <- mgr.Remove(context.Background(), 1) }()
	waitChan(t, remStarted, "remStarted")

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Remove(canceledCtx, 1); !errors.Is(err, context.Canceled) {
		close(allowRem)
		t.Fatalf("dup Remove(canceledCtx) = %v, want context.Canceled", err)
	}

	dupWaiting := make(chan struct{})
	var dupWaitOnce sync.Once
	mgr.mu.Lock()
	mgr.onWait = func(point string) {
		if point == "remove_dup" {
			dupWaitOnce.Do(func() { close(dupWaiting) })
		}
	}
	mgr.mu.Unlock()

	rem2ReturnedEarly := atomic.Bool{}
	rem2Err := make(chan error, 1)
	go func() {
		err := mgr.Remove(context.Background(), 1)
		if !conn1ClosedDone.Load() {
			rem2ReturnedEarly.Store(true)
		}
		rem2Err <- err
	}()
	waitChan(t, dupWaiting, "dupWaiting")
	assertPending(t, rem2Err, "rem2Err")

	close(allowRem)
	if err := <-rem1Err; err != nil {
		t.Fatalf("Remove1 = %v", err)
	}
	if err := <-rem2Err; err != nil {
		t.Fatalf("Remove2 = %v", err)
	}
	if rem2ReturnedEarly.Load() {
		t.Fatalf("duplicate Remove returned before first Remove finished closing conn")
	}
	if c1 := hub.Conns(1)[0]; c1.CloseCount() != 1 {
		t.Fatalf("CloseCount = %d, want 1", c1.CloseCount())
	}
}

func TestManagerLeaveWaitsForRemoveAndShutdown(t *testing.T) {
	t.Run("DuringRemove", func(t *testing.T) {
		hub := newFakeConnHub()
		remStarted := make(chan struct{})
		allowRem := make(chan struct{})
		var connClosedDone atomic.Bool
		hub.onCreat = func(c *fakeVoiceConn) {
			c.closeFn = func(context.Context) {
				close(remStarted)
				<-allowRem
				connClosedDone.Store(true)
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if err := mgr.Join(context.Background(), 1, 101); err != nil {
			t.Fatalf("Join(1): %v", err)
		}

		remErr := make(chan error, 1)
		go func() { remErr <- mgr.Remove(context.Background(), 1) }()
		waitChan(t, remStarted, "remStarted")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.Leave(canceledCtx, 1); !errors.Is(err, context.Canceled) {
			close(allowRem)
			t.Fatalf("Leave(canceledCtx) = %v, want context.Canceled", err)
		}

		leaveWaiting := make(chan struct{})
		var leaveWaitOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "leave_remove" {
				leaveWaitOnce.Do(func() { close(leaveWaiting) })
			}
		}
		mgr.mu.Unlock()

		leaveReturnedEarly := atomic.Bool{}
		leaveErr := make(chan error, 1)
		go func() {
			err := mgr.Leave(context.Background(), 1)
			if !connClosedDone.Load() {
				leaveReturnedEarly.Store(true)
			}
			leaveErr <- err
		}()
		waitChan(t, leaveWaiting, "leaveWaiting")
		assertPending(t, leaveErr, "leaveErr")

		close(allowRem)
		if err := <-remErr; err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if err := <-leaveErr; err != nil {
			t.Fatalf("Leave: %v", err)
		}
		if leaveReturnedEarly.Load() {
			t.Fatalf("Leave returned before Remove finished")
		}
	})

	t.Run("DuringShutdown", func(t *testing.T) {
		hub := newFakeConnHub()
		shutdownStarted := make(chan struct{})
		allowShutdown := make(chan struct{})
		var connClosedDone atomic.Bool
		hub.onCreat = func(c *fakeVoiceConn) {
			c.closeFn = func(context.Context) {
				close(shutdownStarted)
				<-allowShutdown
				connClosedDone.Store(true)
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 1, 101); err != nil {
			t.Fatalf("Join(1): %v", err)
		}

		shutdownErr := make(chan error, 1)
		go func() { shutdownErr <- mgr.Shutdown(context.Background()) }()
		waitChan(t, shutdownStarted, "shutdownStarted")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.Leave(canceledCtx, 1); !errors.Is(err, context.Canceled) {
			close(allowShutdown)
			t.Fatalf("Leave(canceledCtx) = %v, want context.Canceled", err)
		}

		leaveWaiting := make(chan struct{})
		var leaveWaitOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "leave_shutdown" {
				leaveWaitOnce.Do(func() { close(leaveWaiting) })
			}
		}
		mgr.mu.Unlock()

		leaveReturnedEarly := atomic.Bool{}
		leaveErr := make(chan error, 1)
		go func() {
			err := mgr.Leave(context.Background(), 1)
			if !connClosedDone.Load() {
				leaveReturnedEarly.Store(true)
			}
			leaveErr <- err
		}()
		waitChan(t, leaveWaiting, "leaveWaiting")
		assertPending(t, leaveErr, "leaveErr")

		close(allowShutdown)
		if err := <-shutdownErr; err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if err := <-leaveErr; err != nil {
			t.Fatalf("Leave: %v", err)
		}
		if leaveReturnedEarly.Load() {
			t.Fatalf("Leave returned before Shutdown finished")
		}
	})
}

func TestManagerDirectSessionCloseReplacementSerialization(t *testing.T) {
	hub := newFakeConnHub()
	closeStarted := make(chan struct{})
	allowClose := make(chan struct{})
	var conn1ClosedDone atomic.Bool
	var conn2OpenedEarly atomic.Bool

	var seq atomic.Int32
	hub.onCreat = func(c *fakeVoiceConn) {
		if seq.Add(1) == 1 {
			c.closeFn = func(context.Context) {
				close(closeStarted)
				<-allowClose
				conn1ClosedDone.Store(true)
			}
			return
		}
		c.openFn = func(context.Context, snowflake.ID) error {
			if !conn1ClosedDone.Load() {
				conn2OpenedEarly.Store(true)
			}
			return nil
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	sess1, err := mgr.GetOrCreate(1)
	if err != nil {
		t.Fatalf("GetOrCreate: %v", err)
	}
	if err := mgr.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("Join(1): %v", err)
	}

	joinWaiting := make(chan struct{})
	var joinWaitOnce sync.Once
	mgr.mu.Lock()
	mgr.onWait = func(point string) {
		if point == "get_or_create_closed" {
			joinWaitOnce.Do(func() { close(joinWaiting) })
		}
	}
	mgr.mu.Unlock()

	directCloseErr := make(chan error, 1)
	go func() { directCloseErr <- sess1.Close(context.Background()) }()
	waitChan(t, closeStarted, "closeStarted")

	joinErr := make(chan error, 1)
	go func() { joinErr <- mgr.Join(context.Background(), 1, 102) }()
	waitChan(t, joinWaiting, "joinWaiting")
	assertPending(t, joinErr, "joinErr")
	if n := len(hub.Conns(1)); n != 1 {
		close(allowClose)
		t.Fatalf("expected 1 conn before direct Close completed, got %d", n)
	}

	close(allowClose)
	if err := <-directCloseErr; err != nil {
		t.Fatalf("sess1.Close: %v", err)
	}
	if err := <-joinErr; err != nil {
		t.Fatalf("replacement Join: %v", err)
	}
	if conn2OpenedEarly.Load() {
		t.Fatalf("replacement Join opened conn2 before direct Close finished")
	}
	sess2, ok := mgr.Get(1)
	if !ok || sess2 == sess1 || sess2.State() != StatePlaying {
		t.Fatalf("expected active replacement session for guild 1, got ok=%v same=%v state=%s", ok, sess2 == sess1, sess2.State())
	}
}

func newContinuousFakeTrackSource(prefix byte) *fakeTrackSource {
	var seq atomic.Uint64
	src := newFakeTrackSource()
	src.onNext = func(ctx context.Context) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := seq.Add(1)
		return []byte{prefix, byte(n), byte(n >> 8)}, nil
	}
	return src
}

func waitCondition(t *testing.T, timeout time.Duration, label string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", label)
		}
		timer := time.NewTimer(2 * time.Millisecond)
		<-timer.C
	}
}

func TestManagerRejectsSharedStatefulSessionOptions(t *testing.T) {
	hub := newFakeConnHub()

	cases := []struct {
		name    string
		session SessionOptions
	}{
		{
			name: "StaticControllerScheduler",
			session: SessionOptions{
				Controller: ControllerOptions{
					Scheduler: newFakeTrackScheduler(),
				},
			},
		},
		{
			name: "StaticControllerObserver",
			session: SessionOptions{
				Controller: ControllerOptions{
					Observer: newRecordingObserver(nil),
				},
			},
		},
		{
			name: "StaticControllerMetrics",
			session: SessionOptions{
				Controller: ControllerOptions{
					Metrics: observe.NewPlaybackMetrics(),
				},
			},
		},
		{
			name: "StaticRetirerMetrics",
			session: SessionOptions{
				Retirer: RetirerOptions{
					Metrics: observe.NewPlaybackMetrics(),
				},
			},
		},
		{
			name: "StaticSenderMetrics",
			session: SessionOptions{
				Sender: SenderOptions{
					Metrics: observe.NewSenderMetrics(),
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{Session: tc.session})
			if !errors.Is(err, ErrSharedSessionOptions) || mgr != nil {
				t.Fatalf("NewSessionManager = (%v, %v), want (nil, ErrSharedSessionOptions)", mgr, err)
			}
		})
	}

	// Typed-nil Controller.Observer must fail fast with ErrNilPlaybackObserver during NewSessionManager.
	var typedNilPtr *recordingObserver
	var typedNilFn PlaybackObserverFunc
	for _, tc := range []struct {
		name string
		obs  PlaybackObserver
	}{
		{name: "TypedNilObserverPointer", obs: typedNilPtr},
		{name: "TypedNilObserverFunc", obs: typedNilFn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
				Session: SessionOptions{
					Controller: ControllerOptions{Observer: tc.obs},
				},
			})
			if !errors.Is(err, ErrNilPlaybackObserver) || mgr != nil {
				t.Fatalf("NewSessionManager = (%v, %v), want (nil, ErrNilPlaybackObserver)", mgr, err)
			}
		})
	}

	// Stateless static options with untyped nil observer remain accepted, return non-nil empty PlaybackStats,
	// and can construct and join a valid GuildSession.
	mgrStatic, err := NewSessionManager(hub.Factory(), ManagerOptions{
		Session: SessionOptions{
			TrackProvider: newFakeTrackProvider(nil),
			Sender:        SenderOptions{FrameInterval: 5 * time.Millisecond},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager(stateless + nil observer) error: %v", err)
	}
	if stats := mgrStatic.PlaybackStats(); stats == nil || len(stats) != 0 {
		t.Fatalf("empty PlaybackStats = %#v, want non-nil empty map", stats)
	}
	sessStatic, err := mgrStatic.GetOrCreate(1)
	if err != nil || sessStatic == nil {
		t.Fatalf("mgrStatic.GetOrCreate(1) = (%v, %v), want valid session", sessStatic, err)
	}
	if err := mgrStatic.Join(context.Background(), 1, 101); err != nil {
		t.Fatalf("mgrStatic.Join(1, 101) error: %v", err)
	}
	_ = mgrStatic.Shutdown(context.Background())

	// SessionOptionsForGuild enables per-guild stateful components cleanly.
	mgrPerGuild, err := NewSessionManager(hub.Factory(), ManagerOptions{
		SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
			pm := observe.NewPlaybackMetrics()
			return SessionOptions{
				TrackProvider: newFakeTrackProvider(nil),
				Controller: ControllerOptions{
					Scheduler: newFakeTrackScheduler(),
					Observer:  newRecordingObserver(nil),
					Metrics:   pm,
				},
				Retirer: RetirerOptions{Metrics: pm},
				Sender:  SenderOptions{Metrics: observe.NewSenderMetrics()},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager(SessionOptionsForGuild) error: %v", err)
	}
	_ = mgrPerGuild.Shutdown(context.Background())
}

func TestManagerMultiGuildExplicitPipelineAndSchedulerIsolation(t *testing.T) {
	hub := newFakeConnHub()
	guilds := []snowflake.ID{101, 102, 103}

	type guildBundle struct {
		sched     *fakeTrackScheduler
		obs       *recordingObserver
		metrics   *observe.PlaybackMetrics
		t2Started chan struct{}
		faulted   chan struct{}
	}
	bundles := make(map[snowflake.ID]*guildBundle, len(guilds))
	var bundleMu sync.Mutex
	var factoryCalls atomic.Int32

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
		SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
			factoryCalls.Add(1)
			t1ID := fmt.Sprintf("g%d-t1", guildID)
			t2ID := fmt.Sprintf("g%d-t2", guildID)

			sched := newFakeTrackScheduler(
				TrackDescriptor{TrackID: t1ID},
				TrackDescriptor{TrackID: t2ID},
			)
			if guildID == guilds[0] {
				var peeks atomic.Int32
				sched.onPeekNext = func(context.Context) (QueueReservation, bool, error, bool) {
					if peeks.Add(1) == 2 {
						panic("guild 101 scheduler fault")
					}
					return QueueReservation{}, false, nil, false
				}
			}

			t2Started := make(chan struct{})
			faulted := make(chan struct{})
			var t2Once, faultOnce sync.Once
			obs := newRecordingObserver(func(_ context.Context, ev PlaybackEvent) {
				if ev.Type == PlaybackEventTrackStarted && ev.Track != nil && ev.Track.TrackID == t2ID {
					t2Once.Do(func() { close(t2Started) })
				}
				if ev.Type == PlaybackEventSchedulerFaulted {
					faultOnce.Do(func() { close(faulted) })
				}
			})

			pm := observe.NewPlaybackMetrics()
			prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
				prefix := byte(guildID)
				if strings.HasSuffix(track.TrackID, "-t1") {
					return newFakeTrackSource(
						sourceStep{frame: []byte{prefix, 1}},
						sourceStep{frame: []byte{prefix, 2}},
					), nil
				}
				if strings.HasSuffix(track.TrackID, "-t2") {
					return newContinuousFakeTrackSource(prefix), nil
				}
				return nil, fmt.Errorf("unexpected track %q for guild %d", track.TrackID, guildID)
			})

			bundleMu.Lock()
			bundles[guildID] = &guildBundle{
				sched:     sched,
				obs:       obs,
				metrics:   pm,
				t2Started: t2Started,
				faulted:   faulted,
			}
			bundleMu.Unlock()

			return SessionOptions{
				TrackProvider: prov,
				Sender:        SenderOptions{FrameInterval: 5 * time.Millisecond},
				Controller: ControllerOptions{
					Scheduler: sched,
					Observer:  obs,
					Metrics:   pm,
				},
				Retirer: RetirerOptions{Metrics: pm},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	for i, gid := range guilds {
		if err := mgr.Join(context.Background(), gid, snowflake.ID(1000+i)); err != nil {
			t.Fatalf("Join(%d): %v", gid, err)
		}
		sess, ok := mgr.Get(gid)
		if !ok {
			t.Fatalf("expected session for guild %d", gid)
		}
		if err := sess.Controller().Skip(context.Background()); err != nil {
			t.Fatalf("guild %d initial Skip: %v", gid, err)
		}
	}

	if got := factoryCalls.Load(); got != int32(len(guilds)) {
		t.Fatalf("SessionOptionsForGuild calls = %d, want %d", got, len(guilds))
	}

	// Guild 101 faults cleanly on its auto-advance peek without affecting guilds 102 or 103.
	waitChan(t, bundles[guilds[0]].faulted, "guild 101 scheduler faulted")
	waitChan(t, bundles[guilds[1]].t2Started, "guild 102 t2 started")
	waitChan(t, bundles[guilds[2]].t2Started, "guild 103 t2 started")

	s1, _ := mgr.Get(guilds[0])
	snap1 := s1.PlaybackSnapshot()
	if !snap1.SchedulerFaulted || !errors.Is(snap1.LastErr, ErrSchedulerPanic) {
		t.Fatalf("guild 101 expected SchedulerFaulted with ErrSchedulerPanic, got %+v", snap1)
	}

	for _, gid := range guilds[1:] {
		conns := hub.Conns(gid)
		conns[0].WaitWrites(t, 6, 2*time.Second)

		sess, _ := mgr.Get(gid)
		pSnap := sess.PlaybackSnapshot()
		if pSnap.SchedulerFaulted || pSnap.LastErr != nil || pSnap.State != PlaybackPlaying {
			t.Fatalf("guild %d healthy playback disturbed: %+v", gid, pSnap)
		}
		if pSnap.ActiveTrack == nil || pSnap.ActiveTrack.TrackID != fmt.Sprintf("g%d-t2", gid) {
			t.Fatalf("guild %d active track = %+v, want g%d-t2", gid, pSnap.ActiveTrack, gid)
		}
	}

	// Verify strict per-guild observer isolation (zero cross-guild track IDs).
	wantPrefix := func(gid snowflake.ID) string { return fmt.Sprintf("g%d-", gid) }
	for _, gid := range guilds {
		events := bundles[gid].obs.Events()
		if len(events) == 0 {
			t.Fatalf("guild %d observer recorded 0 events", gid)
		}
		for _, ev := range events {
			if ev.Track != nil && !strings.HasPrefix(ev.Track.TrackID, wantPrefix(gid)) {
				t.Fatalf("guild %d observer leaked event for %q", gid, ev.Track.TrackID)
			}
		}
	}

	// Verify PlaybackStats matches each guild's independent metrics.
	stats := mgr.PlaybackStats()
	if len(stats) != len(guilds) {
		t.Fatalf("PlaybackStats len = %d, want %d", len(stats), len(guilds))
	}
	for _, gid := range guilds {
		sess, _ := mgr.Get(gid)
		gotStat, ok := stats[gid.String()]
		if !ok {
			t.Fatalf("missing PlaybackStats entry for guild %d", gid)
		}
		wantStat := sess.PlaybackSnapshot().Metrics
		if gotStat != wantStat {
			t.Fatalf("guild %d PlaybackStats = %+v, want %+v", gid, gotStat, wantStat)
		}
		if gotStat.TracksStarted < 1 || gotStat.TracksFinished < 1 {
			t.Fatalf("guild %d unexpected low counters: %+v", gid, gotStat)
		}
	}
	if stats[guilds[1].String()].TracksStarted != 2 || stats[guilds[2].String()].TracksStarted != 2 {
		t.Fatalf("expected guilds 102/103 TracksStarted=2, got %+v / %+v", stats[guilds[1].String()], stats[guilds[2].String()])
	}

	// Removing guild 101 excludes it from PlaybackStats while leaving guilds 102/103 intact.
	if err := mgr.Remove(context.Background(), guilds[0]); err != nil {
		t.Fatalf("Remove(%d): %v", guilds[0], err)
	}
	statsAfterRemove := mgr.PlaybackStats()
	if _, exists := statsAfterRemove[guilds[0].String()]; exists {
		t.Fatalf("removed guild %d still present in PlaybackStats: %+v", guilds[0], statsAfterRemove)
	}
	if len(statsAfterRemove) != 2 {
		t.Fatalf("PlaybackStats len after Remove = %d, want 2", len(statsAfterRemove))
	}
	for _, gid := range guilds[1:] {
		sess, _ := mgr.Get(gid)
		if got, ok := statsAfterRemove[gid.String()]; !ok || got != sess.PlaybackSnapshot().Metrics {
			t.Fatalf("guild %d PlaybackStats after Remove = (%v, %+v), want %+v", gid, ok, got, sess.PlaybackSnapshot().Metrics)
		}
	}

	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerMultiGuildTerminalFailureAndWedgedCleanupIsolation(t *testing.T) {
	hub := newFakeConnHub()
	var g1Fail atomic.Bool
	var g2Wedge atomic.Bool
	writeEntered := make(chan struct{})
	var writeEnteredOnce sync.Once
	releaseWrite := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseWrite) })
	})

	hub.onCreat = func(c *fakeVoiceConn) {
		switch c.guildID {
		case 1:
			c.writeFn = func(context.Context, []byte) error {
				if g1Fail.Load() {
					return disgovoice.ErrGatewayNotConnected
				}
				return nil
			}
		case 2:
			c.writeFn = func(context.Context, []byte) error {
				if g2Wedge.Load() {
					writeEnteredOnce.Do(func() { close(writeEntered) })
					<-releaseWrite
					return net.ErrClosed
				}
				return nil
			}
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
		SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
			pm := observe.NewPlaybackMetrics()
			prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
				return newContinuousFakeTrackSource(byte(guildID)), nil
			})
			return SessionOptions{
				TrackProvider: prov,
				DetachTimeout: 25 * time.Millisecond,
				CloseTimeout:  120 * time.Millisecond,
				Sender:        SenderOptions{FrameInterval: 5 * time.Millisecond},
				Controller:    ControllerOptions{Metrics: pm},
				Retirer:       RetirerOptions{Metrics: pm},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	guilds := []snowflake.ID{1, 2, 3}
	for _, gid := range guilds {
		if err := mgr.Join(context.Background(), gid, gid*100); err != nil {
			t.Fatalf("Join(%d): %v", gid, err)
		}
		sess, _ := mgr.Get(gid)
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: fmt.Sprintf("track-%d", gid)}); err != nil {
			t.Fatalf("Play(%d): %v", gid, err)
		}
		hub.Conns(gid)[0].WaitWrites(t, 2, 2*time.Second)
	}

	s1, _ := mgr.Get(1)
	s2, ok := mgr.Get(2)
	if !ok {
		t.Fatalf("expected session for guild 2")
	}
	s2Ctrl := s2.Controller()
	s2StreamID := s2.PlaybackSnapshot().ActiveStreamID
	s3, ok := mgr.Get(3)
	if !ok {
		t.Fatalf("expected session for guild 3")
	}
	s3Ctrl := s3.Controller()
	s3StreamID := s3.PlaybackSnapshot().ActiveStreamID
	if s2StreamID == 0 || s3StreamID == 0 {
		t.Fatalf("expected non-zero baseline stream IDs, got g2=%d g3=%d", s2StreamID, s3StreamID)
	}

	// MG-4: Inject fatal sender write error on guild 1, recover guild 1 via Join+Play,
	// and confirm guilds 2 & 3 preserve their exact controllers/streams and continue playing.
	g1Fail.Store(true)
	waitCondition(t, 2*time.Second, "guild 1 StateDisconnected after terminal write failure", func() bool {
		return s1.State() == StateDisconnected && s1.PlaybackSnapshot().SenderFailed
	})
	if snap := s1.Snapshot(); !errors.Is(snap.LastErr, disgovoice.ErrGatewayNotConnected) {
		t.Fatalf("guild 1 LastErr = %v, want ErrGatewayNotConnected", snap.LastErr)
	}

	c2 := hub.Conns(2)[0]
	c3 := hub.Conns(3)[0]
	c2Before := c2.WriteCount()
	c3Before := c3.WriteCount()
	c2.WaitWrites(t, c2Before+4, 2*time.Second)
	c3.WaitWrites(t, c3Before+4, 2*time.Second)

	// Recover guild 1 once write error is cleared.
	g1Fail.Store(false)
	if err := mgr.Join(context.Background(), 1, 102); err != nil {
		t.Fatalf("recovery Join(1): %v", err)
	}
	if err := s1.Controller().Play(context.Background(), TrackDescriptor{TrackID: "track-1-recovered"}); err != nil {
		t.Fatalf("recovery Play(1): %v", err)
	}
	if conns1 := hub.Conns(1); len(conns1) != 2 {
		t.Fatalf("guild 1 conn count after recovery = %d, want 2", len(conns1))
	} else {
		conns1[1].WaitWrites(t, 2, 2*time.Second)
	}
	if snap1 := s1.Snapshot(); snap1.State != StatePlaying || snap1.ChannelID != 102 {
		t.Fatalf("guild 1 recovered snapshot = %+v, want StatePlaying in 102", snap1)
	}
	if s1.PlaybackSnapshot().SenderFailed {
		t.Fatalf("guild 1 SenderFailed still true after recovery")
	}
	if s2.Controller() != s2Ctrl || s2.PlaybackSnapshot().ActiveStreamID != s2StreamID || s2.State() != StatePlaying {
		t.Fatalf("guild 2 pipeline changed during guild 1 failure/recovery")
	}
	if s3.Controller() != s3Ctrl || s3.PlaybackSnapshot().ActiveStreamID != s3StreamID || s3.State() != StatePlaying {
		t.Fatalf("guild 3 pipeline changed during guild 1 failure/recovery")
	}

	// MG-5: Wedge guild 2 WriteOpus during active playback; verify bounded Leave, ErrTransportDetaching
	// on Join while draining, bounded Remove(2), and untouched guild 3 pipeline/playback.
	s2.mu.Lock()
	g2WatchDone := s2.watchDone
	s2.mu.Unlock()

	g2Wedge.Store(true)
	waitChan(t, writeEntered, "guild 2 wedged WriteOpus")

	leaveCtx, leaveCancel := context.WithTimeout(context.Background(), time.Second)
	leaveErr := mgr.Leave(leaveCtx, 2)
	leaveCancel()
	if leaveErr != nil {
		t.Fatalf("Leave(2) with wedged write = %v, want nil", leaveErr)
	}
	if c2.CloseCount() != 1 {
		t.Fatalf("guild 2 conn CloseCount after Leave = %d, want 1", c2.CloseCount())
	}
	if err := mgr.Join(context.Background(), 2, 202); !errors.Is(err, ErrTransportDetaching) {
		t.Fatalf("Join(2) while wedged transport still draining = %v, want ErrTransportDetaching", err)
	}
	if s3.Controller() != s3Ctrl || s3.PlaybackSnapshot().ActiveStreamID != s3StreamID || s3.State() != StatePlaying {
		t.Fatalf("guild 3 pipeline disturbed during guild 2 Leave/Join drain")
	}
	c3.WaitWrites(t, c3.WriteCount()+4, 2*time.Second)

	remCtx, remCancel := context.WithTimeout(context.Background(), time.Second)
	startRem := time.Now()
	remErr := mgr.Remove(remCtx, 2)
	remElapsed := time.Since(startRem)
	remCancel()
	if !errors.Is(remErr, context.DeadlineExceeded) {
		t.Fatalf("Remove(2) with wedged write = %v, want bounded context.DeadlineExceeded error", remErr)
	}
	if remElapsed > 600*time.Millisecond {
		t.Fatalf("Remove(2) exceeded bounded teardown budget: %s", remElapsed)
	}
	if c2.CloseCount() != 1 {
		t.Fatalf("guild 2 conn CloseCount = %d, want 1", c2.CloseCount())
	}
	if _, ok := mgr.Get(2); ok {
		t.Fatalf("guild 2 still present after Remove")
	}

	s3After, ok := mgr.Get(3)
	if !ok || s3After.State() != StatePlaying || s3After.Controller() != s3Ctrl || s3After.PlaybackSnapshot().ActiveStreamID != s3StreamID {
		t.Fatalf("guild 3 state/pipeline disturbed by guild 2 wedged remove: ok=%v sess=%v", ok, s3After)
	}
	c3AfterRemove := c3.WriteCount()
	c3.WaitWrites(t, c3AfterRemove+5, 2*time.Second)

	releaseOnce.Do(func() { close(releaseWrite) })
	waitChan(t, g2WatchDone, "guild 2 watcher drained after unblock")
	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerMultiGuildConcurrentPersistentMoves(t *testing.T) {
	hub := newFakeConnHub()
	guilds := []snowflake.ID{301, 302, 303}

	openEntered := make(map[snowflake.ID]chan struct{}, len(guilds))
	var connSeq [3]atomic.Int32
	for _, gid := range guilds {
		openEntered[gid] = make(chan struct{})
	}
	allowMoveOpen := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-allowMoveOpen:
		default:
			close(allowMoveOpen)
		}
	})

	hub.onCreat = func(c *fakeVoiceConn) {
		idx := int(c.guildID - guilds[0])
		if idx < 0 || idx >= len(guilds) {
			return
		}
		if connSeq[idx].Add(1) == 2 {
			ch := openEntered[c.guildID]
			c.openFn = func(ctx context.Context, _ snowflake.ID) error {
				close(ch)
				select {
				case <-allowMoveOpen:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	}

	mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
		SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
			pm := observe.NewPlaybackMetrics()
			prov := newFakeTrackProvider(func(_ context.Context, track TrackDescriptor) (audio.TrackSource, error) {
				return newContinuousFakeTrackSource(byte(guildID)), nil
			})
			return SessionOptions{
				MoveStrategy:  config.MoveStrategyRejoin,
				TrackProvider: prov,
				Sender:        SenderOptions{FrameInterval: 5 * time.Millisecond},
				Controller: ControllerOptions{
					Observer: newRecordingObserver(nil),
					Metrics:  pm,
				},
				Retirer: RetirerOptions{Metrics: pm},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	type baseline struct {
		ctrl     *PlaybackController
		streamID uint64
		oldConn  *fakeVoiceConn
	}
	baselines := make(map[snowflake.ID]baseline, len(guilds))

	for i, gid := range guilds {
		if err := mgr.Join(context.Background(), gid, snowflake.ID(3000+i)); err != nil {
			t.Fatalf("Join(%d): %v", gid, err)
		}
		sess, _ := mgr.Get(gid)
		if err := sess.Controller().Play(context.Background(), TrackDescriptor{TrackID: fmt.Sprintf("persist-%d", gid)}); err != nil {
			t.Fatalf("Play(%d): %v", gid, err)
		}
		oldConn := hub.Conns(gid)[0]
		oldConn.WaitWrites(t, 3, 2*time.Second)

		pSnap := sess.PlaybackSnapshot()
		if pSnap.ActiveStreamID == 0 {
			t.Fatalf("guild %d expected non-zero ActiveStreamID", gid)
		}
		baselines[gid] = baseline{
			ctrl:     sess.Controller(),
			streamID: pSnap.ActiveStreamID,
			oldConn:  oldConn,
		}
	}

	startBarrier := make(chan struct{})
	moveErrs := make([]chan error, len(guilds))
	for i, gid := range guilds {
		ch := make(chan error, 1)
		moveErrs[i] = ch
		targetCh := snowflake.ID(4000 + i)
		go func(g, target snowflake.ID, out chan<- error) {
			<-startBarrier
			out <- mgr.Move(context.Background(), g, target)
		}(gid, targetCh, ch)
	}

	close(startBarrier)
	for _, gid := range guilds {
		waitChan(t, openEntered[gid], fmt.Sprintf("guild %d replacement open entered", gid))
	}
	close(allowMoveOpen)

	for i, gid := range guilds {
		if err := <-moveErrs[i]; err != nil {
			t.Fatalf("concurrent Move(%d) error: %v", gid, err)
		}
		sess, _ := mgr.Get(gid)
		snap := sess.Snapshot()
		if snap.State != StatePlaying || snap.ChannelID != snowflake.ID(4000+i) {
			t.Fatalf("guild %d post-move snapshot = %+v, want StatePlaying in channel %d", gid, snap, 4000+i)
		}
		b := baselines[gid]
		if sess.Controller() != b.ctrl {
			t.Fatalf("guild %d Controller pointer changed across Move", gid)
		}
		pSnap := sess.PlaybackSnapshot()
		if pSnap.ActiveStreamID != b.streamID {
			t.Fatalf("guild %d ActiveStreamID changed across Move: got %d, want %d", gid, pSnap.ActiveStreamID, b.streamID)
		}
		if b.oldConn.CloseCount() != 1 {
			t.Fatalf("guild %d oldConn CloseCount = %d, want 1", gid, b.oldConn.CloseCount())
		}
		conns := hub.Conns(gid)
		if len(conns) != 2 {
			t.Fatalf("guild %d conn count = %d, want 2", gid, len(conns))
		}
		conns[1].WaitWrites(t, 4, 2*time.Second)
	}

	stats := mgr.PlaybackStats()
	for _, gid := range guilds {
		st, ok := stats[gid.String()]
		if !ok || st.TracksStarted != 1 || st.TracksStopped != 0 || st.TracksDetached != 0 || st.TracksFinished != 0 {
			t.Fatalf("guild %d post-move PlaybackStats = %+v, want single continuous surviving track", gid, st)
		}
	}

	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	hub.AssertZeroWritesAfterClose(t)
}

func TestManagerShutdownBoundedWithWedgedRemoveAndSecondaryCtx(t *testing.T) {
	t.Run("PrimaryBoundedWithWedgedRemoveAndErrorCapture", func(t *testing.T) {
		hub := newFakeConnHub()
		remStarted := make(chan struct{})
		allowRem := make(chan struct{})
		c2Closed := make(chan struct{})
		errRemClose := errors.New("guild 1 wedged remove error")

		t.Cleanup(func() {
			select {
			case <-allowRem:
			default:
				close(allowRem)
			}
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			switch c.guildID {
			case 1:
				c.closeFn = func(context.Context) {
					close(remStarted)
					<-allowRem
				}
			case 2:
				c.closeFn = func(context.Context) {
					close(c2Closed)
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				if guildID == 1 {
					return SessionOptions{
						SourceFactory: func(freqHz float64) (SessionSource, error) {
							ts, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freqHz})
							if err != nil {
								return nil, err
							}
							return &closeErrSource{ToneSource: ts, closeErr: errRemClose}, nil
						},
					}, nil
				}
				return SessionOptions{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		if err := mgr.Join(context.Background(), 1, 101); err != nil {
			t.Fatalf("Join(1): %v", err)
		}
		if err := mgr.Join(context.Background(), 2, 202); err != nil {
			t.Fatalf("Join(2): %v", err)
		}

		remErr := make(chan error, 1)
		go func() {
			remErr <- mgr.Remove(context.Background(), 1)
		}()
		waitChan(t, remStarted, "remStarted")

		shortCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		if err := mgr.Shutdown(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("bounded Shutdown(shortCtx) = %v, want context.DeadlineExceeded", err)
		}
		// Guild 2 session must already be closed concurrently despite guild 1 wedged Remove.
		waitChan(t, c2Closed, "c2Closed")

		close(allowRem)
		if err := <-remErr; !errors.Is(err, errRemClose) {
			t.Fatalf("Remove(1) = %v, want errRemClose", err)
		}
		if err := mgr.Shutdown(context.Background()); !errors.Is(err, errRemClose) {
			t.Fatalf("follow-up Shutdown(Background) = %v, want errRemClose", err)
		}
		hub.AssertZeroWritesAfterClose(t)
	})

	t.Run("SecondaryBoundedDoesNotAbortPrimary", func(t *testing.T) {
		hub := newFakeConnHub()
		shutdownStarted := make(chan struct{})
		allowShutdown := make(chan struct{})
		errG1Close := errors.New("guild 1 shutdown close error")

		t.Cleanup(func() {
			select {
			case <-allowShutdown:
			default:
				close(allowShutdown)
			}
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 1 {
				c.closeFn = func(context.Context) {
					close(shutdownStarted)
					<-allowShutdown
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				SourceFactory: func(freqHz float64) (SessionSource, error) {
					ts, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freqHz})
					if err != nil {
						return nil, err
					}
					return &closeErrSource{ToneSource: ts, closeErr: errG1Close}, nil
				},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 1, 101); err != nil {
			t.Fatalf("Join(1): %v", err)
		}

		waiterEntered := make(chan struct{})
		var waiterOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "shutdown_wait" {
				waiterOnce.Do(func() { close(waiterEntered) })
			}
		}
		mgr.mu.Unlock()

		primaryErr := make(chan error, 1)
		go func() {
			primaryErr <- mgr.Shutdown(context.Background())
		}()
		waitChan(t, shutdownStarted, "shutdownStarted")

		shortCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		secErr := mgr.Shutdown(shortCtx)
		if !errors.Is(secErr, context.DeadlineExceeded) {
			t.Fatalf("secondary Shutdown(shortCtx) = %v, want context.DeadlineExceeded", secErr)
		}
		waitChan(t, waiterEntered, "waiterEntered")
		assertPending(t, primaryErr, "primaryErr")

		close(allowShutdown)
		if err := <-primaryErr; !errors.Is(err, errG1Close) {
			t.Fatalf("primary Shutdown = %v, want errG1Close", err)
		}
		if err := mgr.Shutdown(context.Background()); !errors.Is(err, errG1Close) {
			t.Fatalf("post-completion Shutdown = %v, want errG1Close", err)
		}
	})

	t.Run("PrimaryTimeoutDoesNotCancelHealthySessionCleanup", func(t *testing.T) {
		hub := newFakeConnHub()
		closeEntered := make(chan struct{})
		allowClose := make(chan struct{})
		var closeOnce sync.Once
		var closeCtxMu sync.Mutex
		var capturedCloseCtx context.Context
		var closeErrAfterRelease error

		t.Cleanup(func() {
			closeOnce.Do(func() { close(allowClose) })
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 1 {
				c.closeFn = func(ctx context.Context) {
					closeCtxMu.Lock()
					capturedCloseCtx = ctx
					closeCtxMu.Unlock()
					close(closeEntered)
					<-allowClose
					closeCtxMu.Lock()
					closeErrAfterRelease = ctx.Err()
					closeCtxMu.Unlock()
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				CloseTimeout: 2 * time.Second,
				Sender:       SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 1, 101); err != nil {
			t.Fatalf("Join(1): %v", err)
		}
		hub.Conns(1)[0].WaitWrites(t, 2, 2*time.Second)

		shortCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		primaryErr := make(chan error, 1)
		go func() {
			primaryErr <- mgr.Shutdown(shortCtx)
		}()

		waitChan(t, closeEntered, "healthy session close entered")
		if err := <-primaryErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("primary Shutdown(shortCtx) = %v, want context.DeadlineExceeded", err)
		}

		// Caller's shortCtx has now expired, yet background session cleanup context must remain alive.
		closeCtxMu.Lock()
		cCtxErr := capturedCloseCtx.Err()
		closeCtxMu.Unlock()
		if cCtxErr != nil {
			t.Fatalf("background closeFn context canceled by caller timeout: %v", cCtxErr)
		}

		closeOnce.Do(func() { close(allowClose) })
		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("follow-up Shutdown(Background) = %v, want nil clean completion", err)
		}
		closeCtxMu.Lock()
		afterErr := closeErrAfterRelease
		closeCtxMu.Unlock()
		if afterErr != nil {
			t.Fatalf("closeFn observed unexpected context error after release: %v", afterErr)
		}
		if c1 := hub.Conns(1)[0]; c1.CloseCount() != 1 {
			t.Fatalf("guild 1 conn CloseCount = %d, want 1", c1.CloseCount())
		}
		hub.AssertZeroWritesAfterClose(t)
	})
}

func TestManagerSameGuildConcurrentGetOrCreateAndJoin(t *testing.T) {
	t.Run("ConcurrentSameGuildDedupAndOtherGuildUnblocked", func(t *testing.T) {
		hub := newFakeConnHub()
		g1FactoryStarted := make(chan struct{})
		allowG1Factory := make(chan struct{})
		var g1FactoryOnce sync.Once
		var g1Calls atomic.Int32

		t.Cleanup(func() {
			select {
			case <-allowG1Factory:
			default:
				close(allowG1Factory)
			}
		})

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				if guildID == 1 {
					g1Calls.Add(1)
					g1FactoryOnce.Do(func() { close(g1FactoryStarted) })
					<-allowG1Factory
				}
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		type createRes struct {
			sess *GuildSession
			err  error
		}
		const getCallers = 4
		getResults := make([]chan createRes, getCallers)
		var waiters atomic.Int32
		allWaitersBlocked := make(chan struct{})
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "get_or_create_create" && waiters.Add(1) == getCallers {
				close(allWaitersBlocked)
			}
		}
		mgr.mu.Unlock()

		// Exactly one caller performs Join so session.Join doesn't contend with itself,
		// while concurrent GetOrCreate callers test manager creation deduplication.
		joinErr := make(chan error, 1)
		go func() {
			joinErr <- mgr.Join(context.Background(), 1, 101)
		}()
		waitChan(t, g1FactoryStarted, "g1FactoryStarted")

		for i := range getCallers {
			ch := make(chan createRes, 1)
			getResults[i] = ch
			go func(out chan<- createRes) {
				s, err := mgr.GetOrCreate(1)
				out <- createRes{sess: s, err: err}
			}(ch)
		}
		waitChan(t, allWaitersBlocked, "allWaitersBlocked")

		// Canceled same-guild Join while creation is in flight returns ctx.Err() promptly.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.Join(canceledCtx, 1, 101); !errors.Is(err, context.Canceled) {
			t.Fatalf("Join(canceledCtx, 1) = %v, want context.Canceled", err)
		}

		// Independent guild joins without blocking on Guild 1's slow factory.
		if err := mgr.Join(context.Background(), 2, 202); err != nil {
			t.Fatalf("independent Join(2) while guild 1 factory blocked failed: %v", err)
		}
		hub.Conns(2)[0].WaitWrites(t, 2, 2*time.Second)

		close(allowG1Factory)
		if err := <-joinErr; err != nil {
			t.Fatalf("Join(1): %v", err)
		}
		if got := g1Calls.Load(); got != 1 {
			t.Fatalf("guild 1 factory calls = %d, want 1", got)
		}
		s1, ok := mgr.Get(1)
		if !ok || s1.State() != StatePlaying {
			t.Fatalf("guild 1 session ok=%v state=%v, want StatePlaying", ok, s1)
		}
		for i, ch := range getResults {
			r := <-ch
			if r.err != nil {
				t.Fatalf("GetOrCreate(1) caller %d error: %v", i, r.err)
			}
			if r.sess != s1 {
				t.Fatalf("GetOrCreate(1) caller %d returned distinct session pointer", i)
			}
		}
		hub.Conns(1)[0].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("FactoryErrorCleanupAndRetry", func(t *testing.T) {
		hub := newFakeConnHub()
		errFactoryBoom := errors.New("factory boom")
		var calls atomic.Int32

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				if calls.Add(1) == 1 {
					return SessionOptions{}, errFactoryBoom
				}
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if _, err := mgr.GetOrCreate(10); !errors.Is(err, errFactoryBoom) {
			t.Fatalf("first GetOrCreate(10) = %v, want errFactoryBoom", err)
		}
		if _, ok := mgr.Get(10); ok {
			t.Fatalf("guild 10 unexpectedly registered after factory error")
		}
		if err := mgr.Join(context.Background(), 10, 1001); err != nil {
			t.Fatalf("retry Join(10) after factory failure: %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("factory calls = %d, want 2", got)
		}
		hub.Conns(10)[0].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("ShutdownRacingWithInFlightFactoryClosesOrphan", func(t *testing.T) {
		hub := newFakeConnHub()
		createStarted := make(chan struct{})
		allowCreate := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-allowCreate:
			default:
				close(allowCreate)
			}
		})

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				close(createStarted)
				<-allowCreate
				return SessionOptions{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		getErr := make(chan error, 1)
		go func() {
			_, err := mgr.GetOrCreate(20)
			getErr <- err
		}()
		waitChan(t, createStarted, "createStarted")

		shutErr := make(chan error, 1)
		go func() {
			shutErr <- mgr.Shutdown(context.Background())
		}()
		waitCondition(t, 2*time.Second, "Shutdown closes admission while factory in flight", func() bool {
			_, err := mgr.EpochCode(context.Background(), 999)
			return errors.Is(err, ErrManagerClosed)
		})
		assertPending(t, shutErr, "shutErr while factory in flight")

		close(allowCreate)
		if err := <-getErr; !errors.Is(err, ErrManagerClosed) {
			t.Fatalf("GetOrCreate(20) during Shutdown = %v, want ErrManagerClosed", err)
		}
		if err := <-shutErr; err != nil {
			t.Fatalf("Shutdown = %v", err)
		}
		if _, ok := mgr.Get(20); ok {
			t.Fatalf("orphaned guild 20 session left in manager")
		}
		if status := mgr.Status(); len(status) != 0 {
			t.Fatalf("Status after Shutdown = %+v, want empty", status)
		}
	})

	t.Run("FactoryPanicCleanupAndRetry", func(t *testing.T) {
		hub := newFakeConnHub()
		var calls atomic.Int32

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				if calls.Add(1) == 1 {
					panic("factory panic boom")
				}
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		panicked := make(chan any, 1)
		go func() {
			defer func() {
				panicked <- recover()
			}()
			_, _ = mgr.GetOrCreate(11)
		}()
		if p := <-panicked; p == nil {
			t.Fatalf("expected factory panic to propagate out of GetOrCreate")
		}
		if _, ok := mgr.Get(11); ok {
			t.Fatalf("guild 11 unexpectedly present after factory panic")
		}

		if err := mgr.Join(context.Background(), 11, 1101); err != nil {
			t.Fatalf("retry Join(11) after factory panic: %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("factory calls = %d, want 2", got)
		}
		hub.Conns(11)[0].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("RemoveRacingInFlightCreation", func(t *testing.T) {
		hub := newFakeConnHub()
		createStarted := make(chan struct{})
		allowCreate := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-allowCreate:
			default:
				close(allowCreate)
			}
		})

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				close(createStarted)
				<-allowCreate
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		remWaiting := make(chan struct{})
		var remWaitOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "remove_create" {
				remWaitOnce.Do(func() { close(remWaiting) })
			}
		}
		mgr.mu.Unlock()

		type getRes struct {
			sess *GuildSession
			err  error
		}
		getCh := make(chan getRes, 1)
		go func() {
			s, err := mgr.GetOrCreate(30)
			getCh <- getRes{sess: s, err: err}
		}()
		waitChan(t, createStarted, "createStarted")

		remErr := make(chan error, 1)
		go func() {
			remErr <- mgr.Remove(context.Background(), 30)
		}()
		waitChan(t, remWaiting, "remWaiting")
		assertPending(t, remErr, "remErr during creation")

		close(allowCreate)
		gr := <-getCh
		if gr.err != nil || gr.sess == nil {
			t.Fatalf("GetOrCreate(30) = (%v, %v), want valid session", gr.sess, gr.err)
		}
		if err := <-remErr; err != nil {
			t.Fatalf("Remove(30) after creation = %v, want nil", err)
		}
		if _, ok := mgr.Get(30); ok {
			t.Fatalf("guild 30 still registered after Remove")
		}
		if gr.sess.State() != StateClosed {
			t.Fatalf("guild 30 session state = %s, want StateClosed", gr.sess.State())
		}
	})

	t.Run("LeaveRacingInFlightCreation", func(t *testing.T) {
		hub := newFakeConnHub()
		createStarted := make(chan struct{})
		allowCreate := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-allowCreate:
			default:
				close(allowCreate)
			}
		})

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				close(createStarted)
				<-allowCreate
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		leaveWaiting := make(chan struct{})
		var leaveWaitOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "leave_create" {
				leaveWaitOnce.Do(func() { close(leaveWaiting) })
			}
		}
		mgr.mu.Unlock()

		type getRes struct {
			sess *GuildSession
			err  error
		}
		getCh := make(chan getRes, 1)
		go func() {
			s, err := mgr.GetOrCreate(31)
			getCh <- getRes{sess: s, err: err}
		}()
		waitChan(t, createStarted, "createStarted")

		leaveErr := make(chan error, 1)
		go func() {
			leaveErr <- mgr.Leave(context.Background(), 31)
		}()
		waitChan(t, leaveWaiting, "leaveWaiting")
		assertPending(t, leaveErr, "leaveErr during creation")

		close(allowCreate)
		gr := <-getCh
		if gr.err != nil || gr.sess == nil {
			t.Fatalf("GetOrCreate(31) = (%v, %v), want valid session", gr.sess, gr.err)
		}
		if err := <-leaveErr; err != nil {
			t.Fatalf("Leave(31) after creation = %v, want nil", err)
		}
		if gr.sess.State() != StateIdle {
			t.Fatalf("guild 31 session state after Leave = %s, want StateIdle", gr.sess.State())
		}
	})

	t.Run("FactoryErrorUnblocksWaitersAndAllowsRetry", func(t *testing.T) {
		hub := newFakeConnHub()
		errFactoryBoom := errors.New("boom on first attempt")
		call1Started := make(chan struct{})
		allowCall1 := make(chan struct{})
		var calls atomic.Int32
		t.Cleanup(func() {
			select {
			case <-allowCall1:
			default:
				close(allowCall1)
			}
		})

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			SessionOptionsForGuild: func(guildID snowflake.ID) (SessionOptions, error) {
				if calls.Add(1) == 1 {
					close(call1Started)
					<-allowCall1
					return SessionOptions{}, errFactoryBoom
				}
				return SessionOptions{
					Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		const waiterCount = 2
		var blocked atomic.Int32
		waitersBlocked := make(chan struct{})
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "get_or_create_create" && blocked.Add(1) == waiterCount {
				close(waitersBlocked)
			}
		}
		mgr.mu.Unlock()

		type res struct {
			sess *GuildSession
			err  error
		}
		firstCh := make(chan res, 1)
		go func() {
			s, err := mgr.GetOrCreate(32)
			firstCh <- res{sess: s, err: err}
		}()
		waitChan(t, call1Started, "call1Started")

		waiterChs := make([]chan res, waiterCount)
		for i := range waiterCount {
			ch := make(chan res, 1)
			waiterChs[i] = ch
			go func(out chan<- res) {
				s, err := mgr.GetOrCreate(32)
				out <- res{sess: s, err: err}
			}(ch)
		}
		waitChan(t, waitersBlocked, "waitersBlocked")

		close(allowCall1)
		r1 := <-firstCh
		if !errors.Is(r1.err, errFactoryBoom) || r1.sess != nil {
			t.Fatalf("first GetOrCreate(32) = (%v, %v), want (nil, errFactoryBoom)", r1.sess, r1.err)
		}

		var sharedSess *GuildSession
		for i, ch := range waiterChs {
			rw := <-ch
			if rw.err != nil || rw.sess == nil {
				t.Fatalf("retry waiter #%d GetOrCreate(32) = (%v, %v), want valid session", i, rw.sess, rw.err)
			}
			if sharedSess == nil {
				sharedSess = rw.sess
			} else if rw.sess != sharedSess {
				t.Fatalf("retry waiters got distinct session pointers: %p vs %p", rw.sess, sharedSess)
			}
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("factory calls = %d, want 2", got)
		}
		if err := mgr.Join(context.Background(), 32, 3201); err != nil {
			t.Fatalf("Join(32) after retry success: %v", err)
		}
		hub.Conns(32)[0].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("ConcurrentJoinVsJoinSameGuildSingleConn", func(t *testing.T) {
		hub := newFakeConnHub()
		openEntered := make(chan struct{})
		allowOpen := make(chan struct{})
		var openOnce sync.Once
		t.Cleanup(func() {
			select {
			case <-allowOpen:
			default:
				close(allowOpen)
			}
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 33 {
				c.openFn = func(ctx context.Context, _ snowflake.ID) error {
					openOnce.Do(func() { close(openEntered) })
					select {
					case <-allowOpen:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		join1Err := make(chan error, 1)
		go func() {
			join1Err <- mgr.Join(context.Background(), 33, 3301)
		}()
		waitChan(t, openEntered, "openEntered")

		if err := mgr.Join(context.Background(), 33, 3301); !errors.Is(err, ErrOperationInProgress) {
			t.Fatalf("concurrent second Join(33) = %v, want ErrOperationInProgress", err)
		}
		if conns := hub.Conns(33); len(conns) != 1 {
			t.Fatalf("expected single VoiceConn during concurrent Join, got %d", len(conns))
		}

		close(allowOpen)
		if err := <-join1Err; err != nil {
			t.Fatalf("first Join(33) = %v, want nil", err)
		}
		conns := hub.Conns(33)
		if len(conns) != 1 {
			t.Fatalf("expected exactly 1 VoiceConn after Join(33), got %d", len(conns))
		}
		conns[0].WaitWrites(t, 2, 2*time.Second)
	})

	t.Run("RemovePanicStillReleasesReservation", func(t *testing.T) {
		hub := newFakeConnHub()
		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 40 {
				c.closeFn = func(context.Context) {
					panic("closeFn boom")
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 40, 4001); err != nil {
			t.Fatalf("Join(40): %v", err)
		}
		hub.Conns(40)[0].WaitWrites(t, 2, 2*time.Second)

		panicked := make(chan any, 1)
		go func() {
			defer func() {
				panicked <- recover()
			}()
			_ = mgr.Remove(context.Background(), 40)
		}()
		if p := <-panicked; p == nil {
			t.Fatalf("expected closeFn panic to propagate out of Remove")
		}
		if _, ok := mgr.Get(40); ok {
			t.Fatalf("guild 40 still present after Remove panic")
		}

		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := mgr.Shutdown(shutCtx); err != nil {
			t.Fatalf("Shutdown after Remove panic = %v, want nil (must not deadlock on stale removing entry)", err)
		}
	})
}

func TestManagerRemoveCompletionErrorPropagation(t *testing.T) {
	t.Run("ConcurrentRemoveDuringTeardownPanic", func(t *testing.T) {
		hub := newFakeConnHub()
		closeEntered := make(chan struct{})
		allowPanic := make(chan struct{})
		var closeOnce, allowOnce sync.Once
		t.Cleanup(func() {
			allowOnce.Do(func() { close(allowPanic) })
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 50 && c.id == 1 {
				c.closeFn = func(context.Context) {
					closeOnce.Do(func() { close(closeEntered) })
					<-allowPanic
					panic("closeFn boom 50")
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 50, 5001); err != nil {
			t.Fatalf("Join(50): %v", err)
		}
		hub.Conns(50)[0].WaitWrites(t, 2, 2*time.Second)

		panicked := make(chan any, 1)
		go func() {
			defer func() {
				panicked <- recover()
			}()
			_ = mgr.Remove(context.Background(), 50)
		}()
		waitChan(t, closeEntered, "closeEntered")

		dupWaiting := make(chan struct{})
		var dupOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "remove_dup" {
				dupOnce.Do(func() { close(dupWaiting) })
			}
		}
		mgr.mu.Unlock()

		dupErr := make(chan error, 1)
		go func() {
			dupErr <- mgr.Remove(context.Background(), 50)
		}()
		waitChan(t, dupWaiting, "dupWaiting")
		assertPending(t, dupErr, "dupErr while initiating Remove paused before panic")

		allowOnce.Do(func() { close(allowPanic) })

		if p := <-panicked; p != "closeFn boom 50" {
			t.Fatalf("initiating Remove panic = %v, want %q", p, "closeFn boom 50")
		}
		if err := <-dupErr; !errors.Is(err, ErrRemovePanicked) {
			t.Fatalf("concurrent duplicate Remove = %v, want ErrRemovePanicked", err)
		}
		if _, ok := mgr.Get(50); ok {
			t.Fatalf("guild 50 still present after Remove panic")
		}
		if err := mgr.Join(context.Background(), 51, 5101); err != nil {
			t.Fatalf("subsequent Join(51) after guild 50 panic: %v", err)
		}
		hub.Conns(51)[0].WaitWrites(t, 2, 2*time.Second)

		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := mgr.Shutdown(shutCtx); err != nil {
			t.Fatalf("Shutdown after concurrent Remove panic = %v, want nil", err)
		}
	})

	t.Run("ConcurrentShutdownDuringTeardownPanic", func(t *testing.T) {
		hub := newFakeConnHub()
		closeEntered := make(chan struct{})
		allowPanic := make(chan struct{})
		var closeOnce, allowOnce sync.Once
		t.Cleanup(func() {
			allowOnce.Do(func() { close(allowPanic) })
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 60 {
				c.closeFn = func(context.Context) {
					closeOnce.Do(func() { close(closeEntered) })
					<-allowPanic
					panic("closeFn boom 60")
				}
			}
		}

		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		if err := mgr.Join(context.Background(), 60, 6001); err != nil {
			t.Fatalf("Join(60): %v", err)
		}
		hub.Conns(60)[0].WaitWrites(t, 2, 2*time.Second)

		panicked := make(chan any, 1)
		go func() {
			defer func() {
				panicked <- recover()
			}()
			_ = mgr.Remove(context.Background(), 60)
		}()
		waitChan(t, closeEntered, "closeEntered")

		shutErr := make(chan error, 1)
		go func() {
			shutErr <- mgr.Shutdown(context.Background())
		}()
		waitCondition(t, 2*time.Second, "Shutdown closes admission while Remove in flight", func() bool {
			_, err := mgr.EpochCode(context.Background(), 999)
			return errors.Is(err, ErrManagerClosed)
		})
		assertPending(t, shutErr, "shutErr while Remove paused before panic")

		allowOnce.Do(func() { close(allowPanic) })

		if p := <-panicked; p != "closeFn boom 60" {
			t.Fatalf("initiating Remove panic = %v, want %q", p, "closeFn boom 60")
		}
		if err := <-shutErr; !errors.Is(err, ErrRemovePanicked) {
			t.Fatalf("concurrent Shutdown during Remove panic = %v, want ErrRemovePanicked", err)
		}
		if err := mgr.Shutdown(context.Background()); !errors.Is(err, ErrRemovePanicked) {
			t.Fatalf("repeated Shutdown after Remove panic = %v, want ErrRemovePanicked", err)
		}
	})

	t.Run("DuplicateRemoveReceivesTeardownError", func(t *testing.T) {
		hub := newFakeConnHub()
		closeEntered := make(chan struct{})
		allowClose := make(chan struct{})
		var closeOnce, allowOnce sync.Once
		t.Cleanup(func() {
			allowOnce.Do(func() { close(allowClose) })
		})

		hub.onCreat = func(c *fakeVoiceConn) {
			if c.guildID == 70 {
				c.closeFn = func(context.Context) {
					closeOnce.Do(func() { close(closeEntered) })
					<-allowClose
				}
			}
		}

		errTeardown := errors.New("guild 70 teardown error")
		mgr, err := NewSessionManager(hub.Factory(), ManagerOptions{
			Session: SessionOptions{
				SourceFactory: func(freqHz float64) (SessionSource, error) {
					ts, err := audio.NewToneSource(audio.ToneOptions{FrequencyHz: freqHz})
					if err != nil {
						return nil, err
					}
					return &closeErrSource{ToneSource: ts, closeErr: errTeardown}, nil
				},
				Sender: SenderOptions{FrameInterval: 5 * time.Millisecond},
			},
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if err := mgr.Join(context.Background(), 70, 7001); err != nil {
			t.Fatalf("Join(70): %v", err)
		}
		hub.Conns(70)[0].WaitWrites(t, 2, 2*time.Second)

		rem1Err := make(chan error, 1)
		go func() {
			rem1Err <- mgr.Remove(context.Background(), 70)
		}()
		waitChan(t, closeEntered, "closeEntered")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mgr.Remove(canceledCtx, 70); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled duplicate Remove(70) = %v, want context.Canceled", err)
		}

		dupWaiting := make(chan struct{})
		var dupOnce sync.Once
		mgr.mu.Lock()
		mgr.onWait = func(point string) {
			if point == "remove_dup" {
				dupOnce.Do(func() { close(dupWaiting) })
			}
		}
		mgr.mu.Unlock()

		rem2Err := make(chan error, 1)
		go func() {
			rem2Err <- mgr.Remove(context.Background(), 70)
		}()
		waitChan(t, dupWaiting, "dupWaiting")
		assertPending(t, rem2Err, "rem2Err while Remove(70) paused")

		allowOnce.Do(func() { close(allowClose) })
		if err := <-rem1Err; !errors.Is(err, errTeardown) {
			t.Fatalf("initiating Remove(70) = %v, want errTeardown", err)
		}
		if err := <-rem2Err; !errors.Is(err, errTeardown) {
			t.Fatalf("duplicate Remove(70) = %v, want errTeardown", err)
		}
	})
}
