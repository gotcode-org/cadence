package voice

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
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
