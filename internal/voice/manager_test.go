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
	"testing"
	"time"

	"github.com/disgoorg/snowflake/v2"
)

// ======================================================================================
// TestSessionManagerMultiGuildIsolation
// ======================================================================================
// TestSessionManagerMultiGuildIsolation verifies that a failing or stalled guild
// does not block independent lifecycle operations on another guild.
func TestSessionManagerMultiGuildIsolation(t *testing.T) {
	guildA := snowflake.ID(1001)
	guildB := snowflake.ID(1002)

	blockA := make(chan struct{})
	defer close(blockA)
	openStartedA := make(chan struct{})

	mgr, err := NewSessionManager(func(guildID snowflake.ID) (VoiceConn, error) {
		c := newFakeVoiceConn()
		if guildID == guildA {
			c.openFn = func(ctx context.Context, _ snowflake.ID) error {
				close(openStartedA)
				select {
				case <-blockA:
					return errors.New("guild A failed")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return c, nil
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager() error: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = mgr.Shutdown(ctx)
	}()

	errA := make(chan error, 1)
	go func() {
		errA <- mgr.Join(context.Background(), guildA, 5001)
	}()
	<-openStartedA

	// Guild B succeeds immediately even while Guild A's Join is blocked.
	if err := mgr.Join(context.Background(), guildB, 5002); err != nil {
		t.Fatalf("Guild B Join() error: %v", err)
	}
	if err := mgr.Move(context.Background(), guildB, 5003); err != nil {
		t.Fatalf("Guild B Move() error: %v", err)
	}
	if err := mgr.Leave(context.Background(), guildB); err != nil {
		t.Fatalf("Guild B Leave() error: %v", err)
	}

	_ = mgr.Remove(context.Background(), guildA)
	if err := <-errA; err == nil {
		t.Fatal("expected Guild A Join to fail/preempt")
	}
}

// ======================================================================================
// TestSessionManagerConcurrentCreationAndRemoval
// ======================================================================================
// TestSessionManagerConcurrentCreationAndRemoval verifies concurrent GetOrCreate
// and Remove serialization, plus panic error publication on Remove.
func TestSessionManagerConcurrentCreationAndRemoval(t *testing.T) {
	t.Run("ConcurrentGetOrCreateAndRemove", func(t *testing.T) {
		mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
			return newFakeVoiceConn(), nil
		}, ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		guildID := snowflake.ID(2001)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx%2 == 0 {
					_, _ = mgr.GetOrCreate(guildID)
				} else {
					_ = mgr.Remove(context.Background(), guildID)
				}
			}(i)
		}
		wg.Wait()
	})

	t.Run("RemovePanicPublishesErrRemovePanicked", func(t *testing.T) {
		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		defer close(releaseOpen)

		conn := newFakeVoiceConn()
		conn.openFn = func(ctx context.Context, _ snowflake.ID) error {
			close(openStarted)
			<-releaseOpen
			return ctx.Err()
		}
		mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
			return conn, nil
		}, ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager() error: %v", err)
		}

		guildID := snowflake.ID(2002)
		sess, err := mgr.GetOrCreate(guildID)
		if err != nil {
			t.Fatalf("GetOrCreate() error: %v", err)
		}
		sess.onWaitCleanup = func(string) {
			panic("boom close")
		}

		go func() {
			_ = sess.Join(context.Background(), 10)
		}()
		<-openStarted

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_ = mgr.Remove(context.Background(), guildID)
		}()
		if !panicked {
			t.Fatal("expected Remove to propagate panic")
		}

		if err := mgr.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() after completed panic Remove = %v, want nil", err)
		}
	})
}

// ======================================================================================
// TestSessionManagerShutdownDuringCreationAndBoundedWait
// ======================================================================================
// TestSessionManagerShutdownDuringCreationAndBoundedWait verifies Shutdown
// coordination with in-flight session creation and caller-isolated timeouts.
func TestSessionManagerShutdownDuringCreationAndBoundedWait(t *testing.T) {
	createStarted := make(chan struct{})
	releaseCreate := make(chan struct{})

	var createdConn *fakeVoiceConn
	mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
		createdConn = newFakeVoiceConn()
		return createdConn, nil
	}, ManagerOptions{
		SessionOptionsForGuild: func(snowflake.ID) (SessionOptions, error) {
			close(createStarted)
			<-releaseCreate
			return SessionOptions{CloseTimeout: time.Second}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager() error: %v", err)
	}

	createErr := make(chan error, 1)
	go func() {
		_, err := mgr.GetOrCreate(3001)
		createErr <- err
	}()
	<-createStarted

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if err := mgr.Shutdown(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown(shortCtx) = %v, want DeadlineExceeded", err)
	}

	close(releaseCreate)
	if err := <-createErr; !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("GetOrCreate() during Shutdown = %v, want ErrManagerClosed", err)
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := mgr.Shutdown(waitCtx); err != nil {
		t.Fatalf("final Shutdown() error: %v", err)
	}
	if _, ok := mgr.Get(3001); ok {
		t.Fatal("orphan session should not remain installed in SessionManager")
	}
	if createdConn != nil {
		t.Fatalf("connFactory should not have been called for idle orphan session")
	}
}

// ======================================================================================
// TestSessionManagerEventRoutingAndStatus
// ======================================================================================
// TestSessionManagerEventRoutingAndStatus verifies sorted Status snapshots and
// routing of voice-server, gateway-reconnect, and voice-state events.
func TestSessionManagerEventRoutingAndStatus(t *testing.T) {
	mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
		return newFakeVoiceConn(), nil
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewSessionManager() error: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	if err := mgr.Join(context.Background(), 20, 200); err != nil {
		t.Fatalf("Join(20) error: %v", err)
	}
	if err := mgr.Join(context.Background(), 10, 100); err != nil {
		t.Fatalf("Join(10) error: %v", err)
	}

	mgr.HandleVoiceServerUpdate(10, "voice10.discord.media")
	mgr.HandleGatewayReconnect(true)
	mgr.HandleVoiceStateUpdate(20, nil)

	snaps := mgr.Status()
	if len(snaps) != 2 || snaps[0].GuildID != 10 || snaps[1].GuildID != 20 {
		t.Fatalf("Status() = %+v, want sorted [10, 20]", snaps)
	}
	if snaps[0].VoiceServerEndpoint != "voice10.discord.media" || snaps[0].GatewayResumes != 1 {
		t.Fatalf("guild 10 snapshot = %+v, want endpoint and resume count", snaps[0])
	}
	if snaps[1].State != StateDisconnected {
		t.Fatalf("guild 20 state = %s, want disconnected", snaps[1].State)
	}
}

// ======================================================================================
// TestSessionManagerPropagatesCloseErrors
// ======================================================================================
// TestSessionManagerPropagatesCloseErrors verifies that Remove and Shutdown
// propagate GuildSession.Close errors and timeouts to concurrent and repeated callers.
func TestSessionManagerPropagatesCloseErrors(t *testing.T) {
	t.Run("RemovePropagatesCloseError", func(t *testing.T) {
		closeBoom := errors.New("remove close failed")
		conn := newFakeVoiceConn()
		conn.closeErr = closeBoom
		mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
			return conn, nil
		}, ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager() error: %v", err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()

		if err := mgr.Join(context.Background(), 4001, 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		if err := mgr.Remove(context.Background(), 4001); !errors.Is(err, closeBoom) {
			t.Fatalf("Remove() = %v, want closeBoom", err)
		}
	})

	t.Run("ShutdownPropagatesCloseErrorToRepeatedCallers", func(t *testing.T) {
		closeBoom := errors.New("shutdown close failed")
		conn := newFakeVoiceConn()
		conn.closeErr = closeBoom
		mgr, err := NewSessionManager(func(snowflake.ID) (VoiceConn, error) {
			return conn, nil
		}, ManagerOptions{})
		if err != nil {
			t.Fatalf("NewSessionManager() error: %v", err)
		}

		if err := mgr.Join(context.Background(), 4002, 10); err != nil {
			t.Fatalf("Join() error: %v", err)
		}
		if err := mgr.Shutdown(context.Background()); !errors.Is(err, closeBoom) {
			t.Fatalf("Shutdown() = %v, want closeBoom", err)
		}
		if err := mgr.Shutdown(context.Background()); !errors.Is(err, closeBoom) {
			t.Fatalf("repeated Shutdown() = %v, want closeBoom", err)
		}
	})
}
