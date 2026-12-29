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

package dave

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/disgoorg/godave"
	davesession "github.com/thomas-vilte/dave-go/session"

	"gotcode.org/gotcode/cadence/internal/observe"
)

type noopCallbacks struct{}

func (noopCallbacks) SendMLSKeyPackage([]byte) error        { return nil }
func (noopCallbacks) SendMLSCommitWelcome([]byte) error     { return nil }
func (noopCallbacks) SendReadyForTransition(uint16) error   { return nil }
func (noopCallbacks) SendInvalidCommitWelcome(uint16) error { return nil }

// ======================================================================================
// TestNewFactoryValidation
// ======================================================================================
// TestNewFactoryValidation verifies provider selection, rejection of noop/libdave,
// default timeouts, and negative timeout validation.
func TestNewFactoryValidation(t *testing.T) {
	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory(default) error: %v", err)
	}
	if f.Provider() != ProviderDAVEGo {
		t.Fatalf("Provider() = %q, want %q", f.Provider(), ProviderDAVEGo)
	}
	if f.ReadyTimeout() != DefaultReadyTimeout {
		t.Fatalf("ReadyTimeout() = %s, want %s", f.ReadyTimeout(), DefaultReadyTimeout)
	}
	if f.CloseTimeout() != DefaultCloseTimeout {
		t.Fatalf("CloseTimeout() = %s, want %s", f.CloseTimeout(), DefaultCloseTimeout)
	}

	fCase, err := NewFactory(FactoryOptions{Provider: " DAVE-GO "})
	if err != nil || fCase.Provider() != ProviderDAVEGo {
		t.Fatalf("NewFactory(case-insensitive) = (%v, %v), want dave-go", fCase, err)
	}

	cases := []struct {
		name    string
		opts    FactoryOptions
		wantErr error
	}{
		{
			name:    "NoopForbidden",
			opts:    FactoryOptions{Provider: ProviderNoop},
			wantErr: ErrNoopForbidden,
		},
		{
			name:    "LibDAVEDeferred",
			opts:    FactoryOptions{Provider: ProviderLibDAVE},
			wantErr: ErrLibDAVEUnsupported,
		},
		{
			name:    "UnknownProvider",
			opts:    FactoryOptions{Provider: "custom"},
			wantErr: ErrInvalidProvider,
		},
		{
			name:    "NegativeRecoveryTimeout",
			opts:    FactoryOptions{RecoveryTimeout: -time.Second},
			wantErr: ErrInvalidRecoveryTimeout,
		},
		{
			name:    "NegativeReadyTimeout",
			opts:    FactoryOptions{ReadyTimeout: -time.Second},
			wantErr: ErrInvalidReadyTimeout,
		},
		{
			name:    "NegativeCloseTimeout",
			opts:    FactoryOptions{CloseTimeout: -time.Second},
			wantErr: ErrInvalidCloseTimeout,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewFactory(tc.opts)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("NewFactory() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// ======================================================================================
// TestCreateFuncAndSessionTracking
// ======================================================================================
// TestCreateFuncAndSessionTracking verifies that CreateFunc produces dave-go
// sessions, invokes OnCreate, tracks active sessions, and closes them cleanly.
func TestCreateFuncAndSessionTracking(t *testing.T) {
	var hookSession godave.Session
	f, err := NewFactory(FactoryOptions{
		RecoveryTimeout: 2 * time.Second,
		CloseTimeout:    time.Second,
		OnCreate: func(s godave.Session) {
			hookSession = s
		},
	})
	if err != nil {
		t.Fatalf("NewFactory() error: %v", err)
	}

	sess := f.CreateFunc()(nil, godave.UserID("12345"), noopCallbacks{})
	if sess == nil {
		t.Fatal("CreateFunc returned nil session")
	}
	if _, ok := sess.(*davesession.Session); !ok {
		t.Fatalf("CreateFunc returned %T, want *davesession.Session", sess)
	}
	if hookSession != sess {
		t.Fatal("OnCreate hook did not receive created session")
	}
	if got := f.TrackedCount(); got != 1 {
		t.Fatalf("TrackedCount() = %d, want 1", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := f.CloseSession(ctx, sess); err != nil {
		t.Fatalf("CloseSession() error: %v", err)
	}
	if got := f.TrackedCount(); got != 0 {
		t.Fatalf("TrackedCount() after CloseSession = %d, want 0", got)
	}

	// Closing a second time is idempotent.
	if err := f.CloseSession(ctx, sess); err != nil {
		t.Fatalf("second CloseSession() error: %v", err)
	}
}

// ======================================================================================
// TestInspectAndEpochCode
// ======================================================================================
// TestInspectAndEpochCode verifies key-free diagnostic inspection and safe error
// handling for nil or non-dave-go sessions.
func TestInspectAndEpochCode(t *testing.T) {
	if _, err := Inspect(nil); !errors.Is(err, ErrNilSession) {
		t.Fatalf("Inspect(nil) = %v, want ErrNilSession", err)
	}
	if _, err := EpochCode(context.Background(), nil); !errors.Is(err, ErrNilSession) {
		t.Fatalf("EpochCode(nil) = %v, want ErrNilSession", err)
	}

	noop := godave.NewNoopSession(slog.New(slog.DiscardHandler), godave.UserID("1"), noopCallbacks{})
	if _, err := Inspect(noop); !errors.Is(err, ErrNotDAVEGoSession) {
		t.Fatalf("Inspect(noop) = %v, want ErrNotDAVEGoSession", err)
	}
	if _, err := EpochCode(context.Background(), noop); !errors.Is(err, ErrNotDAVEGoSession) {
		t.Fatalf("EpochCode(noop) = %v, want ErrNotDAVEGoSession", err)
	}

	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory() error: %v", err)
	}
	sess := f.CreateFunc()(nil, godave.UserID("42"), noopCallbacks{})
	defer func() {
		_ = f.CloseSession(context.Background(), sess)
	}()

	snap, err := Inspect(sess)
	if err != nil {
		t.Fatalf("Inspect(dave-go) error: %v", err)
	}
	if snap.Ready || snap.EpochID != 0 {
		t.Fatalf("unexpected initial snapshot: %+v", snap)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := EpochCode(ctx, sess); err == nil {
		t.Fatal("EpochCode(canceled) unexpectedly succeeded")
	}
}

// ======================================================================================
// TestWaitSessionReady
// ======================================================================================
// TestWaitSessionReady verifies both successful bounded readiness and fail-closed
// session cleanup when readiness times out or is canceled.
func TestWaitSessionReady(t *testing.T) {
	t.Run("NilSession", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory() error: %v", err)
		}
		if _, err := f.WaitSessionReady(context.Background(), nil); !errors.Is(err, ErrNilSession) {
			t.Fatalf("WaitSessionReady(nil) = %v, want ErrNilSession", err)
		}
	})

	t.Run("NonDAVEGoSessionFailsClosed", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{CloseTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewFactory() error: %v", err)
		}
		noop := godave.NewNoopSession(slog.New(slog.DiscardHandler), godave.UserID("1001"), noopCallbacks{})
		if _, err := f.WaitSessionReady(context.Background(), noop); !errors.Is(err, ErrNotDAVEGoSession) {
			t.Fatalf("WaitSessionReady(noop) = %v, want ErrNotDAVEGoSession", err)
		}
	})

	t.Run("TimeoutFailsClosedAndCleansUp", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{
			ReadyTimeout: 25 * time.Millisecond,
			CloseTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("NewFactory() error: %v", err)
		}
		sess := f.CreateFunc()(nil, godave.UserID("1002"), noopCallbacks{})
		ds := sess.(*davesession.Session)

		_, err = f.WaitSessionReady(context.Background(), sess)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitSessionReady() error = %v, want context.DeadlineExceeded", err)
		}
		if got := f.TrackedCount(); got != 0 {
			t.Fatalf("TrackedCount() after timeout = %d, want 0", got)
		}

		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := ds.WaitShutdown(shutCtx); err != nil {
			t.Fatalf("WaitShutdown() after fail-closed timeout error: %v", err)
		}
	})

	t.Run("CanceledContextFailsClosed", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{
			ReadyTimeout: time.Second,
			CloseTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("NewFactory() error: %v", err)
		}
		sess := f.CreateFunc()(nil, godave.UserID("1003"), noopCallbacks{})
		ds := sess.(*davesession.Session)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = f.WaitSessionReady(ctx, sess)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitSessionReady(canceled) error = %v, want context.Canceled", err)
		}
		if got := f.TrackedCount(); got != 0 {
			t.Fatalf("TrackedCount() after cancel = %d, want 0", got)
		}
		if err := ds.WaitShutdown(context.Background()); err != nil {
			t.Fatalf("WaitShutdown() after fail-closed cancel error: %v", err)
		}
	})
}

// ======================================================================================
// TestConcurrentTrackingAndWaitAllShutdown
// ======================================================================================
// TestConcurrentTrackingAndWaitAllShutdown exercises concurrent session creation
// and WaitAllShutdown under the race detector.
func TestConcurrentTrackingAndWaitAllShutdown(t *testing.T) {
	f, err := NewFactory(FactoryOptions{CloseTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewFactory() error: %v", err)
	}
	create := f.CreateFunc()

	const workers = 8
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_ = create(nil, godave.UserID(fmt.Sprintf("user-%d", 100+id)), noopCallbacks{})
		}(i)
	}
	wg.Wait()

	if got := f.TrackedCount(); got != workers {
		t.Fatalf("TrackedCount() = %d, want %d", got, workers)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := f.WaitAllShutdown(ctx); err != nil {
		t.Fatalf("WaitAllShutdown() error: %v", err)
	}
	if got := f.TrackedCount(); got != 0 {
		t.Fatalf("TrackedCount() after WaitAllShutdown = %d, want 0", got)
	}
	if err := f.WaitAllShutdown(ctx); err != nil {
		t.Fatalf("second WaitAllShutdown() error: %v", err)
	}
}

// ======================================================================================
// TestClampLoggerDropsDebugAndRedacts
// ======================================================================================
// TestClampLoggerDropsDebugAndRedacts verifies that DAVE factory logging clamps
// debug records while still redacting secrets in info/warn logs.
func TestClampLoggerDropsDebugAndRedacts(t *testing.T) {
	var buf bytes.Buffer
	inner := observe.NewRedactingHandler(
		slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}),
		observe.WithSecretValues("synthetic-dave-secret"),
	)
	f, err := NewFactory(FactoryOptions{
		Logger: slog.New(inner),
	})
	if err != nil {
		t.Fatalf("NewFactory() error: %v", err)
	}

	f.logger.Debug("debug mls key material", slog.String("secret", "synthetic-dave-secret"))
	f.logger.Info("info dave state", slog.String("token", "synthetic-dave-secret"))

	out := buf.String()
	if strings.Contains(out, "debug mls key material") {
		t.Fatalf("debug log was not clamped at INFO: %s", out)
	}
	if !strings.Contains(out, "info dave state") {
		t.Fatalf("info log missing: %s", out)
	}
	if strings.Contains(out, "synthetic-dave-secret") {
		t.Fatalf("secret leaked in DAVE logger output: %s", out)
	}
}
