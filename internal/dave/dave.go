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

// Package dave adapts the pure-Go DAVE E2EE session implementation for Cadence,
// enforcing E2EE-enabled providers, secret-safe diagnostics, bounded readiness,
// and bounded session shutdown.
package dave

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/disgoorg/godave"
	davesession "github.com/thomas-vilte/dave-go/session"

	"gotcode.org/gotcode/cadence/internal/observe"
)

const (
	// DefaultReadyTimeout bounds how long a DAVE session may take to reach
	// readiness before failing closed.
	DefaultReadyTimeout = 15 * time.Second
	// DefaultCloseTimeout bounds how long closing a DAVE session may wait for
	// background shutdown to finish.
	DefaultCloseTimeout = 3 * time.Second
)

var (
	// ErrInvalidProvider indicates an unrecognized DAVE provider name.
	ErrInvalidProvider = errors.New("dave: invalid provider")
	// ErrNoopForbidden indicates that the insecure noop provider was requested.
	ErrNoopForbidden = errors.New("dave: noop provider is forbidden")
	// ErrLibDAVEUnsupported indicates that CGO libdave is not supported in this build.
	ErrLibDAVEUnsupported = errors.New("dave: libdave provider is not supported in pure-Go build")
	// ErrInvalidRecoveryTimeout indicates a negative recovery timeout.
	ErrInvalidRecoveryTimeout = errors.New("dave: recovery timeout must be non-negative")
	// ErrInvalidReadyTimeout indicates a negative readiness timeout.
	ErrInvalidReadyTimeout = errors.New("dave: ready timeout must be non-negative")
	// ErrInvalidCloseTimeout indicates a negative close timeout.
	ErrInvalidCloseTimeout = errors.New("dave: close timeout must be non-negative")
	// ErrNilSession indicates that a nil godave.Session was supplied.
	ErrNilSession = errors.New("dave: nil session")
	// ErrNotDAVEGoSession indicates that a session is not backed by dave-go.
	ErrNotDAVEGoSession = errors.New("dave: session is not a dave-go session")
	// ErrShutdownTimeout indicates that waiting for session shutdown exceeded the deadline.
	ErrShutdownTimeout = errors.New("dave: shutdown timed out")
)

// ======================================================================================
// Provider
// ======================================================================================
// Provider identifies a DAVE E2EE backend implementation.
type Provider string

const (
	// ProviderDAVEGo selects the pure-Go dave-go implementation (default).
	ProviderDAVEGo Provider = "dave-go"
	// ProviderNoop represents the unencrypted noop backend (always rejected).
	ProviderNoop Provider = "noop"
	// ProviderLibDAVE represents the CGO libdave backend (deferred / unsupported).
	ProviderLibDAVE Provider = "libdave"
)

func validateProvider(p Provider) (Provider, error) {
	norm := Provider(strings.ToLower(strings.TrimSpace(string(p))))
	switch norm {
	case "", ProviderDAVEGo:
		return ProviderDAVEGo, nil
	case ProviderNoop:
		return "", ErrNoopForbidden
	case ProviderLibDAVE:
		return "", ErrLibDAVEUnsupported
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidProvider, p)
	}
}

// ======================================================================================
// Stats
// ======================================================================================
// Stats mirrors key-free DAVE protocol and recovery counters from dave-go.
type Stats struct {
	CommitsProcessed          uint64
	CommitsFailed             uint64
	WelcomesJoined            uint64
	WelcomesFailed            uint64
	WelcomePanics             uint64
	RecoveryAttempts          uint64
	RecoveryAttemptsTransport uint64
	EncryptFailures           uint64
	DecryptFailures           uint64
	PassthroughFrames         uint64
	TransitionFrames          uint64
	TransitionWindows         uint64
	DegradedDuration          time.Duration
	TransportRetryDuration    time.Duration
	RejectedReplayFrames      uint64
	ProposalsRejected         uint64
	DowngradeToV0             uint64
}

// ======================================================================================
// Snapshot
// ======================================================================================
// Snapshot holds key-free diagnostic state for a DAVE session.
type Snapshot struct {
	Ready           bool
	EpochID         uint64
	ProtocolVersion uint16
	DegradedSince   time.Time
	Stats           Stats
}

// ======================================================================================
// SessionHandle
// ======================================================================================
// SessionHandle wraps a godave.Session to provide idempotent, bounded closure
// and key-free inspection.
type SessionHandle struct {
	session godave.Session

	closeOnce sync.Once
	closeErr  error
}

// NewSessionHandle wraps s for idempotent, bounded lifecycle management.
func NewSessionHandle(s godave.Session) (*SessionHandle, error) {
	if s == nil {
		return nil, ErrNilSession
	}
	return &SessionHandle{session: s}, nil
}

// Session returns the underlying godave.Session.
func (h *SessionHandle) Session() godave.Session {
	if h == nil {
		return nil
	}
	return h.session
}

// Close closes the underlying session at most once and waits for dave-go
// background shutdown until ctx expires.
func (h *SessionHandle) Close(ctx context.Context) error {
	if h == nil || h.session == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	h.closeOnce.Do(func() {
		h.closeErr = h.session.Close()
	})

	var waitErr error
	if ds, ok := h.session.(*davesession.Session); ok {
		if err := ds.WaitShutdown(ctx); err != nil {
			waitErr = errors.Join(ErrShutdownTimeout, err)
		}
	}
	return errors.Join(h.closeErr, waitErr)
}

// WaitReady blocks until the underlying session becomes ready or ctx ends.
func (h *SessionHandle) WaitReady(ctx context.Context) (time.Duration, error) {
	if h == nil {
		return 0, ErrNilSession
	}
	return WaitReady(ctx, h.session)
}

// Inspect returns a key-free diagnostic snapshot of the underlying session.
func (h *SessionHandle) Inspect() (Snapshot, error) {
	if h == nil {
		return Snapshot{}, ErrNilSession
	}
	return Inspect(h.session)
}

// EpochCode returns the user-facing epoch authenticator code without exposing raw keys.
func (h *SessionHandle) EpochCode(ctx context.Context) (string, error) {
	if h == nil {
		return "", ErrNilSession
	}
	return EpochCode(ctx, h.session)
}

// ======================================================================================
// FactoryOptions
// ======================================================================================
// FactoryOptions configures a DAVE session Factory.
type FactoryOptions struct {
	Provider        Provider
	RecoveryTimeout time.Duration
	ReadyTimeout    time.Duration
	CloseTimeout    time.Duration
	Logger          *slog.Logger
	OnCreate        func(godave.Session)
}

// ======================================================================================
// Factory
// ======================================================================================
// Factory constructs pure-Go DAVE sessions, tracks active session handles, and
// enforces bounded readiness and bounded shutdown.
type Factory struct {
	provider        Provider
	recoveryTimeout time.Duration
	readyTimeout    time.Duration
	closeTimeout    time.Duration
	logger          *slog.Logger
	onCreate        func(godave.Session)

	mu       sync.Mutex
	sessions map[godave.Session]*SessionHandle
}

// NewFactory validates opts and constructs a Factory for DAVE sessions.
func NewFactory(opts FactoryOptions) (*Factory, error) {
	provider, err := validateProvider(opts.Provider)
	if err != nil {
		return nil, err
	}
	if opts.RecoveryTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidRecoveryTimeout, opts.RecoveryTimeout)
	}
	if opts.ReadyTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidReadyTimeout, opts.ReadyTimeout)
	}
	if opts.CloseTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidCloseTimeout, opts.CloseTimeout)
	}

	readyTimeout := opts.ReadyTimeout
	if readyTimeout == 0 {
		readyTimeout = DefaultReadyTimeout
	}
	closeTimeout := opts.CloseTimeout
	if closeTimeout == 0 {
		closeTimeout = DefaultCloseTimeout
	}

	return &Factory{
		provider:        provider,
		recoveryTimeout: opts.RecoveryTimeout,
		readyTimeout:    readyTimeout,
		closeTimeout:    closeTimeout,
		logger:          clampLogger(opts.Logger),
		onCreate:        opts.OnCreate,
		sessions:        make(map[godave.Session]*SessionHandle),
	}, nil
}

// Provider returns the validated DAVE provider configured on the factory.
func (f *Factory) Provider() Provider {
	return f.provider
}

// ReadyTimeout returns the bounded DAVE readiness timeout configured on the factory.
func (f *Factory) ReadyTimeout() time.Duration {
	return f.readyTimeout
}

// CloseTimeout returns the bounded DAVE session close timeout configured on the factory.
func (f *Factory) CloseTimeout() time.Duration {
	return f.closeTimeout
}

// CreateFunc returns a godave.SessionCreateFunc suitable for DisGo voice configuration.
//
// Each created session is tracked by the factory so WaitAllShutdown and
// CloseSession can enforce bounded shutdown.
func (f *Factory) CreateFunc() godave.SessionCreateFunc {
	opts := make([]davesession.Option, 0, 3)
	if f.recoveryTimeout > 0 {
		opts = append(opts, davesession.WithRecoveryTimeout(f.recoveryTimeout))
	}
	if f.logger != nil {
		opts = append(opts, davesession.WithLogger(f.logger))
	}
	opts = append(opts, davesession.WithSessionHook(func(ds *davesession.Session) {
		if ds == nil {
			return
		}
		handle, err := NewSessionHandle(ds)
		if err == nil {
			f.mu.Lock()
			f.sessions[ds] = handle
			f.mu.Unlock()
		}
		if f.onCreate != nil {
			f.onCreate(ds)
		}
	}))
	return davesession.CreateFunc(opts...)
}

// TrackedCount returns the number of currently tracked DAVE sessions.
func (f *Factory) TrackedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sessions)
}

// WaitSessionReady waits for s to become ready within the factory's bounded
// ReadyTimeout (or an earlier caller deadline).
//
// Description:
//
// If readiness fails, times out, or is canceled, WaitSessionReady fails closed
// by closing and untracking s using a bounded cleanup context derived from the
// factory CloseTimeout before returning the error.
func (f *Factory) WaitSessionReady(ctx context.Context, s godave.Session) (time.Duration, error) {
	if s == nil {
		return 0, ErrNilSession
	}
	if ctx == nil {
		ctx = context.Background()
	}

	readyCtx, cancel := context.WithTimeout(ctx, f.readyTimeout)
	defer cancel()

	elapsed, err := WaitReady(readyCtx, s)
	if err != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), f.closeTimeout)
		defer cleanupCancel()
		closeErr := f.CloseSession(cleanupCtx, s)
		return 0, errors.Join(err, closeErr)
	}
	return elapsed, nil
}

// CloseSession untracks s and closes it with bounded shutdown waiting.
func (f *Factory) CloseSession(ctx context.Context, s godave.Session) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, f.closeTimeout)
		defer cancel()
	}

	f.mu.Lock()
	handle := f.sessions[s]
	delete(f.sessions, s)
	f.mu.Unlock()

	if handle == nil {
		var err error
		handle, err = NewSessionHandle(s)
		if err != nil {
			return err
		}
	}
	return handle.Close(ctx)
}

// WaitAllShutdown closes and waits for all tracked DAVE sessions within ctx
// (bounded by CloseTimeout if ctx has no deadline).
func (f *Factory) WaitAllShutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, f.closeTimeout)
		defer cancel()
	}

	f.mu.Lock()
	handles := make([]*SessionHandle, 0, len(f.sessions))
	for s, handle := range f.sessions {
		handles = append(handles, handle)
		delete(f.sessions, s)
	}
	f.mu.Unlock()

	if len(handles) == 0 {
		return nil
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, h := range handles {
		wg.Add(1)
		go func(handle *SessionHandle) {
			defer wg.Done()
			if err := handle.Close(ctx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(h)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// ======================================================================================
// Inspect
// ======================================================================================
// Inspect returns key-free diagnostic state and counters for a dave-go session.
func Inspect(s godave.Session) (Snapshot, error) {
	if s == nil {
		return Snapshot{}, ErrNilSession
	}
	ds, ok := s.(*davesession.Session)
	if !ok {
		return Snapshot{}, ErrNotDAVEGoSession
	}

	st := ds.State()
	rawStats := ds.Stats()
	return Snapshot{
		Ready:           st.Ready,
		EpochID:         st.EpochID,
		ProtocolVersion: st.ProtocolVersion,
		DegradedSince:   st.DegradedSince,
		Stats: Stats{
			CommitsProcessed:          rawStats.CommitsProcessed,
			CommitsFailed:             rawStats.CommitsFailed,
			WelcomesJoined:            rawStats.WelcomesJoined,
			WelcomesFailed:            rawStats.WelcomesFailed,
			WelcomePanics:             rawStats.WelcomePanics,
			RecoveryAttempts:          rawStats.RecoveryAttempts,
			RecoveryAttemptsTransport: rawStats.RecoveryAttemptsTransport,
			EncryptFailures:           rawStats.EncryptFailures,
			DecryptFailures:           rawStats.DecryptFailures,
			PassthroughFrames:         rawStats.PassthroughFrames,
			TransitionFrames:          rawStats.TransitionFrames,
			TransitionWindows:         rawStats.TransitionWindows,
			DegradedDuration:          rawStats.DegradedDuration,
			TransportRetryDuration:    rawStats.TransportRetryDuration,
			RejectedReplayFrames:      rawStats.RejectedReplayFrames,
			ProposalsRejected:         rawStats.ProposalsRejected,
			DowngradeToV0:             rawStats.DowngradeToV0,
		},
	}, nil
}

// ======================================================================================
// EpochCode
// ======================================================================================
// EpochCode returns the user-facing epoch authenticator code for s without
// exposing raw MLS key material.
func EpochCode(ctx context.Context, s godave.Session) (string, error) {
	if s == nil {
		return "", ErrNilSession
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ds, ok := s.(*davesession.Session)
	if !ok {
		return "", ErrNotDAVEGoSession
	}
	return ds.EpochAuthenticatorCode(ctx)
}

// ======================================================================================
// WaitReady
// ======================================================================================
// WaitReady waits until s becomes ready or ctx is canceled/expired.
func WaitReady(ctx context.Context, s godave.Session) (time.Duration, error) {
	if s == nil {
		return 0, ErrNilSession
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ds, ok := s.(*davesession.Session)
	if !ok {
		return 0, ErrNotDAVEGoSession
	}
	return ds.WaitReady(ctx)
}

func clampLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return nil
	}
	// Clamp DAVE library logging to at least INFO and pass through the redacting
	// handler so low-level MLS/key debug details never leak into logs.
	return slog.New(observe.NewRedactingHandler(
		logger.Handler(),
		observe.WithMinLevel(slog.LevelInfo),
	))
}
