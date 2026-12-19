// Package dave adapts pure-Go dave-go sessions to DisGo and provides
// key-free DAVE protocol observability and bounded shutdown tracking.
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

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

// Provider selects the DAVE E2EE backend implementation.
type Provider string

const (
	// ProviderDAVEGo selects the pure-Go github.com/thomas-vilte/dave-go backend.
	ProviderDAVEGo Provider = "davego"
	// ProviderLibDAVE represents the deferred CGO libdave fallback (unsupported in this build).
	ProviderLibDAVE Provider = "libdave"
	// ProviderNoop represents DisGo's insecure no-op session (explicitly forbidden).
	ProviderNoop Provider = "noop"
)

var (
	// ErrNoopForbidden is returned when the insecure no-op DAVE provider is requested.
	ErrNoopForbidden = errors.New("noop DAVE provider is forbidden")
	// ErrLibDAVEDeferred is returned when the deferred libdave fallback is requested.
	ErrLibDAVEDeferred = errors.New("libdave DAVE provider is deferred and not supported in this CGO-disabled POC")
	// ErrUnsupportedProvider is returned when an unknown DAVE provider name is supplied.
	ErrUnsupportedProvider = errors.New("unsupported DAVE provider")
	// ErrNotInspectable is returned when a godave.Session does not expose safe inspection methods.
	ErrNotInspectable = errors.New("DAVE session does not support inspection")
	// ErrInvalidRecoveryTimeout is returned when a negative recovery timeout is supplied.
	ErrInvalidRecoveryTimeout = errors.New("DAVE recovery timeout must be non-negative")
	// ErrNoActiveEpoch indicates no active DAVE MLS epoch is currently established.
	ErrNoActiveEpoch = davesession.ErrNoActiveEpoch
	// ErrNilSession indicates a nil godave.Session was supplied.
	ErrNilSession = errors.New("DAVE session is nil")
	// ErrShutdownNotSupported indicates a godave.Session does not implement bounded shutdown waiting.
	ErrShutdownNotSupported = errors.New("DAVE session does not support bounded shutdown")
)

// Stats holds a key-free copy of DAVE session counters and transition metrics.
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

// Snapshot captures a point-in-time, key-free summary of DAVE E2EE status.
// ProtocolReady reflects godave.Session.Ready() (true for active E2EE and protocol v0
// transport-only), E2EEActive reflects st.ProtocolVersion >= 1 && st.Ready (active DAVE
// send ratchet, including sole-member epoch 0), and EpochID is preserved independently so
// multi-party callers can verify EpochID >= 1.
type Snapshot struct {
	ProtocolReady   bool
	E2EEActive      bool
	ProtocolVersion uint16
	EpochID         uint64
	Degraded        bool
	DegradedSince   time.Time
	Stats           Stats
}

// SessionHandle provides key-free runtime observability for a factory-created session
// without exposing *dave-go/session.Session or raw MLS secrets.
type SessionHandle interface {
	Snapshot() Snapshot
	EpochCode(ctx context.Context) (string, error)
	WaitReady(ctx context.Context) (time.Duration, error)
}

type shutdownWaiter interface {
	Close() error
	WaitShutdown(ctx context.Context) error
}

type inspectableSession interface {
	godave.Session
	shutdownWaiter
	State() davesession.State
	Stats() davesession.Stats
	EpochAuthenticatorCode(ctx context.Context) (string, error)
	WaitReady(ctx context.Context) (time.Duration, error)
}

var _ inspectableSession = (*davesession.Session)(nil)

type sessionHandle struct {
	s inspectableSession
}

func (h *sessionHandle) Snapshot() Snapshot {
	snap, _ := Inspect(h.s)
	return snap
}

func (h *sessionHandle) EpochCode(ctx context.Context) (string, error) {
	return EpochCode(ctx, h.s)
}

func (h *sessionHandle) WaitReady(ctx context.Context) (time.Duration, error) {
	return WaitReady(ctx, h.s)
}

// FactoryOptions configures NewFactory.
type FactoryOptions struct {
	Provider         Provider
	Logger           *slog.Logger
	SecretValues     []string
	RecoveryTimeout  time.Duration
	OnSessionCreated func(SessionHandle)
}

// Factory adapts pure-Go dave-go sessions to godave.SessionCreateFunc while clamping logs,
// enforcing E2EE provider selection, and tracking created sessions for bounded shutdown.
type Factory struct {
	provider        Provider
	logger          *slog.Logger
	recoveryTimeout time.Duration
	onCreated       func(SessionHandle)

	mu       sync.Mutex
	closed   bool
	sessions map[shutdownWaiter]struct{}
}

// NewFactory validates opts eagerly and constructs a DAVE session factory.
func NewFactory(opts FactoryOptions) (*Factory, error) {
	provider, err := validateProvider(opts.Provider)
	if err != nil {
		return nil, err
	}
	if opts.RecoveryTimeout < 0 {
		return nil, fmt.Errorf("%w: %s", ErrInvalidRecoveryTimeout, opts.RecoveryTimeout)
	}

	return &Factory{
		provider:        provider,
		logger:          clampLogger(opts.Logger, opts.SecretValues),
		recoveryTimeout: opts.RecoveryTimeout,
		onCreated:       opts.OnSessionCreated,
		sessions:        make(map[shutdownWaiter]struct{}),
	}, nil
}

// Provider returns the validated DAVE provider selected for this factory.
func (f *Factory) Provider() Provider {
	return f.provider
}

// Logger returns the redacted, Info-clamped logger configured for DisGo and DAVE sessions.
func (f *Factory) Logger() *slog.Logger {
	return f.logger
}

// CreateFunc returns a godave.SessionCreateFunc suitable for disgo/voice.WithDaveSessionCreateFunc.
func (f *Factory) CreateFunc() godave.SessionCreateFunc {
	sessionOpts := make([]davesession.Option, 0, 3)
	if f.recoveryTimeout > 0 {
		sessionOpts = append(sessionOpts, davesession.WithRecoveryTimeout(f.recoveryTimeout))
	}
	sessionOpts = append(sessionOpts, davesession.WithSessionHook(func(s *davesession.Session) {
		f.onSessionHook(s)
	}))
	// Applied last so the clamped, redacted factory logger always wins over DisGo's logger arg.
	sessionOpts = append(sessionOpts, davesession.WithLogger(f.logger))

	return davesession.CreateFunc(sessionOpts...)
}

func (f *Factory) onSessionHook(s *davesession.Session) {
	if s == nil {
		return
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = s.Close()
		return
	}
	f.sessions[s] = struct{}{}
	onCreated := f.onCreated
	f.mu.Unlock()

	if onCreated != nil {
		onCreated(&sessionHandle{s: s})
	}
}

func (f *Factory) trackForTest(w shutdownWaiter) bool {
	if w == nil {
		return false
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = w.Close()
		return false
	}
	f.sessions[w] = struct{}{}
	f.mu.Unlock()
	return true
}

// TrackedCount returns the number of tracked sessions not yet confirmed shut down.
func (f *Factory) TrackedCount() int {
	f.mu.Lock()
	n := len(f.sessions)
	f.mu.Unlock()
	return n
}

// CloseSession idempotently closes any non-nil supported shutdownWaiter and awaits its bounded
// WaitShutdown(ctx).
//
// If s is tracked by this factory, it is removed from tracking only after WaitShutdown(ctx)
// completes with a nil error; on timeout or error it remains tracked so subsequent calls or
// WaitAllShutdown can finish cleanup. If s is valid but not tracked by this factory (including
// repeated calls after pruning), CloseSession still closes and awaits it without disturbing any
// other tracked session. Nil sessions return ErrNilSession; sessions without bounded shutdown
// support return ErrShutdownNotSupported without being removed from tracking.
func (f *Factory) CloseSession(ctx context.Context, s godave.Session) error {
	if s == nil {
		return ErrNilSession
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w, ok := s.(shutdownWaiter)
	if !ok {
		return ErrShutdownNotSupported
	}

	closeErr := w.Close()
	if waitErr := w.WaitShutdown(ctx); waitErr != nil {
		return errors.Join(closeErr, waitErr)
	}

	f.mu.Lock()
	delete(f.sessions, w)
	f.mu.Unlock()
	return closeErr
}

// WaitAllShutdown marks the factory closed so new sessions cannot stay active, closes every
// tracked session, and waits for their watchdog goroutines up to ctx.
// Any session that exits cleanly is removed from tracking; if ctx expires before all finish,
// ctx.Err() is returned and remaining sessions remain tracked for subsequent calls.
func (f *Factory) WaitAllShutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.Lock()
	f.closed = true
	pending := make([]shutdownWaiter, 0, len(f.sessions))
	for s := range f.sessions {
		pending = append(pending, s)
	}
	f.mu.Unlock()

	for _, s := range pending {
		_ = s.Close()
	}
	for _, s := range pending {
		if err := s.WaitShutdown(ctx); err != nil {
			return err
		}
		f.mu.Lock()
		delete(f.sessions, s)
		f.mu.Unlock()
	}
	return nil
}

// Inspect extracts a key-free Snapshot from s. It returns false for nil or non-dave-go
// sessions (such as godave.NewNoopSession).
func Inspect(s godave.Session) (Snapshot, bool) {
	if s == nil {
		return Snapshot{}, false
	}
	ins, ok := s.(inspectableSession)
	if !ok {
		return Snapshot{}, false
	}

	protoReady := ins.Ready()
	st := ins.State()
	rawStats := ins.Stats()

	return Snapshot{
		ProtocolReady:   protoReady,
		E2EEActive:      st.ProtocolVersion >= 1 && st.Ready,
		ProtocolVersion: st.ProtocolVersion,
		EpochID:         st.EpochID,
		Degraded:        !st.DegradedSince.IsZero(),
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
	}, true
}

// EpochCode returns the public 30-digit verification code for the active DAVE epoch.
// Intended strictly for on-demand diagnostics, never hot-path polling.
// Never exposes raw MLS EpochAuthenticator bytes.
func EpochCode(ctx context.Context, s godave.Session) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s == nil {
		return "", ErrNotInspectable
	}
	ins, ok := s.(inspectableSession)
	if !ok {
		return "", ErrNotInspectable
	}
	return ins.EpochAuthenticatorCode(ctx)
}

// WaitReady blocks until the first DAVE E2EE epoch activates on s or ctx is done.
func WaitReady(ctx context.Context, s godave.Session) (time.Duration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s == nil {
		return 0, ErrNotInspectable
	}
	ins, ok := s.(inspectableSession)
	if !ok {
		return 0, ErrNotInspectable
	}
	return ins.WaitReady(ctx)
}

func validateProvider(raw Provider) (Provider, error) {
	norm := Provider(strings.ToLower(strings.TrimSpace(string(raw))))
	switch norm {
	case "", ProviderDAVEGo:
		return ProviderDAVEGo, nil
	case ProviderNoop:
		return "", ErrNoopForbidden
	case ProviderLibDAVE:
		return "", ErrLibDAVEDeferred
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProvider, raw)
	}
}

func clampLogger(base *slog.Logger, secrets []string) *slog.Logger {
	var inner slog.Handler
	if base != nil {
		inner = base.Handler()
	}
	opts := []observe.LogOption{
		observe.WithMinLevel(slog.LevelInfo),
	}
	if len(secrets) > 0 {
		opts = append(opts, observe.WithSecretValues(secrets...))
	}
	return slog.New(observe.NewRedactingHandler(inner, opts...))
}
