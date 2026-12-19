package voice

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
)

var (
	// ErrManagerClosed indicates SessionManager.Shutdown has been called.
	ErrManagerClosed = errors.New("session manager closed")
	// ErrSessionNotFound indicates no GuildSession exists for the requested guild ID.
	ErrSessionNotFound = errors.New("guild session not found")
)

// ManagerOptions configures a SessionManager and the default per-guild SessionOptions.
type ManagerOptions struct {
	Session SessionOptions
}

// SessionManager owns independent per-guild GuildSession instances keyed by guild ID.
type SessionManager struct {
	connFactory ConnFactory
	opts        ManagerOptions

	mu           sync.Mutex
	sessions     map[snowflake.ID]*GuildSession
	removing     map[snowflake.ID]chan struct{}
	closed       bool
	shutdownDone chan struct{}
	shutdownErr  error
	onWait       func(point string)
}

// NewSessionManager creates a SessionManager backed by connFactory.
func NewSessionManager(connFactory ConnFactory, opts ManagerOptions) (*SessionManager, error) {
	if connFactory == nil {
		return nil, ErrNilConnFactory
	}
	normSession, err := normalizeSessionOptions(opts.Session)
	if err != nil {
		return nil, err
	}
	opts.Session = normSession

	return &SessionManager{
		connFactory: connFactory,
		opts:        opts,
		sessions:    make(map[snowflake.ID]*GuildSession),
		removing:    make(map[snowflake.ID]chan struct{}),
	}, nil
}

// GetOrCreate returns the active GuildSession for guildID or creates a new one.
func (m *SessionManager) GetOrCreate(guildID snowflake.ID) (*GuildSession, error) {
	return m.getOrCreate(context.Background(), guildID)
}

func (m *SessionManager) getOrCreate(ctx context.Context, guildID snowflake.ID) (*GuildSession, error) {
	if guildID == 0 {
		return nil, ErrInvalidGuildID
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrManagerClosed
		}
		if remDone := m.removing[guildID]; remDone != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("get_or_create_remove")
			}
			if err := waitDoneCtx(ctx, remDone); err != nil {
				return nil, err
			}
			continue
		}
		existing, ok := m.sessions[guildID]
		if !ok {
			sess, err := NewGuildSession(guildID, m.connFactory, m.opts.Session)
			if err != nil {
				m.mu.Unlock()
				return nil, err
			}
			m.sessions[guildID] = sess
			m.mu.Unlock()
			return sess, nil
		}
		onWait := m.onWait
		m.mu.Unlock()

		if existing.State() != StateClosed {
			return existing, nil
		}
		if onWait != nil {
			onWait("get_or_create_closed")
		}
		if err := existing.waitClosed(ctx); err != nil {
			return nil, err
		}

		m.mu.Lock()
		if m.sessions[guildID] == existing {
			delete(m.sessions, guildID)
		}
		m.mu.Unlock()
	}
}

// Get looks up the GuildSession for guildID without creating one.
func (m *SessionManager) Get(guildID snowflake.ID) (*GuildSession, bool) {
	m.mu.Lock()
	sess, ok := m.sessions[guildID]
	m.mu.Unlock()
	if !ok {
		return nil, false
	}
	return sess, true
}

// Join creates (if needed) and joins the guild session to channelID.
func (m *SessionManager) Join(ctx context.Context, guildID, channelID snowflake.ID) error {
	sess, err := m.getOrCreate(ctx, guildID)
	if err != nil {
		return err
	}
	return sess.Join(ctx, channelID)
}

// Move moves an existing guild session to channelID.
func (m *SessionManager) Move(ctx context.Context, guildID, channelID snowflake.ID) error {
	sess, ok := m.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess.Move(ctx, channelID)
}

// Skip updates the tone frequency for an existing guild session.
func (m *SessionManager) Skip(guildID snowflake.ID, freqHz float64) error {
	sess, ok := m.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess.Skip(freqHz)
}

// Pause pauses audio playback for an existing guild session.
func (m *SessionManager) Pause(guildID snowflake.ID) error {
	sess, ok := m.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess.Pause()
}

// Resume resumes audio playback for an existing guild session.
func (m *SessionManager) Resume(guildID snowflake.ID) error {
	sess, ok := m.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess.Resume()
}

// Leave disconnects an existing guild session. Leave returns nil when guildID is unknown,
// waiting for any in-flight removal or shutdown affecting that guild.
func (m *SessionManager) Leave(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if remDone := m.removing[guildID]; remDone != nil {
		onWait := m.onWait
		m.mu.Unlock()
		if onWait != nil {
			onWait("leave_remove")
		}
		return waitDoneCtx(ctx, remDone)
	}
	if m.closed {
		shutdownDone := m.shutdownDone
		onWait := m.onWait
		m.mu.Unlock()
		if shutdownDone != nil && onWait != nil {
			onWait("leave_shutdown")
		}
		return waitDoneCtx(ctx, shutdownDone)
	}
	sess, ok := m.sessions[guildID]
	m.mu.Unlock()
	if !ok {
		return nil
	}
	err := sess.Leave(ctx)
	if errors.Is(err, ErrSessionClosed) {
		return nil
	}
	return err
}

// Remove detaches and permanently closes the session for guildID.
// Remove returns nil when guildID is unknown and waits for any in-flight removal or shutdown.
func (m *SessionManager) Remove(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if remDone := m.removing[guildID]; remDone != nil {
		onWait := m.onWait
		m.mu.Unlock()
		if onWait != nil {
			onWait("remove_dup")
		}
		return waitDoneCtx(ctx, remDone)
	}
	if m.closed {
		shutdownDone := m.shutdownDone
		onWait := m.onWait
		m.mu.Unlock()
		if shutdownDone != nil && onWait != nil {
			onWait("remove_shutdown")
		}
		return waitDoneCtx(ctx, shutdownDone)
	}
	sess, ok := m.sessions[guildID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	delete(m.sessions, guildID)
	done := make(chan struct{})
	m.removing[guildID] = done
	m.mu.Unlock()

	err := sess.Close(ctx)

	m.mu.Lock()
	if m.removing[guildID] == done {
		delete(m.removing, guildID)
	}
	m.mu.Unlock()
	close(done)
	return err
}

// HandleVoiceStateUpdate routes bot voice state updates to the matching guild session.
func (m *SessionManager) HandleVoiceStateUpdate(guildID snowflake.ID, channelID *snowflake.ID) {
	sess, ok := m.Get(guildID)
	if !ok {
		return
	}
	sess.OnVoiceStateUpdate(channelID)
}

// HandleVoiceServerUpdate routes voice server updates to the matching guild session.
func (m *SessionManager) HandleVoiceServerUpdate(guildID snowflake.ID, endpoint string) {
	sess, ok := m.Get(guildID)
	if !ok {
		return
	}
	sess.OnVoiceServerUpdate(endpoint)
}

// HandleGatewayReconnect notifies all active guild sessions of a main-gateway reconnect event.
func (m *SessionManager) HandleGatewayReconnect(resumed bool) {
	for _, sess := range m.snapshotSessions() {
		sess.OnGatewayReconnect(resumed)
	}
}

// Status returns snapshots for all managed guild sessions sorted by GuildID.
func (m *SessionManager) Status() []SessionSnapshot {
	sessions := m.snapshotSessions()
	out := make([]SessionSnapshot, 0, len(sessions))
	for _, sess := range sessions {
		out = append(out, sess.Snapshot())
	}
	slices.SortFunc(out, func(a, b SessionSnapshot) int {
		return cmp.Compare(a.GuildID, b.GuildID)
	})
	return out
}

// SenderStats returns per-guild sender metrics keyed by guild ID string.
func (m *SessionManager) SenderStats() map[string]observe.SenderStatsSnapshot {
	sessions := m.snapshotSessions()
	out := make(map[string]observe.SenderStatsSnapshot, len(sessions))
	for _, sess := range sessions {
		out[sess.GuildID().String()] = sess.Stats()
	}
	return out
}

// EpochCode returns the public 30-digit DAVE verification code for guildID.
func (m *SessionManager) EpochCode(ctx context.Context, guildID snowflake.ID) (string, error) {
	sess, err := m.lookupSession(guildID)
	if err != nil {
		return "", err
	}
	return sess.EpochCode(ctx)
}

// WaitDAVEReady blocks until guildID's first DAVE E2EE epoch activates or ctx is done.
func (m *SessionManager) WaitDAVEReady(ctx context.Context, guildID snowflake.ID) (time.Duration, error) {
	sess, err := m.lookupSession(guildID)
	if err != nil {
		return 0, err
	}
	return sess.WaitDAVEReady(ctx)
}

func (m *SessionManager) lookupSession(guildID snowflake.ID) (*GuildSession, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrManagerClosed
	}
	sess, ok := m.sessions[guildID]
	m.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess, nil
}

// Shutdown prevents new sessions, drains the session map, and closes every owned session
// concurrently without abandoning cleanup on individual close failures, waiting for any
// in-flight removals before completing. Concurrent and subsequent callers receive the same error.
func (m *SessionManager) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.shutdownDone != nil {
		shutdownDone := m.shutdownDone
		onWait := m.onWait
		m.mu.Unlock()
		if onWait != nil {
			onWait("shutdown_wait")
		}
		<-shutdownDone
		m.mu.Lock()
		err := m.shutdownErr
		m.mu.Unlock()
		return err
	}

	shutdownDone := make(chan struct{})
	m.shutdownDone = shutdownDone
	m.closed = true

	sessions := make([]*GuildSession, 0, len(m.sessions))
	for _, sess := range m.sessions {
		sessions = append(sessions, sess)
	}
	m.sessions = make(map[snowflake.ID]*GuildSession)

	remDones := make([]chan struct{}, 0, len(m.removing))
	for _, remDone := range m.removing {
		remDones = append(remDones, remDone)
	}
	m.mu.Unlock()

	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
		errs  []error
	)
	for _, sess := range sessions {
		wg.Add(1)
		go func(s *GuildSession) {
			defer wg.Done()
			if err := s.Close(ctx); err != nil {
				errMu.Lock()
				errs = append(errs, fmt.Errorf("close guild %s: %w", s.GuildID(), err))
				errMu.Unlock()
			}
		}(sess)
	}
	wg.Wait()
	waitAll(remDones)

	err := errors.Join(errs...)
	m.mu.Lock()
	m.shutdownErr = err
	m.mu.Unlock()
	close(shutdownDone)
	return err
}

func (m *SessionManager) snapshotSessions() []*GuildSession {
	m.mu.Lock()
	out := make([]*GuildSession, 0, len(m.sessions))
	for _, sess := range m.sessions {
		out = append(out, sess)
	}
	m.mu.Unlock()
	return out
}
