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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/disgoorg/snowflake/v2"
)

var (
	// ErrManagerClosed indicates SessionManager.Shutdown has been called.
	ErrManagerClosed = errors.New("voice: session manager closed")
	// ErrSessionNotFound indicates no GuildSession exists for the requested guild ID.
	ErrSessionNotFound = errors.New("voice: guild session not found")
	// ErrRemovePanicked indicates an in-flight SessionManager.Remove panicked during teardown.
	ErrRemovePanicked = errors.New("voice: guild session remove panicked")
)

// ======================================================================================
// ManagerOptions
// ======================================================================================
// ManagerOptions configures a SessionManager and its per-guild SessionOptions.
type ManagerOptions struct {
	Session                SessionOptions
	SessionOptionsForGuild func(guildID snowflake.ID) (SessionOptions, error)
}

type removeEntry struct {
	guildID snowflake.ID
	done    chan struct{}
	err     error
}

// ======================================================================================
// SessionManager
// ======================================================================================
// SessionManager owns independent per-guild GuildSession instances keyed by guild ID.
type SessionManager struct {
	connFactory ConnFactory
	opts        ManagerOptions

	mu           sync.Mutex
	sessions     map[snowflake.ID]*GuildSession
	creating     map[snowflake.ID]chan struct{}
	removing     map[snowflake.ID]*removeEntry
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
	if opts.SessionOptionsForGuild == nil {
		norm, err := normalizeSessionOptions(opts.Session)
		if err != nil {
			return nil, err
		}
		opts.Session = norm
	}

	return &SessionManager{
		connFactory: connFactory,
		opts:        opts,
		sessions:    make(map[snowflake.ID]*GuildSession),
		creating:    make(map[snowflake.ID]chan struct{}),
		removing:    make(map[snowflake.ID]*removeEntry),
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
		if rem := m.removing[guildID]; rem != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("get_or_create_remove")
			}
			if err := waitDoneCtx(ctx, rem.done); err != nil {
				return nil, err
			}
			continue
		}
		if createDone := m.creating[guildID]; createDone != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("get_or_create_create")
			}
			if err := waitDoneCtx(ctx, createDone); err != nil {
				return nil, err
			}
			continue
		}
		existing, ok := m.sessions[guildID]
		if !ok {
			createDone := make(chan struct{})
			m.creating[guildID] = createDone
			factory := m.opts.SessionOptionsForGuild
			staticOpts := m.opts.Session
			m.mu.Unlock()

			return m.createAndInstallSession(guildID, createDone, factory, staticOpts)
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

func (m *SessionManager) releaseCreation(guildID snowflake.ID, createDone chan struct{}) {
	m.mu.Lock()
	if m.creating[guildID] == createDone {
		delete(m.creating, guildID)
	}
	m.mu.Unlock()
	close(createDone)
}

func (m *SessionManager) createAndInstallSession(
	guildID snowflake.ID,
	createDone chan struct{},
	factory func(guildID snowflake.ID) (SessionOptions, error),
	staticOpts SessionOptions,
) (*GuildSession, error) {
	released := false
	defer func() {
		if !released {
			m.releaseCreation(guildID, createDone)
		}
	}()

	sessOpts := staticOpts
	var err error
	if factory != nil {
		sessOpts, err = factory(guildID)
	}
	var sess *GuildSession
	if err == nil {
		sess, err = NewGuildSession(guildID, m.connFactory, sessOpts)
	}
	if err != nil {
		m.releaseCreation(guildID, createDone)
		released = true
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = sess.Close(context.Background())

		m.releaseCreation(guildID, createDone)
		released = true
		return nil, ErrManagerClosed
	}
	m.sessions[guildID] = sess
	if m.creating[guildID] == createDone {
		delete(m.creating, guildID)
	}
	m.mu.Unlock()
	close(createDone)
	released = true
	return sess, nil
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

// Move moves an existing guild session to targetChannelID.
func (m *SessionManager) Move(ctx context.Context, guildID, targetChannelID snowflake.ID) error {
	sess, ok := m.Get(guildID)
	if !ok {
		return fmt.Errorf("%w: guild %s", ErrSessionNotFound, guildID)
	}
	return sess.Move(ctx, targetChannelID)
}

// Leave disconnects an existing guild session without removing its entry.
func (m *SessionManager) Leave(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		m.mu.Lock()
		if rem := m.removing[guildID]; rem != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("leave_remove")
			}
			return waitDoneCtx(ctx, rem.done)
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
		if createDone := m.creating[guildID]; createDone != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("leave_create")
			}
			if err := waitDoneCtx(ctx, createDone); err != nil {
				return err
			}
			continue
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
}

// Remove detaches and permanently closes the session for guildID.
func (m *SessionManager) Remove(ctx context.Context, guildID snowflake.ID) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		m.mu.Lock()
		if rem := m.removing[guildID]; rem != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("remove_dup")
			}
			if err := waitDoneCtx(ctx, rem.done); err != nil {
				return err
			}
			m.mu.Lock()
			err := rem.err
			m.mu.Unlock()
			return err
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
		if createDone := m.creating[guildID]; createDone != nil {
			onWait := m.onWait
			m.mu.Unlock()
			if onWait != nil {
				onWait("remove_create")
			}
			if err := waitDoneCtx(ctx, createDone); err != nil {
				return err
			}
			continue
		}
		sess, ok := m.sessions[guildID]
		if !ok {
			m.mu.Unlock()
			return nil
		}
		delete(m.sessions, guildID)
		entry := &removeEntry{
			guildID: guildID,
			done:    make(chan struct{}),
		}
		m.removing[guildID] = entry
		m.mu.Unlock()

		completed := false
		var err error
		defer func() {
			if !completed && err == nil {
				err = ErrRemovePanicked
			}
			m.mu.Lock()
			entry.err = err
			if m.removing[guildID] == entry {
				delete(m.removing, guildID)
			}
			m.mu.Unlock()
			close(entry.done)
		}()

		err = sess.Close(ctx)
		completed = true
		return err
	}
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

// EpochCode returns the public DAVE verification code for guildID.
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

// Shutdown prevents new sessions, drains the session map, and launches a single
// background coordinator that closes all sessions and awaits in-flight creations
// and removals while bounding each caller's wait by ctx.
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
		if err := waitDoneCtx(ctx, shutdownDone); err != nil {
			return err
		}
		m.mu.Lock()
		err := m.shutdownErr
		m.mu.Unlock()
		return err
	}

	shutdownDone := make(chan struct{})
	m.closed = true
	m.shutdownDone = shutdownDone

	sessions := make([]*GuildSession, 0, len(m.sessions))
	for id, sess := range m.sessions {
		sessions = append(sessions, sess)
		delete(m.sessions, id)
	}
	creating := make([]chan struct{}, 0, len(m.creating))
	for _, ch := range m.creating {
		creating = append(creating, ch)
	}
	removing := make([]*removeEntry, 0, len(m.removing))
	for _, rem := range m.removing {
		removing = append(removing, rem)
	}
	m.mu.Unlock()

	go m.runShutdownCoordinator(shutdownDone, sessions, creating, removing)

	if err := waitDoneCtx(ctx, shutdownDone); err != nil {
		return err
	}
	m.mu.Lock()
	err := m.shutdownErr
	m.mu.Unlock()
	return err
}

func (m *SessionManager) runShutdownCoordinator(
	shutdownDone chan struct{},
	sessions []*GuildSession,
	creating []chan struct{},
	removing []*removeEntry,
) {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)

	for _, sess := range sessions {
		wg.Add(1)
		go func(s *GuildSession) {
			defer wg.Done()
			closeCtx, cancel := context.WithTimeout(context.Background(), s.opts.CloseTimeout)
			defer cancel()
			if err := s.Close(closeCtx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("close guild %s: %w", s.GuildID(), err))
				mu.Unlock()
			}
		}(sess)
	}

	for _, ch := range creating {
		<-ch
	}
	for _, rem := range removing {
		<-rem.done
		m.mu.Lock()
		remErr := rem.err
		m.mu.Unlock()
		if remErr != nil {
			mu.Lock()
			errs = append(errs, fmt.Errorf("remove guild %s: %w", rem.guildID, remErr))
			mu.Unlock()
		}
	}

	wg.Wait()

	finalErr := errors.Join(errs...)
	m.mu.Lock()
	m.shutdownErr = finalErr
	m.mu.Unlock()
	close(shutdownDone)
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
