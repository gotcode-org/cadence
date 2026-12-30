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

// Package storage provides Cadence's pure-Go SQLite persistence foundation.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // Pure-Go SQLite driver compatible with CGO_ENABLED=0.
)

const defaultBusyTimeout = 5 * time.Second

var (
	// ErrStoreClosed indicates an operation was attempted after Store.Close completed or began.
	ErrStoreClosed = errors.New("storage: store closed")
	// ErrInvalidConfig indicates invalid storage configuration options.
	ErrInvalidConfig = errors.New("storage: invalid configuration")
	// ErrIncompatibleSchema indicates the database schema version is newer than supported.
	ErrIncompatibleSchema = errors.New("storage: incompatible database schema version")
	// ErrInvalidGuildID indicates a malformed Discord guild identifier.
	ErrInvalidGuildID = errors.New("storage: invalid guild id")
	// ErrNotFound indicates the requested record does not exist.
	ErrNotFound = errors.New("storage: record not found")
	// ErrDatabaseLocked indicates another Cadence process holds the database ownership lock.
	ErrDatabaseLocked = errors.New("storage: database locked by another process")
	// ErrInterruptedRestore indicates an unresolved restore manifest requires offline recovery.
	ErrInterruptedRestore = errors.New("storage: interrupted restore requires recovery")
	// ErrRestoreRollbackFailed indicates restore failed and automatic rollback could not safely restore a healthy database.
	ErrRestoreRollbackFailed = errors.New("storage: restore rollback failed")
	// ErrInvalidBackup indicates a backup file failed existence, integrity, or schema validation.
	ErrInvalidBackup = errors.New("storage: invalid backup")
)

// Options configures SQLite Store initialization.
type Options struct {
	DBPath      string
	BusyTimeout time.Duration
}

// Store owns the SQLite database handle, migration state, and lifecycle synchronization.
type Store struct {
	db     *sql.DB
	dbPath string

	lock     *dbLock
	ownsLock bool

	backupMu sync.Mutex
	opMu     sync.RWMutex
	closeMu  sync.Mutex
	closed   bool
}

// Open initializes the SQLite database at opts.DBPath, acquires the cross-process
// ownership lock, applies per-connection PRAGMAs and immediate transaction locking,
// and executes forward migrations.
func Open(ctx context.Context, opts Options) (*Store, error) {
	return openWithLock(ctx, opts, nil)
}

func openWithBorrowedLock(ctx context.Context, opts Options, borrowed *dbLock) (*Store, error) {
	if !borrowed.isHeld() {
		return nil, ErrDatabaseLocked
	}
	return openWithLock(ctx, opts, borrowed)
}

func openWithLock(ctx context.Context, opts Options, borrowed *dbLock) (*Store, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	rawPath := strings.TrimSpace(opts.DBPath)
	if rawPath == "" {
		return nil, fmt.Errorf("%w: db_path is required", ErrInvalidConfig)
	}
	if strings.ContainsRune(rawPath, '\x00') {
		return nil, fmt.Errorf("%w: db_path contains null byte", ErrInvalidConfig)
	}
	if opts.BusyTimeout < 0 {
		return nil, fmt.Errorf("%w: busy_timeout must be non-negative, got %s", ErrInvalidConfig, opts.BusyTimeout)
	}
	busyTimeout := opts.BusyTimeout
	if busyTimeout == 0 {
		busyTimeout = defaultBusyTimeout
	}

	cleanPath := filepath.Clean(rawPath)
	parentDir := filepath.Dir(cleanPath)
	if parentDir != "" && parentDir != "." {
		if err := os.MkdirAll(parentDir, 0o750); err != nil {
			return nil, fmt.Errorf("storage: create database directory %q: %w", parentDir, err)
		}
	}

	var lock *dbLock
	ownsLock := false
	if borrowed == nil {
		canonicalPath, err := canonicalDBPath(cleanPath)
		if err != nil {
			return nil, err
		}
		lock, err = acquireDBLock(canonicalPath)
		if err != nil {
			return nil, err
		}
		ownsLock = true
		if err := ensureNoUnresolvedRestore(cleanPath); err != nil {
			_ = lock.Release()
			return nil, err
		}
	}

	releaseOwnedLock := func() {
		if ownsLock && lock != nil {
			_ = lock.Release()
		}
	}

	dsn := buildSQLiteDSN(cleanPath, busyTimeout)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		releaseOwnedLock()
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := pingWithRetry(ctx, db, busyTimeout); err != nil {
		_ = db.Close()
		releaseOwnedLock()
		return nil, fmt.Errorf("storage: ping sqlite: %w", err)
	}
	if err := ensureWALMode(ctx, db, busyTimeout); err != nil {
		_ = db.Close()
		releaseOwnedLock()
		return nil, fmt.Errorf("storage: enable wal mode: %w", err)
	}
	_ = os.Chmod(cleanPath, 0o600)

	s := &Store{
		db:       db,
		dbPath:   cleanPath,
		lock:     lock,
		ownsLock: ownsLock,
	}
	if err := s.migrate(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func isWindowsDriveSegment(seg string) bool {
	if len(seg) != 2 || seg[1] != ':' {
		return false
	}
	c := seg[0]
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func buildSQLiteDSN(cleanPath string, busyTimeout time.Duration) string {
	busyMs := max(busyTimeout.Milliseconds(), 1)
	q := url.Values{}
	q.Add("_pragma", "busy_timeout("+strconv.FormatInt(busyMs, 10)+")")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Set("_txlock", "immediate")

	slashPath := filepath.ToSlash(cleanPath)
	segments := strings.Split(slashPath, "/")
	for i, seg := range segments {
		if i == 0 && isWindowsDriveSegment(seg) {
			continue
		}
		segments[i] = url.PathEscape(seg)
	}
	return "file:" + strings.Join(segments, "/") + "?" + q.Encode()
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") || strings.Contains(msg, "database is locked")
}

func retryOnSQLiteBusy(ctx context.Context, timeout time.Duration, fn func() error) error {
	deadline := time.Now().Add(timeout)
	backoff := 2 * time.Millisecond
	for {
		err := fn()
		if err == nil || !isSQLiteBusyErr(err) || time.Now().After(deadline) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < 50*time.Millisecond {
			backoff *= 2
		}
	}
}

func pingWithRetry(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	return retryOnSQLiteBusy(ctx, timeout, func() error {
		return db.PingContext(ctx)
	})
}

func ensureWALMode(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	return retryOnSQLiteBusy(ctx, timeout, func() error {
		var mode string
		if err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL;").Scan(&mode); err != nil {
			return err
		}
		if !strings.EqualFold(strings.TrimSpace(mode), "wal") {
			return fmt.Errorf("unexpected journal_mode %q", mode)
		}
		return nil
	})
}

func (s *Store) beginOp() error {
	s.opMu.RLock()
	if s.closed {
		s.opMu.RUnlock()
		return ErrStoreClosed
	}
	return nil
}

func (s *Store) endOp() {
	s.opMu.RUnlock()
}

// DBPath returns the cleaned database path configured for the Store.
func (s *Store) DBPath() string {
	return s.dbPath
}

// Close waits for in-flight Store operations, checkpoints WAL, and closes the database.
// Close is idempotent across repeated and concurrent calls.
func (s *Store) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, ckptErr := s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	cancel()

	closeErr := s.db.Close()
	var lockErr error
	if s.ownsLock && s.lock != nil {
		lockErr = s.lock.Release()
		s.lock = nil
	}
	return errors.Join(closeErr, ckptErr, lockErr)
}

// HealthCheck verifies the database connection is open and responsive.
func (s *Store) HealthCheck(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.beginOp(); err != nil {
		return err
	}
	defer s.endOp()

	if err := s.db.PingContext(ctx); err != nil {
		return fmt.Errorf("storage: health check ping: %w", err)
	}
	var one int
	if err := s.db.QueryRowContext(ctx, "SELECT 1;").Scan(&one); err != nil {
		return fmt.Errorf("storage: health check query: %w", err)
	}
	return nil
}

// SchemaVersion returns the highest applied migration version.
func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := s.beginOp(); err != nil {
		return 0, err
	}
	defer s.endOp()

	var version int
	if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations;").Scan(&version); err != nil {
		return 0, fmt.Errorf("storage: query schema version: %w", err)
	}
	return version, nil
}

// WithImmediateTx executes fn inside a serialized BEGIN IMMEDIATE transaction.
func (s *Store) WithImmediateTx(ctx context.Context, fn func(*sql.Tx) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	if err := s.beginOp(); err != nil {
		return err
	}
	defer s.endOp()

	return s.withImmediateTxLocked(ctx, fn)
}

func (s *Store) withImmediateTxLocked(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: begin immediate tx: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: commit tx: %w", err)
	}
	committed = true
	return nil
}
