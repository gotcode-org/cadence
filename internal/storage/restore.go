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

package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	restoreManifestSchemaVersion = 1

	restoreStateStaging             = "staging"
	restoreStatePreservingOriginal  = "preserving_original"
	restoreStatePublishingCandidate = "publishing_candidate"
	restoreStateVerifying           = "verifying"
	restoreStateRollingBack         = "rolling_back"
	restoreStateRollbackBlocked     = "rollback_blocked"
	restoreStateCleanup             = "cleanup"
)

// RestoreOptions configures offline crash-safe database restoration.
type RestoreOptions struct {
	DBPath      string
	BackupPath  string
	BusyTimeout time.Duration
}

// RestoreResult describes the outcome of a completed Restore invocation.
type RestoreResult struct {
	DBPath               string
	BackupPath           string
	SchemaVersion        int
	RecoveredInterrupted bool
}

type restoreManifest struct {
	SchemaVersion   int    `json:"schema_version"`
	State           string `json:"state"`
	HadOriginal     bool   `json:"had_original"`
	OriginalHealthy bool   `json:"original_healthy"`
	HasWALBackup    bool   `json:"has_wal_backup"`
}

type restorePaths struct {
	db                  string
	dbDir               string
	dbWAL               string
	dbSHM               string
	dbWALTmp            string
	manifest            string
	restoreTmp          string
	preRestoreBak       string
	preRestoreBakWAL    string
	preRestoreBakWALTmp string
	rollbackDiscardTmp  string
}

func makeRestorePaths(cleanDB string) restorePaths {
	return restorePaths{
		db:                  cleanDB,
		dbDir:               filepath.Dir(cleanDB),
		dbWAL:               cleanDB + "-wal",
		dbSHM:               cleanDB + "-shm",
		dbWALTmp:            cleanDB + "-wal.tmp",
		manifest:            cleanDB + ".restore-state.json",
		restoreTmp:          cleanDB + ".restore.tmp",
		preRestoreBak:       cleanDB + ".pre-restore.bak",
		preRestoreBakWAL:    cleanDB + ".pre-restore.bak-wal",
		preRestoreBakWALTmp: cleanDB + ".pre-restore.bak-wal.tmp",
		rollbackDiscardTmp:  cleanDB + ".rollback-discard.tmp",
	}
}

type restoreHooks struct {
	afterManifestStaging             func() error
	afterCandidateStage              func() error
	afterOriginalWALCopy             func() error
	afterOriginalWALTempSync         func() error
	afterOriginalWALPublish          func() error
	afterManifestPreservingOriginal  func() error
	afterOriginalDBPreserve          func() error
	afterOriginalSidecarRemove       func() error
	afterManifestPublishingCandidate func() error
	afterPublishCandidate            func() error
	afterManifestVerifying           func() error
	afterVerifyReopen                func() error
	afterManifestRollingBack         func() error
	afterRollbackDiscardMove         func() error
	afterRollbackSidecarClear        func() error
	afterRollbackDBPublish           func() error
	afterRollbackValidate            func() error
	afterManifestCleanup             func() error
	afterCleanupArtifacts            func() error
	afterFinalSync                   func() error
	closeOriginalDB                  func(db *sql.DB) error
	verifyCandidate                  func(ctx context.Context, p restorePaths, lock *dbLock, busy time.Duration) error
}

func callHook(fn func() error) error {
	if fn != nil {
		return fn()
	}
	return nil
}

func ensureNoUnresolvedRestore(cleanDB string) error {
	p := makeRestorePaths(cleanDB)
	for _, checkPath := range []string{p.manifest, p.preRestoreBak, p.rollbackDiscardTmp} {
		_, err := os.Lstat(checkPath)
		if err == nil {
			return fmt.Errorf("%w: unresolved restore artifact %q exists", ErrInterruptedRestore, checkPath)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: stat %q: %w", ErrInterruptedRestore, checkPath, err)
		}
	}
	return nil
}

// Restore performs an offline, crash-safe database restore from opts.BackupPath
// into opts.DBPath while holding the cross-process database ownership lock.
func Restore(ctx context.Context, opts RestoreOptions) (RestoreResult, error) {
	return restoreWithHooks(ctx, opts, nil)
}

func restoreWithHooks(ctx context.Context, opts RestoreOptions, hooks *restoreHooks) (RestoreResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RestoreResult{}, err
	}

	rawDB := strings.TrimSpace(opts.DBPath)
	rawBackup := strings.TrimSpace(opts.BackupPath)
	if rawDB == "" || rawBackup == "" {
		return RestoreResult{}, fmt.Errorf("%w: db_path and backup_path are required", ErrInvalidConfig)
	}
	if strings.ContainsRune(rawDB, '\x00') || strings.ContainsRune(rawBackup, '\x00') {
		return RestoreResult{}, fmt.Errorf("%w: path contains null byte", ErrInvalidConfig)
	}
	if opts.BusyTimeout < 0 {
		return RestoreResult{}, fmt.Errorf("%w: busy_timeout must be non-negative, got %s", ErrInvalidConfig, opts.BusyTimeout)
	}
	busyTimeout := opts.BusyTimeout
	if busyTimeout == 0 {
		busyTimeout = defaultBusyTimeout
	}

	cleanDB := filepath.Clean(rawDB)
	cleanBackup := filepath.Clean(rawBackup)
	p := makeRestorePaths(cleanDB)

	if p.dbDir != "" && p.dbDir != "." {
		if err := os.MkdirAll(p.dbDir, 0o750); err != nil {
			return RestoreResult{}, fmt.Errorf("storage: create database directory %q: %w", p.dbDir, err)
		}
	}

	canonicalDB, err := canonicalDBPath(cleanDB)
	if err != nil {
		return RestoreResult{}, err
	}
	canonicalBackup, err := canonicalDBPath(cleanBackup)
	if err != nil {
		return RestoreResult{}, err
	}
	if canonicalDB == canonicalBackup {
		return RestoreResult{}, fmt.Errorf("%w: backup_path must not be the active database path", ErrInvalidConfig)
	}

	lock, err := acquireDBLock(canonicalDB)
	if err != nil {
		return RestoreResult{}, err
	}
	defer func() {
		_ = lock.Release()
	}()

	recovered, err := recoverInterruptedRestore(ctx, p, lock, busyTimeout, hooks)
	if err != nil {
		return RestoreResult{}, err
	}

	schemaVer, err := verifyBackupFile(ctx, cleanBackup)
	if err != nil {
		return RestoreResult{}, err
	}

	hadOriginal, err := fileExistsRegularOrAny(p.db)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("storage: inspect active database %q: %w", p.db, err)
	}

	// Stage 1: Write staging manifest and copy/verify candidate backup.
	m := restoreManifest{
		SchemaVersion: restoreManifestSchemaVersion,
		State:         restoreStateStaging,
		HadOriginal:   hadOriginal,
	}
	if err := writeManifest(p.manifest, m); err != nil {
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestStaging })); err != nil {
		return RestoreResult{}, err
	}

	if _, _, err := copyFileVerified(cleanBackup, p.restoreTmp, nil); err != nil {
		_ = removeStagingArtifacts(p)
		return RestoreResult{}, fmt.Errorf("storage: stage candidate backup: %w", err)
	}
	if _, err := verifyBackupFile(ctx, p.restoreTmp); err != nil {
		_ = removeStagingArtifacts(p)
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterCandidateStage })); err != nil {
		return RestoreResult{}, err
	}

	// Stage 2: Post-close classification and WAL preservation (while still in staging).
	if hadOriginal {
		origHealthy, hasWAL, err := classifyAndPreserveOriginalWAL(ctx, p, busyTimeout, hooks)
		if err != nil {
			_ = removeStagingArtifacts(p)
			return RestoreResult{}, err
		}
		m.OriginalHealthy = origHealthy
		m.HasWALBackup = hasWAL

		m.State = restoreStatePreservingOriginal
		if err := writeManifest(p.manifest, m); err != nil {
			return RestoreResult{}, err
		}
		if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestPreservingOriginal })); err != nil {
			return RestoreResult{}, err
		}

		if err := os.Rename(p.db, p.preRestoreBak); err != nil {
			return RestoreResult{}, fmt.Errorf("storage: preserve original database: %w", err)
		}
		if err := syncDir(p.dbDir); err != nil {
			return RestoreResult{}, fmt.Errorf("storage: sync dir after original preserve: %w", err)
		}
		if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterOriginalDBPreserve })); err != nil {
			return RestoreResult{}, err
		}

		if err := removeSidecars(p); err != nil {
			return RestoreResult{}, err
		}
		if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterOriginalSidecarRemove })); err != nil {
			return RestoreResult{}, err
		}
	}

	// Stage 3: Publish candidate.
	m.State = restoreStatePublishingCandidate
	if err := writeManifest(p.manifest, m); err != nil {
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestPublishingCandidate })); err != nil {
		return RestoreResult{}, err
	}

	if !hadOriginal {
		if err := removeSidecars(p); err != nil {
			return RestoreResult{}, err
		}
	}
	if err := os.Rename(p.restoreTmp, p.db); err != nil {
		return RestoreResult{}, fmt.Errorf("storage: publish restored database: %w", err)
	}
	if err := syncDir(p.dbDir); err != nil {
		return RestoreResult{}, fmt.Errorf("storage: sync dir after candidate publish: %w", err)
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterPublishCandidate })); err != nil {
		return RestoreResult{}, err
	}

	// Stage 4: Verify published candidate.
	m.State = restoreStateVerifying
	if err := writeManifest(p.manifest, m); err != nil {
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestVerifying })); err != nil {
		return RestoreResult{}, err
	}

	if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
		if !m.HadOriginal {
			return RestoreResult{}, err
		}
		if !m.OriginalHealthy {
			m.State = restoreStateRollbackBlocked
			_ = writeManifest(p.manifest, m)
			return RestoreResult{}, errors.Join(ErrRestoreRollbackFailed, err)
		}
		if rbErr := executeRollback(ctx, p, m, lock, busyTimeout, hooks); rbErr != nil {
			return RestoreResult{}, errors.Join(ErrRestoreRollbackFailed, err, rbErr)
		}
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterVerifyReopen })); err != nil {
		return RestoreResult{}, err
	}

	// Stage 5: Cleanup recovery artifacts and manifest.
	if err := finalizeCleanup(p, m, hooks); err != nil {
		return RestoreResult{}, err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterFinalSync })); err != nil {
		return RestoreResult{}, err
	}

	return RestoreResult{
		DBPath:               p.db,
		BackupPath:           cleanBackup,
		SchemaVersion:        schemaVer,
		RecoveredInterrupted: recovered,
	}, nil
}

func hookFn(hooks *restoreHooks, sel func(*restoreHooks) func() error) func() error {
	if hooks == nil {
		return nil
	}
	return sel(hooks)
}

func classifyAndPreserveOriginalWAL(ctx context.Context, p restorePaths, busyTimeout time.Duration, hooks *restoreHooks) (originalHealthy bool, hasWALBackup bool, err error) {
	dsn := buildSQLiteDSN(p.db, busyTimeout)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return false, false, fmt.Errorf("storage: open original db for checkpoint: %w", err)
	}
	db.SetMaxOpenConns(1)

	var (
		ckptBusy     int
		ckptLog      int
		ckptDone     int
		ckptErr      error
		integrity    string
		integrityErr error
	)
	ckptErr = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&ckptBusy, &ckptLog, &ckptDone)
	if ckptErr == nil && ckptBusy == 0 {
		integrityErr = db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity)
	}

	var closeErr error
	if hooks != nil && hooks.closeOriginalDB != nil {
		closeErr = hooks.closeOriginalDB(db)
	} else {
		closeErr = db.Close()
	}

	if ckptBusy != 0 || isSQLiteBusyErr(ckptErr) {
		return false, false, fmt.Errorf("%w: original database busy during checkpoint", ErrDatabaseLocked)
	}
	if closeErr != nil {
		return false, false, fmt.Errorf("storage: close original db before preservation: %w", closeErr)
	}

	// Authoritative post-close WAL classification.
	walInfo, statErr := os.Stat(p.dbWAL)
	if statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return false, false, fmt.Errorf("storage: stat original wal %q: %w", p.dbWAL, statErr)
		}
		healthy := ckptErr == nil && integrityErr == nil && strings.EqualFold(strings.TrimSpace(integrity), "ok")
		return healthy, false, nil
	}
	if walInfo.Size() == 0 {
		healthy := ckptErr == nil && integrityErr == nil && strings.EqualFold(strings.TrimSpace(integrity), "ok")
		return healthy, false, nil
	}

	// Non-empty WAL remains after close: force originalHealthy = false and preserve byte-for-byte.
	preSize, preHash, err := hashFile(p.dbWAL)
	if err != nil {
		return false, false, fmt.Errorf("storage: hash original wal %q: %w", p.dbWAL, err)
	}

	copiedSize, copiedHash, err := copyFileVerified(p.dbWAL, p.preRestoreBakWALTmp, func() error {
		return callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterOriginalWALTempSync }))
	})
	if err != nil {
		_ = os.Remove(p.preRestoreBakWALTmp)
		return false, false, fmt.Errorf("storage: copy original wal: %w", err)
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterOriginalWALCopy })); err != nil {
		return false, false, err
	}
	postSize, postHash, err := hashFile(p.dbWAL)
	if err != nil || postSize != preSize || postHash != preHash || copiedSize != preSize || copiedHash != preHash {
		_ = os.Remove(p.preRestoreBakWALTmp)
		return false, false, fmt.Errorf("%w: original wal changed or unreadable during preservation", ErrInterruptedRestore)
	}

	if err := os.Rename(p.preRestoreBakWALTmp, p.preRestoreBakWAL); err != nil {
		_ = os.Remove(p.preRestoreBakWALTmp)
		return false, false, fmt.Errorf("storage: publish preserved wal: %w", err)
	}
	if err := syncDir(p.dbDir); err != nil {
		return false, false, fmt.Errorf("storage: sync dir after wal preserve: %w", err)
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterOriginalWALPublish })); err != nil {
		return false, false, err
	}
	return false, true, nil
}

func verifyPublishedCandidate(ctx context.Context, p restorePaths, lock *dbLock, busyTimeout time.Duration, hooks *restoreHooks) error {
	if hooks != nil && hooks.verifyCandidate != nil {
		return hooks.verifyCandidate(ctx, p, lock, busyTimeout)
	}
	s, err := openWithBorrowedLock(ctx, Options{
		DBPath:      p.db,
		BusyTimeout: busyTimeout,
	}, lock)
	if err != nil {
		return err
	}
	hcErr := s.HealthCheck(ctx)
	closeErr := s.Close()
	return errors.Join(hcErr, closeErr)
}

func executeRollback(ctx context.Context, p restorePaths, m restoreManifest, lock *dbLock, busyTimeout time.Duration, hooks *restoreHooks) error {
	if !m.OriginalHealthy || m.HasWALBackup {
		return fmt.Errorf("%w: cannot auto-rollback unhealthy original", ErrRestoreRollbackFailed)
	}
	if _, err := verifySQLiteIntegrityOnly(ctx, p.preRestoreBak); err != nil {
		return fmt.Errorf("%w: pre-restore backup invalid: %w", ErrRestoreRollbackFailed, err)
	}

	m.State = restoreStateRollingBack
	if err := writeManifest(p.manifest, m); err != nil {
		return err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestRollingBack })); err != nil {
		return err
	}

	if dbExists, err := fileExistsAny(p.db); err != nil {
		return err
	} else if dbExists {
		if err := os.Rename(p.db, p.rollbackDiscardTmp); err != nil {
			return fmt.Errorf("storage: isolate failed candidate: %w", err)
		}
		if err := syncDir(p.dbDir); err != nil {
			return err
		}
		if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterRollbackDiscardMove })); err != nil {
			return err
		}
	}

	if err := removeSidecars(p); err != nil {
		return err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterRollbackSidecarClear })); err != nil {
		return err
	}

	if err := os.Rename(p.preRestoreBak, p.db); err != nil {
		return fmt.Errorf("storage: publish rollback database: %w", err)
	}
	if err := syncDir(p.dbDir); err != nil {
		return err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterRollbackDBPublish })); err != nil {
		return err
	}

	if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
		return fmt.Errorf("%w: rollback validation failed: %w", ErrRestoreRollbackFailed, err)
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterRollbackValidate })); err != nil {
		return err
	}

	return finalizeCleanup(p, m, hooks)
}

func finalizeCleanup(p restorePaths, m restoreManifest, hooks *restoreHooks) error {
	m.State = restoreStateCleanup
	if err := writeManifest(p.manifest, m); err != nil {
		return err
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterManifestCleanup })); err != nil {
		return err
	}

	for _, f := range []string{p.preRestoreBak, p.preRestoreBakWAL, p.preRestoreBakWALTmp, p.restoreTmp, p.rollbackDiscardTmp} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("storage: remove recovery artifact %q: %w", f, err)
		}
	}
	if err := callHook(hookFn(hooks, func(h *restoreHooks) func() error { return h.afterCleanupArtifacts })); err != nil {
		return err
	}

	if err := os.Remove(p.manifest); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("storage: remove restore manifest %q: %w", p.manifest, err)
	}
	return syncDir(p.dbDir)
}

func validateManifest(m restoreManifest, p restorePaths) error {
	if m.SchemaVersion != restoreManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported restore manifest version %d", ErrInterruptedRestore, m.SchemaVersion)
	}
	switch m.State {
	case restoreStateStaging, restoreStatePreservingOriginal, restoreStatePublishingCandidate,
		restoreStateVerifying, restoreStateRollingBack, restoreStateRollbackBlocked, restoreStateCleanup:
	default:
		return fmt.Errorf("%w: unknown restore manifest state %q", ErrInterruptedRestore, m.State)
	}
	if !m.HadOriginal && (m.OriginalHealthy || m.HasWALBackup) {
		return fmt.Errorf("%w: invalid manifest flags when had_original=false", ErrInterruptedRestore)
	}
	if m.HasWALBackup && (!m.HadOriginal || m.OriginalHealthy) {
		return fmt.Errorf("%w: invalid manifest flags when has_wal_backup=true", ErrInterruptedRestore)
	}
	if m.State == restoreStateRollingBack && (m.HasWALBackup || !m.OriginalHealthy) {
		return fmt.Errorf("%w: invalid rolling_back manifest for unhealthy original", ErrInterruptedRestore)
	}

	if m.State == restoreStatePreservingOriginal || m.State == restoreStatePublishingCandidate ||
		m.State == restoreStateVerifying || m.State == restoreStateRollbackBlocked {
		walBakInfo, walErr := os.Stat(p.preRestoreBakWAL)
		if m.HasWALBackup {
			if walErr != nil || walInfoSizeZero(walBakInfo) {
				return fmt.Errorf("%w: manifest requires preserved wal %q", ErrInterruptedRestore, p.preRestoreBakWAL)
			}
		} else if walErr == nil {
			return fmt.Errorf("%w: unexpected preserved wal %q when has_wal_backup=false", ErrInterruptedRestore, p.preRestoreBakWAL)
		}
	}
	return nil
}

func walInfoSizeZero(info os.FileInfo) bool {
	return info == nil || info.Size() == 0
}

func recoverInterruptedRestore(ctx context.Context, p restorePaths, lock *dbLock, busyTimeout time.Duration, hooks *restoreHooks) (bool, error) {
	data, err := os.ReadFile(p.manifest)
	if errors.Is(err, os.ErrNotExist) {
		if err := ensureNoUnresolvedRestore(p.db); err != nil {
			return false, err
		}
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("%w: read manifest: %w", ErrInterruptedRestore, err)
	}

	var m restoreManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return false, fmt.Errorf("%w: malformed manifest: %w", ErrInterruptedRestore, err)
	}
	if err := validateManifest(m, p); err != nil {
		return false, err
	}

	dbExists, err := fileExistsAny(p.db)
	if err != nil {
		return false, err
	}
	bakExists, err := fileExistsAny(p.preRestoreBak)
	if err != nil {
		return false, err
	}
	tmpExists, err := fileExistsAny(p.restoreTmp)
	if err != nil {
		return false, err
	}
	discardExists, err := fileExistsAny(p.rollbackDiscardTmp)
	if err != nil {
		return false, err
	}

	switch m.State {
	case restoreStateStaging:
		if err := removeStagingArtifacts(p); err != nil {
			return false, err
		}
		return true, nil

	case restoreStatePreservingOriginal:
		if dbExists && !bakExists {
			if err := removeStagingArtifacts(p); err != nil {
				return false, err
			}
			return true, nil
		}
		if !dbExists && bakExists {
			if !m.OriginalHealthy {
				m.State = restoreStateRollbackBlocked
				_ = writeManifest(p.manifest, m)
				return false, ErrRestoreRollbackFailed
			}
			if err := executeRollback(ctx, p, m, lock, busyTimeout, hooks); err != nil {
				return false, err
			}
			return true, nil
		}
		return false, fmt.Errorf("%w: inconsistent preserving_original state", ErrInterruptedRestore)

	case restoreStatePublishingCandidate:
		if !m.HadOriginal {
			if bakExists {
				return false, fmt.Errorf("%w: unexpected pre-restore backup with had_original=false", ErrInterruptedRestore)
			}
			if dbExists && tmpExists {
				return false, fmt.Errorf("%w: both active db and restore.tmp exist", ErrInterruptedRestore)
			}
			if !dbExists && tmpExists {
				if _, err := verifyBackupFile(ctx, p.restoreTmp); err != nil {
					return false, fmt.Errorf("%w: staged candidate invalid: %w", ErrInterruptedRestore, err)
				}
				if err := removeSidecars(p); err != nil {
					return false, err
				}
				if err := os.Rename(p.restoreTmp, p.db); err != nil {
					return false, err
				}
				if err := syncDir(p.dbDir); err != nil {
					return false, err
				}
				dbExists = true
			}
			if !dbExists {
				return false, fmt.Errorf("%w: missing candidate and active db", ErrInterruptedRestore)
			}
			m.State = restoreStateVerifying
			if err := writeManifest(p.manifest, m); err != nil {
				return false, err
			}
			if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
				return false, fmt.Errorf("%w: %w", ErrInterruptedRestore, err)
			}
			return true, finalizeCleanup(p, m, hooks)
		}

		// had_original == true
		if !bakExists || (dbExists && tmpExists) {
			return false, fmt.Errorf("%w: inconsistent publishing_candidate artifacts", ErrInterruptedRestore)
		}
		if dbExists && !tmpExists {
			m.State = restoreStateVerifying
			if err := writeManifest(p.manifest, m); err != nil {
				return false, err
			}
			if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
				if !m.OriginalHealthy {
					m.State = restoreStateRollbackBlocked
					_ = writeManifest(p.manifest, m)
					return false, errors.Join(ErrRestoreRollbackFailed, err)
				}
				return true, executeRollback(ctx, p, m, lock, busyTimeout, hooks)
			}
			return true, finalizeCleanup(p, m, hooks)
		}
		if !m.OriginalHealthy {
			m.State = restoreStateRollbackBlocked
			_ = writeManifest(p.manifest, m)
			return false, ErrRestoreRollbackFailed
		}
		return true, executeRollback(ctx, p, m, lock, busyTimeout, hooks)

	case restoreStateVerifying:
		if !dbExists {
			if m.HadOriginal && bakExists {
				if !m.OriginalHealthy {
					m.State = restoreStateRollbackBlocked
					_ = writeManifest(p.manifest, m)
					return false, ErrRestoreRollbackFailed
				}
				return true, executeRollback(ctx, p, m, lock, busyTimeout, hooks)
			}
			return false, fmt.Errorf("%w: active db missing during verifying", ErrInterruptedRestore)
		}
		if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
			if !m.HadOriginal {
				return false, fmt.Errorf("%w: %w", ErrInterruptedRestore, err)
			}
			if !m.OriginalHealthy {
				m.State = restoreStateRollbackBlocked
				_ = writeManifest(p.manifest, m)
				return false, errors.Join(ErrRestoreRollbackFailed, err)
			}
			return true, executeRollback(ctx, p, m, lock, busyTimeout, hooks)
		}
		return true, finalizeCleanup(p, m, hooks)

	case restoreStateRollingBack:
		if bakExists {
			return true, executeRollback(ctx, p, m, lock, busyTimeout, hooks)
		}
		if dbExists && discardExists {
			walInfo, walErr := os.Stat(p.dbWAL)
			if walErr == nil && walInfo.Size() > 0 {
				return false, fmt.Errorf("%w: unexpected non-empty wal during rolling_back", ErrInterruptedRestore)
			}
			if walErr != nil && !errors.Is(walErr, os.ErrNotExist) {
				return false, fmt.Errorf("%w: stat wal during rolling_back: %w", ErrInterruptedRestore, walErr)
			}
			if err := verifyPublishedCandidate(ctx, p, lock, busyTimeout, hooks); err != nil {
				return false, fmt.Errorf("%w: %w", ErrRestoreRollbackFailed, err)
			}
			return true, finalizeCleanup(p, m, hooks)
		}
		return false, fmt.Errorf("%w: incomplete rolling_back state", ErrInterruptedRestore)

	case restoreStateRollbackBlocked:
		return false, ErrRestoreRollbackFailed

	case restoreStateCleanup:
		return true, finalizeCleanup(p, m, hooks)

	default:
		return false, fmt.Errorf("%w: unhandled state %q", ErrInterruptedRestore, m.State)
	}
}

func writeManifest(manifestPath string, m restoreManifest) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("storage: marshal restore manifest: %w", err)
	}
	tmp := manifestPath + ".tmp"
	// #nosec G304 -- manifestPath is derived from validated DBPath.
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("storage: open manifest temp: %w", err)
	}
	_, writeErr := f.Write(raw)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: write manifest temp: %w", err)
	}
	if err := os.Rename(tmp, manifestPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: publish manifest: %w", err)
	}
	return syncDir(filepath.Dir(manifestPath))
}

func removeStagingArtifacts(p restorePaths) error {
	for _, f := range []string{p.preRestoreBakWALTmp, p.preRestoreBakWAL, p.restoreTmp, p.manifest} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("storage: remove staging artifact %q: %w", f, err)
		}
	}
	return syncDir(p.dbDir)
}

func removeSidecars(p restorePaths) error {
	removed := false
	for _, f := range []string{p.dbWALTmp, p.dbWAL, p.dbSHM} {
		err := os.Remove(f)
		if err == nil {
			removed = true
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("storage: remove sidecar %q: %w", f, err)
		}
	}
	if removed {
		return syncDir(p.dbDir)
	}
	return nil
}

func fileExistsAny(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func fileExistsRegularOrAny(path string) (bool, error) {
	return fileExistsAny(path)
}

func hashFile(path string) (int64, string, error) {
	// #nosec G304 -- path is an internal database/WAL path.
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

func copyFileVerified(src, dst string, afterSync func() error) (int64, string, error) {
	// #nosec G304 -- src and dst are internal validated paths.
	in, err := os.Open(src)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = in.Close() }()

	// #nosec G304 -- dst is an internal staging path.
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, "", err
	}

	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, h), in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		_ = os.Remove(dst)
		return 0, "", err
	}
	if err := callHook(afterSync); err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

func verifySQLiteIntegrityOnly(ctx context.Context, path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return "", fmt.Errorf("%w: invalid sqlite file %q", ErrInvalidBackup, path)
	}
	db, err := sql.Open("sqlite", buildReadOnlySQLiteDSN(filepath.Clean(path)))
	if err != nil {
		return "", err
	}
	defer func() { _ = db.Close() }()
	var integrity string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity); err != nil {
		return "", err
	}
	if !strings.EqualFold(strings.TrimSpace(integrity), "ok") {
		return "", fmt.Errorf("integrity_check returned %q", integrity)
	}
	return integrity, nil
}
