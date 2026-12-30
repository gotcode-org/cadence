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
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

var managedBackupNamePattern = regexp.MustCompile(`^cadence-\d{8}T\d{6}Z(?:-\d{2})?\.db$`)

var backupTempSeq atomic.Uint64

// BackupResult describes a verified, atomically published SQLite backup.
type BackupResult struct {
	Path          string
	Size          int64
	SchemaVersion int
	CreatedAt     time.Time
}

// PruneResult describes managed backups removed and retained by PruneBackups.
type PruneResult struct {
	Deleted []string
	Kept    int
}

// Backup creates a transactionally consistent, self-contained SQLite backup in
// backupDir using parameterized VACUUM INTO, verifies integrity and schema
// compatibility before publication, and atomically promotes the backup file.
func (s *Store) Backup(ctx context.Context, backupDir string) (BackupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BackupResult{}, err
	}

	rawDir := strings.TrimSpace(backupDir)
	if rawDir == "" {
		return BackupResult{}, fmt.Errorf("%w: backup_dir is required", ErrInvalidConfig)
	}
	if strings.ContainsRune(rawDir, '\x00') {
		return BackupResult{}, fmt.Errorf("%w: backup_dir contains null byte", ErrInvalidConfig)
	}
	cleanDir := filepath.Clean(rawDir)

	s.backupMu.Lock()
	defer s.backupMu.Unlock()

	if err := s.beginOp(); err != nil {
		return BackupResult{}, err
	}
	defer s.endOp()

	if err := os.MkdirAll(cleanDir, 0o750); err != nil {
		return BackupResult{}, fmt.Errorf("storage: create backup directory %q: %w", cleanDir, err)
	}

	now := time.Now().UTC()
	seq := backupTempSeq.Add(1)
	tmpName := fmt.Sprintf(".cadence-backup-%s-%d-%d.db.tmp", now.Format("20060102T150405Z"), os.Getpid(), seq)
	tmpPath := filepath.Join(cleanDir, tmpName)
	_ = os.Remove(tmpPath)

	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?;", tmpPath); err != nil {
		if ctx.Err() != nil {
			return BackupResult{}, ctx.Err()
		}
		return BackupResult{}, fmt.Errorf("storage: vacuum into backup: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return BackupResult{}, err
	}

	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return BackupResult{}, fmt.Errorf("storage: set backup permissions: %w", err)
	}

	schemaVer, err := verifyBackupFile(ctx, tmpPath)
	if err != nil {
		return BackupResult{}, err
	}

	if err := syncFilePath(tmpPath); err != nil {
		return BackupResult{}, fmt.Errorf("storage: sync backup file: %w", err)
	}

	finalPath, err := nextManagedBackupPath(cleanDir, now)
	if err != nil {
		return BackupResult{}, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return BackupResult{}, fmt.Errorf("storage: publish backup %q: %w", finalPath, err)
	}
	cleanupTmp = false

	if err := syncDir(cleanDir); err != nil {
		return BackupResult{}, fmt.Errorf("storage: sync backup directory %q: %w", cleanDir, err)
	}

	info, err := os.Stat(finalPath)
	if err != nil {
		return BackupResult{}, fmt.Errorf("storage: stat published backup %q: %w", finalPath, err)
	}
	return BackupResult{
		Path:          finalPath,
		Size:          info.Size(),
		SchemaVersion: schemaVer,
		CreatedAt:     now,
	}, nil
}

func nextManagedBackupPath(dir string, ts time.Time) (string, error) {
	stamp := ts.UTC().Format("20060102T150405Z")
	base := filepath.Join(dir, fmt.Sprintf("cadence-%s.db", stamp))
	if _, err := os.Lstat(base); errors.Is(err, os.ErrNotExist) {
		return base, nil
	} else if err != nil {
		return "", fmt.Errorf("storage: check backup path %q: %w", base, err)
	}
	for i := 1; i <= 99; i++ {
		cand := filepath.Join(dir, fmt.Sprintf("cadence-%s-%02d.db", stamp, i))
		if _, err := os.Lstat(cand); errors.Is(err, os.ErrNotExist) {
			return cand, nil
		} else if err != nil {
			return "", fmt.Errorf("storage: check backup path %q: %w", cand, err)
		}
	}
	return "", fmt.Errorf("storage: too many backups created in the same second (%s)", stamp)
}

func buildReadOnlySQLiteDSN(cleanPath string) string {
	q := url.Values{}
	q.Set("mode", "ro")
	q.Set("immutable", "1")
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

func verifyBackupFile(ctx context.Context, path string) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, fmt.Errorf("%w: stat %q: %w", ErrInvalidBackup, path, err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return 0, fmt.Errorf("%w: %q is not a non-empty regular file", ErrInvalidBackup, path)
	}

	dsn := buildReadOnlySQLiteDSN(filepath.Clean(path))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return 0, fmt.Errorf("%w: open %q: %w", ErrInvalidBackup, path, err)
	}
	defer func() { _ = db.Close() }()

	var integrity string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity); err != nil {
		return 0, fmt.Errorf("%w: integrity_check %q: %w", ErrInvalidBackup, path, err)
	}
	if !strings.EqualFold(strings.TrimSpace(integrity), "ok") {
		return 0, fmt.Errorf("%w: integrity_check %q returned %q", ErrInvalidBackup, path, integrity)
	}

	var version int
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations;").Scan(&version); err != nil {
		return 0, fmt.Errorf("%w: read schema_migrations %q: %w", ErrInvalidBackup, path, err)
	}
	if version <= 0 {
		return 0, fmt.Errorf("%w: missing applied schema migrations in %q", ErrInvalidBackup, path)
	}
	latestSupported := schemaMigrations[len(schemaMigrations)-1].version
	if version > latestSupported {
		return 0, fmt.Errorf("%w: backup schema version %d exceeds supported version %d", ErrIncompatibleSchema, version, latestSupported)
	}
	return version, nil
}

func syncFilePath(path string) error {
	// #nosec G304 -- path is an internal validated staging/backup file path.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	return errors.Join(syncErr, closeErr)
}

// PruneBackups deletes oldest Cadence-managed backup files in backupDir beyond keep.
// When keep == 0, pruning is disabled. Unrelated files and temp files are never touched.
func PruneBackups(backupDir string, keep int) (PruneResult, error) {
	if keep < 0 {
		return PruneResult{}, fmt.Errorf("%w: backup_retention must be non-negative, got %d", ErrInvalidConfig, keep)
	}
	rawDir := strings.TrimSpace(backupDir)
	if rawDir == "" {
		return PruneResult{}, fmt.Errorf("%w: backup_dir is required", ErrInvalidConfig)
	}
	if strings.ContainsRune(rawDir, '\x00') {
		return PruneResult{}, fmt.Errorf("%w: backup_dir contains null byte", ErrInvalidConfig)
	}
	cleanDir := filepath.Clean(rawDir)
	if keep == 0 {
		return PruneResult{}, nil
	}

	entries, err := os.ReadDir(cleanDir)
	if err != nil {
		return PruneResult{}, fmt.Errorf("storage: read backup directory %q: %w", cleanDir, err)
	}

	var managed []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !managedBackupNamePattern.MatchString(name) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		managed = append(managed, name)
	}

	sort.Strings(managed)
	if len(managed) <= keep {
		return PruneResult{Kept: len(managed)}, nil
	}

	toDelete := managed[:len(managed)-keep]
	var deleted []string
	var errs []error
	for _, name := range toDelete {
		p := filepath.Join(cleanDir, name)
		if err := os.Remove(p); err != nil {
			errs = append(errs, fmt.Errorf("remove %q: %w", p, err))
			continue
		}
		deleted = append(deleted, p)
	}
	if len(deleted) > 0 {
		if err := syncDir(cleanDir); err != nil {
			errs = append(errs, fmt.Errorf("sync backup directory %q: %w", cleanDir, err))
		}
	}
	if len(errs) > 0 {
		return PruneResult{Deleted: deleted, Kept: len(managed) - len(deleted)}, errors.Join(errs...)
	}
	return PruneResult{Deleted: deleted, Kept: keep}, nil
}
