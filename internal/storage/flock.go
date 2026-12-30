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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type dbLock struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	released bool
}

func acquireDBLock(canonicalDBPath string) (*dbLock, error) {
	lockPath := canonicalDBPath + ".lock"
	// #nosec G304 -- lockPath is derived from canonicalized application DBPath.
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("storage: open lockfile %q: %w", lockPath, err)
	}
	if err := lockFileExclusiveNonBlocking(f); err != nil {
		_ = f.Close()
		if errors.Is(err, ErrDatabaseLocked) {
			return nil, fmt.Errorf("%w: %s", ErrDatabaseLocked, lockPath)
		}
		return nil, fmt.Errorf("storage: acquire lock %q: %w", lockPath, err)
	}
	return &dbLock{
		file: f,
		path: lockPath,
	}, nil
}

func (l *dbLock) isHeld() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.released && l.file != nil
}

// Release unlocks and closes the lockfile handle without unlinking the lockfile.
// Release is idempotent.
func (l *dbLock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true
	if l.file == nil {
		return nil
	}
	unlockErr := unlockFile(l.file)
	closeErr := l.file.Close()
	l.file = nil
	return errors.Join(unlockErr, closeErr)
}

// canonicalDBPath resolves rawPath to a canonical absolute path, resolving symlinks
// in the nearest existing ancestor directory and on the database file if it exists.
func canonicalDBPath(rawPath string) (string, error) {
	abs, err := filepath.Abs(filepath.Clean(rawPath))
	if err != nil {
		return "", fmt.Errorf("storage: resolve absolute path %q: %w", rawPath, err)
	}

	cur := abs
	var tail []string
	for {
		_, statErr := os.Lstat(cur)
		if statErr == nil {
			break
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return "", fmt.Errorf("storage: stat path %q: %w", cur, statErr)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}

	resolved, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", fmt.Errorf("storage: evaluate symlinks for %q: %w", cur, err)
	}

	parts := make([]string, 0, 1+len(tail))
	parts = append(parts, resolved)
	for i := len(tail) - 1; i >= 0; i-- {
		parts = append(parts, tail[i])
	}
	return filepath.Join(parts...), nil
}
