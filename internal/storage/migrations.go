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
	"fmt"
	"time"
)

type migration struct {
	version int
	name    string
	sql     string
}

var schemaMigrations = []migration{
	{
		version: 1,
		name:    "0001_foundation",
		sql: `
CREATE TABLE IF NOT EXISTS guild_settings (
	guild_id               TEXT PRIMARY KEY,
	default_volume         INTEGER,
	empty_channel_grace_ms INTEGER,
	updated_at             TEXT NOT NULL
);`,
	},
	{
		version: 2,
		name:    "0002_media_tracks",
		sql: `
CREATE TABLE IF NOT EXISTS media_tracks (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	rel_path    TEXT NOT NULL UNIQUE,
	filename    TEXT NOT NULL,
	title       TEXT NOT NULL,
	artist      TEXT NOT NULL DEFAULT '',
	album       TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	size_bytes  INTEGER NOT NULL DEFAULT 0,
	mod_time_ns INTEGER NOT NULL DEFAULT 0,
	indexed_at  TEXT NOT NULL
);`,
	},
	{
		version: 3,
		name:    "0003_media_track_ordering",
		sql: `
ALTER TABLE media_tracks ADD COLUMN album_artist TEXT NOT NULL DEFAULT '';
ALTER TABLE media_tracks ADD COLUMN track_number INTEGER NOT NULL DEFAULT 0;
ALTER TABLE media_tracks ADD COLUMN disc_number INTEGER NOT NULL DEFAULT 0;
UPDATE media_tracks SET mod_time_ns = 0;`,
	},
}

const createMigrationsTableSQL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INTEGER PRIMARY KEY,
	name       TEXT NOT NULL,
	applied_at TEXT NOT NULL
);`

func (s *Store) migrate(ctx context.Context) error {
	return s.migrateWith(ctx, schemaMigrations)
}

func (s *Store) migrateWith(ctx context.Context, migrations []migration) error {
	return s.withImmediateTxLocked(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, createMigrationsTableSQL); err != nil {
			return fmt.Errorf("storage: ensure schema_migrations table: %w", err)
		}

		var currentVersion int
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations;").Scan(&currentVersion); err != nil {
			return fmt.Errorf("storage: read current schema version: %w", err)
		}

		latestSupported := 0
		if len(migrations) > 0 {
			latestSupported = migrations[len(migrations)-1].version
		}
		if currentVersion > latestSupported {
			return fmt.Errorf("%w: database version %d exceeds supported version %d", ErrIncompatibleSchema, currentVersion, latestSupported)
		}

		for _, m := range migrations {
			if m.version <= currentVersion {
				continue
			}
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				return fmt.Errorf("storage: apply migration %d (%s): %w", m.version, m.name, err)
			}
			now := time.Now().UTC().Format(time.RFC3339Nano)
			if _, err := tx.ExecContext(ctx,
				"INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?);",
				m.version, m.name, now,
			); err != nil {
				return fmt.Errorf("storage: record migration %d (%s): %w", m.version, m.name, err)
			}
			currentVersion = m.version
		}
		return nil
	})
}
