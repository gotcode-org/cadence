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
	"path"
	"strings"
	"time"
)

// MediaTrackRecord represents a persisted local media catalogue entry in SQLite.
type MediaTrackRecord struct {
	ID          int64
	RelPath     string
	Filename    string
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	TrackNumber int
	DiscNumber  int
	DurationMs  int64
	SizeBytes   int64
	ModTimeNs   int64
	IndexedAt   time.Time
}

func normalizeMediaRelPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" || strings.ContainsRune(p, '\x00') {
		return "", fmt.Errorf("%w: media rel_path must be non-empty", ErrInvalidConfig)
	}
	if strings.HasPrefix(p, "/") || strings.HasPrefix(p, "\\") {
		return "", fmt.Errorf("%w: media rel_path %q must be relative", ErrInvalidConfig, raw)
	}
	slashed := strings.ReplaceAll(p, "\\", "/")
	clean := path.Clean(slashed)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", fmt.Errorf("%w: media rel_path %q escapes media root", ErrInvalidConfig, raw)
	}
	if len(clean) >= 2 && clean[1] == ':' {
		return "", fmt.Errorf("%w: media rel_path %q must be relative", ErrInvalidConfig, raw)
	}
	return clean, nil
}

func validateMediaTrackRecord(rec MediaTrackRecord) (MediaTrackRecord, error) {
	rel, err := normalizeMediaRelPath(rec.RelPath)
	if err != nil {
		return MediaTrackRecord{}, err
	}
	rec.RelPath = rel
	rec.Filename = strings.TrimSpace(rec.Filename)
	if rec.Filename == "" {
		rec.Filename = path.Base(rel)
	}
	rec.Title = strings.TrimSpace(rec.Title)
	if rec.Title == "" {
		rec.Title = rec.Filename
	}
	rec.Artist = strings.TrimSpace(rec.Artist)
	rec.AlbumArtist = strings.TrimSpace(rec.AlbumArtist)
	rec.Album = strings.TrimSpace(rec.Album)
	if rec.TrackNumber < 0 {
		rec.TrackNumber = 0
	}
	if rec.DiscNumber < 0 {
		rec.DiscNumber = 0
	}
	if rec.DurationMs < 0 {
		rec.DurationMs = 0
	}
	if rec.SizeBytes < 0 {
		return MediaTrackRecord{}, fmt.Errorf("%w: size_bytes must be non-negative", ErrInvalidConfig)
	}
	if rec.IndexedAt.IsZero() {
		rec.IndexedAt = time.Now().UTC()
	} else {
		rec.IndexedAt = rec.IndexedAt.UTC()
	}
	return rec, nil
}

// ListMediaTracks returns all indexed local media tracks ordered deterministically.
func (s *Store) ListMediaTracks(ctx context.Context) ([]MediaTrackRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.beginOp(); err != nil {
		return nil, err
	}
	defer s.endOp()

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, rel_path, filename, title, artist, album_artist, album, track_number, disc_number, duration_ms, size_bytes, mod_time_ns, indexed_at
		FROM media_tracks
		ORDER BY LOWER(title) ASC, rel_path ASC;`,
	)
	if err != nil {
		return nil, fmt.Errorf("storage: list media tracks: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []MediaTrackRecord
	for rows.Next() {
		var (
			rec        MediaTrackRecord
			indexedStr string
		)
		if scanErr := rows.Scan(
			&rec.ID,
			&rec.RelPath,
			&rec.Filename,
			&rec.Title,
			&rec.Artist,
			&rec.AlbumArtist,
			&rec.Album,
			&rec.TrackNumber,
			&rec.DiscNumber,
			&rec.DurationMs,
			&rec.SizeBytes,
			&rec.ModTimeNs,
			&indexedStr,
		); scanErr != nil {
			return nil, fmt.Errorf("storage: scan media track: %w", scanErr)
		}
		ts, parseErr := time.Parse(time.RFC3339Nano, indexedStr)
		if parseErr != nil {
			return nil, fmt.Errorf("storage: parse indexed_at for %q: %w", rec.RelPath, parseErr)
		}
		rec.IndexedAt = ts
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: iterate media tracks: %w", err)
	}
	return out, nil
}

// SyncMediaTracks atomically reconciles media_tracks with the provided snapshot inside
// an immediate transaction: upserting current entries and removing disappeared paths.
func (s *Store) SyncMediaTracks(ctx context.Context, tracks []MediaTrackRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	cleaned := make([]MediaTrackRecord, 0, len(tracks))
	seen := make(map[string]struct{}, len(tracks))
	for _, t := range tracks {
		c, err := validateMediaTrackRecord(t)
		if err != nil {
			return err
		}
		if _, dup := seen[c.RelPath]; dup {
			continue
		}
		seen[c.RelPath] = struct{}{}
		cleaned = append(cleaned, c)
	}

	return s.WithImmediateTx(ctx, func(tx *sql.Tx) error {
		existingRows, err := tx.QueryContext(ctx, `SELECT rel_path FROM media_tracks;`)
		if err != nil {
			return fmt.Errorf("storage: query existing media tracks: %w", err)
		}
		var toDelete []string
		for existingRows.Next() {
			var rel string
			if scanErr := existingRows.Scan(&rel); scanErr != nil {
				_ = existingRows.Close()
				return fmt.Errorf("storage: scan existing media track: %w", scanErr)
			}
			if _, keep := seen[rel]; !keep {
				toDelete = append(toDelete, rel)
			}
		}
		if err := existingRows.Err(); err != nil {
			_ = existingRows.Close()
			return fmt.Errorf("storage: iterate existing media tracks: %w", err)
		}
		_ = existingRows.Close()

		if len(toDelete) > 0 {
			delStmt, err := tx.PrepareContext(ctx, `DELETE FROM media_tracks WHERE rel_path = ?;`)
			if err != nil {
				return fmt.Errorf("storage: prepare delete media track: %w", err)
			}
			for _, rel := range toDelete {
				if _, execErr := delStmt.ExecContext(ctx, rel); execErr != nil {
					_ = delStmt.Close()
					return fmt.Errorf("storage: delete media track %q: %w", rel, execErr)
				}
			}
			_ = delStmt.Close()
		}

		if len(cleaned) > 0 {
			upsertStmt, err := tx.PrepareContext(ctx, `
				INSERT INTO media_tracks (rel_path, filename, title, artist, album_artist, album, track_number, disc_number, duration_ms, size_bytes, mod_time_ns, indexed_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(rel_path) DO UPDATE SET
					filename     = excluded.filename,
					title        = excluded.title,
					artist       = excluded.artist,
					album_artist = excluded.album_artist,
					album        = excluded.album,
					track_number = excluded.track_number,
					disc_number  = excluded.disc_number,
					duration_ms  = excluded.duration_ms,
					size_bytes   = excluded.size_bytes,
					mod_time_ns  = excluded.mod_time_ns,
					indexed_at   = excluded.indexed_at;`,
			)
			if err != nil {
				return fmt.Errorf("storage: prepare upsert media track: %w", err)
			}
			for _, rec := range cleaned {
				if _, execErr := upsertStmt.ExecContext(
					ctx,
					rec.RelPath,
					rec.Filename,
					rec.Title,
					rec.Artist,
					rec.AlbumArtist,
					rec.Album,
					rec.TrackNumber,
					rec.DiscNumber,
					rec.DurationMs,
					rec.SizeBytes,
					rec.ModTimeNs,
					rec.IndexedAt.Format(time.RFC3339Nano),
				); execErr != nil {
					_ = upsertStmt.Close()
					return fmt.Errorf("storage: upsert media track %q: %w", rec.RelPath, execErr)
				}
			}
			_ = upsertStmt.Close()
		}
		return nil
	})
}

// UpsertMediaTracks atomically inserts or updates the provided media track records
// inside an immediate transaction without deleting other existing rows.
func (s *Store) UpsertMediaTracks(ctx context.Context, tracks []MediaTrackRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(tracks) == 0 {
		return nil
	}

	cleaned := make([]MediaTrackRecord, 0, len(tracks))
	seen := make(map[string]struct{}, len(tracks))
	for _, t := range tracks {
		c, err := validateMediaTrackRecord(t)
		if err != nil {
			return err
		}
		if _, dup := seen[c.RelPath]; dup {
			continue
		}
		seen[c.RelPath] = struct{}{}
		cleaned = append(cleaned, c)
	}

	return s.WithImmediateTx(ctx, func(tx *sql.Tx) error {
		upsertStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO media_tracks (rel_path, filename, title, artist, album_artist, album, track_number, disc_number, duration_ms, size_bytes, mod_time_ns, indexed_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(rel_path) DO UPDATE SET
				filename     = excluded.filename,
				title        = excluded.title,
				artist       = excluded.artist,
				album_artist = excluded.album_artist,
				album        = excluded.album,
				track_number = excluded.track_number,
				disc_number  = excluded.disc_number,
				duration_ms  = excluded.duration_ms,
				size_bytes   = excluded.size_bytes,
				mod_time_ns  = excluded.mod_time_ns,
				indexed_at   = excluded.indexed_at;`,
		)
		if err != nil {
			return fmt.Errorf("storage: prepare upsert media track: %w", err)
		}
		defer func() { _ = upsertStmt.Close() }()

		for _, rec := range cleaned {
			if _, execErr := upsertStmt.ExecContext(
				ctx,
				rec.RelPath,
				rec.Filename,
				rec.Title,
				rec.Artist,
				rec.AlbumArtist,
				rec.Album,
				rec.TrackNumber,
				rec.DiscNumber,
				rec.DurationMs,
				rec.SizeBytes,
				rec.ModTimeNs,
				rec.IndexedAt.Format(time.RFC3339Nano),
			); execErr != nil {
				return fmt.Errorf("storage: upsert media track %q: %w", rec.RelPath, execErr)
			}
		}
		return nil
	})
}

// DeleteMediaTrack removes a single track by relative path if present.
func (s *Store) DeleteMediaTrack(ctx context.Context, relPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rel, err := normalizeMediaRelPath(relPath)
	if err != nil {
		return err
	}
	return s.WithImmediateTx(ctx, func(tx *sql.Tx) error {
		if _, execErr := tx.ExecContext(ctx, `DELETE FROM media_tracks WHERE rel_path = ?;`, rel); execErr != nil {
			return fmt.Errorf("storage: delete media track %q: %w", rel, execErr)
		}
		return nil
	})
}
