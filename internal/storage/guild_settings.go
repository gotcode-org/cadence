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
	"regexp"
	"strings"
	"time"
)

const maxDefaultVolume = 200

var guildIDPattern = regexp.MustCompile(`^[0-9]{1,20}$`)

// GuildSettings stores per-guild persistent configuration independent of Discord transport types.
type GuildSettings struct {
	GuildID             string
	DefaultVolume       *int
	EmptyChannelGraceMs *int64
	UpdatedAt           time.Time
}

func validateGuildID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if !guildIDPattern.MatchString(id) {
		return "", fmt.Errorf("%w: %q", ErrInvalidGuildID, raw)
	}
	return id, nil
}

func validateGuildSettings(s GuildSettings) (GuildSettings, error) {
	id, err := validateGuildID(s.GuildID)
	if err != nil {
		return GuildSettings{}, err
	}
	s.GuildID = id
	if s.DefaultVolume != nil && (*s.DefaultVolume < 0 || *s.DefaultVolume > maxDefaultVolume) {
		return GuildSettings{}, fmt.Errorf("%w: default_volume must be between 0 and %d, got %d", ErrInvalidConfig, maxDefaultVolume, *s.DefaultVolume)
	}
	if s.EmptyChannelGraceMs != nil && *s.EmptyChannelGraceMs < 0 {
		return GuildSettings{}, fmt.Errorf("%w: empty_channel_grace_ms must be non-negative, got %d", ErrInvalidConfig, *s.EmptyChannelGraceMs)
	}
	return s, nil
}

// GetGuildSettings retrieves persisted settings for guildID, returning ErrNotFound when absent.
func (s *Store) GetGuildSettings(ctx context.Context, guildID string) (GuildSettings, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GuildSettings{}, err
	}
	id, err := validateGuildID(guildID)
	if err != nil {
		return GuildSettings{}, err
	}
	if err := s.beginOp(); err != nil {
		return GuildSettings{}, err
	}
	defer s.endOp()

	var (
		vol       sql.NullInt64
		graceMs   sql.NullInt64
		updatedAt string
	)
	err = s.db.QueryRowContext(ctx, `
		SELECT default_volume, empty_channel_grace_ms, updated_at
		FROM guild_settings
		WHERE guild_id = ?;`,
		id,
	).Scan(&vol, &graceMs, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return GuildSettings{}, fmt.Errorf("%w: guild_settings %q", ErrNotFound, id)
	}
	if err != nil {
		return GuildSettings{}, fmt.Errorf("storage: get guild settings %q: %w", id, err)
	}

	ts, err := time.Parse(time.RFC3339Nano, updatedAt)
	if err != nil {
		return GuildSettings{}, fmt.Errorf("storage: parse updated_at for %q: %w", id, err)
	}

	out := GuildSettings{
		GuildID:   id,
		UpdatedAt: ts,
	}
	if vol.Valid {
		v := int(vol.Int64)
		out.DefaultVolume = &v
	}
	if graceMs.Valid {
		g := graceMs.Int64
		out.EmptyChannelGraceMs = &g
	}
	return out, nil
}

// UpsertGuildSettings validates and persists settings for a guild inside an immediate transaction.
func (s *Store) UpsertGuildSettings(ctx context.Context, settings GuildSettings) (GuildSettings, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GuildSettings{}, err
	}
	clean, err := validateGuildSettings(settings)
	if err != nil {
		return GuildSettings{}, err
	}

	now := time.Now().UTC()
	clean.UpdatedAt = now
	var vol sql.NullInt64
	if clean.DefaultVolume != nil {
		vol = sql.NullInt64{Int64: int64(*clean.DefaultVolume), Valid: true}
	}
	var graceMs sql.NullInt64
	if clean.EmptyChannelGraceMs != nil {
		graceMs = sql.NullInt64{Int64: *clean.EmptyChannelGraceMs, Valid: true}
	}

	if err := s.WithImmediateTx(ctx, func(tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx, `
			INSERT INTO guild_settings (guild_id, default_volume, empty_channel_grace_ms, updated_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(guild_id) DO UPDATE SET
				default_volume = excluded.default_volume,
				empty_channel_grace_ms = excluded.empty_channel_grace_ms,
				updated_at = excluded.updated_at;`,
			clean.GuildID, vol, graceMs, now.Format(time.RFC3339Nano),
		)
		if execErr != nil {
			return fmt.Errorf("storage: upsert guild settings %q: %w", clean.GuildID, execErr)
		}
		return nil
	}); err != nil {
		return GuildSettings{}, err
	}
	return clean, nil
}

// SetEmptyChannelGraceMs atomically updates empty_channel_grace_ms for guildID,
// inserting a row with NULL default_volume if absent or preserving any existing
// default_volume on conflict, and returns the resulting GuildSettings.
func (s *Store) SetEmptyChannelGraceMs(ctx context.Context, guildID string, graceMs *int64) (GuildSettings, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GuildSettings{}, err
	}
	id, err := validateGuildID(guildID)
	if err != nil {
		return GuildSettings{}, err
	}
	var graceVal sql.NullInt64
	if graceMs != nil {
		if *graceMs < 0 {
			return GuildSettings{}, fmt.Errorf("%w: empty_channel_grace_ms must be non-negative, got %d", ErrInvalidConfig, *graceMs)
		}
		graceVal = sql.NullInt64{Int64: *graceMs, Valid: true}
	}

	now := time.Now().UTC()
	var (
		volOut       sql.NullInt64
		graceOut     sql.NullInt64
		updatedAtStr string
	)
	if err := s.WithImmediateTx(ctx, func(tx *sql.Tx) error {
		scanErr := tx.QueryRowContext(ctx, `
			INSERT INTO guild_settings (guild_id, default_volume, empty_channel_grace_ms, updated_at)
			VALUES (?, NULL, ?, ?)
			ON CONFLICT(guild_id) DO UPDATE SET
				empty_channel_grace_ms = excluded.empty_channel_grace_ms,
				updated_at = excluded.updated_at
			RETURNING default_volume, empty_channel_grace_ms, updated_at;`,
			id, graceVal, now.Format(time.RFC3339Nano),
		).Scan(&volOut, &graceOut, &updatedAtStr)
		if scanErr != nil {
			return fmt.Errorf("storage: set empty_channel_grace_ms %q: %w", id, scanErr)
		}
		return nil
	}); err != nil {
		return GuildSettings{}, err
	}

	ts, err := time.Parse(time.RFC3339Nano, updatedAtStr)
	if err != nil {
		return GuildSettings{}, fmt.Errorf("storage: parse updated_at for %q: %w", id, err)
	}
	out := GuildSettings{
		GuildID:   id,
		UpdatedAt: ts,
	}
	if volOut.Valid {
		v := int(volOut.Int64)
		out.DefaultVolume = &v
	}
	if graceOut.Valid {
		g := graceOut.Int64
		out.EmptyChannelGraceMs = &g
	}
	return out, nil
}
