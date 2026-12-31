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
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestStoreBackupWithUncheckpointedWALAndIsolation(t *testing.T) {
	s := openTestStore(t)
	backupDir := filepath.Join(t.TempDir(), "backups")

	vol := 95
	grace := int64(45000)
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:             "777888999",
		DefaultVolume:       &vol,
		EmptyChannelGraceMs: &grace,
	}); err != nil {
		t.Fatalf("UpsertGuildSettings failed: %v", err)
	}
	if err := s.SyncMediaTracks(context.Background(), []MediaTrackRecord{{
		RelPath:     "Daft Punk/Homework/07 Around the World.flac",
		Filename:    "07 Around the World",
		Title:       "Around the World",
		Artist:      "Daft Punk feat. Guest",
		AlbumArtist: "Daft Punk",
		Album:       "Homework",
		TrackNumber: 7,
		DiscNumber:  2,
		DurationMs:  429000,
		SizeBytes:   1234,
		ModTimeNs:   5678,
	}}); err != nil {
		t.Fatalf("SyncMediaTracks failed: %v", err)
	}

	// Verify WAL contains committed data and VACUUM INTO captures it into a standalone backup.
	res, err := s.Backup(context.Background(), backupDir)
	if err != nil {
		t.Fatalf("Backup() failed: %v", err)
	}
	if res.SchemaVersion != 3 || res.Size <= 0 {
		t.Fatalf("BackupResult = %+v, want SchemaVersion=3, Size>0", res)
	}
	if !managedBackupNamePattern.MatchString(filepath.Base(res.Path)) {
		t.Fatalf("unexpected backup filename %q", filepath.Base(res.Path))
	}

	// Copy backup to an isolated directory with no -wal/-shm and verify all rows exist.
	isolatedPath := filepath.Join(t.TempDir(), "isolated.db")
	raw, err := os.ReadFile(res.Path)
	if err != nil {
		t.Fatalf("ReadFile(%q) failed: %v", res.Path, err)
	}
	if err := os.WriteFile(isolatedPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile(%q) failed: %v", isolatedPath, err)
	}

	isolatedStore, err := Open(context.Background(), Options{DBPath: isolatedPath})
	if err != nil {
		t.Fatalf("Open(isolated) failed: %v", err)
	}
	defer func() { _ = isolatedStore.Close() }()

	got, err := isolatedStore.GetGuildSettings(context.Background(), "777888999")
	if err != nil {
		t.Fatalf("GetGuildSettings from isolated backup failed: %v", err)
	}
	if got.DefaultVolume == nil || *got.DefaultVolume != 95 {
		t.Fatalf("DefaultVolume = %v, want 95", got.DefaultVolume)
	}
	tracks, err := isolatedStore.ListMediaTracks(context.Background())
	if err != nil || len(tracks) != 1 {
		t.Fatalf("ListMediaTracks from isolated backup = (%+v, %v), want 1 track", tracks, err)
	}
	if tracks[0].AlbumArtist != "Daft Punk" || tracks[0].TrackNumber != 7 || tracks[0].DiscNumber != 2 {
		t.Fatalf("backup media track fields = %+v, want AlbumArtist/TrackNumber/DiscNumber preserved", tracks[0])
	}
}

func TestStoreBackupCollisionsCancellationAndCloseRace(t *testing.T) {
	s := openTestStore(t)
	backupDir := filepath.Join(t.TempDir(), "backups")

	// Same-second backups get distinct suffixed filenames.
	r1, err := s.Backup(context.Background(), backupDir)
	if err != nil {
		t.Fatalf("Backup #1 failed: %v", err)
	}
	r2, err := s.Backup(context.Background(), backupDir)
	if err != nil {
		t.Fatalf("Backup #2 failed: %v", err)
	}
	if r1.Path == r2.Path {
		t.Fatalf("expected distinct backup paths, both got %q", r1.Path)
	}

	// Canceled context leaves no published or temp files behind.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelDir := filepath.Join(t.TempDir(), "canceled")
	if _, err := s.Backup(cctx, cancelDir); !errors.Is(err, context.Canceled) {
		t.Fatalf("Backup(canceled) = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(cancelDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected canceled backup dir not to be created, got err=%v", err)
	}

	// Concurrent Backup calls serialize cleanly and race-free with reads/writes.
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			v := 10 + idx
			_, _ = s.UpsertGuildSettings(context.Background(), GuildSettings{GuildID: "123", DefaultVolume: &v})
		}(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Backup(context.Background(), backupDir); err != nil {
				t.Errorf("concurrent Backup failed: %v", err)
			}
		}()
	}
	wg.Wait()

	// Backup after Close returns ErrStoreClosed.
	if err := s.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	if _, err := s.Backup(context.Background(), backupDir); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Backup after Close = %v, want ErrStoreClosed", err)
	}
}

func TestPruneBackupsRetentionAndProtection(t *testing.T) {
	dir := t.TempDir()
	managed := []string{
		"cadence-20260101T000000Z.db",
		"cadence-20260102T000000Z.db",
		"cadence-20260103T000000Z.db",
		"cadence-20260103T000000Z-01.db",
	}
	unrelated := []string{
		"notes.txt",
		"cadence.db",
		"cadence.db-wal",
		".cadence-backup-20260101T000000Z-1-1.db.tmp",
	}
	for _, name := range append(append([]string{}, managed...), unrelated...) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0o600); err != nil {
			t.Fatalf("WriteFile(%s) failed: %v", name, err)
		}
	}

	// keep == 0 disables pruning.
	res0, err := PruneBackups(dir, 0)
	if err != nil || len(res0.Deleted) != 0 {
		t.Fatalf("PruneBackups(0) = (%+v, %v), want 0 deleted", res0, err)
	}

	// keep == 2 deletes the 2 oldest managed backups and preserves newest + unrelated files.
	res2, err := PruneBackups(dir, 2)
	if err != nil {
		t.Fatalf("PruneBackups(2) failed: %v", err)
	}
	if len(res2.Deleted) != 2 || res2.Kept != 2 {
		t.Fatalf("PruneBackups(2) = %+v, want Deleted=2, Kept=2", res2)
	}

	for _, deleted := range managed[:2] {
		if _, err := os.Stat(filepath.Join(dir, deleted)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be pruned, err=%v", deleted, err)
		}
	}
	for _, kept := range append(append([]string{}, managed[2:]...), unrelated...) {
		if _, err := os.Stat(filepath.Join(dir, kept)); err != nil {
			t.Fatalf("expected %q to be preserved: %v", kept, err)
		}
	}
}
