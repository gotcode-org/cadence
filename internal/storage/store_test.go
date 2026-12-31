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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "nested", "cadence.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", dbPath, err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func TestStoreOpenPragmasReopenAndCloseLifecycle(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state", "cadence.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath, BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}

	if err := s.HealthCheck(context.Background()); err != nil {
		t.Fatalf("HealthCheck() failed: %v", err)
	}
	ver, err := s.SchemaVersion(context.Background())
	if err != nil || ver != 3 {
		t.Fatalf("SchemaVersion() = (%d, %v), want (3, nil)", ver, err)
	}

	// Verify per-connection PRAGMAs via SQLite queries.
	var journalMode string
	var foreignKeys int
	var busyTimeout int
	if err := s.db.QueryRow("PRAGMA journal_mode;").Scan(&journalMode); err != nil {
		t.Fatalf("PRAGMA journal_mode failed: %v", err)
	}
	if journalMode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}
	if err := s.db.QueryRow("PRAGMA foreign_keys;").Scan(&foreignKeys); err != nil || foreignKeys != 1 {
		t.Fatalf("foreign_keys = (%d, %v), want (1, nil)", foreignKeys, err)
	}
	if err := s.db.QueryRow("PRAGMA busy_timeout;").Scan(&busyTimeout); err != nil || busyTimeout != 2000 {
		t.Fatalf("busy_timeout = (%d, %v), want (2000, nil)", busyTimeout, err)
	}

	vol := 80
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:       "123456789012345678",
		DefaultVolume: &vol,
	}); err != nil {
		t.Fatalf("UpsertGuildSettings() failed: %v", err)
	}

	// Close is idempotent and rejects subsequent operations.
	if err := s.Close(); err != nil {
		t.Fatalf("first Close() failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close() failed: %v", err)
	}
	if err := s.HealthCheck(context.Background()); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("HealthCheck after Close = %v, want ErrStoreClosed", err)
	}
	if _, err := s.SchemaVersion(context.Background()); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("SchemaVersion after Close = %v, want ErrStoreClosed", err)
	}
	if _, err := s.GetGuildSettings(context.Background(), "123456789012345678"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("GetGuildSettings after Close = %v, want ErrStoreClosed", err)
	}
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{GuildID: "123456789012345678"}); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("UpsertGuildSettings after Close = %v, want ErrStoreClosed", err)
	}

	// Reopen existing database: migrations are idempotent and data persists.
	s2, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("reopen Open() failed: %v", err)
	}
	defer func() { _ = s2.Close() }()

	got, err := s2.GetGuildSettings(context.Background(), "123456789012345678")
	if err != nil {
		t.Fatalf("GetGuildSettings after reopen failed: %v", err)
	}
	if got.DefaultVolume == nil || *got.DefaultVolume != 80 {
		t.Fatalf("DefaultVolume = %v, want 80", got.DefaultVolume)
	}
}

func TestStoreMigrationsRollbackAndFutureVersionRejection(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "migrate.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}

	// Partial/failing migration must roll back without advancing schema_migrations.
	badMigrations := append(append([]migration{}, schemaMigrations...), migration{
		version: 4,
		name:    "0004_broken",
		sql:     "CREATE TABLE ok_table (id INTEGER); THIS IS INVALID SQL;",
	})
	if err := s.migrateWith(context.Background(), badMigrations); err == nil {
		t.Fatal("expected error from broken migration, got nil")
	}
	ver, err := s.SchemaVersion(context.Background())
	if err != nil || ver != 3 {
		t.Fatalf("SchemaVersion after failed migration = (%d, %v), want (3, nil)", ver, err)
	}

	// Simulate a future schema version written to schema_migrations.
	if err := s.WithImmediateTx(context.Background(), func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO schema_migrations (version, name, applied_at) VALUES (99, '0099_future', '2026-01-01T00:00:00Z');")
		return err
	}); err != nil {
		t.Fatalf("insert future migration failed: %v", err)
	}
	_ = s.Close()

	if _, err := Open(context.Background(), Options{DBPath: dbPath}); !errors.Is(err, ErrIncompatibleSchema) {
		t.Fatalf("Open(future schema) = %v, want ErrIncompatibleSchema", err)
	}
}

func TestStoreImmediateTransactionLockingAndContextCancellation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "txlock.db")
	s1, err := Open(context.Background(), Options{DBPath: dbPath, BusyTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("Open(s1) failed: %v", err)
	}
	defer func() { _ = s1.Close() }()

	// Open a second raw SQLite connection to verify _txlock=immediate write-lock contention.
	rawDB2, err := sql.Open("sqlite", buildSQLiteDSN(dbPath, 50*time.Millisecond))
	if err != nil {
		t.Fatalf("sql.Open(rawDB2) failed: %v", err)
	}
	defer func() { _ = rawDB2.Close() }()

	inTx := make(chan struct{})
	releaseTx := make(chan struct{})
	tx1Err := make(chan error, 1)
	go func() {
		tx1Err <- s1.WithImmediateTx(context.Background(), func(_ *sql.Tx) error {
			close(inTx)
			<-releaseTx
			return nil
		})
	}()
	<-inTx

	// Because _txlock=immediate is active, rawDB2's immediate transaction cannot begin
	// while s1 holds the write lock (even before rawDB2 executes any write statement).
	_, err2 := rawDB2.BeginTx(context.Background(), nil)
	if err2 == nil {
		t.Fatal("expected busy error on second immediate transaction while first holds write lock")
	}
	close(releaseTx)
	if err := <-tx1Err; err != nil {
		t.Fatalf("tx1 error: %v", err)
	}

	// Canceled context is rejected cleanly.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s1.GetGuildSettings(cctx, "12345"); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetGuildSettings(canceled) = %v, want context.Canceled", err)
	}
	if err := s1.WithImmediateTx(cctx, func(_ *sql.Tx) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("WithImmediateTx(canceled) = %v, want context.Canceled", err)
	}
}

func TestStoreCloseWaitsForActiveOperationAndConcurrentAccess(t *testing.T) {
	s := openTestStore(t)

	// Concurrent reads and writes under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			gid := fmt.Sprintf("1000000000000000%02d", idx)
			vol := 50 + idx
			if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
				GuildID:       gid,
				DefaultVolume: &vol,
			}); err != nil {
				t.Errorf("UpsertGuildSettings(%s) error: %v", gid, err)
				return
			}
			got, err := s.GetGuildSettings(context.Background(), gid)
			if err != nil {
				t.Errorf("GetGuildSettings(%s) error: %v", gid, err)
				return
			}
			if got.DefaultVolume == nil || *got.DefaultVolume != vol {
				t.Errorf("DefaultVolume(%s) = %v, want %d", gid, got.DefaultVolume, vol)
			}
		}(i)
	}
	wg.Wait()

	// Close waits for an active WithImmediateTx to complete.
	inTx := make(chan struct{})
	releaseTx := make(chan struct{})
	txDone := make(chan error, 1)
	go func() {
		txDone <- s.WithImmediateTx(context.Background(), func(_ *sql.Tx) error {
			close(inTx)
			<-releaseTx
			return nil
		})
	}()
	<-inTx

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- s.Close()
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned (%v) while transaction was still active", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseTx)
	if err := <-txDone; err != nil {
		t.Fatalf("txDone error: %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("closeDone error: %v", err)
	}
}

func TestGuildSettingsCRUDAndValidation(t *testing.T) {
	s := openTestStore(t)

	if _, err := s.GetGuildSettings(context.Background(), "999999"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetGuildSettings(missing) = %v, want ErrNotFound", err)
	}

	vol := 100
	grace := int64(30000)
	created, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:             "42",
		DefaultVolume:       &vol,
		EmptyChannelGraceMs: &grace,
	})
	if err != nil {
		t.Fatalf("UpsertGuildSettings(create) error: %v", err)
	}
	if created.UpdatedAt.IsZero() {
		t.Fatal("expected non-zero UpdatedAt")
	}

	// Update with nullable fields cleared to nil.
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID: "42",
	}); err != nil {
		t.Fatalf("UpsertGuildSettings(clear) error: %v", err)
	}
	got, err := s.GetGuildSettings(context.Background(), "42")
	if err != nil {
		t.Fatalf("GetGuildSettings(42) error: %v", err)
	}
	if got.DefaultVolume != nil || got.EmptyChannelGraceMs != nil {
		t.Fatalf("expected nil nullable fields after update, got (%v, %v)", got.DefaultVolume, got.EmptyChannelGraceMs)
	}

	// Validation errors.
	badVol := 201
	badGrace := int64(-1)
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{GuildID: "abc"}); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("invalid guild id err = %v, want ErrInvalidGuildID", err)
	}
	if _, err := s.GetGuildSettings(context.Background(), ""); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("empty guild id err = %v, want ErrInvalidGuildID", err)
	}
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{GuildID: "42", DefaultVolume: &badVol}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid volume err = %v, want ErrInvalidConfig", err)
	}
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{GuildID: "42", EmptyChannelGraceMs: &badGrace}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid grace err = %v, want ErrInvalidConfig", err)
	}
}

func TestStoreConcurrentOpenOnFreshDatabase(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent", "cadence.db")
	const workers = 6

	start := make(chan struct{})
	stores := make(chan *Store, workers)
	errs := make(chan error, workers)

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			s, err := Open(context.Background(), Options{
				DBPath:      dbPath,
				BusyTimeout: 5 * time.Second,
			})
			if err != nil {
				errs <- err
				return
			}
			stores <- s
		}()
	}

	close(start)
	wg.Wait()
	close(errs)
	close(stores)

	var opened []*Store
	for s := range stores {
		opened = append(opened, s)
	}
	defer func() {
		for _, s := range opened {
			_ = s.Close()
		}
	}()
	if len(opened) != 1 {
		t.Fatalf("opened %d stores concurrently, want exactly 1 owner", len(opened))
	}

	lockedCount := 0
	for err := range errs {
		if !errors.Is(err, ErrDatabaseLocked) {
			t.Fatalf("unexpected concurrent Open() error: %v, want ErrDatabaseLocked", err)
		}
		lockedCount++
	}
	if lockedCount != workers-1 {
		t.Fatalf("ErrDatabaseLocked count = %d, want %d", lockedCount, workers-1)
	}

	ver, err := opened[0].SchemaVersion(context.Background())
	if err != nil || ver != 3 {
		t.Fatalf("SchemaVersion() = (%d, %v), want (3, nil)", ver, err)
	}
	vol := 75
	if _, err := opened[0].UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:       "101010",
		DefaultVolume: &vol,
	}); err != nil {
		t.Fatalf("UpsertGuildSettings after concurrent Open failed: %v", err)
	}

	// Closing the owner releases the lock so a subsequent Open succeeds.
	if err := opened[0].Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	opened = nil
	reopened, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("reopen after Close failed: %v", err)
	}
	_ = reopened.Close()
}

func TestStoreDBLockSymlinkCanonicalizationAndBorrowedOwnership(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	if err := os.MkdirAll(realDir, 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	linkDir := filepath.Join(root, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}

	realDB := filepath.Join(realDir, "cadence.db")
	linkDB := filepath.Join(linkDir, "cadence.db")
	s, err := Open(context.Background(), Options{DBPath: realDB})
	if err != nil {
		t.Fatalf("Open(realDB) failed: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Opening via symlinked directory resolves to the same canonical lock and returns ErrDatabaseLocked.
	if _, err := Open(context.Background(), Options{DBPath: linkDB}); !errors.Is(err, ErrDatabaseLocked) {
		t.Fatalf("Open(linkDB) = %v, want ErrDatabaseLocked", err)
	}

	// Dangling symlink must fail loudly rather than silently canonicalizing.
	dangling := filepath.Join(root, "dangling.db")
	if err := os.Symlink(filepath.Join(root, "missing-target"), dangling); err == nil {
		if _, err := canonicalDBPath(dangling); err == nil {
			t.Fatal("expected error from canonicalDBPath on dangling symlink")
		}
	}

	// Borrowed-lock Store closure must not release the underlying lock.
	borrowed, err := openWithBorrowedLock(context.Background(), Options{DBPath: realDB}, s.lock)
	if err != nil {
		t.Fatalf("openWithBorrowedLock failed: %v", err)
	}
	if err := borrowed.Close(); err != nil {
		t.Fatalf("borrowed.Close() failed: %v", err)
	}
	if !s.lock.isHeld() {
		t.Fatal("borrowed.Close() released owner lock")
	}
	if _, err := Open(context.Background(), Options{DBPath: realDB}); !errors.Is(err, ErrDatabaseLocked) {
		t.Fatalf("Open after borrowed.Close() = %v, want ErrDatabaseLocked", err)
	}
}

func TestStoreSpecialCharacterPathsAndDSN(t *testing.T) {
	// Verify Windows drive-letter DSN keeps drive prefix while escaping '#' and spaces.
	winDSN := buildSQLiteDSN("C:/Users/my user/dir#1/cadence.db", 5*time.Second)
	if !strings.HasPrefix(winDSN, "file:C:/Users/my%20user/dir%231/cadence.db?") {
		t.Fatalf("buildSQLiteDSN(windows) = %q, unexpected prefix", winDSN)
	}

	root := t.TempDir()
	cases := []struct {
		name      string
		relDir    string
		filename  string
		truncated string
	}{
		{name: "Spaces", relDir: "my dir", filename: "my db.db"},
		{name: "Hash", relDir: "dir#1", filename: "db#2.db", truncated: "dir"},
		{name: "QuestionMark", relDir: "dir?1", filename: "db?2.db", truncated: "dir"},
		{name: "Percent", relDir: "100%dir", filename: "db%20.db"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(root, tc.relDir, tc.filename)
			s, err := Open(context.Background(), Options{
				DBPath:      dbPath,
				BusyTimeout: 2 * time.Second,
			})
			if err != nil {
				t.Fatalf("Open(%q) failed: %v", dbPath, err)
			}
			defer func() { _ = s.Close() }()

			if _, err := os.Stat(dbPath); err != nil {
				t.Fatalf("expected database file at %q: %v", dbPath, err)
			}
			if tc.truncated != "" {
				truncPath := filepath.Join(root, tc.truncated)
				if _, err := os.Stat(truncPath); !os.IsNotExist(err) {
					t.Fatalf("unexpected truncated file/dir created at %q (err=%v)", truncPath, err)
				}
			}

			var journalMode string
			var foreignKeys int
			var busyTimeout int
			if err := s.db.QueryRow("PRAGMA journal_mode;").Scan(&journalMode); err != nil || journalMode != "wal" {
				t.Fatalf("journal_mode = (%q, %v), want (wal, nil)", journalMode, err)
			}
			if err := s.db.QueryRow("PRAGMA foreign_keys;").Scan(&foreignKeys); err != nil || foreignKeys != 1 {
				t.Fatalf("foreign_keys = (%d, %v), want (1, nil)", foreignKeys, err)
			}
			if err := s.db.QueryRow("PRAGMA busy_timeout;").Scan(&busyTimeout); err != nil || busyTimeout != 2000 {
				t.Fatalf("busy_timeout = (%d, %v), want (2000, nil)", busyTimeout, err)
			}
		})
	}
}

func TestSetEmptyChannelGraceMs(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "grace.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	defer func() { _ = s.Close() }()

	ctx := context.Background()

	// Missing record: creates row with nil DefaultVolume.
	grace := int64(45000)
	created, err := s.SetEmptyChannelGraceMs(ctx, "1001", &grace)
	if err != nil {
		t.Fatalf("SetEmptyChannelGraceMs(create) error: %v", err)
	}
	if created.DefaultVolume != nil || created.EmptyChannelGraceMs == nil || *created.EmptyChannelGraceMs != 45000 {
		t.Fatalf("created = %+v, want DefaultVolume=nil, EmptyChannelGraceMs=45000", created)
	}

	// Existing record with DefaultVolume set: preserves DefaultVolume atomically.
	vol := 85
	if _, err := s.UpsertGuildSettings(ctx, GuildSettings{
		GuildID:             "2002",
		DefaultVolume:       &vol,
		EmptyChannelGraceMs: &grace,
	}); err != nil {
		t.Fatalf("UpsertGuildSettings() error: %v", err)
	}

	zero := int64(0)
	updatedZero, err := s.SetEmptyChannelGraceMs(ctx, "2002", &zero)
	if err != nil {
		t.Fatalf("SetEmptyChannelGraceMs(zero) error: %v", err)
	}
	if updatedZero.DefaultVolume == nil || *updatedZero.DefaultVolume != 85 {
		t.Fatalf("updatedZero.DefaultVolume = %v, want 85", updatedZero.DefaultVolume)
	}
	if updatedZero.EmptyChannelGraceMs == nil || *updatedZero.EmptyChannelGraceMs != 0 {
		t.Fatalf("updatedZero.EmptyChannelGraceMs = %v, want 0", updatedZero.EmptyChannelGraceMs)
	}

	// Clearing to nil preserves DefaultVolume.
	cleared, err := s.SetEmptyChannelGraceMs(ctx, "2002", nil)
	if err != nil {
		t.Fatalf("SetEmptyChannelGraceMs(nil) error: %v", err)
	}
	if cleared.DefaultVolume == nil || *cleared.DefaultVolume != 85 || cleared.EmptyChannelGraceMs != nil {
		t.Fatalf("cleared = %+v, want DefaultVolume=85, EmptyChannelGraceMs=nil", cleared)
	}

	got, err := s.GetGuildSettings(ctx, "2002")
	if err != nil {
		t.Fatalf("GetGuildSettings(2002) error: %v", err)
	}
	if got.DefaultVolume == nil || *got.DefaultVolume != 85 || got.EmptyChannelGraceMs != nil {
		t.Fatalf("got = %+v, want DefaultVolume=85, EmptyChannelGraceMs=nil", got)
	}

	// Validation & context cancellation.
	badGrace := int64(-1)
	if _, err := s.SetEmptyChannelGraceMs(ctx, "bad", &grace); !errors.Is(err, ErrInvalidGuildID) {
		t.Fatalf("invalid guild err = %v, want ErrInvalidGuildID", err)
	}
	if _, err := s.SetEmptyChannelGraceMs(ctx, "2002", &badGrace); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative grace err = %v, want ErrInvalidConfig", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.SetEmptyChannelGraceMs(cctx, "2002", &grace); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	// Closed store.
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if _, err := s.SetEmptyChannelGraceMs(ctx, "2002", &grace); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("after Close err = %v, want ErrStoreClosed", err)
	}
}

func TestSetEmptyChannelGraceMsConcurrency(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "grace_concurrent.db")
	s, err := Open(context.Background(), Options{
		DBPath:      dbPath,
		BusyTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	defer func() { _ = s.Close() }()

	vol := 90
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:       "3003",
		DefaultVolume: &vol,
	}); err != nil {
		t.Fatalf("seed UpsertGuildSettings error: %v", err)
	}

	const workers = 8
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := range 5 {
				g := int64((n*10 + j) * 1000)
				res, err := s.SetEmptyChannelGraceMs(context.Background(), "3003", &g)
				if err != nil {
					t.Errorf("SetEmptyChannelGraceMs error: %v", err)
					return
				}
				if res.DefaultVolume == nil || *res.DefaultVolume != 90 {
					t.Errorf("DefaultVolume lost during concurrent update: %v", res.DefaultVolume)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestMediaTracksCRUDAndReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "media_tracks.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}

	ctx := context.Background()
	now := time.Now().UTC()
	initial := []MediaTrackRecord{
		{
			RelPath:     "Daft Punk/Homework/07 Around the World.flac",
			Filename:    "07 Around the World",
			Title:       "Around the World",
			Artist:      "Daft Punk",
			AlbumArtist: "Daft Punk",
			Album:       "Homework",
			TrackNumber: 7,
			DiscNumber:  1,
			DurationMs:  429000,
			SizeBytes:   123456,
			ModTimeNs:   1000,
			IndexedAt:   now,
		},
		{
			RelPath:   "Ambient/Track.mp3",
			Filename:  "Track",
			Title:     "Track",
			SizeBytes: 5000,
			ModTimeNs: 2000,
			IndexedAt: now,
		},
	}
	if err := s.SyncMediaTracks(ctx, initial); err != nil {
		t.Fatalf("SyncMediaTracks(initial) error: %v", err)
	}

	// Reject absolute or escaping paths without modifying existing catalogue.
	if err := s.SyncMediaTracks(ctx, []MediaTrackRecord{{RelPath: "/etc/passwd"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("absolute RelPath err = %v, want ErrInvalidConfig", err)
	}
	if err := s.SyncMediaTracks(ctx, []MediaTrackRecord{{RelPath: "../secret.mp3"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("escaping RelPath err = %v, want ErrInvalidConfig", err)
	}

	list, err := s.ListMediaTracks(ctx)
	if err != nil || len(list) != 2 {
		t.Fatalf("ListMediaTracks() = (%d, %v), want (2, nil)", len(list), err)
	}

	// Reconcile: update one, drop one.
	if err := s.SyncMediaTracks(ctx, []MediaTrackRecord{
		{
			RelPath:     "Daft Punk/Homework/07 Around the World.flac",
			Filename:    "07 Around the World",
			Title:       "Around the World",
			Artist:      "Daft Punk feat. Guest",
			AlbumArtist: "Daft Punk",
			Album:       "Homework",
			TrackNumber: 7,
			DiscNumber:  2,
			DurationMs:  430000,
			SizeBytes:   123456,
			ModTimeNs:   1001,
			IndexedAt:   now,
		},
	}); err != nil {
		t.Fatalf("SyncMediaTracks(reconcile) error: %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if _, err := s.ListMediaTracks(ctx); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("ListMediaTracks after Close = %v, want ErrStoreClosed", err)
	}

	// Reopen and verify persistence across restart.
	s2, err := Open(ctx, Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("reopen Open() error: %v", err)
	}
	defer func() { _ = s2.Close() }()

	reloaded, err := s2.ListMediaTracks(ctx)
	if err != nil || len(reloaded) != 1 {
		t.Fatalf("reloaded = (%+v, %v), want 1 entry", reloaded, err)
	}
	if reloaded[0].ID <= 0 || reloaded[0].DurationMs != 430000 || reloaded[0].Artist != "Daft Punk feat. Guest" ||
		reloaded[0].AlbumArtist != "Daft Punk" || reloaded[0].TrackNumber != 7 || reloaded[0].DiscNumber != 2 {
		t.Fatalf("reloaded[0] = %+v, unexpected fields", reloaded[0])
	}

	if err := s2.DeleteMediaTrack(ctx, "Daft Punk/Homework/07 Around the World.flac"); err != nil {
		t.Fatalf("DeleteMediaTrack() error: %v", err)
	}
	afterDel, err := s2.ListMediaTracks(ctx)
	if err != nil || len(afterDel) != 0 {
		t.Fatalf("afterDel = (%d, %v), want (0, nil)", len(afterDel), err)
	}
}

func TestStoreUpsertMediaTracksPreservesExistingRows(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "upsert.db")
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	if err := s.SyncMediaTracks(ctx, []MediaTrackRecord{
		{
			RelPath:   "Artist/Album/01 One.mp3",
			Filename:  "01 One",
			Title:     "One",
			Artist:    "Artist",
			SizeBytes: 100,
			ModTimeNs: 10,
		},
		{
			RelPath:   "Artist/Album/02 Two.mp3",
			Filename:  "02 Two",
			Title:     "Two",
			Artist:    "Artist",
			SizeBytes: 200,
			ModTimeNs: 20,
		},
	}); err != nil {
		t.Fatalf("SyncMediaTracks() error: %v", err)
	}

	// Upsert updates 02 Two and adds 03 Three without removing 01 One.
	if err := s.UpsertMediaTracks(ctx, []MediaTrackRecord{
		{
			RelPath:     "Artist/Album/02 Two.mp3",
			Filename:    "02 Two",
			Title:       "Two Updated",
			Artist:      "Artist",
			AlbumArtist: "Album Artist",
			TrackNumber: 2,
			DiscNumber:  1,
			SizeBytes:   250,
			ModTimeNs:   25,
		},
		{
			RelPath:   "Artist/Album/03 Three.mp3",
			Filename:  "03 Three",
			Title:     "Three",
			Artist:    "Artist",
			SizeBytes: 300,
			ModTimeNs: 30,
		},
	}); err != nil {
		t.Fatalf("UpsertMediaTracks() error: %v", err)
	}

	if err := s.UpsertMediaTracks(ctx, []MediaTrackRecord{{RelPath: "../escape.mp3"}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("UpsertMediaTracks(invalid path) = %v, want ErrInvalidConfig", err)
	}

	got, err := s.ListMediaTracks(ctx)
	if err != nil {
		t.Fatalf("ListMediaTracks() error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len(ListMediaTracks) = %d, want 3", len(got))
	}
	byPath := make(map[string]MediaTrackRecord, len(got))
	for _, r := range got {
		byPath[r.RelPath] = r
	}
	if byPath["Artist/Album/01 One.mp3"].Title != "One" {
		t.Fatalf("existing row 01 One was not preserved: %+v", byPath["Artist/Album/01 One.mp3"])
	}
	if byPath["Artist/Album/02 Two.mp3"].Title != "Two Updated" || byPath["Artist/Album/02 Two.mp3"].TrackNumber != 2 {
		t.Fatalf("updated row 02 Two = %+v", byPath["Artist/Album/02 Two.mp3"])
	}
	if byPath["Artist/Album/03 Three.mp3"].Title != "Three" {
		t.Fatalf("inserted row 03 Three = %+v", byPath["Artist/Album/03 Three.mp3"])
	}
}

func TestMigrationV2ToV3PreservesMediaTracksAndResetsModTime(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v2_upgrade.db")
	// Open a DB and manually simulate a v2-only schema with a seeded row.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open error: %v", err)
	}
	for _, stmt := range []string{
		createMigrationsTableSQL,
		schemaMigrations[0].sql,
		schemaMigrations[1].sql,
		`INSERT INTO schema_migrations (version, name, applied_at) VALUES (1, '0001_foundation', '2026-01-01T00:00:00Z');`,
		`INSERT INTO schema_migrations (version, name, applied_at) VALUES (2, '0002_media_tracks', '2026-01-01T00:00:00Z');`,
		`INSERT INTO media_tracks (rel_path, filename, title, artist, album, duration_ms, size_bytes, mod_time_ns, indexed_at)
		 VALUES ('Artist/Album/03 - Track.mp3', '03 - Track', 'Track', 'Artist', 'Album', 120000, 4096, 999999999, '2026-01-01T00:00:00Z');`,
	} {
		if _, err := rawDB.Exec(stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed v2 SQL %q failed: %v", stmt, err)
		}
	}
	_ = rawDB.Close()

	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open(v2->v3) error: %v", err)
	}
	defer func() { _ = s.Close() }()

	ver, err := s.SchemaVersion(context.Background())
	if err != nil || ver != 3 {
		t.Fatalf("SchemaVersion = (%d, %v), want (3, nil)", ver, err)
	}
	rows, err := s.ListMediaTracks(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("ListMediaTracks after v2->v3 = (%+v, %v), want 1 preserved row", rows, err)
	}
	if rows[0].RelPath != "Artist/Album/03 - Track.mp3" || rows[0].ModTimeNs != 0 || rows[0].TrackNumber != 0 || rows[0].DiscNumber != 0 || rows[0].AlbumArtist != "" {
		t.Fatalf("migrated row = %+v, want ModTimeNs=0 and zeroed new columns", rows[0])
	}
}
