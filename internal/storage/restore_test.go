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
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func createBackupFixture(t *testing.T, guildID string, vol int) string {
	t.Helper()
	srcDB := filepath.Join(t.TempDir(), "src.db")
	s, err := Open(context.Background(), Options{DBPath: srcDB})
	if err != nil {
		t.Fatalf("Open(srcDB) failed: %v", err)
	}
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:       guildID,
		DefaultVolume: &vol,
	}); err != nil {
		_ = s.Close()
		t.Fatalf("UpsertGuildSettings failed: %v", err)
	}
	backupDir := filepath.Join(t.TempDir(), "backups")
	res, err := s.Backup(context.Background(), backupDir)
	_ = s.Close()
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}
	return res.Path
}

func seedOriginalDB(t *testing.T, dbPath, guildID string, vol int) {
	t.Helper()
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", dbPath, err)
	}
	if _, err := s.UpsertGuildSettings(context.Background(), GuildSettings{
		GuildID:       guildID,
		DefaultVolume: &vol,
	}); err != nil {
		_ = s.Close()
		t.Fatalf("UpsertGuildSettings failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close(%q) failed: %v", dbPath, err)
	}
}

func assertGuildVolume(t *testing.T, dbPath, guildID string, wantVol int) {
	t.Helper()
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", dbPath, err)
	}
	defer func() { _ = s.Close() }()
	got, err := s.GetGuildSettings(context.Background(), guildID)
	if err != nil {
		t.Fatalf("GetGuildSettings(%q) failed: %v", guildID, err)
	}
	if got.DefaultVolume == nil || *got.DefaultVolume != wantVol {
		t.Fatalf("guild %q volume = %v, want %d", guildID, got.DefaultVolume, wantVol)
	}
}

func TestRestoreSuccessLockedRejectionAndInvalidBackups(t *testing.T) {
	backupPath := createBackupFixture(t, "111", 88)
	dbPath := filepath.Join(t.TempDir(), "live", "cadence.db")

	// Restore onto fresh DB (had_original == false).
	res, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath})
	if err != nil {
		t.Fatalf("Restore(fresh) failed: %v", err)
	}
	if res.RecoveredInterrupted || res.SchemaVersion != 1 {
		t.Fatalf("RestoreResult = %+v", res)
	}
	assertGuildVolume(t, dbPath, "111", 88)

	// Restore rejected while Store holds dbLock.
	s, err := Open(context.Background(), Options{DBPath: dbPath})
	if err != nil {
		t.Fatalf("Open(dbPath) failed: %v", err)
	}
	if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}); !errors.Is(err, ErrDatabaseLocked) {
		t.Fatalf("Restore while Store open = %v, want ErrDatabaseLocked", err)
	}
	_ = s.Close()

	// Reject corrupt backup without modifying active DB.
	corrupt := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(corrupt, []byte("not a sqlite database"), 0o600); err != nil {
		t.Fatalf("WriteFile(corrupt) failed: %v", err)
	}
	if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: corrupt}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("Restore(corrupt) = %v, want ErrInvalidBackup", err)
	}
	assertGuildVolume(t, dbPath, "111", 88)

	// Reject future schema version backup without modifying active DB.
	futureBackup := createBackupFixture(t, "333", 50)
	fs, err := Open(context.Background(), Options{DBPath: futureBackup})
	if err != nil {
		t.Fatalf("Open(futureBackup) failed: %v", err)
	}
	if err := fs.WithImmediateTx(context.Background(), func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO schema_migrations (version, name, applied_at) VALUES (99, '0099_future', '2026-01-01T00:00:00Z');")
		return err
	}); err != nil {
		t.Fatalf("insert future schema failed: %v", err)
	}
	_ = fs.Close()

	if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: futureBackup}); !errors.Is(err, ErrIncompatibleSchema) {
		t.Fatalf("Restore(future) = %v, want ErrIncompatibleSchema", err)
	}
	assertGuildVolume(t, dbPath, "111", 88)
}

func TestRestorePostCloseWALClassificationAndCloseError(t *testing.T) {
	backupPath := createBackupFixture(t, "111", 88)
	closeBoom := errors.New("simulated db close error")

	t.Run("CloseErrorAbortsBeforeTouchingOriginalDB", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "db.sqlite")
		seedOriginalDB(t, dbPath, "99", 42)

		_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &restoreHooks{
			closeOriginalDB: func(db *sql.DB) error {
				_ = db.Close()
				return closeBoom
			},
		})
		if !errors.Is(err, closeBoom) {
			t.Fatalf("Restore(closeBoom) = %v, want closeBoom", err)
		}
		assertGuildVolume(t, dbPath, "99", 42)
		if err := ensureNoUnresolvedRestore(dbPath); err != nil {
			t.Fatalf("unexpected unresolved artifacts: %v", err)
		}
	})

	t.Run("WALMutatedAndDisappearingDuringCopyFailsClosed", func(t *testing.T) {
		for _, mode := range []string{"mutate", "remove"} {
			t.Run(mode, func(t *testing.T) {
				dbPath := filepath.Join(t.TempDir(), "db.sqlite")
				seedOriginalDB(t, dbPath, "99", 42)
				walBytes := []byte("corrupt-non-empty-wal-data-0123456789")

				_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &restoreHooks{
					closeOriginalDB: func(db *sql.DB) error {
						if err := db.Close(); err != nil {
							return err
						}
						return os.WriteFile(dbPath+"-wal", walBytes, 0o600)
					},
					afterOriginalWALTempSync: func() error {
						if mode == "mutate" {
							return os.WriteFile(dbPath+"-wal", []byte("mutated-wal-bytes"), 0o600)
						}
						return os.Remove(dbPath + "-wal")
					},
				})
				if !errors.Is(err, ErrInterruptedRestore) {
					t.Fatalf("Restore(%s) = %v, want ErrInterruptedRestore", mode, err)
				}
				if _, statErr := os.Stat(dbPath); statErr != nil {
					t.Fatalf("expected original dbPath intact: %v", statErr)
				}
				if _, statErr := os.Stat(dbPath + ".pre-restore.bak"); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("expected no pre-restore.bak created, got err=%v", statErr)
				}
			})
		}
	})

	t.Run("NonEmptyPostCloseWALTriggersRollbackBlockedOnVerifyFailure", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "db.sqlite")
		seedOriginalDB(t, dbPath, "99", 42)
		walBytes := []byte("corrupt-uncheckpointable-wal-payload-1234567890")

		verifyBoom := errors.New("candidate verify failed")
		_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &restoreHooks{
			closeOriginalDB: func(db *sql.DB) error {
				if err := db.Close(); err != nil {
					return err
				}
				return os.WriteFile(dbPath+"-wal", walBytes, 0o600)
			},
			verifyCandidate: func(context.Context, restorePaths, *dbLock, time.Duration) error {
				return verifyBoom
			},
		})
		if !errors.Is(err, ErrRestoreRollbackFailed) {
			t.Fatalf("Restore = %v, want ErrRestoreRollbackFailed", err)
		}

		// Recovery artifacts and manifest must be preserved; Store.Open and repeated Restore must refuse.
		p := makeRestorePaths(dbPath)
		gotWAL, err := os.ReadFile(p.preRestoreBakWAL)
		if err != nil || !bytes.Equal(gotWAL, walBytes) {
			t.Fatalf("preserved WAL = (%q, %v), want %q", gotWAL, err, walBytes)
		}
		if _, err := os.Stat(p.preRestoreBak); err != nil {
			t.Fatalf("expected %q preserved: %v", p.preRestoreBak, err)
		}
		if _, err := Open(context.Background(), Options{DBPath: dbPath}); !errors.Is(err, ErrInterruptedRestore) {
			t.Fatalf("Open during rollback_blocked = %v, want ErrInterruptedRestore", err)
		}
		if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}); !errors.Is(err, ErrRestoreRollbackFailed) {
			t.Fatalf("repeated Restore during rollback_blocked = %v, want ErrRestoreRollbackFailed", err)
		}
	})
}

func TestRestoreFaultInjectionConvergenceAndLockRetention(t *testing.T) {
	backupPath := createBackupFixture(t, "111", 88)
	crashErr := errors.New("simulated crash")

	hookSetters := []struct {
		name string
		set  func(*restoreHooks, func() error)
	}{
		{"afterManifestStaging", func(h *restoreHooks, fn func() error) { h.afterManifestStaging = fn }},
		{"afterCandidateStage", func(h *restoreHooks, fn func() error) { h.afterCandidateStage = fn }},
		{"afterManifestPreservingOriginal", func(h *restoreHooks, fn func() error) { h.afterManifestPreservingOriginal = fn }},
		{"afterOriginalDBPreserve", func(h *restoreHooks, fn func() error) { h.afterOriginalDBPreserve = fn }},
		{"afterOriginalSidecarRemove", func(h *restoreHooks, fn func() error) { h.afterOriginalSidecarRemove = fn }},
		{"afterManifestPublishingCandidate", func(h *restoreHooks, fn func() error) { h.afterManifestPublishingCandidate = fn }},
		{"afterPublishCandidate", func(h *restoreHooks, fn func() error) { h.afterPublishCandidate = fn }},
		{"afterManifestVerifying", func(h *restoreHooks, fn func() error) { h.afterManifestVerifying = fn }},
		{"afterVerifyReopen", func(h *restoreHooks, fn func() error) { h.afterVerifyReopen = fn }},
		{"afterManifestCleanup", func(h *restoreHooks, fn func() error) { h.afterManifestCleanup = fn }},
		{"afterCleanupArtifacts", func(h *restoreHooks, fn func() error) { h.afterCleanupArtifacts = fn }},
	}

	for _, hadOriginal := range []bool{false, true} {
		for _, tc := range hookSetters {
			if !hadOriginal && (tc.name == "afterManifestPreservingOriginal" || tc.name == "afterOriginalDBPreserve" || tc.name == "afterOriginalSidecarRemove") {
				continue
			}
			t.Run(tc.name, func(t *testing.T) {
				dbPath := filepath.Join(t.TempDir(), "cadence.db")
				if hadOriginal {
					seedOriginalDB(t, dbPath, "99", 42)
				}

				var h restoreHooks
				tc.set(&h, func() error { return crashErr })
				_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &h)
				if !errors.Is(err, crashErr) {
					t.Fatalf("Restore(%s) = %v, want crashErr", tc.name, err)
				}

				// Normal Store.Open must refuse while manifest exists.
				if tc.name != "afterCleanupArtifacts" {
					if _, err := Open(context.Background(), Options{DBPath: dbPath}); !errors.Is(err, ErrInterruptedRestore) {
						t.Fatalf("Open after crash at %s = %v, want ErrInterruptedRestore", tc.name, err)
					}
				}

				// Re-running Restore must converge cleanly to the restored DB.
				res, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath})
				if err != nil {
					t.Fatalf("recovery Restore after %s failed: %v", tc.name, err)
				}
				if tc.name != "afterCleanupArtifacts" && !res.RecoveredInterrupted {
					t.Fatalf("expected RecoveredInterrupted=true after crash at %s", tc.name)
				}
				assertGuildVolume(t, dbPath, "111", 88)
			})
		}
	}

	// Verify lock remains held through afterFinalSync.
	dbPath := filepath.Join(t.TempDir(), "locked-sync.db")
	seedOriginalDB(t, dbPath, "99", 42)
	_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &restoreHooks{
		afterFinalSync: func() error {
			if _, openErr := Open(context.Background(), Options{DBPath: dbPath}); !errors.Is(openErr, ErrDatabaseLocked) {
				t.Fatalf("Open during afterFinalSync = %v, want ErrDatabaseLocked", openErr)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Restore with lock check failed: %v", err)
	}
}

func TestRestoreRollbackFaultInjectionAndRollingBackWALCases(t *testing.T) {
	backupPath := createBackupFixture(t, "111", 88)
	crashErr := errors.New("simulated rollback crash")
	verifyBoom := errors.New("verify boom")

	for _, hookName := range []string{"afterManifestRollingBack", "afterRollbackDiscardMove", "afterRollbackSidecarClear", "afterRollbackDBPublish", "afterRollbackValidate"} {
		t.Run(hookName, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "cadence.db")
			seedOriginalDB(t, dbPath, "99", 42)

			h := restoreHooks{
				verifyCandidate: func(ctx context.Context, p restorePaths, lock *dbLock, busy time.Duration) error {
					// Fail candidate verification, allow rollback verification if called directly.
					mRaw, _ := os.ReadFile(p.manifest)
					var m restoreManifest
					_ = json.Unmarshal(mRaw, &m)
					if m.State == restoreStateRollingBack {
						return nil
					}
					return verifyBoom
				},
			}
			switch hookName {
			case "afterManifestRollingBack":
				h.afterManifestRollingBack = func() error { return crashErr }
			case "afterRollbackDiscardMove":
				h.afterRollbackDiscardMove = func() error { return crashErr }
			case "afterRollbackSidecarClear":
				h.afterRollbackSidecarClear = func() error { return crashErr }
			case "afterRollbackDBPublish":
				h.afterRollbackDBPublish = func() error { return crashErr }
			case "afterRollbackValidate":
				h.afterRollbackValidate = func() error { return crashErr }
			}

			_, err := restoreWithHooks(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}, &h)
			if err == nil {
				t.Fatalf("expected rollback crash error at %s", hookName)
			}

			// Recovery converges to restored backup (recovering original first, then applying backupPath).
			if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}); err != nil {
				t.Fatalf("recovery Restore after %s failed: %v", hookName, err)
			}
			assertGuildVolume(t, dbPath, "111", 88)
		})
	}

	// rolling_back case (c): DBPath present, preRestoreBak absent, rollbackDiscardTmp present, non-empty DBPath-wal -> fail closed!
	t.Run("RollingBackCaseCNonEmptyWALFailsClosed", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "cadence.db")
		seedOriginalDB(t, dbPath, "99", 42)
		p := makeRestorePaths(dbPath)
		_ = os.WriteFile(p.rollbackDiscardTmp, []byte("discard"), 0o600)
		_ = os.WriteFile(p.dbWAL, []byte("unexpected-non-empty-wal"), 0o600)
		_ = writeManifest(p.manifest, restoreManifest{
			SchemaVersion:   1,
			State:           restoreStateRollingBack,
			HadOriginal:     true,
			OriginalHealthy: true,
			HasWALBackup:    false,
		})
		if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}); !errors.Is(err, ErrInterruptedRestore) {
			t.Fatalf("Restore(rolling_back non-empty wal) = %v, want ErrInterruptedRestore", err)
		}
	})
}

func TestRestoreManifestInvariantRejections(t *testing.T) {
	backupPath := createBackupFixture(t, "111", 88)

	badManifests := []struct {
		name string
		raw  string
	}{
		{"MalformedJSON", "{bad"},
		{"UnsupportedVersion", `{"schema_version":99,"state":"staging"}`},
		{"UnknownState", `{"schema_version":1,"state":"bogus"}`},
		{"NoOriginalWithHealthy", `{"schema_version":1,"state":"staging","had_original":false,"original_healthy":true}`},
		{"NoOriginalWithWAL", `{"schema_version":1,"state":"staging","had_original":false,"has_wal_backup":true}`},
		{"WALBackupWithHealthy", `{"schema_version":1,"state":"verifying","had_original":true,"original_healthy":true,"has_wal_backup":true}`},
		{"RollingBackWithWALBackup", `{"schema_version":1,"state":"rolling_back","had_original":true,"original_healthy":false,"has_wal_backup":true}`},
		{"MissingPreservedWAL", `{"schema_version":1,"state":"verifying","had_original":true,"original_healthy":false,"has_wal_backup":true}`},
	}

	for _, tc := range badManifests {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "cadence.db")
			if err := os.WriteFile(dbPath+".restore-state.json", []byte(tc.raw), 0o600); err != nil {
				t.Fatalf("WriteFile(manifest) failed: %v", err)
			}
			if _, err := Restore(context.Background(), RestoreOptions{DBPath: dbPath, BackupPath: backupPath}); !errors.Is(err, ErrInterruptedRestore) {
				t.Fatalf("Restore(%s) = %v, want ErrInterruptedRestore", tc.name, err)
			}
		})
	}
}
