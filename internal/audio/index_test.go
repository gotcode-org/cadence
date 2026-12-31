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

package audio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memCatalogueStore struct {
	mu          sync.Mutex
	entries     map[string]MediaCatalogueEntry
	listErr     error
	syncErr     error
	upsertErr   error
	deleteErr   error
	syncCalls   int
	upsertCalls int
	onList      func(ctx context.Context)
	onSync      func(ctx context.Context)
	onUpsert    func(ctx context.Context, entries []MediaCatalogueEntry)
}

func newMemCatalogueStore() *memCatalogueStore {
	return &memCatalogueStore{
		entries: make(map[string]MediaCatalogueEntry),
	}
}

func (m *memCatalogueStore) ListMediaTracks(ctx context.Context) ([]MediaCatalogueEntry, error) {
	m.mu.Lock()
	hook := m.onList
	m.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return nil, m.listErr
	}
	out := make([]MediaCatalogueEntry, 0, len(m.entries))
	for _, e := range m.entries {
		out = append(out, e)
	}
	return out, nil
}

func (m *memCatalogueStore) SyncMediaTracks(ctx context.Context, entries []MediaCatalogueEntry) error {
	m.mu.Lock()
	hook := m.onSync
	m.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncCalls++
	if m.syncErr != nil {
		return m.syncErr
	}
	next := make(map[string]MediaCatalogueEntry, len(entries))
	for _, e := range entries {
		next[e.RelPath] = e
	}
	m.entries = next
	return nil
}

func (m *memCatalogueStore) SyncCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncCalls
}

func (m *memCatalogueStore) UpsertMediaTracks(ctx context.Context, entries []MediaCatalogueEntry) error {
	m.mu.Lock()
	hook := m.onUpsert
	m.mu.Unlock()
	if hook != nil {
		hook(ctx, entries)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upsertCalls++
	if m.upsertErr != nil {
		return m.upsertErr
	}
	for _, e := range entries {
		m.entries[e.RelPath] = e
	}
	return nil
}

func (m *memCatalogueStore) UpsertCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.upsertCalls
}

func (m *memCatalogueStore) DeleteMediaTrack(_ context.Context, relPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deleteErr != nil {
		return m.deleteErr
	}
	delete(m.entries, relPath)
	return nil
}

func TestMediaIndexDiscoverySymlinksLimitsAndPersistence(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	// Valid nested audio files + unsupported file.
	sub := filepath.Join(root, "Daft Punk", "Homework")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	validFile := filepath.Join(sub, "07 - Around the World.flac")
	if err := os.WriteFile(validFile, []byte("audio-bytes"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sub, "cover.jpg"), []byte("img"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	// Escaping file symlink and directory symlink.
	outsideFile := filepath.Join(outside, "secret.mp3")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatalf("WriteFile outside error: %v", err)
	}
	_ = os.Symlink(outsideFile, filepath.Join(root, "escape.mp3"))
	_ = os.Symlink(outside, filepath.Join(root, "escape_dir"))

	cat := newMemCatalogueStore()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		Catalogue:    cat,
		DisableProbe: true,
	})

	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}

	list, _ := cat.ListMediaTracks(context.Background())
	if len(list) != 1 || list[0].RelPath != "Daft Punk/Homework/07 - Around the World.flac" {
		t.Fatalf("catalogue = %+v, want only valid nested flac", list)
	}

	// MaxEntries & MaxDepth bounds.
	deep := filepath.Join(root, "a", "b", "c", "deep.mp3")
	if err := os.MkdirAll(filepath.Dir(deep), 0o750); err != nil {
		t.Fatalf("MkdirAll deep error: %v", err)
	}
	if err := os.WriteFile(deep, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile deep error: %v", err)
	}
	bounded := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		MaxDepth:     2,
		DisableProbe: true,
	})
	if err := bounded.Refresh(context.Background()); err != nil {
		t.Fatalf("bounded Refresh() error: %v", err)
	}
	if len(bounded.entries) != 0 {
		t.Fatalf("MaxDepth=2 indexed %d entries, want 0", len(bounded.entries))
	}

	// Failed scan preserves existing catalogue.
	idxBad := NewMediaIndex(MediaIndexOptions{
		RootDir:      filepath.Join(root, "missing-dir"),
		Catalogue:    cat,
		DisableProbe: true,
	})
	if err := idxBad.Refresh(context.Background()); err == nil {
		t.Fatal("expected error scanning missing root")
	}
	stillThere, _ := cat.ListMediaTracks(context.Background())
	if len(stillThere) != 1 {
		t.Fatalf("failed scan corrupted existing catalogue: %+v", stillThere)
	}
}

func TestMediaIndexIncrementalReuseAndMissingFFprobeFallback(t *testing.T) {
	root := t.TempDir()
	track := filepath.Join(root, "homework.mp3")
	if err := os.WriteFile(track, []byte("data"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	cat := newMemCatalogueStore()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:   root,
		Catalogue: cat,
		ProbeOpts: ProbeOptions{
			FFprobePath: filepath.Join(root, "nonexistent-ffprobe"),
		},
	})
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}
	if len(idx.entries) != 1 || idx.entries[0].Metadata.Title != "homework.mp3" {
		t.Fatalf("fallback metadata = %+v", idx.entries)
	}

	// Pre-populate richer metadata in catalogue matching Size/ModTimeNs and verify reuse.
	st, _ := os.Stat(track)
	_ = cat.SyncMediaTracks(context.Background(), []MediaCatalogueEntry{{
		RelPath:  "homework.mp3",
		Filename: "homework",
		Metadata: TrackMetadata{
			Title:    "Homework",
			Artist:   "Daft Punk",
			Album:    "Homework",
			Provider: "local",
		},
		Size:      st.Size(),
		ModTimeNs: st.ModTime().UTC().UnixNano(),
	}})

	idx2 := NewMediaIndex(MediaIndexOptions{
		RootDir:   root,
		Catalogue: cat,
		ProbeOpts: ProbeOptions{FFprobePath: filepath.Join(root, "nonexistent-ffprobe")},
	})
	if err := idx2.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() reuse error: %v", err)
	}
	if idx2.entries[0].Metadata.Artist != "Daft Punk" {
		t.Fatalf("expected reused Artist=Daft Punk, got %+v", idx2.entries[0].Metadata)
	}
}

func TestMediaIndexSearchMatchingThresholdsAndAmbiguity(t *testing.T) {
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      t.TempDir(),
		DisableProbe: true,
		RefreshTTL:   time.Hour,
	})
	idx.mu.Lock()
	idx.loaded = true
	idx.lastScan = time.Now()
	idx.entries = []MediaEntry{
		prepareMediaEntry(MediaEntry{
			RelPath:  "Daft Punk/Homework/07 - Around the World.flac",
			Filename: "07 - Around the World",
			Metadata: TrackMetadata{
				Title:    "Around the World",
				Artist:   "Daft Punk",
				Album:    "Homework",
				Provider: "local",
			},
		}),
		prepareMediaEntry(MediaEntry{
			RelPath:  "Daft Punk/Discovery/01 - One More Time.flac",
			Filename: "01 - One More Time",
			Metadata: TrackMetadata{
				Title:    "One More Time",
				Artist:   "Daft Punk",
				Album:    "Discovery",
				Provider: "local",
			},
		}),
		prepareMediaEntry(MediaEntry{
			RelPath:  "Boards of Canada/Roygbiv.mp3",
			Filename: "Roygbiv",
			Metadata: TrackMetadata{
				Title:    "Roygbiv",
				Artist:   "Boards of Canada",
				Album:    "Music Has the Right to Children",
				Provider: "local",
			},
		}),
	}
	idx.mu.Unlock()

	// Exact title match.
	res, err := idx.Search(context.Background(), "Around the World")
	if err != nil || res.Status != MatchFound || res.Match == nil || res.Match.RelPath != "Daft Punk/Homework/07 - Around the World.flac" {
		t.Fatalf("exact title search = (%+v, %v)", res, err)
	}

	// Fuzzy typo match.
	res, err = idx.Search(context.Background(), "arround the wrold")
	if err != nil || res.Status != MatchFound || res.Match == nil || res.Match.Metadata.Title != "Around the World" {
		t.Fatalf("fuzzy search = (%+v, %v)", res, err)
	}

	// Album match ("homework" uniquely matches Around the World).
	res, err = idx.Search(context.Background(), "homework")
	if err != nil || res.Status != MatchFound || res.Match == nil || res.Match.Metadata.Title != "Around the World" {
		t.Fatalf("album search = (%+v, %v)", res, err)
	}

	// Ambiguous artist match ("Daft Punk" ties equally across two tracks -> MatchAmbiguous, deterministic order).
	res, err = idx.Search(context.Background(), "Daft Punk")
	if err != nil || res.Status != MatchAmbiguous || len(res.Candidates) != 2 {
		t.Fatalf("ambiguous artist search = (%+v, %v), want MatchAmbiguous with 2 candidates", res, err)
	}
	if res.Candidates[0].Entry.Metadata.Title != "Around the World" || res.Candidates[1].Entry.Metadata.Title != "One More Time" {
		t.Fatalf("ambiguous deterministic order = %+v", res.Candidates)
	}

	// Below confidence threshold -> MatchNone.
	res, err = idx.Search(context.Background(), "completely unrelated symphony")
	if err != nil || res.Status != MatchNone {
		t.Fatalf("no-match search = (%+v, %v), want MatchNone", res, err)
	}

	// DeleteEntry removes from memory & catalogue.
	idx.DeleteEntry(context.Background(), "Boards of Canada/Roygbiv.mp3")
	res, err = idx.Search(context.Background(), "Roygbiv")
	if err != nil || res.Status != MatchNone {
		t.Fatalf("after DeleteEntry search = (%+v, %v), want MatchNone", res, err)
	}

	// Scan error with empty index returns error.
	badIdx := NewMediaIndex(MediaIndexOptions{RootDir: filepath.Join(t.TempDir(), "missing")})
	if _, err := badIdx.Search(context.Background(), "anything"); err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("expected scan error, got %v", err)
	}
}

func TestMediaIndexReprobesResetModTimeRows(t *testing.T) {
	root := t.TempDir()
	track := filepath.Join(root, "05 - Track.mp3")
	if err := os.WriteFile(track, []byte("audio"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	st, _ := os.Stat(track)

	cat := newMemCatalogueStore()
	_ = cat.SyncMediaTracks(context.Background(), []MediaCatalogueEntry{{
		RelPath:   "05 - Track.mp3",
		Filename:  "05 - Track",
		Metadata:  TrackMetadata{Title: "05 - Track.mp3", Provider: "local"},
		Size:      st.Size(),
		ModTimeNs: 0, // Reset by v3 migration to trigger re-probe.
	}})

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:   root,
		Catalogue: cat,
		ProbeOpts: ProbeOptions{FFprobePath: filepath.Join(root, "missing-ffprobe")},
	})
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}
	reloaded, _ := cat.ListMediaTracks(context.Background())
	if len(reloaded) != 1 || reloaded[0].ModTimeNs == 0 || reloaded[0].Metadata.TrackNumber != 5 {
		t.Fatalf("re-probed entry = %+v, want non-zero ModTimeNs and TrackNumber=5", reloaded)
	}
}

func TestMediaIndexStaleWhileRevalidateDirtyCheckAndShutdown(t *testing.T) {
	root := t.TempDir()
	f1 := filepath.Join(root, "alpha.mp3")
	if err := os.WriteFile(f1, []byte("a"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	st1, _ := os.Stat(f1)

	cat := newMemCatalogueStore()
	_ = cat.SyncMediaTracks(context.Background(), []MediaCatalogueEntry{{
		RelPath:   "alpha.mp3",
		Filename:  "alpha",
		Metadata:  TrackMetadata{Title: "Alpha Song", Artist: "Artist", AlbumArtist: "AlbumArtist", TrackNumber: 1, DiscNumber: 1, Provider: "local"},
		Size:      st1.Size(),
		ModTimeNs: st1.ModTime().UTC().UnixNano(),
	}})
	initialSyncs := cat.SyncCalls()
	initialUpserts := cat.UpsertCalls()

	// 1. Unchanged refresh must NOT call SyncMediaTracks or UpsertMediaTracks.
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		Catalogue:    cat,
		DisableProbe: true,
		RefreshTTL:   time.Millisecond,
	})
	defer func() { _ = idx.Close(context.Background()) }()

	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("unchanged Refresh() error: %v", err)
	}
	if cat.SyncCalls() != initialSyncs || cat.UpsertCalls() != initialUpserts {
		t.Fatalf("unchanged Refresh wrote catalogue (sync %d->%d, upsert %d->%d)",
			initialSyncs, cat.SyncCalls(), initialUpserts, cat.UpsertCalls())
	}

	// 2. Modified metadata (ModTimeNs changed) triggers UpsertMediaTracks.
	cat.mu.Lock()
	e := cat.entries["alpha.mp3"]
	e.Metadata.TrackNumber = 9
	e.Metadata.AlbumArtist = "Changed"
	e.ModTimeNs = 0
	cat.entries["alpha.mp3"] = e
	cat.mu.Unlock()

	idxMod := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		Catalogue:    cat,
		DisableProbe: true,
	})
	defer func() { _ = idxMod.Close(context.Background()) }()
	if err := idxMod.Refresh(context.Background()); err != nil {
		t.Fatalf("modified Refresh() error: %v", err)
	}
	if cat.UpsertCalls() != initialUpserts+1 {
		t.Fatalf("modified Refresh upsertCalls = %d, want %d", cat.UpsertCalls(), initialUpserts+1)
	}

	// 3. Stale-while-revalidate: Search does not block while background refresh is blocked,
	//    and concurrent Searches coalesce into a single background refresh.
	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	var syncStartedOnce sync.Once
	cat.mu.Lock()
	cat.onUpsert = func(ctx context.Context, _ []MediaCatalogueEntry) {
		syncStartedOnce.Do(func() { close(syncStarted) })
		select {
		case <-releaseSync:
		case <-ctx.Done():
		}
	}
	cat.mu.Unlock()

	// Add a new file so the background refresh is dirty and hits onSync.
	f2 := filepath.Join(root, "beta.mp3")
	if err := os.WriteFile(f2, []byte("b"), 0o600); err != nil {
		t.Fatalf("WriteFile(f2) error: %v", err)
	}
	idx.Invalidate()

	// Concurrent stale searches must return immediately with existing "Alpha Song" and coalesce refresh.
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := idx.Search(context.Background(), "Alpha Song")
			if err != nil || res.Status != MatchFound {
				t.Errorf("stale Search = (%+v, %v), want immediate MatchFound", res, err)
			}
		}()
	}
	wg.Wait()

	select {
	case <-syncStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("expected background refresh to start")
	}

	// While refresh is blocked, existing entries remain searchable immediately.
	res, err := idx.Search(context.Background(), "Alpha Song")
	if err != nil || res.Status != MatchFound {
		t.Fatalf("Search during blocked refresh = (%+v, %v)", res, err)
	}

	close(releaseSync)
	// Wait for background refresh to publish beta.mp3.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, _ := idx.Search(context.Background(), "beta")
		if r.Status == MatchFound {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r, _ := idx.Search(context.Background(), "beta"); r.Status != MatchFound {
		t.Fatalf("expected beta.mp3 to be published after background refresh, got %+v", r)
	}
	if cat.UpsertCalls() != initialUpserts+2 {
		t.Fatalf("coalesced concurrent refreshes caused %d upserts, want %d", cat.UpsertCalls()-(initialUpserts+1), 1)
	}

	// 4. Failed refresh preserves previous valid snapshot and can be retried.
	cat.mu.Lock()
	cat.onUpsert = nil
	cat.deleteErr = errors.New("db failure")
	cat.mu.Unlock()
	_ = os.Remove(f2)
	idx.Invalidate()
	if err := idx.Refresh(context.Background()); err == nil {
		t.Fatal("expected Refresh error when DeleteMediaTrack fails")
	}
	// Previous snapshot still contains beta.mp3 because Refresh failed.
	if r, _ := idx.Search(context.Background(), "beta"); r.Status != MatchFound {
		t.Fatalf("failed refresh must preserve previous snapshot, got %+v", r)
	}

	// Clear error and retry -> deleted file disappears.
	cat.mu.Lock()
	cat.deleteErr = nil
	cat.mu.Unlock()
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("retry Refresh() error: %v", err)
	}
	if r, _ := idx.Search(context.Background(), "beta"); r.Status != MatchNone {
		t.Fatalf("deleted beta.mp3 still present after retry: %+v", r)
	}

	// 5. Close cancels background refresh cleanly.
	blockedSync := make(chan struct{})
	var blockedOnce sync.Once
	cat.mu.Lock()
	cat.onUpsert = func(ctx context.Context, _ []MediaCatalogueEntry) {
		blockedOnce.Do(func() { close(blockedSync) })
		<-ctx.Done()
	}
	cat.mu.Unlock()
	_ = os.WriteFile(f2, []byte("b2"), 0o600)
	idx.TriggerRefresh()
	<-blockedSync

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := idx.Close(closeCtx); err != nil {
		t.Fatalf("Close() failed to cancel background refresh: %v", err)
	}
}

func TestMediaIndexBoundedConcurrentProbingAndIncrementalPersistence(t *testing.T) {
	root := t.TempDir()
	const fileCount = 10
	files := make([]string, fileCount)
	for i := 0; i < fileCount; i++ {
		p := filepath.Join(root, fmt.Sprintf("track_%02d.mp3", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("audio-%d", i)), 0o600); err != nil {
			t.Fatalf("WriteFile(%s) error: %v", p, err)
		}
		files[i] = p
	}

	var active atomic.Int32
	var maxObserved atomic.Int32
	var probeCalls atomic.Int32
	barrierCh := make(chan struct{})
	var barrierOnce sync.Once
	var entered atomic.Int32

	cmdFn := func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		cur := active.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		probeCalls.Add(1)
		// Wait until at least 4 workers are concurrently active before releasing,
		// proving concurrency > 1 and up to DefaultMediaProbeWorkers (4).
		if entered.Add(1) == DefaultMediaProbeWorkers {
			barrierOnce.Do(func() { close(barrierCh) })
		}
		select {
		case <-barrierCh:
		case <-ctx.Done():
		}
		active.Add(-1)

		target := args[len(args)-1]
		title := filepath.Base(target)
		payload := fmt.Sprintf(`{"format":{"duration":"12.5","tags":{"title":%q,"artist":"Pool Artist"}}}`, title)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "stdout")
		cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
		return cmd
	}

	cat := newMemCatalogueStore()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:          root,
		Catalogue:        cat,
		ProbeOpts:        ProbeOptions{cmdFn: cmdFn},
		PersistBatchSize: 3,
	})

	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}
	if got := maxObserved.Load(); got < 2 || got > DefaultMediaProbeWorkers {
		t.Fatalf("maxObserved concurrent probes = %d, want in [2, %d]", got, DefaultMediaProbeWorkers)
	}
	if got := probeCalls.Load(); got != fileCount {
		t.Fatalf("initial probeCalls = %d, want %d", got, fileCount)
	}
	if got := cat.UpsertCalls(); got < 4 {
		t.Fatalf("expected multiple incremental UpsertMediaTracks batches for 10 files (batch=3), got %d", got)
	}

	// Second refresh with unchanged files must skip all probes and skip Sync.
	probeCalls.Store(0)
	syncBefore := cat.SyncCalls()
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("second Refresh() error: %v", err)
	}
	if got := probeCalls.Load(); got != 0 {
		t.Fatalf("unchanged refresh probeCalls = %d, want 0", got)
	}
	if got := cat.SyncCalls(); got != syncBefore {
		t.Fatalf("unchanged refresh triggered SyncMediaTracks (%d -> %d)", syncBefore, got)
	}

	// Modify one file and delete one file: only the modified file is probed.
	if err := os.WriteFile(files[0], []byte("audio-0-updated"), 0o600); err != nil {
		t.Fatalf("WriteFile(modified) error: %v", err)
	}
	if err := os.Remove(files[fileCount-1]); err != nil {
		t.Fatalf("Remove(deleted) error: %v", err)
	}
	probeCalls.Store(0)
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("incremental Refresh() error: %v", err)
	}
	if got := probeCalls.Load(); got != 1 {
		t.Fatalf("modified+deleted refresh probeCalls = %d, want 1", got)
	}
	if res, _ := idx.Search(context.Background(), "track_09"); res.Status != MatchNone {
		t.Fatalf("deleted track_09 still searchable: %+v", res)
	}
}

func TestMediaIndexCorruptProbeSkippedAndRetriedAndPartialBatchSurvivesTimeout(t *testing.T) {
	root := t.TempDir()
	good1 := filepath.Join(root, "good1.mp3")
	good2 := filepath.Join(root, "good2.mp3")
	corrupt := filepath.Join(root, "corrupt.mp3")
	for _, p := range []string{good1, good2, corrupt} {
		if err := os.WriteFile(p, []byte("data"), 0o600); err != nil {
			t.Fatalf("WriteFile(%s) error: %v", p, err)
		}
	}

	var failCorrupt atomic.Bool
	failCorrupt.Store(true)
	var corruptProbes atomic.Int32

	cmdFn := func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		target := args[len(args)-1]
		if filepath.Base(target) == "corrupt.mp3" {
			corruptProbes.Add(1)
			if failCorrupt.Load() {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "fail")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1")
				return cmd
			}
		}
		payload := fmt.Sprintf(`{"format":{"duration":"10.0","tags":{"title":%q,"artist":"Tester"}}}`, filepath.Base(target))
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "stdout")
		cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
		return cmd
	}

	cat := newMemCatalogueStore()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:          root,
		Catalogue:        cat,
		ProbeWorkers:     2,
		PersistBatchSize: 1,
		ProbeOpts:        ProbeOptions{cmdFn: cmdFn},
	})

	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() with corrupt file returned unexpected error: %v", err)
	}
	// Valid files are indexed and searchable.
	if res, _ := idx.Search(context.Background(), "good1"); res.Status != MatchFound {
		t.Fatalf("good1 search = %+v, want MatchFound", res)
	}
	if res, _ := idx.Search(context.Background(), "corrupt"); res.Status != MatchNone {
		t.Fatalf("corrupt file should not be indexed on probe failure: %+v", res)
	}

	// Next refresh retries corrupt.mp3 without re-probing good files; once fixed, it is indexed.
	failCorrupt.Store(false)
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("retry Refresh() error: %v", err)
	}
	if corruptProbes.Load() != 2 {
		t.Fatalf("corruptProbes = %d, want 2 (retried)", corruptProbes.Load())
	}
	if res, _ := idx.Search(context.Background(), "corrupt"); res.Status != MatchFound {
		t.Fatalf("fixed corrupt file search = %+v, want MatchFound", res)
	}

	// Now test incremental persistence survival on scan timeout / cancellation:
	// Add two more files where slow.mp3 blocks until context is canceled, while fast.mp3 finishes and is persisted.
	fast := filepath.Join(root, "fast.mp3")
	slow := filepath.Join(root, "slow.mp3")
	_ = os.WriteFile(fast, []byte("fast"), 0o600)
	_ = os.WriteFile(slow, []byte("slow"), 0o600)

	fastDone := make(chan struct{})
	var fastOnce sync.Once
	var probeCountAfter atomic.Int32
	idx2 := NewMediaIndex(MediaIndexOptions{
		RootDir:          root,
		Catalogue:        cat,
		ProbeWorkers:     2,
		PersistBatchSize: 1,
		ProbeOpts: ProbeOptions{
			cmdFn: func(ctx context.Context, _ string, args ...string) *exec.Cmd {
				probeCountAfter.Add(1)
				base := filepath.Base(args[len(args)-1])
				if base == "slow.mp3" {
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "sleep")
					cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1")
					return cmd
				}
				if base == "fast.mp3" {
					defer fastOnce.Do(func() { close(fastDone) })
				}
				payload := fmt.Sprintf(`{"format":{"duration":"5.0","tags":{"title":%q,"artist":"Tester"}}}`, base)
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "stdout")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
				return cmd
			},
		},
	})

	scanCtx, cancelScan := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- idx2.Refresh(scanCtx)
	}()
	<-fastDone
	// Wait briefly until fast.mp3 is persisted in cat before canceling slow.mp3.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entries, _ := cat.ListMediaTracks(context.Background())
		found := false
		for _, e := range entries {
			if e.RelPath == "fast.mp3" {
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancelScan()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Refresh() = %v, want context.Canceled", err)
	}

	// On a subsequent index Start/Refresh, fast.mp3 was already persisted and is NOT re-probed.
	_ = os.Remove(slow)
	probeCountAfter.Store(0)
	if err := idx2.Refresh(context.Background()); err != nil {
		t.Fatalf("recovery Refresh() error: %v", err)
	}
	if got := probeCountAfter.Load(); got != 0 {
		t.Fatalf("recovery Refresh() re-probed %d files, want 0 (fast.mp3 survived timeout)", got)
	}
}

func TestMediaIndexCloseCancelsActiveProbeWorkers(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 4; i++ {
		p := filepath.Join(root, fmt.Sprintf("slow_%d.mp3", i))
		if err := os.WriteFile(p, []byte("slow"), 0o600); err != nil {
			t.Fatalf("WriteFile(%s) error: %v", p, err)
		}
	}

	started := make(chan struct{})
	var startOnce sync.Once
	var workersExited atomic.Int32
	var workersStarted atomic.Int32

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		ProbeWorkers: 4,
		ProbeOpts: ProbeOptions{
			cmdFn: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
				workersStarted.Add(1)
				startOnce.Do(func() { close(started) })
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "sleep")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1")
				return cmd
			},
		},
	})

	// Trigger background refresh and wait until workers start probing.
	idx.TriggerRefresh()
	<-started

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := idx.Close(closeCtx); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	_ = workersExited.Load()
	if workersStarted.Load() == 0 {
		t.Fatal("expected at least one worker to start before Close")
	}
}

func referenceLevenshteinSimilarity(a, b string) float64 {
	ra := []rune(a)
	rb := []rune(b)
	la := len(ra)
	lb := len(rb)
	if la == 0 && lb == 0 {
		return 1.0
	}
	if la == 0 || lb == 0 {
		return 0.0
	}
	dp := make([][]int, la+1)
	for i := range dp {
		dp[i] = make([]int, lb+1)
	}
	for i := 0; i <= la; i++ {
		dp[i][0] = i
	}
	for j := 0; j <= lb; j++ {
		dp[0][j] = j
	}
	for i := 1; i <= la; i++ {
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			m := dp[i-1][j] + 1
			if ins := dp[i][j-1] + 1; ins < m {
				m = ins
			}
			if sub := dp[i-1][j-1] + cost; sub < m {
				m = sub
			}
			if i > 1 && j > 1 && ra[i-1] == rb[j-2] && ra[i-2] == rb[j-1] {
				if trans := dp[i-2][j-2] + 1; trans < m {
					m = trans
				}
			}
			dp[i][j] = m
		}
	}
	dist := dp[la][lb]
	maxLen := la
	if lb > maxLen {
		maxLen = lb
	}
	return 1.0 - float64(dist)/float64(maxLen)
}

func referenceScoreField(normQuery string, queryTokens []string, field string) float64 {
	if field == normQuery {
		return 1.0
	}
	fieldTokens := strings.Fields(field)
	if len(fieldTokens) == 0 || len(queryTokens) == 0 {
		return 0
	}
	if containsOrderedTokenPhrase(fieldTokens, queryTokens) {
		return 0.90
	}
	var sum float64
	for _, qt := range queryTokens {
		bestTok := 0.0
		for _, ft := range fieldTokens {
			if qt == ft {
				bestTok = 1.0
				break
			}
			if len(qt) >= 3 && strings.Contains(ft, qt) {
				if 0.82 > bestTok {
					bestTok = 0.82
				}
				continue
			}
			sim := referenceLevenshteinSimilarity(qt, ft)
			if sim >= 0.75 && sim > bestTok {
				bestTok = sim
			}
		}
		sum += bestTok
	}
	coverage := sum / float64(len(queryTokens))
	if coverage < 0.55 {
		return 0
	}
	return 0.55 + ((coverage-0.55)/0.45)*0.30
}

func referenceSearch(entries []MediaEntry, query string) SearchResult {
	normQuery := normalizeSearchText(query)
	if normQuery == "" {
		return SearchResult{Status: MatchNone}
	}
	queryTokens := strings.Fields(normQuery)
	var matches []SearchCandidate
	for _, e := range entries {
		fields := []struct {
			text   string
			weight float64
		}{
			{e.normTitle, 1.00},
			{e.normArtistTitle, 1.00},
			{e.normFilename, 0.95},
			{e.normStemNoTrack, 0.95},
			{e.normArtist, 0.85},
			{e.normAlbum, 0.80},
			{e.normRelPath, 0.75},
		}
		best := 0.0
		for _, f := range fields {
			if f.text == "" {
				continue
			}
			if s := referenceScoreField(normQuery, queryTokens, f.text) * f.weight; s > best {
				best = s
			}
		}
		if best >= DefaultMinMatchScore {
			matches = append(matches, SearchCandidate{Entry: e, Score: best})
		}
	}
	if len(matches) == 0 {
		return SearchResult{Status: MatchNone}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Score != matches[j].Score {
			return matches[i].Score > matches[j].Score
		}
		ti := strings.ToLower(matches[i].Entry.Metadata.Title)
		tj := strings.ToLower(matches[j].Entry.Metadata.Title)
		if ti != tj {
			return ti < tj
		}
		return matches[i].Entry.RelPath < matches[j].Entry.RelPath
	})
	if len(matches) > 1 && matches[0].Score-matches[1].Score < DefaultAmbiguityDelta {
		limit := min(MaxAmbiguousCandidates, len(matches))
		return SearchResult{
			Status:     MatchAmbiguous,
			Score:      matches[0].Score,
			Candidates: matches[:limit],
		}
	}
	best := matches[0].Entry
	return SearchResult{
		Status: MatchFound,
		Match:  &best,
		Score:  matches[0].Score,
	}
}

func TestMediaIndexSearchEquivalenceWithReferenceAndConcurrency(t *testing.T) {
	// 1. Empty catalogue remains safe.
	emptyIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      t.TempDir(),
		DisableProbe: true,
		RefreshTTL:   time.Hour,
	})
	if res, err := emptyIdx.Search(context.Background(), "anything"); err != nil || res.Status != MatchNone {
		t.Fatalf("empty catalogue Search = (%+v, %v), want (MatchNone, nil)", res, err)
	}
	if res, err := emptyIdx.Search(context.Background(), "   "); err != nil || res.Status != MatchNone {
		t.Fatalf("empty query Search = (%+v, %v), want (MatchNone, nil)", res, err)
	}

	// 2. Equivalence across exact, partial, artist, album, ambiguous (>5 ties), fuzzy, unicode, and no-match.
	entries := []MediaEntry{
		prepareMediaEntry(MediaEntry{RelPath: "Daft Punk/Homework/07 - Around the World.flac", Filename: "07 - Around the World", Metadata: TrackMetadata{Title: "Around the World", Artist: "Daft Punk", Album: "Homework", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Midnight Echo/Neon Horizons/01 - Starlight Overdrive.mp3", Filename: "01 - Starlight Overdrive", Metadata: TrackMetadata{Title: "Starlight Overdrive", Artist: "Midnight Echo", Album: "Neon Horizons", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol3/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist C", Album: "Vol 3", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol1/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist A", Album: "Vol 1", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol2/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist B", Album: "Vol 2", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol6/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist F", Album: "Vol 6", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol4/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist D", Album: "Vol 4", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Shared/Vol5/01 - Shared Horizon.mp3", Filename: "01 - Shared Horizon", Metadata: TrackMetadata{Title: "Shared Horizon", Artist: "Artist E", Album: "Vol 5", Provider: "local"}}),
		prepareMediaEntry(MediaEntry{RelPath: "Sigur Ros/Agaetis/01 - Svefn-g-englar.flac", Filename: "01 - Svefn-g-englar", Metadata: TrackMetadata{Title: "Svefn-g-englar", Artist: "Sigur Rós", Album: "Ágætis byrjun", Provider: "local"}}),
	}

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      t.TempDir(),
		DisableProbe: true,
		RefreshTTL:   time.Hour,
	})
	idx.mu.Lock()
	idx.entries = entries
	idx.loaded = true
	idx.lastScan = time.Now()
	idx.mu.Unlock()

	queries := []string{
		"Around the World",
		"Starlight",
		"Daft Punk",
		"Neon Horizons",
		"Shared Horizon",
		"Arounf the Wrld",
		"Sigur Rós",
		"Ágætis",
		"nonexistent symphony xyzzy",
		"   ",
	}

	for _, q := range queries {
		want := referenceSearch(entries, q)
		got, err := idx.Search(context.Background(), q)
		if err != nil {
			t.Fatalf("Search(%q) error: %v", q, err)
		}
		if got.Status != want.Status {
			t.Fatalf("Search(%q) status = %v, want %v", q, got.Status, want.Status)
		}
		if math.Abs(got.Score-want.Score) > 1e-12 {
			t.Fatalf("Search(%q) score = %v, want %v", q, got.Score, want.Score)
		}
		if (got.Match == nil) != (want.Match == nil) {
			t.Fatalf("Search(%q) Match nil mismatch: got=%v want=%v", q, got.Match, want.Match)
		}
		if got.Match != nil && got.Match.RelPath != want.Match.RelPath {
			t.Fatalf("Search(%q) Match.RelPath = %q, want %q", q, got.Match.RelPath, want.Match.RelPath)
		}
		if len(got.Candidates) != len(want.Candidates) {
			t.Fatalf("Search(%q) len(Candidates) = %d, want %d", q, len(got.Candidates), len(want.Candidates))
		}
		for i := range want.Candidates {
			if got.Candidates[i].Entry.RelPath != want.Candidates[i].Entry.RelPath ||
				math.Abs(got.Candidates[i].Score-want.Candidates[i].Score) > 1e-12 {
				t.Fatalf("Search(%q) Candidate[%d] = (%q, %v), want (%q, %v)",
					q, i, got.Candidates[i].Entry.RelPath, got.Candidates[i].Score,
					want.Candidates[i].Entry.RelPath, want.Candidates[i].Score)
			}
		}
	}

	// 3. Concurrent Search + Refresh safety under -race.
	root := t.TempDir()
	_ = os.WriteFile(filepath.Join(root, "Around the World.mp3"), []byte("a"), 0o600)
	_ = os.WriteFile(filepath.Join(root, "Starlight Overdrive.mp3"), []byte("b"), 0o600)
	concIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		DisableProbe: true,
		RefreshTTL:   time.Millisecond,
	})
	defer func() { _ = concIdx.Close(context.Background()) }()
	if err := concIdx.Refresh(context.Background()); err != nil {
		t.Fatalf("concIdx.Refresh() error: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if id == 0 && i%5 == 0 {
					_ = concIdx.Refresh(context.Background())
				} else {
					res, err := concIdx.Search(context.Background(), "Around the World")
					if err != nil || res.Status != MatchFound {
						t.Errorf("concurrent Search = (%+v, %v), want MatchFound", res, err)
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

type capturedLogRecord struct {
	Level   slog.Level
	Message string
	Attrs   map[string]any
}

type captureSlogHandler struct {
	mu      *sync.Mutex
	attrs   []slog.Attr
	records *[]capturedLogRecord
}

func newCaptureSlogHandler() (*captureSlogHandler, *[]capturedLogRecord) {
	recs := make([]capturedLogRecord, 0)
	return &captureSlogHandler{mu: &sync.Mutex{}, records: &recs}, &recs
}

func (h *captureSlogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *captureSlogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+r.NumAttrs())
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, capturedLogRecord{
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *captureSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	merged = append(merged, h.attrs...)
	merged = append(merged, attrs...)
	return &captureSlogHandler{
		mu:      h.mu,
		attrs:   merged,
		records: h.records,
	}
}

func (h *captureSlogHandler) WithGroup(_ string) slog.Handler { return h }

func (h *captureSlogHandler) snapshot() []capturedLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]capturedLogRecord, len(*h.records))
	copy(out, *h.records)
	return out
}

func findLogRecord(recs []capturedLogRecord, msg string) (capturedLogRecord, bool) {
	for _, r := range recs {
		if r.Message == msg {
			return r, true
		}
	}
	return capturedLogRecord{}, false
}

func TestMediaIndexLifecycleLogging(t *testing.T) {
	// 1. Nil logger safety.
	nilIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      t.TempDir(),
		DisableProbe: true,
	})
	if err := nilIdx.Refresh(context.Background()); err != nil {
		t.Fatalf("nil logger Refresh() error: %v", err)
	}
	if err := nilIdx.Close(context.Background()); err != nil {
		t.Fatalf("nil logger Close() error: %v", err)
	}

	// 2. Startup, catalogue load, refresh completion (with deleted count), and clean shutdown.
	root := t.TempDir()
	f1 := filepath.Join(root, "Artist", "Album", "01 - Track.mp3")
	if err := os.MkdirAll(filepath.Dir(f1), 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	if err := os.WriteFile(f1, []byte("a"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	st1, _ := os.Stat(f1)

	cat := newMemCatalogueStore()
	_ = cat.SyncMediaTracks(context.Background(), []MediaCatalogueEntry{
		{
			RelPath:   "Artist/Album/01 - Track.mp3",
			Filename:  "01 - Track",
			Metadata:  TrackMetadata{Title: "Track", Artist: "Artist", Album: "Album", Provider: "local"},
			Size:      st1.Size(),
			ModTimeNs: st1.ModTime().UTC().UnixNano(),
		},
		{
			RelPath:   "Artist/Album/02 - Deleted.mp3",
			Filename:  "02 - Deleted",
			Metadata:  TrackMetadata{Title: "Deleted", Artist: "Artist", Album: "Album", Provider: "local"},
			Size:      10,
			ModTimeNs: 10,
		},
	})

	h, _ := newCaptureSlogHandler()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		Catalogue:    cat,
		DisableProbe: true,
		Logger:       slog.New(h),
	})
	idx.Start()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := findLogRecord(h.snapshot(), "media index refresh completed"); ok {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := idx.Close(context.Background()); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	recs := h.snapshot()
	if len(recs) == 0 {
		t.Fatal("expected captured log records")
	}
	for _, r := range recs {
		if r.Attrs["component"] != "media_index" {
			t.Fatalf("log record %q missing component=media_index: %+v", r.Message, r.Attrs)
		}
	}

	for _, want := range []struct {
		msg   string
		level slog.Level
	}{
		{"media index starting", slog.LevelInfo},
		{"media index catalogue loaded", slog.LevelInfo},
		{"media index refresh started", slog.LevelInfo},
		{"media index refresh completed", slog.LevelInfo},
		{"media index shutting down", slog.LevelInfo},
		{"media index shutdown complete", slog.LevelInfo},
	} {
		rec, ok := findLogRecord(recs, want.msg)
		if !ok {
			t.Fatalf("missing log record %q", want.msg)
		}
		if rec.Level != want.level {
			t.Fatalf("log %q level = %v, want %v", want.msg, rec.Level, want.level)
		}
	}
	loadRec, _ := findLogRecord(recs, "media index catalogue loaded")
	if loadRec.Attrs["tracks"] != int64(2) || loadRec.Attrs["albums"] != int64(1) || loadRec.Attrs["artists"] != int64(1) {
		t.Fatalf("unexpected catalogue loaded attrs: %+v", loadRec.Attrs)
	}
	doneRec, _ := findLogRecord(recs, "media index refresh completed")
	if doneRec.Attrs["trigger"] != "startup" || doneRec.Attrs["tracks"] != int64(1) || doneRec.Attrs["deleted"] != int64(1) {
		t.Fatalf("unexpected refresh completed attrs: %+v", doneRec.Attrs)
	}

	// 3. Catalogue load failure, refresh failure, refresh cancellation, and refresh timeout.
	hErr, _ := newCaptureSlogHandler()
	errCat := newMemCatalogueStore()
	errCat.listErr = errors.New("db unavailable")
	badIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      filepath.Join(t.TempDir(), "missing-root"),
		Catalogue:    errCat,
		DisableProbe: true,
		Logger:       slog.New(hErr),
	})
	if err := badIdx.Refresh(context.Background()); err == nil {
		t.Fatal("expected Refresh error for missing root")
	}
	_ = badIdx.Close(context.Background())
	errRecs := hErr.snapshot()
	if r, ok := findLogRecord(errRecs, "media index catalogue load failed"); !ok || r.Level != slog.LevelWarn {
		t.Fatalf("expected Warn catalogue load failed, got (%+v, %v)", r, ok)
	}
	if r, ok := findLogRecord(errRecs, "media index refresh failed"); !ok || r.Level != slog.LevelError {
		t.Fatalf("expected Error refresh failed, got (%+v, %v)", r, ok)
	}

	// Refresh cancellation & timeout.
	hCancel, _ := newCaptureSlogHandler()
	cIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		DisableProbe: true,
		ScanTimeout:  time.Nanosecond,
		Logger:       slog.New(hCancel),
	})
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = cIdx.Refresh(cctx)
	_ = cIdx.Refresh(context.Background())
	_ = cIdx.Close(context.Background())
	cRecs := hCancel.snapshot()
	if r, ok := findLogRecord(cRecs, "media index refresh canceled"); !ok || r.Level != slog.LevelWarn {
		t.Fatalf("expected Warn refresh canceled, got (%+v, %v)", r, ok)
	}
	if r, ok := findLogRecord(cRecs, "media index refresh timed out"); !ok || r.Level != slog.LevelWarn {
		t.Fatalf("expected Warn refresh timed out, got (%+v, %v)", r, ok)
	}

	// 4. Shutdown timeout logging.
	hShut, _ := newCaptureSlogHandler()
	blockCat := newMemCatalogueStore()
	listStarted := make(chan struct{})
	releaseList := make(chan struct{})
	blockCat.onList = func(_ context.Context) {
		close(listStarted)
		<-releaseList
	}
	sIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		Catalogue:    blockCat,
		DisableProbe: true,
		Logger:       slog.New(hShut),
	})
	sIdx.Start()
	<-listStarted
	shutCtx, shutCancel := context.WithCancel(context.Background())
	shutCancel()
	if err := sIdx.Close(shutCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Close timeout/cancel error, got %v", err)
	}
	close(releaseList)
	sIdx.bgWG.Wait()
	if r, ok := findLogRecord(hShut.snapshot(), "media index shutdown timed out"); !ok || r.Level != slog.LevelWarn {
		t.Fatalf("expected Warn shutdown timed out, got (%+v, %v)", r, ok)
	}
}

func TestMediaIndexProgressPercentageRules(t *testing.T) {
	h, _ := newCaptureSlogHandler()
	logger := slog.New(h).With(slog.String("component", "media_index"))

	// 1. Before walk_done: progress_pct must be omitted.
	p1 := &scanProgress{start: time.Now()}
	p1.discovered.Store(10)
	p1.queued.Store(5)
	p1.probed.Store(2)
	p1.activeProbes.Store(2)
	p1.walkDone.Store(false)
	emitScanProgress(logger, p1)

	recs := h.snapshot()
	if len(recs) != 1 {
		t.Fatalf("expected 1 progress record before walk_done, got %d", len(recs))
	}
	if _, hasPct := recs[0].Attrs["progress_pct"]; hasPct {
		t.Fatalf("progress_pct must be omitted before walk_done: %+v", recs[0].Attrs)
	}

	// 2. After walk_done with queued > 0: progress_pct = (probed + probe_failed)*100 / queued, capped at 100.
	p1.walkDone.Store(true)
	p1.probeFailed.Store(1) // (2 + 1) * 100 / 5 = 60
	emitScanProgress(logger, p1)
	recs = h.snapshot()
	if len(recs) != 2 || recs[1].Attrs["progress_pct"] != int64(60) {
		t.Fatalf("expected progress_pct=60 after walk_done, got %+v", recs)
	}

	// 3. Zero queued files with walk_done=true and active_probes=0: nothing in flight, no division by zero.
	pZero := &scanProgress{start: time.Now()}
	pZero.discovered.Store(5)
	pZero.unchanged.Store(5)
	pZero.walkDone.Store(true)
	emitScanProgress(logger, pZero)
	if got := len(h.snapshot()); got != 2 {
		t.Fatalf("expected no progress record when zero work in flight, got %d", got)
	}
}

func TestMediaIndexProgressLoggingFailuresPersistenceAndTermination(t *testing.T) {
	// 1. Slow probing emits periodic Info progress logs with active_probes > 0 and stops cleanly on completion.
	root := t.TempDir()
	for i := 0; i < 4; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("slow_%d.mp3", i)), []byte("a"), 0o600); err != nil {
			t.Fatalf("WriteFile error: %v", err)
		}
	}

	probeEntered := make(chan struct{}, 4)
	releaseProbe := make(chan struct{})
	hSlow, _ := newCaptureSlogHandler()
	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		ProbeWorkers: 2,
		Logger:       slog.New(hSlow),
		ProbeOpts: ProbeOptions{
			cmdFn: func(ctx context.Context, _ string, args ...string) *exec.Cmd {
				select {
				case probeEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseProbe:
				case <-ctx.Done():
				}
				payload := `{"format":{"duration":"5.0","tags":{"title":"Slow","artist":"Tester"}}}`
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "stdout")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
				return cmd
			},
		},
	})
	idx.progressInterval = 5 * time.Millisecond

	errCh := make(chan error, 1)
	go func() {
		errCh <- idx.Refresh(context.Background())
	}()

	// Wait until at least one probe is active and at least one progress log is emitted.
	<-probeEntered
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		found := false
		for _, r := range hSlow.snapshot() {
			if r.Message == "media index scan progress" {
				if ap, ok := r.Attrs["active_probes"].(int64); ok && ap > 0 {
					found = true
					break
				}
			}
		}
		if found {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(releaseProbe)
	if err := <-errCh; err != nil {
		t.Fatalf("slow Refresh() error: %v", err)
	}
	_ = idx.Close(context.Background())

	var sawActiveProgress bool
	for _, r := range hSlow.snapshot() {
		if r.Attrs["component"] != "media_index" {
			t.Fatalf("missing component=media_index: %+v", r)
		}
		if r.Message == "media index scan progress" && r.Level == slog.LevelInfo {
			if ap, ok := r.Attrs["active_probes"].(int64); ok && ap > 0 {
				sawActiveProgress = true
			}
		}
	}
	if !sawActiveProgress {
		t.Fatal("expected at least one Info progress log with active_probes > 0")
	}
	doneRec, ok := findLogRecord(hSlow.snapshot(), "media index refresh completed")
	if !ok || doneRec.Attrs["discovered"] != int64(4) || doneRec.Attrs["probed"] != int64(4) {
		t.Fatalf("unexpected refresh completed stats: %+v", doneRec.Attrs)
	}

	// Verify reporter terminated after Refresh returned (no additional progress logs).
	countBefore := len(hSlow.snapshot())
	time.Sleep(20 * time.Millisecond)
	if countAfter := len(hSlow.snapshot()); countAfter != countBefore {
		t.Fatalf("reporter emitted %d logs after Refresh returned", countAfter-countBefore)
	}

	// 2. First 10 probe failures logged individually at Warn; subsequent suppressed; summary has total.
	failRoot := t.TempDir()
	for i := 0; i < 12; i++ {
		if err := os.WriteFile(filepath.Join(failRoot, fmt.Sprintf("bad_%02d.mp3", i)), []byte("bad"), 0o600); err != nil {
			t.Fatalf("WriteFile error: %v", err)
		}
	}
	hFail, _ := newCaptureSlogHandler()
	failIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      failRoot,
		ProbeWorkers: 2,
		Logger:       slog.New(hFail),
		ProbeOpts: ProbeOptions{
			cmdFn: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "fail")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1")
				return cmd
			},
		},
	})
	if err := failIdx.Refresh(context.Background()); err != nil {
		t.Fatalf("failIdx.Refresh() error: %v", err)
	}
	_ = failIdx.Close(context.Background())

	var warnProbeFails int
	for _, r := range hFail.snapshot() {
		if r.Message == "media index probe failed" && r.Level == slog.LevelWarn {
			warnProbeFails++
			if _, ok := r.Attrs["rel_path"]; !ok {
				t.Fatalf("probe failure warn missing rel_path: %+v", r.Attrs)
			}
		}
	}
	if warnProbeFails != 10 {
		t.Fatalf("warnProbeFails = %d, want 10 (capped)", warnProbeFails)
	}
	failSummary, ok := findLogRecord(hFail.snapshot(), "media index refresh completed")
	if !ok || failSummary.Attrs["probe_failed"] != int64(12) {
		t.Fatalf("expected refresh completed probe_failed=12, got %+v", failSummary.Attrs)
	}

	// 3. Batch persistence failure logging + partial stats on failed/canceled/timed-out scan.
	hPersist, _ := newCaptureSlogHandler()
	errCat := newMemCatalogueStore()
	errCat.upsertErr = errors.New("sqlite write failed")
	pIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:          root,
		Catalogue:        errCat,
		DisableProbe:     true,
		PersistBatchSize: 2,
		Logger:           slog.New(hPersist),
	})
	if err := pIdx.Refresh(context.Background()); err == nil {
		t.Fatal("expected Refresh error on upsert failure")
	}
	_ = pIdx.Close(context.Background())
	if r, ok := findLogRecord(hPersist.snapshot(), "media index batch persistence failed"); !ok || r.Level != slog.LevelWarn || r.Attrs["batch_size"] != int64(2) {
		t.Fatalf("expected Warn batch persistence failed with batch_size=2, got (%+v, %v)", r, ok)
	}
	if r, ok := findLogRecord(hPersist.snapshot(), "media index refresh failed"); !ok || r.Attrs["discovered"] != int64(4) || r.Attrs["probed"] != int64(4) {
		t.Fatalf("expected refresh failed partial stats, got (%+v, %v)", r, ok)
	}

	// 4. Reporter termination and partial stats on cancellation/timeout.
	hCancel, _ := newCaptureSlogHandler()
	cEntered := make(chan struct{}, 2)
	cIdx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		ProbeWorkers: 1,
		ScanTimeout:  30 * time.Millisecond,
		Logger:       slog.New(hCancel),
		ProbeOpts: ProbeOptions{
			cmdFn: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
				select {
				case cEntered <- struct{}{}:
				default:
				}
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", "sleep")
				cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1")
				return cmd
			},
		},
	})
	cIdx.progressInterval = 5 * time.Millisecond
	if err := cIdx.Refresh(context.Background()); err == nil {
		t.Fatal("expected Refresh timeout error")
	}
	_ = cIdx.Close(context.Background())
	if r, ok := findLogRecord(hCancel.snapshot(), "media index refresh timed out"); !ok || r.Level != slog.LevelWarn {
		t.Fatalf("expected Warn refresh timed out, got (%+v, %v)", r, ok)
	}
	cBefore := len(hCancel.snapshot())
	time.Sleep(20 * time.Millisecond)
	if cAfter := len(hCancel.snapshot()); cAfter != cBefore {
		t.Fatalf("reporter emitted %d logs after timeout", cAfter-cBefore)
	}
}
