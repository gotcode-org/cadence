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
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

const (
	// DefaultMediaIndexMaxEntries bounds the maximum indexed tracks in memory/SQLite.
	DefaultMediaIndexMaxEntries = 10000
	// DefaultMediaIndexMaxDepth bounds directory recursion depth beneath RootDir.
	DefaultMediaIndexMaxDepth = 16
	// DefaultMediaIndexRefreshTTL bounds how long a scan snapshot stays fresh.
	DefaultMediaIndexRefreshTTL = 30 * time.Second
	// DefaultMediaIndexScanTimeout bounds a single filesystem + metadata scan.
	DefaultMediaIndexScanTimeout = 15 * time.Second
	// DefaultMediaProbeWorkers bounds concurrent ffprobe subprocesses during a scan.
	DefaultMediaProbeWorkers = 4
	// defaultProbePersistBatchSize bounds incremental SQLite upsert batch size.
	defaultProbePersistBatchSize = 64
	// defaultScanProgressInterval bounds periodic progress logging during long scans.
	defaultScanProgressInterval = 5 * time.Second
	// maxIndividualProbeFailureWarns caps per-file probe failure warnings per scan.
	maxIndividualProbeFailureWarns = 10
	// DefaultMinMatchScore is the minimum confidence required for a local match.
	DefaultMinMatchScore = 0.65
	// DefaultAmbiguityDelta is the score margin within which distinct tracks are ambiguous.
	DefaultAmbiguityDelta = 0.05
	// MaxAmbiguousCandidates bounds how many candidates are returned for ambiguous queries.
	MaxAmbiguousCandidates = 5
)

var supportedAudioExtensions = map[string]struct{}{
	".mp3":  {},
	".flac": {},
	".ogg":  {},
	".opus": {},
	".m4a":  {},
	".aac":  {},
	".wav":  {},
	".wma":  {},
	".webm": {},
	".mka":  {},
}

var leadingTrackNumberPattern = regexp.MustCompile(`^\d{1,3}\s+`)

// IsSupportedAudioExtension reports whether ext (with or without leading dot) is supported.
func IsSupportedAudioExtension(ext string) bool {
	e := strings.ToLower(strings.TrimSpace(ext))
	if e != "" && !strings.HasPrefix(e, ".") {
		e = "." + e
	}
	_, ok := supportedAudioExtensions[e]
	return ok
}

// MediaCatalogueEntry is the persistence-neutral DTO exchanged with MediaCatalogueStore.
type MediaCatalogueEntry struct {
	ID        int64
	RelPath   string
	Filename  string
	Metadata  TrackMetadata
	Size      int64
	ModTimeNs int64
	IndexedAt time.Time
}

// MediaCatalogueStore persists indexed local media tracks (for example, backed by SQLite).
type MediaCatalogueStore interface {
	ListMediaTracks(ctx context.Context) ([]MediaCatalogueEntry, error)
	UpsertMediaTracks(ctx context.Context, entries []MediaCatalogueEntry) error
	SyncMediaTracks(ctx context.Context, entries []MediaCatalogueEntry) error
	DeleteMediaTrack(ctx context.Context, relPath string) error
}

// MediaEntry represents a single indexed local audio file.
type MediaEntry struct {
	ID        int64
	RelPath   string
	Filename  string
	Metadata  TrackMetadata
	Size      int64
	ModTimeNs int64
	IndexedAt time.Time

	normTitle         string
	normFilename      string
	normStemNoTrack   string
	normArtistTitle   string
	normArtist        string
	normAlbum         string
	normRelPath       string
	lowerTitle        string
	titleTokens       []string
	artistTitleTokens []string
	filenameTokens    []string
	stemNoTrackTokens []string
	artistTokens      []string
	albumTokens       []string
	relPathTokens     []string
}

// MatchStatus classifies the outcome of MediaIndex.Search.
type MatchStatus uint8

const (
	// MatchNone indicates no local track met the minimum confidence threshold.
	MatchNone MatchStatus = iota
	// MatchFound indicates a single sufficiently confident local match was selected.
	MatchFound
	// MatchAmbiguous indicates multiple distinct tracks matched too closely to auto-pick.
	MatchAmbiguous
)

// SearchCandidate pairs a matched MediaEntry with its computed confidence score.
type SearchCandidate struct {
	Entry MediaEntry
	Score float64
}

// SearchResult holds the deterministic outcome of MediaIndex.Search.
type SearchResult struct {
	Status     MatchStatus
	Match      *MediaEntry
	Score      float64
	Candidates []SearchCandidate
}

// MediaIndexOptions configures a MediaIndex.
type MediaIndexOptions struct {
	RootDir          string
	Catalogue        MediaCatalogueStore
	ProbeOpts        ProbeOptions
	MaxEntries       int
	MaxDepth         int
	RefreshTTL       time.Duration
	ScanTimeout      time.Duration
	ProbeWorkers     int
	PersistBatchSize int
	DisableProbe     bool
	Logger           *slog.Logger
}

// MediaIndex maintains an incrementally refreshed, optionally SQLite-persisted
// local media catalogue and performs deterministic name/metadata search.
type MediaIndex struct {
	rootDir          string
	catalogue        MediaCatalogueStore
	probeOpts        ProbeOptions
	maxEntries       int
	maxDepth         int
	refreshTTL       time.Duration
	scanTimeout      time.Duration
	probeWorkers     int
	persistBatchSize int
	disableProbe     bool
	progressInterval time.Duration
	logger           *slog.Logger

	scanMu sync.Mutex

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	startOnce  sync.Once
	bgWG       sync.WaitGroup

	mu              sync.RWMutex
	closed          bool
	loaded          bool
	refreshInFlight bool
	lastScan        time.Time
	entries         []MediaEntry
	albums          []AlbumGroup
	albumByKey      map[string]int
	artists         []ArtistGroup
	artistByKey     map[string]int
}

// NewMediaIndex constructs a MediaIndex for rootDir.
func NewMediaIndex(opts MediaIndexOptions) *MediaIndex {
	maxEntries := opts.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultMediaIndexMaxEntries
	}
	maxDepth := opts.MaxDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMediaIndexMaxDepth
	}
	refreshTTL := opts.RefreshTTL
	if refreshTTL <= 0 {
		refreshTTL = DefaultMediaIndexRefreshTTL
	}
	scanTimeout := opts.ScanTimeout
	if scanTimeout <= 0 {
		scanTimeout = DefaultMediaIndexScanTimeout
	}
	probeWorkers := opts.ProbeWorkers
	if probeWorkers <= 0 {
		probeWorkers = DefaultMediaProbeWorkers
	}
	persistBatchSize := opts.PersistBatchSize
	if persistBatchSize <= 0 {
		persistBatchSize = defaultProbePersistBatchSize
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(slog.String("component", "media_index"))
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	return &MediaIndex{
		rootDir:          strings.TrimSpace(opts.RootDir),
		catalogue:        opts.Catalogue,
		probeOpts:        opts.ProbeOpts,
		maxEntries:       maxEntries,
		maxDepth:         maxDepth,
		refreshTTL:       refreshTTL,
		scanTimeout:      scanTimeout,
		probeWorkers:     probeWorkers,
		persistBatchSize: persistBatchSize,
		disableProbe:     opts.DisableProbe,
		progressInterval: defaultScanProgressInterval,
		logger:           logger,
		lifeCtx:          lifeCtx,
		lifeCancel:       lifeCancel,
	}
}

// Start asynchronously loads any persisted SQLite catalogue and initiates an initial
// background filesystem refresh without blocking caller startup.
func (idx *MediaIndex) Start() {
	if idx == nil {
		return
	}
	idx.startOnce.Do(func() {
		idx.mu.RLock()
		closed := idx.closed
		idx.mu.RUnlock()
		if closed {
			return
		}
		idx.logger.Info("media index starting",
			slog.Int("probe_workers", idx.probeWorkers),
			slog.Int("persist_batch_size", idx.persistBatchSize),
			slog.Duration("scan_timeout", idx.scanTimeout),
			slog.Duration("refresh_ttl", idx.refreshTTL),
		)
		idx.bgWG.Add(1)
		go func() {
			defer idx.bgWG.Done()
			idx.ensureLoadedFromCatalogue(idx.lifeCtx)
			if idx.lifeCtx.Err() != nil {
				return
			}
			_ = idx.refreshWithTrigger(idx.lifeCtx, "startup")
		}()
	})
}

// Close cancels background indexing work and waits for active goroutines within ctx.
func (idx *MediaIndex) Close(ctx context.Context) error {
	if idx == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	idx.logger.Info("media index shutting down")
	idx.mu.Lock()
	idx.closed = true
	idx.mu.Unlock()
	idx.lifeCancel()

	done := make(chan struct{})
	go func() {
		idx.bgWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		idx.logger.Info("media index shutdown complete",
			slog.Duration("duration", time.Since(start)),
		)
		return nil
	case <-ctx.Done():
		idx.logger.Warn("media index shutdown timed out",
			slog.Duration("duration", time.Since(start)),
			slog.Any("err", ctx.Err()),
		)
		return ctx.Err()
	}
}

// TriggerRefresh initiates a non-blocking, coalesced background refresh if one is not
// already running.
func (idx *MediaIndex) TriggerRefresh() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	if idx.closed || idx.refreshInFlight {
		idx.mu.Unlock()
		return
	}
	idx.refreshInFlight = true
	idx.bgWG.Add(1)
	idx.mu.Unlock()

	go func() {
		defer idx.bgWG.Done()
		defer func() {
			idx.mu.Lock()
			idx.refreshInFlight = false
			idx.mu.Unlock()
		}()
		_ = idx.refreshWithTrigger(idx.lifeCtx, "ttl")
	}()
}

// Invalidate marks the in-memory scan timestamp stale so the next Search rescans.
func (idx *MediaIndex) Invalidate() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.lastScan = time.Time{}
	idx.mu.Unlock()
}

func (idx *MediaIndex) setSnapshotLocked(entries []MediaEntry, es entitySnapshot) {
	idx.entries = entries
	idx.albums = es.albums
	idx.albumByKey = es.albumByKey
	idx.artists = es.artists
	idx.artistByKey = es.artistByKey
}

// DeleteEntry removes relPath from both the in-memory snapshot and persistent catalogue.
func (idx *MediaIndex) DeleteEntry(ctx context.Context, relPath string) {
	if idx == nil {
		return
	}
	clean := filepath.ToSlash(strings.TrimSpace(relPath))
	idx.mu.Lock()
	filtered := make([]MediaEntry, 0, len(idx.entries))
	for _, e := range idx.entries {
		if e.RelPath != clean {
			filtered = append(filtered, e)
		}
	}
	es := buildEntitySnapshot(filtered)
	idx.setSnapshotLocked(filtered, es)
	idx.lastScan = time.Time{}
	idx.mu.Unlock()

	if idx.catalogue != nil && clean != "" {
		_ = idx.catalogue.DeleteMediaTrack(ctx, clean)
	}
}

// Refresh scans RootDir, reuses metadata for unchanged files, probes new/modified files,
// and atomically updates the persistent catalogue only when entries changed.
func (idx *MediaIndex) Refresh(ctx context.Context) error {
	return idx.refreshWithTrigger(ctx, "manual")
}

func (idx *MediaIndex) refreshWithTrigger(ctx context.Context, trigger string) error {
	if idx == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if idx.lifeCtx.Err() != nil {
		return idx.lifeCtx.Err()
	}

	idx.scanMu.Lock()
	defer idx.scanMu.Unlock()

	return idx.refreshLocked(ctx, trigger)
}

func (idx *MediaIndex) ensureLoadedFromCatalogue(ctx context.Context) {
	idx.mu.RLock()
	alreadyLoaded := idx.loaded
	closed := idx.closed
	idx.mu.RUnlock()
	if alreadyLoaded || closed || idx.catalogue == nil {
		return
	}

	start := time.Now()
	persisted, err := idx.catalogue.ListMediaTracks(ctx)
	if err != nil {
		idx.logger.Warn("media index catalogue load failed",
			slog.Duration("duration", time.Since(start)),
			slog.Any("err", err),
		)
		return
	}
	loaded := make([]MediaEntry, 0, len(persisted))
	for _, p := range persisted {
		loaded = append(loaded, prepareMediaEntry(MediaEntry{
			ID:        p.ID,
			RelPath:   p.RelPath,
			Filename:  p.Filename,
			Metadata:  normalizeLocalMetadata(p.Metadata, p.Filename),
			Size:      p.Size,
			ModTimeNs: p.ModTimeNs,
			IndexedAt: p.IndexedAt,
		}))
	}

	es := buildEntitySnapshot(loaded)
	var applied bool
	idx.mu.Lock()
	if !idx.loaded {
		idx.setSnapshotLocked(loaded, es)
		idx.loaded = true
		applied = true
	}
	idx.mu.Unlock()
	if applied {
		lvl := slog.LevelInfo
		if len(loaded) == 0 {
			lvl = slog.LevelDebug
		}
		idx.logger.Log(ctx, lvl, "media index catalogue loaded",
			slog.Int("tracks", len(loaded)),
			slog.Int("albums", len(es.albums)),
			slog.Int("artists", len(es.artists)),
			slog.Duration("duration", time.Since(start)),
		)
	}
}

func (idx *MediaIndex) refreshLocked(ctx context.Context, trigger string) error {
	if idx.lifeCtx.Err() != nil {
		return idx.lifeCtx.Err()
	}
	idx.ensureLoadedFromCatalogue(ctx)

	start := time.Now()
	idx.mu.RLock()
	prevMap := make(map[string]MediaEntry, len(idx.entries))
	for _, e := range idx.entries {
		prevMap[e.RelPath] = e
	}
	neverCompleted := idx.lastScan.IsZero()
	idx.mu.RUnlock()

	startLvl := slog.LevelInfo
	if trigger == "ttl" && !neverCompleted {
		startLvl = slog.LevelDebug
	}
	idx.logger.Log(ctx, startLvl, "media index refresh started",
		slog.String("trigger", trigger),
		slog.Int("cached_tracks", len(prevMap)),
	)

	// If no full scan has completed yet, merge any rows persisted by a prior
	// interrupted partial scan so completed probes are reused without re-probing.
	if neverCompleted && idx.catalogue != nil {
		if persisted, err := idx.catalogue.ListMediaTracks(ctx); err == nil {
			for _, p := range persisted {
				if _, exists := prevMap[p.RelPath]; !exists {
					prevMap[p.RelPath] = prepareMediaEntry(MediaEntry{
						ID:        p.ID,
						RelPath:   p.RelPath,
						Filename:  p.Filename,
						Metadata:  normalizeLocalMetadata(p.Metadata, p.Filename),
						Size:      p.Size,
						ModTimeNs: p.ModTimeNs,
						IndexedAt: p.IndexedAt,
					})
				}
			}
		}
	}

	scanCtx, cancel := context.WithTimeout(ctx, idx.scanTimeout)
	defer cancel()

	logRefreshErr := func(err error, st scanStats) {
		dur := time.Since(start)
		switch {
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(scanCtx.Err(), context.DeadlineExceeded):
			idx.logger.Warn("media index refresh timed out",
				slog.String("trigger", trigger),
				slog.Int64("discovered", st.discovered),
				slog.Int64("unchanged", st.unchanged),
				slog.Int64("probed", st.probed),
				slog.Int64("probe_failed", st.probeFailed),
				slog.Duration("duration", dur),
				slog.Any("err", err),
			)
		case errors.Is(err, context.Canceled) || ctx.Err() != nil:
			idx.logger.Warn("media index refresh canceled",
				slog.String("trigger", trigger),
				slog.Int64("discovered", st.discovered),
				slog.Int64("unchanged", st.unchanged),
				slog.Int64("probed", st.probed),
				slog.Int64("probe_failed", st.probeFailed),
				slog.Duration("duration", dur),
				slog.Any("err", err),
			)
		default:
			idx.logger.Error("media index refresh failed",
				slog.String("trigger", trigger),
				slog.Int64("discovered", st.discovered),
				slog.Int64("unchanged", st.unchanged),
				slog.Int64("probed", st.probed),
				slog.Int64("probe_failed", st.probeFailed),
				slog.Duration("duration", dur),
				slog.Any("err", err),
			)
		}
	}

	scanned, stats, err := idx.scanFilesystem(scanCtx, prevMap)
	if err != nil {
		logRefreshErr(err, stats)
		return err
	}

	deleted := 0
	if idx.catalogue != nil {
		seen := make(map[string]struct{}, len(scanned))
		for _, e := range scanned {
			seen[e.RelPath] = struct{}{}
		}
		for rel := range prevMap {
			if _, keep := seen[rel]; !keep {
				if delErr := idx.catalogue.DeleteMediaTrack(ctx, rel); delErr != nil {
					logRefreshErr(delErr, stats)
					return delErr
				}
				deleted++
			}
		}
	}

	es := buildEntitySnapshot(scanned)
	idx.mu.Lock()
	idx.setSnapshotLocked(scanned, es)
	idx.loaded = true
	idx.lastScan = time.Now()
	idx.mu.Unlock()

	doneLvl := slog.LevelInfo
	if trigger == "ttl" && !neverCompleted && deleted == 0 && stats.probed == 0 && stats.probeFailed == 0 {
		doneLvl = slog.LevelDebug
	}
	idx.logger.Log(ctx, doneLvl, "media index refresh completed",
		slog.String("trigger", trigger),
		slog.Int64("discovered", stats.discovered),
		slog.Int64("unchanged", stats.unchanged),
		slog.Int64("probed", stats.probed),
		slog.Int64("probe_failed", stats.probeFailed),
		slog.Int("deleted", deleted),
		slog.Int("tracks", len(scanned)),
		slog.Int("albums", len(es.albums)),
		slog.Int("artists", len(es.artists)),
		slog.Duration("duration", time.Since(start)),
	)
	return nil
}

type probeJob struct {
	relPath string
	absPath string
	stem    string
	size    int64
	modNs   int64
}

func toCatalogueEntries(entries []MediaEntry) []MediaCatalogueEntry {
	out := make([]MediaCatalogueEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, MediaCatalogueEntry{
			ID:        e.ID,
			RelPath:   e.RelPath,
			Filename:  e.Filename,
			Metadata:  e.Metadata,
			Size:      e.Size,
			ModTimeNs: e.ModTimeNs,
			IndexedAt: e.IndexedAt,
		})
	}
	return out
}

type scanStats struct {
	discovered  int64
	unchanged   int64
	queued      int64
	probed      int64
	probeFailed int64
}

type scanProgress struct {
	start        time.Time
	discovered   atomic.Int64
	unchanged    atomic.Int64
	queued       atomic.Int64
	probed       atomic.Int64
	probeFailed  atomic.Int64
	activeProbes atomic.Int64
	walkDone     atomic.Bool
}

func (p *scanProgress) snapshotStats() scanStats {
	return scanStats{
		discovered:  p.discovered.Load(),
		unchanged:   p.unchanged.Load(),
		queued:      p.queued.Load(),
		probed:      p.probed.Load(),
		probeFailed: p.probeFailed.Load(),
	}
}

func emitScanProgress(logger *slog.Logger, prog *scanProgress) {
	discovered := prog.discovered.Load()
	unchanged := prog.unchanged.Load()
	queued := prog.queued.Load()
	probed := prog.probed.Load()
	probeFailed := prog.probeFailed.Load()
	activeProbes := prog.activeProbes.Load()
	walkDone := prog.walkDone.Load()

	if walkDone && activeProbes == 0 && probed+probeFailed >= queued {
		return
	}
	if discovered == 0 && activeProbes == 0 {
		return
	}

	attrs := []any{
		slog.Int64("discovered", discovered),
		slog.Int64("unchanged", unchanged),
		slog.Int64("queued", queued),
		slog.Int64("probed", probed),
		slog.Int64("probe_failed", probeFailed),
		slog.Int64("active_probes", activeProbes),
		slog.Bool("walk_done", walkDone),
		slog.Duration("elapsed", time.Since(prog.start)),
	}
	if walkDone && queued > 0 {
		pct := (probed + probeFailed) * 100 / queued
		if pct > 100 {
			pct = 100
		}
		attrs = append(attrs, slog.Int64("progress_pct", pct))
	}
	logger.Info("media index scan progress", attrs...)
}

func (idx *MediaIndex) scanFilesystem(ctx context.Context, prevMap map[string]MediaEntry) ([]MediaEntry, scanStats, error) {
	if idx.rootDir == "" {
		return nil, scanStats{}, ErrInvalidMediaPath
	}
	evalRoot, err := filepath.EvalSymlinks(idx.rootDir)
	if err != nil {
		return nil, scanStats{}, err
	}
	rootInfo, err := os.Stat(evalRoot)
	if err != nil {
		return nil, scanStats{}, err
	}
	if !rootInfo.IsDir() {
		return nil, scanStats{}, ErrInvalidMediaPath
	}

	now := time.Now().UTC()
	workers := idx.probeWorkers
	if workers <= 0 {
		workers = DefaultMediaProbeWorkers
	}
	batchSize := idx.persistBatchSize
	if batchSize <= 0 {
		batchSize = defaultProbePersistBatchSize
	}
	progInterval := idx.progressInterval
	if progInterval <= 0 {
		progInterval = defaultScanProgressInterval
	}

	prog := &scanProgress{start: time.Now()}
	repStop := make(chan struct{})
	repDone := make(chan struct{})
	go func() {
		defer close(repDone)
		ticker := time.NewTicker(progInterval)
		defer ticker.Stop()
		for {
			select {
			case <-repStop:
				return
			case <-ticker.C:
				emitScanProgress(idx.logger, prog)
			}
		}
	}()
	stopReporter := func() {
		select {
		case <-repStop:
		default:
			close(repStop)
		}
		<-repDone
	}
	defer stopReporter()

	jobsCh := make(chan probeJob, workers*2)
	resultsCh := make(chan MediaEntry, workers*2)

	var workersWG sync.WaitGroup
	for range workers {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for job := range jobsCh {
				if ctx.Err() != nil {
					return
				}
				var meta TrackMetadata
				prog.activeProbes.Add(1)
				if idx.disableProbe {
					meta = TrackMetadata{
						Title:       job.stem,
						TrackNumber: ParseFilenameTrackNumber(job.absPath),
						Provider:    "local",
					}
					prog.activeProbes.Add(-1)
					prog.probed.Add(1)
				} else {
					probed, probeErr := ProbeLocalMetadataResult(ctx, job.absPath, idx.probeOpts)
					prog.activeProbes.Add(-1)
					if probeErr != nil {
						// Do not persist failed probes as successfully indexed so they are
						// retried on subsequent scans; abort if context was canceled.
						if ctx.Err() != nil {
							return
						}
						if n := prog.probeFailed.Add(1); n <= maxIndividualProbeFailureWarns {
							idx.logger.Warn("media index probe failed",
								slog.String("rel_path", job.relPath),
								slog.Any("err", probeErr),
							)
						}
						continue
					}
					prog.probed.Add(1)
					meta = normalizeLocalMetadata(probed, job.stem)
				}

				entry := prepareMediaEntry(MediaEntry{
					RelPath:   job.relPath,
					Filename:  job.stem,
					Metadata:  meta,
					Size:      job.size,
					ModTimeNs: job.modNs,
					IndexedAt: now,
				})
				select {
				case resultsCh <- entry:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	var (
		probedEntries []MediaEntry
		persistErrMu  sync.Mutex
		persistErr    error
	)
	collectorDone := make(chan struct{})
	go func() {
		defer close(collectorDone)
		pending := make([]MediaEntry, 0, batchSize)
		flush := func() {
			if len(pending) == 0 {
				return
			}
			if idx.catalogue != nil {
				if err := idx.catalogue.UpsertMediaTracks(ctx, toCatalogueEntries(pending)); err != nil {
					idx.logger.Warn("media index batch persistence failed",
						slog.Int("batch_size", len(pending)),
						slog.Any("err", err),
					)
					persistErrMu.Lock()
					if persistErr == nil {
						persistErr = err
					}
					persistErrMu.Unlock()
				}
			}
			pending = pending[:0]
		}
		for entry := range resultsCh {
			probedEntries = append(probedEntries, entry)
			pending = append(pending, entry)
			if len(pending) >= batchSize {
				flush()
			}
		}
		if ctx.Err() == nil {
			flush()
		} else if len(pending) > 0 && idx.catalogue != nil {
			// Best-effort flush of already-completed probes even if scan context expired.
			saveCtx, saveCancel := context.WithTimeout(context.Background(), 2*time.Second)
			if err := idx.catalogue.UpsertMediaTracks(saveCtx, toCatalogueEntries(pending)); err != nil {
				idx.logger.Warn("media index batch persistence failed",
					slog.Int("batch_size", len(pending)),
					slog.Any("err", err),
				)
			}
			saveCancel()
		}
	}()

	var (
		unchangedEntries []MediaEntry
		totalSeen        int
	)
	walkErr := filepath.WalkDir(evalRoot, func(path string, d fs.DirEntry, entryErr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if entryErr != nil {
			if path == evalRoot {
				return entryErr
			}
			return nil
		}
		if path == evalRoot {
			return nil
		}

		relOS, err := filepath.Rel(evalRoot, path)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(relOS)
		depth := strings.Count(relSlash, "/") + 1

		// Do not follow directory symlinks, and reject any symlink escaping evalRoot.
		var fileInfo os.FileInfo
		if d.Type()&os.ModeSymlink != 0 {
			evalTarget, err := filepath.EvalSymlinks(path)
			if err != nil {
				return nil
			}
			relTarget, err := filepath.Rel(evalRoot, evalTarget)
			if err != nil || relTarget == "." || relTarget == ".." || strings.HasPrefix(relTarget, ".."+string(filepath.Separator)) {
				return nil
			}
			st, err := os.Stat(evalTarget)
			if err != nil || st.IsDir() || !st.Mode().IsRegular() {
				return nil
			}
			fileInfo = st
		} else if d.IsDir() {
			if depth >= idx.maxDepth {
				return filepath.SkipDir
			}
			return nil
		}

		if depth > idx.maxDepth {
			return nil
		}
		if !IsSupportedAudioExtension(filepath.Ext(d.Name())) {
			return nil
		}
		if totalSeen >= idx.maxEntries {
			return fs.SkipAll
		}

		if fileInfo == nil {
			st, err := d.Info()
			if err != nil || !st.Mode().IsRegular() {
				return nil
			}
			fileInfo = st
		}
		totalSeen++
		prog.discovered.Add(1)

		size := fileInfo.Size()
		modNs := fileInfo.ModTime().UTC().UnixNano()
		stem := strings.TrimSuffix(filepath.Base(relSlash), filepath.Ext(relSlash))

		if prev, ok := prevMap[relSlash]; ok && prev.Size == size && prev.ModTimeNs == modNs {
			prog.unchanged.Add(1)
			unchangedEntries = append(unchangedEntries, prepareMediaEntry(MediaEntry{
				ID:        prev.ID,
				RelPath:   relSlash,
				Filename:  stem,
				Metadata:  normalizeLocalMetadata(prev.Metadata, stem),
				Size:      size,
				ModTimeNs: modNs,
				IndexedAt: now,
			}))
			return nil
		}

		job := probeJob{
			relPath: relSlash,
			absPath: path,
			stem:    stem,
			size:    size,
			modNs:   modNs,
		}
		select {
		case jobsCh <- job:
			prog.queued.Add(1)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	prog.walkDone.Store(true)
	close(jobsCh)
	workersWG.Wait()
	close(resultsCh)
	<-collectorDone
	stopReporter()

	stats := prog.snapshotStats()
	if walkErr != nil {
		return nil, stats, walkErr
	}
	if ctx.Err() != nil {
		return nil, stats, ctx.Err()
	}
	persistErrMu.Lock()
	pErr := persistErr
	persistErrMu.Unlock()
	if pErr != nil {
		return nil, stats, pErr
	}

	results := make([]MediaEntry, 0, len(unchangedEntries)+len(probedEntries))
	results = append(results, unchangedEntries...)
	results = append(results, probedEntries...)
	sort.Slice(results, func(i, j int) bool {
		return results[i].RelPath < results[j].RelPath
	})
	return results, stats, nil
}

func normalizeLocalMetadata(meta TrackMetadata, fallbackTitle string) TrackMetadata {
	meta.Provider = "local"
	if strings.TrimSpace(meta.Title) == "" {
		meta.Title = fallbackTitle
	}
	return meta
}

func prepareMediaEntry(e MediaEntry) MediaEntry {
	e.normTitle = normalizeSearchText(e.Metadata.Title)
	e.normFilename = normalizeSearchText(e.Filename)
	e.normStemNoTrack = strings.TrimSpace(leadingTrackNumberPattern.ReplaceAllString(e.normFilename, ""))
	if e.normStemNoTrack == "" {
		e.normStemNoTrack = e.normFilename
	}
	e.normArtist = normalizeSearchText(e.Metadata.Artist)
	e.normAlbum = normalizeSearchText(e.Metadata.Album)
	if e.normArtist != "" && e.normTitle != "" {
		e.normArtistTitle = e.normArtist + " " + e.normTitle
	} else {
		e.normArtistTitle = e.normTitle
	}
	e.normRelPath = normalizeSearchText(strings.TrimSuffix(e.RelPath, filepath.Ext(e.RelPath)))
	e.lowerTitle = strings.ToLower(e.Metadata.Title)
	e.titleTokens = strings.Fields(e.normTitle)
	e.filenameTokens = strings.Fields(e.normFilename)
	e.stemNoTrackTokens = strings.Fields(e.normStemNoTrack)
	e.artistTokens = strings.Fields(e.normArtist)
	e.albumTokens = strings.Fields(e.normAlbum)
	e.relPathTokens = strings.Fields(e.normRelPath)
	if e.normArtist != "" && e.normTitle != "" {
		combined := make([]string, 0, len(e.artistTokens)+len(e.titleTokens))
		combined = append(combined, e.artistTokens...)
		combined = append(combined, e.titleTokens...)
		e.artistTitleTokens = combined
	} else {
		e.artistTitleTokens = e.titleTokens
	}
	return e
}

func (idx *MediaIndex) prepareForQuery(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	idx.ensureLoadedFromCatalogue(ctx)

	idx.mu.RLock()
	hasEntries := len(idx.entries) > 0
	neverScanned := idx.lastScan.IsZero()
	stale := neverScanned || time.Since(idx.lastScan) >= idx.refreshTTL
	idx.mu.RUnlock()

	if !hasEntries && neverScanned {
		if err := idx.refreshWithTrigger(ctx, "sync_search"); err != nil {
			return err
		}
	} else if stale {
		idx.TriggerRefresh()
	}
	return nil
}

// Search searches the latest available in-memory snapshot immediately when entries are
// present, triggering a coalesced background refresh when the refresh TTL has expired.
// For a completely empty un-scanned catalogue, it performs an initial bounded refresh
// so first-time queries on a fresh library do not falsely report zero matches.
func (idx *MediaIndex) Search(ctx context.Context, query string) (SearchResult, error) {
	if idx == nil {
		return SearchResult{Status: MatchNone}, nil
	}
	if err := idx.prepareForQuery(ctx); err != nil {
		idx.mu.RLock()
		stillEmpty := len(idx.entries) == 0
		idx.mu.RUnlock()
		if stillEmpty {
			return SearchResult{Status: MatchNone}, err
		}
	}

	normQuery := normalizeSearchText(query)
	if normQuery == "" {
		return SearchResult{Status: MatchNone}, nil
	}
	queryTokens := strings.Fields(normQuery)

	// idx.entries is replaced wholesale on refresh/load and never mutated in place,
	// so holding the slice header after RUnlock is safe without copying all entries.
	idx.mu.RLock()
	entries := idx.entries
	idx.mu.RUnlock()

	var top [MaxAmbiguousCandidates]SearchCandidate
	topCount := 0
	for i := range entries {
		score := scoreEntry(normQuery, queryTokens, &entries[i])
		if score < DefaultMinMatchScore {
			continue
		}
		cand := SearchCandidate{
			Entry: entries[i],
			Score: score,
		}
		if topCount < MaxAmbiguousCandidates {
			top[topCount] = cand
			topCount++
			for k := topCount - 1; k > 0 && candidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		} else if candidateOutranks(&cand, &top[MaxAmbiguousCandidates-1]) {
			top[MaxAmbiguousCandidates-1] = cand
			for k := MaxAmbiguousCandidates - 1; k > 0 && candidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		}
	}

	if topCount == 0 {
		return SearchResult{Status: MatchNone}, nil
	}

	if topCount > 1 && top[0].Score-top[1].Score < DefaultAmbiguityDelta {
		candidates := make([]SearchCandidate, topCount)
		copy(candidates, top[:topCount])
		return SearchResult{
			Status:     MatchAmbiguous,
			Score:      top[0].Score,
			Candidates: candidates,
		}, nil
	}

	best := top[0].Entry
	return SearchResult{
		Status: MatchFound,
		Match:  &best,
		Score:  top[0].Score,
	}, nil
}

func candidateOutranks(a, b *SearchCandidate) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	if a.Entry.lowerTitle != b.Entry.lowerTitle {
		return a.Entry.lowerTitle < b.Entry.lowerTitle
	}
	return a.Entry.RelPath < b.Entry.RelPath
}

func scoreEntry(normQuery string, queryTokens []string, e *MediaEntry) float64 {
	best := 0.0
	if e.normTitle != "" {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normTitle, e.titleTokens) * 1.00; s > best {
			best = s
			if best == 1.0 {
				return 1.0
			}
		}
	}
	if e.normArtistTitle != "" && best < 1.00 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normArtistTitle, e.artistTitleTokens) * 1.00; s > best {
			best = s
			if best == 1.0 {
				return 1.0
			}
		}
	}
	if e.normFilename != "" && best < 0.95 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normFilename, e.filenameTokens) * 0.95; s > best {
			best = s
		}
	}
	if e.normStemNoTrack != "" && best < 0.95 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normStemNoTrack, e.stemNoTrackTokens) * 0.95; s > best {
			best = s
		}
	}
	if e.normArtist != "" && best < 0.85 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normArtist, e.artistTokens) * 0.85; s > best {
			best = s
		}
	}
	if e.normAlbum != "" && best < 0.80 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normAlbum, e.albumTokens) * 0.80; s > best {
			best = s
		}
	}
	if e.normRelPath != "" && best < 0.75 {
		if s := scoreFieldTokens(normQuery, queryTokens, e.normRelPath, e.relPathTokens) * 0.75; s > best {
			best = s
		}
	}
	return best
}

func scoreFieldTokens(normQuery string, queryTokens []string, field string, fieldTokens []string) float64 {
	if field == normQuery {
		return 1.0
	}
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
				sim := 0.82
				if sim > bestTok {
					bestTok = sim
				}
				continue
			}
			sim := levenshteinSimilarityMin(qt, ft, 0.75)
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
	// Map [0.55, 1.0] coverage into [0.55, 0.85] so exact/phrase matches outrank fuzzy ones.
	return 0.55 + ((coverage-0.55)/0.45)*0.30
}

func containsOrderedTokenPhrase(fieldTokens, queryTokens []string) bool {
	if len(queryTokens) > len(fieldTokens) {
		return false
	}
	for start := 0; start <= len(fieldTokens)-len(queryTokens); start++ {
		matched := true
		for i := range queryTokens {
			if fieldTokens[start+i] != queryTokens[i] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func normalizeSearchText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
			continue
		}
		if !lastSpace {
			b.WriteByte(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}

func levenshteinSimilarity(a, b string) float64 {
	return levenshteinSimilarityMin(a, b, 0)
}

func levenshteinSimilarityMin(a, b string, minSim float64) float64 {
	la := runeCountFast(a)
	lb := runeCountFast(b)
	if la == 0 && lb == 0 {
		return 1.0
	}
	if la == 0 || lb == 0 {
		return 0.0
	}
	maxLen := la
	if lb > maxLen {
		maxLen = lb
	}
	if minSim > 0 {
		diff := la - lb
		if diff < 0 {
			diff = -diff
		}
		if 1.0-float64(diff)/float64(maxLen) < minSim {
			return 0.0
		}
	}

	var bufA, bufB [64]rune
	ra := appendRunes(bufA[:0], a)
	rb := appendRunes(bufB[:0], b)

	var r0, r1, r2 [65]int
	var prev2, prev1, curr []int
	if lb <= 64 {
		prev2 = r0[:lb+1]
		prev1 = r1[:lb+1]
		curr = r2[:lb+1]
	} else {
		prev2 = make([]int, lb+1)
		prev1 = make([]int, lb+1)
		curr = make([]int, lb+1)
	}

	for j := 0; j <= lb; j++ {
		prev1[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		ai := ra[i-1]
		var aim1 rune
		if i > 1 {
			aim1 = ra[i-2]
		}
		for j := 1; j <= lb; j++ {
			cost := 1
			if ai == rb[j-1] {
				cost = 0
			}
			m := prev1[j] + 1
			if ins := curr[j-1] + 1; ins < m {
				m = ins
			}
			if sub := prev1[j-1] + cost; sub < m {
				m = sub
			}
			if i > 1 && j > 1 && ai == rb[j-2] && aim1 == rb[j-1] {
				if trans := prev2[j-2] + 1; trans < m {
					m = trans
				}
			}
			curr[j] = m
		}
		prev2, prev1, curr = prev1, curr, prev2
	}
	dist := prev1[lb]
	return 1.0 - float64(dist)/float64(maxLen)
}

func runeCountFast(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			n := 0
			for range s {
				n++
			}
			return n
		}
	}
	return len(s)
}

func appendRunes(dst []rune, s string) []rune {
	for _, r := range s {
		dst = append(dst, r)
	}
	return dst
}
