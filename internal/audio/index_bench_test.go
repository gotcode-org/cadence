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
	"fmt"
	"testing"
	"time"
)

func buildBenchmarkMediaIndex(b *testing.B, size int) *MediaIndex {
	b.Helper()

	entries := make([]MediaEntry, 0, size)
	for i := 0; i < size; i++ {
		artist := fmt.Sprintf("Artist %03d", i%200)
		album := fmt.Sprintf("Album %04d", i%1000)
		title := fmt.Sprintf("Track Title %06d", i)
		switch i {
		case size / 2:
			artist = "Daft Punk"
			album = "Homework"
			title = "Around the World"
		case size/2 + 1:
			artist = "Midnight Echo"
			album = "Neon Horizons"
			title = "Starlight Overdrive"
		case size/2 + 2:
			artist = "Shared Artist"
			album = "Collection Alpha"
			title = "Shared Horizon"
		case size/2 + 3:
			artist = "Shared Artist"
			album = "Collection Beta"
			title = "Shared Horizon"
		}

		relPath := fmt.Sprintf("%s/%s/%02d - %s.flac", artist, album, (i%12)+1, title)
		filename := fmt.Sprintf("%02d - %s", (i%12)+1, title)
		entries = append(entries, prepareMediaEntry(MediaEntry{
			ID:        int64(i + 1),
			RelPath:   relPath,
			Filename:  filename,
			Size:      4096,
			ModTimeNs: 1700000000,
			IndexedAt: time.Unix(1700000000, 0).UTC(),
			Metadata: TrackMetadata{
				Title:       title,
				Artist:      artist,
				Album:       album,
				AlbumArtist: artist,
				TrackNumber: (i % 12) + 1,
				DiscNumber:  1,
				Duration:    210 * time.Second,
				Provider:    "local",
			},
		}))
	}

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:    b.TempDir(),
		RefreshTTL: 24 * time.Hour,
	})
	es := buildEntitySnapshot(entries)
	idx.mu.Lock()
	idx.setSnapshotLocked(entries, es)
	idx.loaded = true
	idx.lastScan = time.Now()
	idx.mu.Unlock()
	return idx
}

func BenchmarkMediaIndexSearch(b *testing.B) {
	sizes := []int{1000, 10000, 50000, 100000}
	queries := []struct {
		name  string
		query string
	}{
		{name: "ExactTitle", query: "Around the World"},
		{name: "PartialTitle", query: "Starlight"},
		{name: "Artist", query: "Daft Punk"},
		{name: "Album", query: "Neon Horizons"},
		{name: "Ambiguous", query: "Shared Horizon"},
		{name: "NoMatch", query: "zzzzzzzzz nonexistent symphony"},
		{name: "Fuzzy", query: "Arounf the Wrld"},
	}

	ctx := context.Background()
	for _, size := range sizes {
		idx := buildBenchmarkMediaIndex(b, size)
		b.Run(fmt.Sprintf("tracks=%d", size), func(b *testing.B) {
			for _, q := range queries {
				b.Run(q.name, func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						res, err := idx.Search(ctx, q.query)
						if err != nil {
							b.Fatalf("Search(%q) error: %v", q.query, err)
						}
						_ = res
					}
				})
			}
		})
	}
}

func BenchmarkMediaIndexEntityGroupingAndSearch(b *testing.B) {
	sizes := []int{1000, 10000, 50000, 100000}
	ctx := context.Background()
	for _, size := range sizes {
		idx := buildBenchmarkMediaIndex(b, size)
		idx.mu.RLock()
		entries := idx.entries
		idx.mu.RUnlock()

		b.Run(fmt.Sprintf("tracks=%d", size), func(b *testing.B) {
			b.Run("BuildEntitySnapshot", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					es := buildEntitySnapshot(entries)
					_ = es
				}
			})
			b.Run("SearchAlbums/Exact", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := idx.SearchAlbums(ctx, "Neon Horizons")
					if err != nil {
						b.Fatalf("SearchAlbums error: %v", err)
					}
					_ = res
				}
			})
			b.Run("SearchAlbums/NoMatch", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := idx.SearchAlbums(ctx, "zzzzzzzzz nonexistent")
					if err != nil {
						b.Fatalf("SearchAlbums error: %v", err)
					}
					_ = res
				}
			})
			b.Run("SearchArtists/Exact", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := idx.SearchArtists(ctx, "Daft Punk")
					if err != nil {
						b.Fatalf("SearchArtists error: %v", err)
					}
					_ = res
				}
			})
			b.Run("SearchArtists/NoMatch", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := idx.SearchArtists(ctx, "zzzzzzzzz nonexistent")
					if err != nil {
						b.Fatalf("SearchArtists error: %v", err)
					}
					_ = res
				}
			})
		})
	}
}
