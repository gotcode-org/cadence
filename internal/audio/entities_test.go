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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func makePreparedEntry(relPath, title, artist, albumArtist, album string, disc, track int, dur time.Duration) MediaEntry {
	base := filepath.Base(relPath)
	stem := base[:len(base)-len(filepath.Ext(base))]
	return prepareMediaEntry(MediaEntry{
		RelPath:  relPath,
		Filename: stem,
		Metadata: TrackMetadata{
			Title:       title,
			Artist:      artist,
			AlbumArtist: albumArtist,
			Album:       album,
			DiscNumber:  disc,
			TrackNumber: track,
			Duration:    dur,
			Provider:    "local",
		},
	})
}

func TestAlbumAndArtistGroupingAndOrdering(t *testing.T) {
	entries := []MediaEntry{
		// 1. AlbumArtist vs Artist + compilation (Various Artists).
		makePreparedEntry("Compilations/Now 10/02 - Beta.mp3", "Beta", "Artist B", "Various Artists", "Now 10", 0, 2, 180*time.Second),
		makePreparedEntry("Compilations/Now 10/01 - Alpha.mp3", "Alpha", "Artist A", "Various Artists", "Now 10", 0, 1, 200*time.Second),

		// 2. Duplicate album titles by different artists must stay separate.
		makePreparedEntry("Artist One/Greatest Hits/01 - One.mp3", "One", "Artist One", "", "Greatest Hits", 1, 1, 100*time.Second),
		makePreparedEntry("Artist Two/Greatest Hits/01 - Two.mp3", "Two", "Artist Two", "", "Greatest Hits", 1, 1, 110*time.Second),

		// 3. Multiple editions in separate directories must stay separate.
		makePreparedEntry("FFDP/Got Your Six/01 - Intro.mp3", "Got Your Six", "Five Finger Death Punch", "Five Finger Death Punch", "Got Your Six", 1, 1, 178*time.Second),
		makePreparedEntry("FFDP/Got Your Six (Deluxe)/01 - Intro.mp3", "Got Your Six", "Five Finger Death Punch", "Five Finger Death Punch", "Got Your Six", 1, 1, 178*time.Second),
		makePreparedEntry("FFDP/Got Your Six (Deluxe)/02 - Jekyll.mp3", "Jekyll and Hyde", "Five Finger Death Punch", "Five Finger Death Punch", "Got Your Six", 1, 2, 206*time.Second),

		// 4. Multi-disc albums with common disc-directory variations unified under parent.
		makePreparedEntry("Multi/Disc 2/01 - D2T1.mp3", "D2T1", "Multi Artist", "", "Epic Double", 2, 1, 60*time.Second),
		makePreparedEntry("Multi/Disc 1/02 - D1T2.mp3", "D1T2", "Multi Artist", "", "Epic Double", 1, 2, 60*time.Second),
		makePreparedEntry("Multi/CD 1/01 - D1T1.mp3", "D1T1", "Multi Artist", "", "Epic Double", 1, 1, 60*time.Second),
		makePreparedEntry("Multi/disc2/02 - D2T2.mp3", "D2T2", "Multi Artist", "", "Epic Double", 2, 2, 60*time.Second),
		makePreparedEntry("Multi/CD2/03 - D2T3.mp3", "D2T3", "Multi Artist", "", "Epic Double", 2, 3, 60*time.Second),
		// Unnumbered disc track in explicit multi-disc album must sort AFTER explicit discs.
		makePreparedEntry("Multi/Bonus.mp3", "Bonus", "Multi Artist", "", "Epic Double", 0, 1, 60*time.Second),

		// 5. Parent-structure guard: album literally titled "CD 1" under Artist/CD 1 must not strip "CD 1".
		makePreparedEntry("LitArtist/CD 1/01 - Song.mp3", "Song", "LitArtist", "", "CD 1", 0, 1, 90*time.Second),

		// 6. Missing track numbers, duplicate track numbers, and missing album metadata.
		makePreparedEntry("Edge/NoNums/b_song.mp3", "B Song", "Edge Artist", "", "Mixed Meta", 0, 0, 30*time.Second),
		makePreparedEntry("Edge/NoNums/a_song.mp3", "A Song", "Edge Artist", "", "Mixed Meta", 0, 0, 30*time.Second),
		makePreparedEntry("Edge/NoNums/01 - Dup B.mp3", "Dup B", "Edge Artist", "", "Mixed Meta", 0, 1, 30*time.Second),
		makePreparedEntry("Edge/NoNums/01 - Dup A.mp3", "Dup A", "Edge Artist", "", "Mixed Meta", 0, 1, 30*time.Second),
		makePreparedEntry("Singles/NoAlbum.mp3", "Loose Single", "Edge Artist", "", "", 0, 0, 45*time.Second),

		// 7. Duplicate RelPath protection within an album.
		makePreparedEntry("Edge/NoNums/01 - Dup A.mp3", "Dup A", "Edge Artist", "", "Mixed Meta", 0, 1, 30*time.Second),
	}

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      t.TempDir(),
		DisableProbe: true,
		RefreshTTL:   time.Hour,
	})
	es := buildEntitySnapshot(entries)
	idx.mu.Lock()
	idx.setSnapshotLocked(entries, es)
	idx.loaded = true
	idx.lastScan = time.Now()
	idx.mu.Unlock()

	ctx := context.Background()

	// Verify Compilation grouped under Various Artists and ordered by track number.
	compRes, err := idx.SearchAlbums(ctx, "Now 10")
	if err != nil || compRes.Status != MatchFound || compRes.Album == nil {
		t.Fatalf("SearchAlbums(Now 10) = (%+v, %v), want MatchFound", compRes, err)
	}
	if compRes.Album.Artist != "Various Artists" || compRes.Album.TrackCount != 2 {
		t.Fatalf("compilation album = %+v", compRes.Album)
	}
	if compRes.Album.Tracks[0].Metadata.Title != "Alpha" || compRes.Album.Tracks[1].Metadata.Title != "Beta" {
		t.Fatalf("compilation track order = [%s, %s]", compRes.Album.Tracks[0].Metadata.Title, compRes.Album.Tracks[1].Metadata.Title)
	}

	// Verify duplicate album title across different artists yields MatchAmbiguous without merging.
	ghRes, err := idx.SearchAlbums(ctx, "Greatest Hits")
	if err != nil || ghRes.Status != MatchAmbiguous || len(ghRes.Candidates) != 2 {
		t.Fatalf("SearchAlbums(Greatest Hits) = (%+v, %v), want MatchAmbiguous with 2", ghRes, err)
	}

	// Verify multiple editions in separate folders stay separate.
	ffdpAlb, err := idx.SearchAlbums(ctx, "Got Your Six")
	if err != nil || ffdpAlb.Status != MatchAmbiguous || len(ffdpAlb.Candidates) != 2 {
		t.Fatalf("SearchAlbums(Got Your Six) = (%+v, %v), want MatchAmbiguous with 2 editions", ffdpAlb, err)
	}

	// Verify multi-disc unification and unnumbered disc sorting after explicit discs.
	multiRes, err := idx.SearchAlbums(ctx, "Epic Double")
	if err != nil || multiRes.Status != MatchFound || multiRes.Album == nil {
		t.Fatalf("SearchAlbums(Epic Double) = (%+v, %v)", multiRes, err)
	}
	if multiRes.Album.TrackCount != 6 || multiRes.Album.DiscCount != 2 {
		t.Fatalf("Epic Double counts = tracks:%d discs:%d, want 6, 2", multiRes.Album.TrackCount, multiRes.Album.DiscCount)
	}
	wantOrder := []string{"D1T1", "D1T2", "D2T1", "D2T2", "D2T3", "Bonus"}
	for i, wantTitle := range wantOrder {
		if multiRes.Album.Tracks[i].Metadata.Title != wantTitle {
			t.Fatalf("Epic Double track[%d] = %q, want %q", i, multiRes.Album.Tracks[i].Metadata.Title, wantTitle)
		}
	}

	// Verify parent-structure guard on "LitArtist/CD 1".
	cd1Res, err := idx.SearchAlbums(ctx, "CD 1")
	if err != nil || cd1Res.Status != MatchFound || cd1Res.Album == nil || cd1Res.Album.ReleaseDir != "LitArtist/CD 1" {
		t.Fatalf("SearchAlbums(CD 1) = (%+v, %v), want ReleaseDir LitArtist/CD 1", cd1Res, err)
	}

	// Verify Mixed Meta: deduplicated RelPath (4 tracks, not 5), numbered before unnumbered, stem fallback.
	mixedRes, err := idx.SearchAlbums(ctx, "Mixed Meta")
	if err != nil || mixedRes.Status != MatchFound || mixedRes.Album == nil {
		t.Fatalf("SearchAlbums(Mixed Meta) = (%+v, %v)", mixedRes, err)
	}
	if mixedRes.Album.TrackCount != 4 {
		t.Fatalf("Mixed Meta TrackCount = %d, want 4 (duplicate RelPath excluded)", mixedRes.Album.TrackCount)
	}
	wantMixed := []string{"Dup A", "Dup B", "A Song", "B Song"}
	for i, w := range wantMixed {
		if mixedRes.Album.Tracks[i].Metadata.Title != w {
			t.Fatalf("Mixed Meta track[%d] = %q, want %q", i, mixedRes.Album.Tracks[i].Metadata.Title, w)
		}
	}

	// Verify GetAlbum retrieves identical ordered album.
	gotAlb, ok, err := idx.GetAlbum(ctx, mixedRes.Album.Key)
	if err != nil || !ok || gotAlb.Key != mixedRes.Album.Key || len(gotAlb.Tracks) != 4 {
		t.Fatalf("GetAlbum() = (%+v, %v, %v)", gotAlb, ok, err)
	}

	// Verify Artist grouping: Five Finger Death Punch owns 2 editions, no duplicate artist entity.
	artRes, err := idx.SearchArtists(ctx, "Five Finger Death Punch")
	if err != nil || artRes.Status != MatchFound || artRes.Artist == nil {
		t.Fatalf("SearchArtists(FFDP) = (%+v, %v)", artRes, err)
	}
	if len(artRes.Artist.Albums) != 2 {
		t.Fatalf("FFDP Albums = %d, want 2", len(artRes.Artist.Albums))
	}

	// Verify Artist association with compilation: Artist A has 0 owned albums, 1 AppearsOn ("Now 10").
	artA, ok, err := idx.GetArtist(ctx, "Artist A")
	if err != nil || !ok {
		t.Fatalf("GetArtist(Artist A) = (%+v, %v, %v)", artA, ok, err)
	}
	if len(artA.Albums) != 0 || len(artA.AppearsOn) != 1 || artA.AppearsOn[0].Title != "Now 10" {
		t.Fatalf("Artist A associations = Albums:%d AppearsOn:%+v", len(artA.Albums), artA.AppearsOn)
	}

	// Verify missing-album track is still searchable via SearchTracks / Search.
	trRes, err := idx.SearchTracks(ctx, "Loose Single")
	if err != nil || trRes.Status != MatchFound || trRes.Match == nil || trRes.Match.Metadata.Title != "Loose Single" {
		t.Fatalf("SearchTracks(Loose Single) = (%+v, %v)", trRes, err)
	}
}

func TestEntitySearchConcurrencyWithRefresh(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "Five Finger Death Punch", "Got Your Six")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		t.Fatalf("MkdirAll error: %v", err)
	}
	_ = os.WriteFile(filepath.Join(sub, "01 - Got Your Six.mp3"), []byte("a"), 0o600)

	idx := NewMediaIndex(MediaIndexOptions{
		RootDir:      root,
		DisableProbe: true,
		RefreshTTL:   time.Millisecond,
	})
	defer func() { _ = idx.Close(context.Background()) }()
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error: %v", err)
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if id == 0 && i%5 == 0 {
					_ = idx.Refresh(ctx)
					continue
				}
				if _, err := idx.SearchTracks(ctx, "Got Your Six"); err != nil {
					t.Errorf("SearchTracks error: %v", err)
				}
				if _, err := idx.SearchAlbums(ctx, "Got Your Six"); err != nil {
					t.Errorf("SearchAlbums error: %v", err)
				}
				if _, err := idx.SearchArtists(ctx, "Five Finger Death Punch"); err != nil {
					t.Errorf("SearchArtists error: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
}
