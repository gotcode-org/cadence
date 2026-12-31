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
	"math"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"
)

var discDirPattern = regexp.MustCompile(`(?i)^(?:disc|disk|cd)[\s._-]*0*[1-9]\d*$`)

// AlbumGroup represents a deterministically grouped and ordered local album.
type AlbumGroup struct {
	Key           string
	Title         string
	Artist        string
	ReleaseDir    string
	TrackCount    int
	DiscCount     int
	TotalDuration time.Duration
	Tracks        []MediaEntry

	normTitle         string
	titleTokens       []string
	normArtist        string
	artistTokens      []string
	normArtistAlbum   string
	artistAlbumTokens []string
	lowerTitle        string
}

// AlbumSearchCandidate pairs a matched AlbumGroup with its confidence score.
type AlbumSearchCandidate struct {
	Album AlbumGroup
	Score float64
}

// AlbumSearchResult classifies the outcome of MediaIndex.SearchAlbums.
type AlbumSearchResult struct {
	Status     MatchStatus
	Album      *AlbumGroup
	Score      float64
	Candidates []AlbumSearchCandidate
}

// ArtistGroup represents a deterministically grouped local artist and their albums.
type ArtistGroup struct {
	Key        string
	Name       string
	Albums     []AlbumGroup
	AppearsOn  []AlbumGroup
	TrackCount int

	normName   string
	nameTokens []string
	lowerName  string
}

// ArtistSearchCandidate pairs a matched ArtistGroup with its confidence score.
type ArtistSearchCandidate struct {
	Artist ArtistGroup
	Score  float64
}

// ArtistSearchResult classifies the outcome of MediaIndex.SearchArtists.
type ArtistSearchResult struct {
	Status     MatchStatus
	Artist     *ArtistGroup
	Score      float64
	Candidates []ArtistSearchCandidate
}

type albumGroupKey struct {
	artistNorm string
	albumNorm  string
	releaseDir string
}

type entitySnapshot struct {
	albums      []AlbumGroup
	albumByKey  map[string]int
	artists     []ArtistGroup
	artistByKey map[string]int
}

func normalizeReleaseDir(relPath, normAlbum string) string {
	dir := path.Dir(path.Clean(strings.ReplaceAll(relPath, "\\", "/")))
	if dir == "." || dir == "/" || dir == "" {
		return "."
	}
	leaf := path.Base(dir)
	parent := path.Dir(dir)
	// Strip disc/CD subdirectory only when nested under an album parent directory
	// and the leaf does not itself match the album's normalized title.
	if parent != "." && parent != "/" && parent != "" && discDirPattern.MatchString(leaf) {
		if normalizeSearchText(leaf) != normAlbum {
			return parent
		}
	}
	return dir
}

func buildEntitySnapshot(entries []MediaEntry) entitySnapshot {
	if len(entries) == 0 {
		return entitySnapshot{}
	}

	type albumAcc struct {
		key         albumGroupKey
		keyStr      string
		title       string
		artist      string
		tracks      []MediaEntry
		seenRelPath map[string]struct{}
	}

	albumMap := make(map[albumGroupKey]*albumAcc)
	for i := range entries {
		e := entries[i]
		if e.normAlbum == "" || strings.TrimSpace(e.Metadata.Album) == "" {
			continue
		}
		effArtist := strings.TrimSpace(e.Metadata.AlbumArtist)
		if effArtist == "" {
			effArtist = strings.TrimSpace(e.Metadata.Artist)
		}
		normEffArtist := normalizeSearchText(effArtist)
		relDir := normalizeReleaseDir(e.RelPath, e.normAlbum)
		k := albumGroupKey{
			artistNorm: normEffArtist,
			albumNorm:  e.normAlbum,
			releaseDir: relDir,
		}
		acc, ok := albumMap[k]
		if !ok {
			acc = &albumAcc{
				key:         k,
				keyStr:      relDir + "\x00" + normEffArtist + "\x00" + e.normAlbum,
				title:       strings.TrimSpace(e.Metadata.Album),
				artist:      effArtist,
				seenRelPath: make(map[string]struct{}),
			}
			albumMap[k] = acc
		} else {
			if acc.artist == "" && effArtist != "" {
				acc.artist = effArtist
			}
		}
		if _, dup := acc.seenRelPath[e.RelPath]; dup {
			continue
		}
		acc.seenRelPath[e.RelPath] = struct{}{}
		acc.tracks = append(acc.tracks, e)
	}

	albums := make([]AlbumGroup, 0, len(albumMap))
	for _, acc := range albumMap {
		sortAlbumTracks(acc.tracks)

		var totalDur time.Duration
		discSet := make(map[int]struct{})
		for _, tr := range acc.tracks {
			if tr.Metadata.Duration > 0 {
				totalDur += tr.Metadata.Duration
			}
			if tr.Metadata.DiscNumber > 0 {
				discSet[tr.Metadata.DiscNumber] = struct{}{}
			}
		}
		discCount := len(discSet)
		if discCount == 0 && len(acc.tracks) > 0 {
			discCount = 1
		}

		normTitle := normalizeSearchText(acc.title)
		normArtist := normalizeSearchText(acc.artist)
		titleTokens := strings.Fields(normTitle)
		artistTokens := strings.Fields(normArtist)
		var normArtistAlbum string
		var artistAlbumTokens []string
		if normArtist != "" && normTitle != "" {
			normArtistAlbum = normArtist + " " + normTitle
			artistAlbumTokens = make([]string, 0, len(artistTokens)+len(titleTokens))
			artistAlbumTokens = append(artistAlbumTokens, artistTokens...)
			artistAlbumTokens = append(artistAlbumTokens, titleTokens...)
		} else {
			normArtistAlbum = normTitle
			artistAlbumTokens = titleTokens
		}

		albums = append(albums, AlbumGroup{
			Key:               acc.keyStr,
			Title:             acc.title,
			Artist:            acc.artist,
			ReleaseDir:        acc.key.releaseDir,
			TrackCount:        len(acc.tracks),
			DiscCount:         discCount,
			TotalDuration:     totalDur,
			Tracks:            acc.tracks,
			normTitle:         normTitle,
			titleTokens:       titleTokens,
			normArtist:        normArtist,
			artistTokens:      artistTokens,
			normArtistAlbum:   normArtistAlbum,
			artistAlbumTokens: artistAlbumTokens,
			lowerTitle:        strings.ToLower(acc.title),
		})
	}

	sort.Slice(albums, func(i, j int) bool {
		if albums[i].lowerTitle != albums[j].lowerTitle {
			return albums[i].lowerTitle < albums[j].lowerTitle
		}
		la := strings.ToLower(albums[i].Artist)
		lb := strings.ToLower(albums[j].Artist)
		if la != lb {
			return la < lb
		}
		if albums[i].ReleaseDir != albums[j].ReleaseDir {
			return albums[i].ReleaseDir < albums[j].ReleaseDir
		}
		return albums[i].Key < albums[j].Key
	})

	albumByKey := make(map[string]int, len(albums))
	for i := range albums {
		albumByKey[albums[i].Key] = i
	}

	type artistAcc struct {
		normKey      string
		name         string
		ownedAlbumIx []int
		appearsIx    map[int]struct{}
		seenTracks   map[string]struct{}
	}

	artistMap := make(map[string]*artistAcc)
	ensureArtist := func(rawName, normName string) *artistAcc {
		if normName == "" {
			return nil
		}
		acc, ok := artistMap[normName]
		if !ok {
			acc = &artistAcc{
				normKey:    normName,
				name:       strings.TrimSpace(rawName),
				appearsIx:  make(map[int]struct{}),
				seenTracks: make(map[string]struct{}),
			}
			artistMap[normName] = acc
		}
		return acc
	}

	// Associate owned albums and compilation appearances from grouped albums.
	for albIdx := range albums {
		alb := &albums[albIdx]
		if owner := ensureArtist(alb.Artist, alb.normArtist); owner != nil {
			owner.ownedAlbumIx = append(owner.ownedAlbumIx, albIdx)
		}
		for _, tr := range alb.Tracks {
			if tr.normArtist == "" || tr.normArtist == alb.normArtist {
				continue
			}
			if featured := ensureArtist(tr.Metadata.Artist, tr.normArtist); featured != nil {
				featured.appearsIx[albIdx] = struct{}{}
			}
		}
	}

	// Count unique tracks per artist (including tracks without Album metadata).
	for i := range entries {
		e := &entries[i]
		if aa := strings.TrimSpace(e.Metadata.AlbumArtist); aa != "" {
			if normAA := normalizeSearchText(aa); normAA != "" {
				if acc := ensureArtist(aa, normAA); acc != nil {
					acc.seenTracks[e.RelPath] = struct{}{}
				}
			}
		}
		if e.normArtist != "" {
			if acc := ensureArtist(e.Metadata.Artist, e.normArtist); acc != nil {
				acc.seenTracks[e.RelPath] = struct{}{}
			}
		}
	}

	artists := make([]ArtistGroup, 0, len(artistMap))
	for _, acc := range artistMap {
		owned := make([]AlbumGroup, 0, len(acc.ownedAlbumIx))
		for _, ix := range acc.ownedAlbumIx {
			owned = append(owned, albums[ix])
		}
		appears := make([]AlbumGroup, 0, len(acc.appearsIx))
		for ix := range acc.appearsIx {
			appears = append(appears, albums[ix])
		}
		sort.Slice(appears, func(i, j int) bool {
			if appears[i].lowerTitle != appears[j].lowerTitle {
				return appears[i].lowerTitle < appears[j].lowerTitle
			}
			return appears[i].Key < appears[j].Key
		})

		artists = append(artists, ArtistGroup{
			Key:        acc.normKey,
			Name:       acc.name,
			Albums:     owned,
			AppearsOn:  appears,
			TrackCount: len(acc.seenTracks),
			normName:   acc.normKey,
			nameTokens: strings.Fields(acc.normKey),
			lowerName:  strings.ToLower(acc.name),
		})
	}

	sort.Slice(artists, func(i, j int) bool {
		if artists[i].lowerName != artists[j].lowerName {
			return artists[i].lowerName < artists[j].lowerName
		}
		return artists[i].Key < artists[j].Key
	})

	artistByKey := make(map[string]int, len(artists))
	for i := range artists {
		artistByKey[artists[i].Key] = i
	}

	return entitySnapshot{
		albums:      albums,
		albumByKey:  albumByKey,
		artists:     artists,
		artistByKey: artistByKey,
	}
}

func sortAlbumTracks(tracks []MediaEntry) {
	hasExplicitDisc := false
	for i := range tracks {
		if tracks[i].Metadata.DiscNumber > 0 {
			hasExplicitDisc = true
			break
		}
	}

	effectiveDisc := func(d int) int {
		if !hasExplicitDisc {
			return 0
		}
		if d > 0 {
			return d
		}
		// Unnumbered tracks sort after explicitly numbered discs.
		return math.MaxInt
	}

	sort.Slice(tracks, func(i, j int) bool {
		di := effectiveDisc(tracks[i].Metadata.DiscNumber)
		dj := effectiveDisc(tracks[j].Metadata.DiscNumber)
		if di != dj {
			return di < dj
		}
		ti := tracks[i].Metadata.TrackNumber
		tj := tracks[j].Metadata.TrackNumber
		if (ti > 0) != (tj > 0) {
			return ti > 0
		}
		if ti != tj {
			return ti < tj
		}
		if tracks[i].normStemNoTrack != tracks[j].normStemNoTrack {
			return tracks[i].normStemNoTrack < tracks[j].normStemNoTrack
		}
		return tracks[i].RelPath < tracks[j].RelPath
	})
}

func cloneAlbumGroup(a AlbumGroup) AlbumGroup {
	if len(a.Tracks) > 0 {
		tracksCopy := make([]MediaEntry, len(a.Tracks))
		copy(tracksCopy, a.Tracks)
		a.Tracks = tracksCopy
	}
	return a
}

func cloneArtistGroup(a ArtistGroup) ArtistGroup {
	if len(a.Albums) > 0 {
		albumsCopy := make([]AlbumGroup, len(a.Albums))
		for i := range a.Albums {
			albumsCopy[i] = cloneAlbumGroup(a.Albums[i])
		}
		a.Albums = albumsCopy
	}
	if len(a.AppearsOn) > 0 {
		appCopy := make([]AlbumGroup, len(a.AppearsOn))
		for i := range a.AppearsOn {
			appCopy[i] = cloneAlbumGroup(a.AppearsOn[i])
		}
		a.AppearsOn = appCopy
	}
	return a
}

// SearchTracks searches local tracks (equivalent to Search).
func (idx *MediaIndex) SearchTracks(ctx context.Context, query string) (SearchResult, error) {
	return idx.Search(ctx, query)
}

// SearchAlbums searches deterministically grouped local albums by title and artist.
func (idx *MediaIndex) SearchAlbums(ctx context.Context, query string) (AlbumSearchResult, error) {
	if idx == nil {
		return AlbumSearchResult{Status: MatchNone}, nil
	}
	if err := idx.prepareForQuery(ctx); err != nil {
		idx.mu.RLock()
		empty := len(idx.albums) == 0
		idx.mu.RUnlock()
		if empty {
			return AlbumSearchResult{Status: MatchNone}, err
		}
	}

	normQuery := normalizeSearchText(query)
	if normQuery == "" {
		return AlbumSearchResult{Status: MatchNone}, nil
	}
	queryTokens := strings.Fields(normQuery)

	idx.mu.RLock()
	albums := idx.albums
	idx.mu.RUnlock()

	var top [MaxAmbiguousCandidates]AlbumSearchCandidate
	topCount := 0
	for i := range albums {
		score := scoreAlbum(normQuery, queryTokens, &albums[i])
		if score < DefaultMinMatchScore {
			continue
		}
		cand := AlbumSearchCandidate{
			Album: albums[i],
			Score: score,
		}
		if topCount < MaxAmbiguousCandidates {
			top[topCount] = cand
			topCount++
			for k := topCount - 1; k > 0 && albumCandidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		} else if albumCandidateOutranks(&cand, &top[MaxAmbiguousCandidates-1]) {
			top[MaxAmbiguousCandidates-1] = cand
			for k := MaxAmbiguousCandidates - 1; k > 0 && albumCandidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		}
	}

	if topCount == 0 {
		return AlbumSearchResult{Status: MatchNone}, nil
	}
	if topCount > 1 && top[0].Score-top[1].Score < DefaultAmbiguityDelta {
		cands := make([]AlbumSearchCandidate, topCount)
		for i := 0; i < topCount; i++ {
			cands[i] = AlbumSearchCandidate{
				Album: cloneAlbumGroup(top[i].Album),
				Score: top[i].Score,
			}
		}
		return AlbumSearchResult{
			Status:     MatchAmbiguous,
			Score:      top[0].Score,
			Candidates: cands,
		}, nil
	}

	best := cloneAlbumGroup(top[0].Album)
	return AlbumSearchResult{
		Status: MatchFound,
		Album:  &best,
		Score:  top[0].Score,
	}, nil
}

// SearchArtists searches deterministically grouped local artists.
func (idx *MediaIndex) SearchArtists(ctx context.Context, query string) (ArtistSearchResult, error) {
	if idx == nil {
		return ArtistSearchResult{Status: MatchNone}, nil
	}
	if err := idx.prepareForQuery(ctx); err != nil {
		idx.mu.RLock()
		empty := len(idx.artists) == 0
		idx.mu.RUnlock()
		if empty {
			return ArtistSearchResult{Status: MatchNone}, err
		}
	}

	normQuery := normalizeSearchText(query)
	if normQuery == "" {
		return ArtistSearchResult{Status: MatchNone}, nil
	}
	queryTokens := strings.Fields(normQuery)

	idx.mu.RLock()
	artists := idx.artists
	idx.mu.RUnlock()

	var top [MaxAmbiguousCandidates]ArtistSearchCandidate
	topCount := 0
	for i := range artists {
		score := scoreFieldTokens(normQuery, queryTokens, artists[i].normName, artists[i].nameTokens)
		if score < DefaultMinMatchScore {
			continue
		}
		cand := ArtistSearchCandidate{
			Artist: artists[i],
			Score:  score,
		}
		if topCount < MaxAmbiguousCandidates {
			top[topCount] = cand
			topCount++
			for k := topCount - 1; k > 0 && artistCandidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		} else if artistCandidateOutranks(&cand, &top[MaxAmbiguousCandidates-1]) {
			top[MaxAmbiguousCandidates-1] = cand
			for k := MaxAmbiguousCandidates - 1; k > 0 && artistCandidateOutranks(&top[k], &top[k-1]); k-- {
				top[k], top[k-1] = top[k-1], top[k]
			}
		}
	}

	if topCount == 0 {
		return ArtistSearchResult{Status: MatchNone}, nil
	}
	if topCount > 1 && top[0].Score-top[1].Score < DefaultAmbiguityDelta {
		cands := make([]ArtistSearchCandidate, topCount)
		for i := 0; i < topCount; i++ {
			cands[i] = ArtistSearchCandidate{
				Artist: cloneArtistGroup(top[i].Artist),
				Score:  top[i].Score,
			}
		}
		return ArtistSearchResult{
			Status:     MatchAmbiguous,
			Score:      top[0].Score,
			Candidates: cands,
		}, nil
	}

	best := cloneArtistGroup(top[0].Artist)
	return ArtistSearchResult{
		Status: MatchFound,
		Artist: &best,
		Score:  top[0].Score,
	}, nil
}

// GetAlbum retrieves an album and its ordered tracks by AlbumGroup.Key.
func (idx *MediaIndex) GetAlbum(ctx context.Context, albumKey string) (AlbumGroup, bool, error) {
	if idx == nil || albumKey == "" {
		return AlbumGroup{}, false, nil
	}
	if err := idx.prepareForQuery(ctx); err != nil {
		idx.mu.RLock()
		empty := len(idx.albums) == 0
		idx.mu.RUnlock()
		if empty {
			return AlbumGroup{}, false, err
		}
	}

	idx.mu.RLock()
	pos, ok := idx.albumByKey[albumKey]
	var out AlbumGroup
	if ok && pos >= 0 && pos < len(idx.albums) {
		out = cloneAlbumGroup(idx.albums[pos])
	} else {
		ok = false
	}
	idx.mu.RUnlock()
	return out, ok, nil
}

// GetArtist retrieves an artist and their albums by ArtistGroup.Key or display name.
func (idx *MediaIndex) GetArtist(ctx context.Context, artistKeyOrName string) (ArtistGroup, bool, error) {
	if idx == nil || strings.TrimSpace(artistKeyOrName) == "" {
		return ArtistGroup{}, false, nil
	}
	if err := idx.prepareForQuery(ctx); err != nil {
		idx.mu.RLock()
		empty := len(idx.artists) == 0
		idx.mu.RUnlock()
		if empty {
			return ArtistGroup{}, false, err
		}
	}

	normKey := normalizeSearchText(artistKeyOrName)
	idx.mu.RLock()
	pos, ok := idx.artistByKey[artistKeyOrName]
	if !ok && normKey != "" {
		pos, ok = idx.artistByKey[normKey]
	}
	var out ArtistGroup
	if ok && pos >= 0 && pos < len(idx.artists) {
		out = cloneArtistGroup(idx.artists[pos])
	} else {
		ok = false
	}
	idx.mu.RUnlock()
	return out, ok, nil
}

func scoreAlbum(normQuery string, queryTokens []string, a *AlbumGroup) float64 {
	best := 0.0
	if a.normTitle != "" {
		if s := scoreFieldTokens(normQuery, queryTokens, a.normTitle, a.titleTokens) * 1.00; s > best {
			best = s
			if best == 1.0 {
				return 1.0
			}
		}
	}
	if a.normArtistAlbum != "" && best < 0.95 {
		if s := scoreFieldTokens(normQuery, queryTokens, a.normArtistAlbum, a.artistAlbumTokens) * 0.95; s > best {
			best = s
		}
	}
	if a.normArtist != "" && best < 0.75 {
		if s := scoreFieldTokens(normQuery, queryTokens, a.normArtist, a.artistTokens) * 0.75; s > best {
			best = s
		}
	}
	return best
}

func albumCandidateOutranks(a, b *AlbumSearchCandidate) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	if a.Album.lowerTitle != b.Album.lowerTitle {
		return a.Album.lowerTitle < b.Album.lowerTitle
	}
	return a.Album.Key < b.Album.Key
}

func artistCandidateOutranks(a, b *ArtistSearchCandidate) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	if a.Artist.lowerName != b.Artist.lowerName {
		return a.Artist.lowerName < b.Artist.lowerName
	}
	return a.Artist.Key < b.Artist.Key
}
