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

package discord

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
)

type failingMediaCatalogue struct{}

func (failingMediaCatalogue) ListMediaTracks(_ context.Context) ([]audio.MediaCatalogueEntry, error) {
	return nil, errors.New("catalogue read error")
}
func (failingMediaCatalogue) UpsertMediaTracks(_ context.Context, _ []audio.MediaCatalogueEntry) error {
	return nil
}
func (failingMediaCatalogue) SyncMediaTracks(_ context.Context, _ []audio.MediaCatalogueEntry) error {
	return nil
}
func (failingMediaCatalogue) DeleteMediaTrack(_ context.Context, _ string) error { return nil }

func makeSearchSlashInteraction(t *testing.T, guildID, userID snowflake.ID, opts []map[string]any) *events.ApplicationCommandInteractionCreate {
	t.Helper()
	payload := map[string]any{
		"id": "10", "application_id": "20", "type": 2,
		"guild_id": guildID.String(),
		"channel":  map[string]any{"id": "600", "type": 0},
		"member":   map[string]any{"user": map[string]any{"id": userID.String(), "username": "searcher"}},
		"data": map[string]any{
			"id":      "30",
			"name":    "search",
			"type":    1,
			"options": opts,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal error: %v", err)
	}
	var inter disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal(raw, &inter); err != nil {
		t.Fatalf("Unmarshal error: %v", err)
	}
	return &events.ApplicationCommandInteractionCreate{ApplicationCommandInteraction: inter}
}

func TestSearchCommandDiscoveryModesValidationAndVoiceIndependence(t *testing.T) {
	mediaRoot := t.TempDir()
	stats := make(map[string]os.FileInfo)
	mustWrite := func(rel string) {
		p := filepath.Join(mediaRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatalf("MkdirAll error: %v", err)
		}
		if err := os.WriteFile(p, []byte("audio"), 0o600); err != nil {
			t.Fatalf("WriteFile error: %v", err)
		}
		st, err := os.Stat(p)
		if err != nil {
			t.Fatalf("Stat error: %v", err)
		}
		stats[rel] = st
	}

	mustWrite("Pink Floyd/The Wall/01 - Comfortably Numb.mp3")
	mustWrite("Pink Floyd/Dark Side/01 - Time.mp3")
	mustWrite("Other/Greatest Hits/01 - Comfortably Numb (Live).mp3")
	mustWrite("Other2/Greatest Hits/01 - Another Song.mp3")

	cat := &testMediaCatalogue{
		entries: []audio.MediaCatalogueEntry{
			{RelPath: "Pink Floyd/The Wall/01 - Comfortably Numb.mp3", Filename: "01 - Comfortably Numb", Metadata: audio.TrackMetadata{Title: "Comfortably Numb", Artist: "Pink Floyd", AlbumArtist: "Pink Floyd", Album: "The Wall", TrackNumber: 1, Duration: 382 * time.Second, Provider: "local"}},
			{RelPath: "Pink Floyd/Dark Side/01 - Time.mp3", Filename: "01 - Time", Metadata: audio.TrackMetadata{Title: "Time", Artist: "Pink Floyd", AlbumArtist: "Pink Floyd", Album: "Dark Side of the Moon", TrackNumber: 1, Duration: 413 * time.Second, Provider: "local"}},
			{RelPath: "Other/Greatest Hits/01 - Comfortably Numb (Live).mp3", Filename: "01 - Comfortably Numb (Live)", Metadata: audio.TrackMetadata{Title: "Comfortably Numb (Live)", Artist: "Other", AlbumArtist: "Other", Album: "Greatest Hits", TrackNumber: 1, Duration: 390 * time.Second, Provider: "local"}},
			{RelPath: "Other2/Greatest Hits/01 - Another Song.mp3", Filename: "01 - Another Song", Metadata: audio.TrackMetadata{Title: "Another Song", Artist: "Other2", AlbumArtist: "Other2", Album: "Greatest Hits", TrackNumber: 1, Duration: 200 * time.Second, Provider: "local"}},
		},
	}
	for i := range cat.entries {
		st := stats[cat.entries[i].RelPath]
		cat.entries[i].Size = st.Size()
		cat.entries[i].ModTimeNs = st.ModTime().UTC().UnixNano()
	}

	idx := audio.NewMediaIndex(audio.MediaIndexOptions{
		RootDir:      mediaRoot,
		Catalogue:    cat,
		DisableProbe: true,
		RefreshTTL:   time.Hour,
	})
	defer func() { _ = idx.Close(context.Background()) }()
	if err := idx.Refresh(context.Background()); err != nil {
		t.Fatalf("idx.Refresh() error: %v", err)
	}

	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{ID: "primary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token1"), Gateway: newStubGateway()},
		},
		Version:      "v0.1.0",
		MediaRootDir: mediaRoot,
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()
	if err := reg.Open(context.Background()); err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	reg.router.mediaIndex = idx
	bot1, _ := reg.Identity("primary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})

	vt := newFakeVoiceTarget()
	pb, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager() error: %v", err)
	}
	defer func() { _ = pb.Shutdown(context.Background()) }()
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pb }

	var joinCalls int
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error {
		joinCalls++
		return nil
	}
	// User is NOT in any voice channel!
	reg.router.voiceStateFn = func(_ *Client, _, _ snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{}, false
	}

	ctx := context.Background()
	const guildID = snowflake.ID(10)

	// 1. Prefix parsing checks.
	if cmd, arg, ok := parsePlaybackCommand(`!search Pink Floyd`); !ok || cmd != "search" || arg != "Pink Floyd" {
		t.Fatalf("parsePlaybackCommand(!search Pink Floyd) = (%q, %q, %v)", cmd, arg, ok)
	}
	if cmd, arg, ok := parsePlaybackCommand(`!search`); !ok || cmd != "search" || arg != "" {
		t.Fatalf("parsePlaybackCommand(!search) = (%q, %q, %v)", cmd, arg, ok)
	}

	// 2. Automatic discovery without voice channel returns Artists, Albums, Tracks without mutating queue/voice.
	autoOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: "Pink Floyd", GuildID: guildID, AuthorID: 99,
	})
	if autoOut.Presentation == nil || autoOut.Presentation.Tone != ToneInfo || !strings.Contains(autoOut.Presentation.Title, "Search Results") {
		t.Fatalf("auto search outcome = %+v", autoOut.Presentation)
	}
	plain := RenderPlainText(*autoOut.Presentation)
	for _, want := range []string{"Artists:", "Pink Floyd", "Albums:", "Dark Side of the Moon", "Tracks:", "Comfortably Numb"} {
		if !strings.Contains(plain, want) {
			t.Fatalf("auto search output missing %q:\n%s", want, plain)
		}
	}

	// 3. Explicit --artist, --album, --track restrict to requested category.
	artOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: `--artist "Pink Floyd"`, GuildID: guildID, AuthorID: 99,
	})
	artPlain := RenderPlainText(*artOut.Presentation)
	if !strings.Contains(artPlain, "Artists:") || strings.Contains(artPlain, "Albums:") || strings.Contains(artPlain, "Tracks:") {
		t.Fatalf("explicit artist search leaked other categories:\n%s", artPlain)
	}

	albOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: `--album "The Wall"`, GuildID: guildID, AuthorID: 99,
	})
	albPlain := RenderPlainText(*albOut.Presentation)
	if !strings.Contains(albPlain, "Albums:") || !strings.Contains(albPlain, "The Wall") || strings.Contains(albPlain, "Tracks:") {
		t.Fatalf("explicit album search unexpected:\n%s", albPlain)
	}

	trOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: `--track "Comfortably Numb"`, GuildID: guildID, AuthorID: 99,
	})
	trPlain := RenderPlainText(*trOut.Presentation)
	if !strings.Contains(trPlain, "Tracks:") || !strings.Contains(trPlain, "06:22") || strings.Contains(trPlain, "Albums:") {
		t.Fatalf("explicit track search unexpected:\n%s", trPlain)
	}

	// 4. Ambiguous album results ("Greatest Hits" matches 2 albums).
	ambAlb := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: `--album "Greatest Hits"`, GuildID: guildID, AuthorID: 99,
	})
	ambPlain := RenderPlainText(*ambAlb.Presentation)
	if !strings.Contains(ambPlain, "Other") || !strings.Contains(ambPlain, "Other2") {
		t.Fatalf("ambiguous album search missing candidates:\n%s", ambPlain)
	}

	// 5. No results, empty queries, invalid & conflicting flags.
	noneOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: "nonexistent xyzzy", GuildID: guildID, AuthorID: 99,
	})
	if noneOut.Presentation == nil || noneOut.Presentation.Title != "No Search Results" {
		t.Fatalf("no-results outcome = %+v", noneOut.Presentation)
	}
	for _, bad := range []string{"", "   ", "--bogus foo", "--album --track foo"} {
		badOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
			Command: "search", Arg: bad, GuildID: guildID, AuthorID: 99,
		})
		if badOut.Presentation == nil || badOut.Presentation.Tone != ToneError {
			t.Fatalf("expected ToneError for %q, got %+v", bad, badOut.Presentation)
		}
	}

	// 6. Existing playback command (!play) STILL requires voice channel!
	playNoVoice := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "Comfortably Numb", GuildID: guildID, AuthorID: 99,
	})
	if playNoVoice.Presentation == nil || playNoVoice.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*playNoVoice.Presentation), "Join a voice channel") {
		t.Fatalf("!play without voice should still fail, got %+v", playNoVoice.Presentation)
	}

	// Verify queue and voice were never touched by any search.
	if joinCalls != 0 {
		t.Fatalf("search triggered %d voice joins", joinCalls)
	}
	if snap := pb.Snapshot(guildID); snap.Current != nil || len(snap.Queue) != 0 {
		t.Fatalf("search mutated playback queue: %+v", snap)
	}

	// 7. Slash /search execution without a voice channel (query, artist, album, track, conflict).
	var syncPres ResponsePresentation
	deferredCh := make(chan ResponsePresentation, 1)
	reg.router.respondPresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation, _ bool) error {
		syncPres = p
		return nil
	}
	reg.router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error { return nil }
	reg.router.updatePresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
		deferredCh <- p
		return nil
	}

	// Conflicting slash options rejected synchronously.
	reg.router.HandleInteraction(bot1.Client, makeSearchSlashInteraction(t, guildID, 99, []map[string]any{
		{"name": "query", "type": 3, "value": "Pink Floyd"},
		{"name": "album", "type": 3, "value": "The Wall"},
	}))
	if syncPres.Tone != ToneError {
		t.Fatalf("conflicting slash /search should fail synchronously, got %+v", syncPres)
	}

	// Valid slash /search album:The Wall succeeds without voice channel.
	reg.router.HandleInteraction(bot1.Client, makeSearchSlashInteraction(t, guildID, 99, []map[string]any{
		{"name": "album", "type": 3, "value": "The Wall"},
	}))
	var deferredPres ResponsePresentation
	select {
	case deferredPres = <-deferredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deferred slash /search response")
	}
	if !strings.Contains(deferredPres.Title, "Search Results") || !strings.Contains(deferredPres.Description, "The Wall") {
		t.Fatalf("slash /search album outcome = %+v", deferredPres)
	}

	// 8. Search error handling when mediaIndex is unavailable or Scan fails.
	reg.router.mediaIndex = nil
	nilIdxOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: "Pink Floyd", GuildID: guildID, AuthorID: 99,
	})
	if nilIdxOut.Presentation == nil || nilIdxOut.Presentation.Tone != ToneError {
		t.Fatalf("expected error when mediaIndex is nil, got %+v", nilIdxOut.Presentation)
	}

	errIdx := audio.NewMediaIndex(audio.MediaIndexOptions{
		RootDir:      filepath.Join(t.TempDir(), "missing"),
		Catalogue:    failingMediaCatalogue{},
		DisableProbe: true,
	})
	reg.router.mediaIndex = errIdx
	errOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "search", Arg: "Pink Floyd", GuildID: guildID, AuthorID: 99,
	})
	if errOut.Presentation == nil || errOut.Presentation.Tone != ToneError {
		t.Fatalf("expected error on MediaIndex failure, got %+v", errOut.Presentation)
	}

	// 9. Help output reflects !search / /search.
	helpText, ok := FormatHelp("search")
	if !ok || !strings.Contains(helpText, "!search") || !strings.Contains(helpText, "/search") {
		t.Fatalf("FormatHelp(\"search\") = (%q, %v)", helpText, ok)
	}
}
