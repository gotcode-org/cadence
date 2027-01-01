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

func TestParsePlayArgsFlagsQuotesAndErrors(t *testing.T) {
	cases := []struct {
		name      string
		raw       string
		slashMode string
		isSlash   bool
		wantMode  playSearchMode
		wantQuery string
		wantFile  bool
		wantErr   bool
	}{
		{name: "auto default", raw: "Got Your Six", wantMode: playModeAuto, wantQuery: "Got Your Six"},
		{name: "track long", raw: "--track Wash It All Away", wantMode: playModeTrack, wantQuery: "Wash It All Away"},
		{name: "track short", raw: "-t Wash It All Away", wantMode: playModeTrack, wantQuery: "Wash It All Away"},
		{name: "album quoted", raw: `--album "Got Your Six"`, wantMode: playModeAlbum, wantQuery: "Got Your Six"},
		{name: "album short single-quoted", raw: `-a 'Neon Horizons'`, wantMode: playModeAlbum, wantQuery: "Neon Horizons"},
		{name: "artist long", raw: `--artist "Five Finger Death Punch"`, wantMode: playModeArtist, wantQuery: "Five Finger Death Punch"},
		{name: "artist short", raw: `-r "Five Finger Death Punch"`, wantMode: playModeArtist, wantQuery: "Five Finger Death Punch"},
		{name: "end of options marker", raw: `-- -leading-dash-song`, wantMode: playModeAuto, wantQuery: "-leading-dash-song"},
		{name: "track then end of options", raw: `-t -- -weird`, wantMode: playModeTrack, wantQuery: "-weird"},
		{name: "file prefix in auto", raw: `file:Artist/Song.mp3`, wantMode: playModeAuto, wantQuery: "Artist/Song.mp3", wantFile: true},
		{name: "file prefix in track", raw: `--track file:Artist/Song.mp3`, wantMode: playModeTrack, wantQuery: "Artist/Song.mp3", wantFile: true},
		{name: "slash mode album", raw: "Got Your Six", slashMode: "album", isSlash: true, wantMode: playModeAlbum, wantQuery: "Got Your Six"},
		{name: "slash mode artist", raw: "FFDP", slashMode: "artist", isSlash: true, wantMode: playModeArtist, wantQuery: "FFDP"},
		{name: "conflicting flags", raw: `--album --track foo`, wantErr: true},
		{name: "unknown flag", raw: `--bogus foo`, wantErr: true},
		{name: "missing query", raw: `--album`, wantErr: true},
		{name: "empty quotes", raw: `--album ""`, wantErr: true},
		{name: "file in album rejected", raw: `--album file:a.mp3`, wantErr: true},
		{name: "file in artist rejected", raw: `-r file:a.mp3`, wantErr: true},
		{name: "invalid slash mode", raw: "foo", slashMode: "genre", isSlash: true, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, errMsg := parsePlayArgs(tc.raw, tc.slashMode, tc.isSlash)
			if tc.wantErr {
				if errMsg == "" {
					t.Fatalf("expected error, got req=%+v", req)
				}
				return
			}
			if errMsg != "" {
				t.Fatalf("unexpected error: %s", errMsg)
			}
			if req.mode != tc.wantMode || req.query != tc.wantQuery || req.explicitFile != tc.wantFile {
				t.Fatalf("got %+v, want mode=%v query=%q file=%v", req, tc.wantMode, tc.wantQuery, tc.wantFile)
			}
		})
	}
}

func TestPlayModesAlbumQueueingArtistListingAndMultiIdentity(t *testing.T) {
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

	// Build library:
	// 1. Five Finger Death Punch / Got Your Six (has title track "Got Your Six" + 2 more tracks across 2 discs)
	mustWrite("FFDP/Got Your Six/Disc 1/01 - Got Your Six.mp3")
	mustWrite("FFDP/Got Your Six/Disc 1/02 - Jekyll and Hyde.mp3")
	mustWrite("FFDP/Got Your Six/Disc 2/01 - Wash It All Away.mp3")
	// 2. Five Finger Death Punch / Wrong Side of Heaven
	mustWrite("FFDP/Wrong Side/01 - Lift Me Up.mp3")
	// 3. Compilation where FFDP appears on a track
	mustWrite("Compilations/Metal Hits/01 - Compilation Track.mp3")
	// 4. Separate album with no homonymous title track
	mustWrite("Midnight Echo/Neon Horizons/01 - Intro.mp3")
	mustWrite("Midnight Echo/Neon Horizons/02 - Drive.mp3")

	cat := &testMediaCatalogue{
		entries: []audio.MediaCatalogueEntry{
			{RelPath: "FFDP/Got Your Six/Disc 2/01 - Wash It All Away.mp3", Filename: "01 - Wash It All Away", Metadata: audio.TrackMetadata{Title: "Wash It All Away", Artist: "Five Finger Death Punch", AlbumArtist: "Five Finger Death Punch", Album: "Got Your Six", DiscNumber: 2, TrackNumber: 1, Duration: 225 * time.Second, Provider: "local"}},
			{RelPath: "FFDP/Got Your Six/Disc 1/02 - Jekyll and Hyde.mp3", Filename: "02 - Jekyll and Hyde", Metadata: audio.TrackMetadata{Title: "Jekyll and Hyde", Artist: "Five Finger Death Punch", AlbumArtist: "Five Finger Death Punch", Album: "Got Your Six", DiscNumber: 1, TrackNumber: 2, Duration: 206 * time.Second, Provider: "local"}},
			{RelPath: "FFDP/Got Your Six/Disc 1/01 - Got Your Six.mp3", Filename: "01 - Got Your Six", Metadata: audio.TrackMetadata{Title: "Got Your Six", Artist: "Five Finger Death Punch", AlbumArtist: "Five Finger Death Punch", Album: "Got Your Six", DiscNumber: 1, TrackNumber: 1, Duration: 178 * time.Second, Provider: "local", ArtworkURL: "https://example.com/art.jpg"}},
			{RelPath: "FFDP/Wrong Side/01 - Lift Me Up.mp3", Filename: "01 - Lift Me Up", Metadata: audio.TrackMetadata{Title: "Lift Me Up", Artist: "Five Finger Death Punch", AlbumArtist: "Five Finger Death Punch", Album: "Wrong Side of Heaven", DiscNumber: 1, TrackNumber: 1, Duration: 246 * time.Second, Provider: "local"}},
			{RelPath: "Compilations/Metal Hits/01 - Compilation Track.mp3", Filename: "01 - Compilation Track", Metadata: audio.TrackMetadata{Title: "Compilation Track", Artist: "Five Finger Death Punch", AlbumArtist: "Various Artists", Album: "Metal Hits", DiscNumber: 1, TrackNumber: 1, Duration: 190 * time.Second, Provider: "local"}},
			{RelPath: "Midnight Echo/Neon Horizons/02 - Drive.mp3", Filename: "02 - Drive", Metadata: audio.TrackMetadata{Title: "Drive", Artist: "Midnight Echo", AlbumArtist: "Midnight Echo", Album: "Neon Horizons", DiscNumber: 1, TrackNumber: 2, Duration: 210 * time.Second, Provider: "local"}},
			{RelPath: "Midnight Echo/Neon Horizons/01 - Intro.mp3", Filename: "01 - Intro", Metadata: audio.TrackMetadata{Title: "Intro", Artist: "Midnight Echo", AlbumArtist: "Midnight Echo", Album: "Neon Horizons", DiscNumber: 1, TrackNumber: 1, Duration: 90 * time.Second, Provider: "local"}},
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
			{ID: "secondary", Token: config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token2"), Gateway: newStubGateway()},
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
	bot2, _ := reg.Identity("secondary")
	bot1.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1001}})
	bot2.Client.onReady(&events.Ready{User: disgodiscord.OAuth2User{ID: 1002}})
	reg.router.replyPresFn = func(_ *Client, _ context.Context, _ snowflake.ID, _ ResponsePresentation) {}

	chID := snowflake.ID(500)
	reg.router.voiceStateFn = func(_ *Client, guildID, userID snowflake.ID) (disgodiscord.VoiceState, bool) {
		return disgodiscord.VoiceState{GuildID: guildID, UserID: userID, ChannelID: &chID}, true
	}
	reg.router.joinFn = func(_ *BotIdentity, _ context.Context, _ snowflake.ID, _ snowflake.ID) error { return nil }

	vt1 := newFakeVoiceTarget()
	pb1, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt1,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		MaxQueueLen: 100,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(1) error: %v", err)
	}
	defer func() { _ = pb1.Shutdown(context.Background()) }()

	vt2 := newFakeVoiceTarget()
	pb2, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt2,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		MaxQueueLen: 100,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(2) error: %v", err)
	}
	defer func() { _ = pb2.Shutdown(context.Background()) }()

	reg.router.playbackFn = func(id *BotIdentity) *PlaybackManager {
		if id != nil && id.ID == "secondary" {
			return pb2
		}
		return pb1
	}

	ctx := context.Background()
	const guildID = snowflake.ID(10)

	// 1. Default !play <query> plays a track directly (does not return artist/album discovery).
	trDefault := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "Lift Me Up", GuildID: guildID, AuthorID: 99, AuthorName: "Tester",
	})
	if trDefault.Presentation == nil || trDefault.Presentation.Tone != ToneSuccess || trDefault.Presentation.Title != "Lift Me Up" {
		t.Fatalf("default track play outcome = %+v", trDefault.Presentation)
	}

	// 2. Explicit --track (-t) plays a track and preserves ambiguity handling.
	trExplicit := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "-t Drive", GuildID: guildID, AuthorID: 99,
	})
	if trExplicit.Presentation == nil || trExplicit.Presentation.Tone != ToneSuccess || !strings.Contains(trExplicit.Presentation.Title, "Queued #1") {
		t.Fatalf("explicit track play outcome = %+v", trExplicit.Presentation)
	}
	ambTrack := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: "Five Finger Death Punch", GuildID: guildID, AuthorID: 99,
	})
	if ambTrack.Presentation == nil || ambTrack.Presentation.Tone != ToneWarning || !strings.Contains(ambTrack.Presentation.Title, "Multiple Local Matches") {
		t.Fatalf("ambiguous track outcome = %+v", ambTrack.Presentation)
	}

	// 3. Explicit --album "Got Your Six" queues all 3 tracks in disc/track order.
	albOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: `--album "Got Your Six"`, GuildID: guildID, AuthorID: 99, AuthorName: "Tester",
	})
	if albOut.Presentation == nil || albOut.Presentation.Tone != ToneSuccess || !strings.Contains(albOut.Presentation.Title, "Queued Album #2–#4 — Got Your Six") {
		t.Fatalf("explicit album outcome = %+v", albOut.Presentation)
	}
	if albOut.Presentation.Thumbnail != "https://example.com/art.jpg" {
		t.Fatalf("expected album artwork thumbnail, got %q", albOut.Presentation.Thumbnail)
	}
	msg := RenderDiscordMessage(*albOut.Presentation, false)
	if len(msg.Embeds) != 1 || !strings.Contains(RenderPlainText(*albOut.Presentation), "1. Got Your Six") {
		t.Fatalf("album embed/plain mismatch: embeds=%d plain=%s", len(msg.Embeds), RenderPlainText(*albOut.Presentation))
	}
	snap := pb1.Snapshot(guildID)
	if snap.Current == nil || snap.Current.Spec.Metadata.Title != "Lift Me Up" ||
		len(snap.Queue) != 4 ||
		snap.Queue[1].Spec.Metadata.Title != "Got Your Six" ||
		snap.Queue[2].Spec.Metadata.Title != "Jekyll and Hyde" ||
		snap.Queue[3].Spec.Metadata.Title != "Wash It All Away" {
		t.Fatalf("album disc/track ordering wrong: current=%+v queue=%+v", snap.Current, snap.Queue)
	}
	if snap2 := pb2.Snapshot(guildID); snap2.Current != nil || len(snap2.Queue) != 0 {
		t.Fatalf("secondary identity should not receive primary's playback: %+v", snap2)
	}

	// 4. Explicit --artist "Five Finger Death Punch" (-r) queues FFDP's owned catalogue (4 tracks) in album/disc/track order,
	//    and does NOT include compilation appearance ("Compilation Track" on "Metal Hits").
	artOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: `-r "Five Finger Death Punch"`, GuildID: guildID, AuthorID: 99, AuthorName: "Tester",
	})
	if artOut.Presentation == nil || artOut.Presentation.Tone != ToneSuccess || !strings.Contains(artOut.Presentation.Title, "Queued Artist #5–#8 — Five Finger Death Punch") {
		t.Fatalf("explicit artist play outcome = %+v", artOut.Presentation)
	}
	snapArt := pb1.Snapshot(guildID)
	if len(snapArt.Queue) != 8 {
		t.Fatalf("expected 8 queued tracks after artist catalogue, got %d", len(snapArt.Queue))
	}
	wantArtistOrder := []string{"Got Your Six", "Jekyll and Hyde", "Wash It All Away", "Lift Me Up"}
	for i, w := range wantArtistOrder {
		if got := snapArt.Queue[4+i].Spec.Metadata.Title; got != w {
			t.Fatalf("artist catalogue track[%d] = %q, want %q", i, got, w)
		}
	}
	for _, qt := range snapArt.Queue {
		if qt.Spec.Metadata.Title == "Compilation Track" {
			t.Fatal("artist play accidentally included compilation appearance")
		}
	}

	// 5. Missing track, album, and artist return ToneError without modifying queue.
	qBefore := len(pb1.Snapshot(guildID).Queue)
	for _, missingArg := range []string{"nonexistent track", "--album nonexistent", "--artist nonexistent"} {
		mOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
			Command: "play", Arg: missingArg, GuildID: guildID, AuthorID: 99,
		})
		if mOut.Presentation == nil || mOut.Presentation.Tone != ToneError {
			t.Fatalf("missing query %q = %+v, want ToneError", missingArg, mOut.Presentation)
		}
	}
	if len(pb1.Snapshot(guildID).Queue) != qBefore {
		t.Fatal("missing queries modified queue")
	}

	// 6. Queue capacity failure on PlayBatch aborts atomically without partial mutation.
	pbSmall, err := NewPlaybackManager(PlaybackOptions{
		Voice: vt1,
		OpenTrack: func(_ context.Context, spec TrackSpec) (audio.TrackSource, error) {
			return &fakePlaybackTrack{name: spec.Source}, nil
		},
		MaxQueueLen: 2,
	})
	if err != nil {
		t.Fatalf("NewPlaybackManager(small) error: %v", err)
	}
	defer func() { _ = pbSmall.Shutdown(ctx) }()
	// Seed 1 track so only 1 queue slot remains; 4-track artist catalogue must fail atomically.
	_, _ = pbSmall.Play(ctx, guildID, TrackSpec{Source: "seed.mp3"})
	_, _ = pbSmall.Play(ctx, guildID, TrackSpec{Source: "q1.mp3"})
	reg.router.playbackFn = func(_ *BotIdentity) *PlaybackManager { return pbSmall }
	capOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: `--artist "Five Finger Death Punch"`, GuildID: guildID, AuthorID: 99,
	})
	if capOut.Presentation == nil || capOut.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*capOut.Presentation), "does not have room") {
		t.Fatalf("capacity error outcome = %+v", capOut.Presentation)
	}
	if len(pbSmall.Snapshot(guildID).Queue) != 1 {
		t.Fatalf("capacity failure caused partial queue change: %+v", pbSmall.Snapshot(guildID).Queue)
	}
	reg.router.playbackFn = func(id *BotIdentity) *PlaybackManager {
		if id != nil && id.ID == "secondary" {
			return pb2
		}
		return pb1
	}

	// 7. Missing file inside an album aborts the entire album without partial enqueue.
	missingPath := filepath.Join(mediaRoot, "Midnight Echo", "Neon Horizons", "02 - Drive.mp3")
	if err := os.Remove(missingPath); err != nil {
		t.Fatalf("Remove error: %v", err)
	}
	qBefore = len(pb1.Snapshot(guildID).Queue)
	missOut := reg.router.executeCommand(ctx, bot1.Client, commandRequest{
		Command: "play", Arg: `--album "Neon Horizons"`, GuildID: guildID, AuthorID: 99,
	})
	if missOut.Presentation == nil || missOut.Presentation.Tone != ToneError || !strings.Contains(RenderPlainText(*missOut.Presentation), "no longer available") {
		t.Fatalf("missing album track outcome = %+v", missOut.Presentation)
	}
	if gotQ := len(pb1.Snapshot(guildID).Queue); gotQ != qBefore {
		t.Fatalf("missing album file caused partial queue change: %d -> %d", qBefore, gotQ)
	}

	// 8. Slash /play with mode option parity (artist mode) and multi-identity ownership check.
	slashPayload := map[string]any{
		"id": "1", "application_id": "2", "type": 2, "guild_id": "10",
		"channel": map[string]any{"id": "600", "type": 0},
		"member":  map[string]any{"user": map[string]any{"id": "99", "username": "u"}},
		"data": map[string]any{
			"id": "3", "name": "play", "type": 1,
			"options": []map[string]any{
				{"name": "query", "type": 3, "value": "Five Finger Death Punch"},
				{"name": "mode", "type": 3, "value": "artist"},
			},
		},
	}
	rawJSON, _ := json.Marshal(slashPayload)
	var appInter disgodiscord.ApplicationCommandInteraction
	if err := json.Unmarshal(rawJSON, &appInter); err != nil {
		t.Fatalf("unmarshal slash interaction error: %v", err)
	}
	ev := &events.ApplicationCommandInteractionCreate{ApplicationCommandInteraction: appInter}
	var wrongPres ResponsePresentation
	reg.router.respondPresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation, _ bool) error {
		wrongPres = p
		return nil
	}
	reg.router.HandleInteraction(bot2.Client, ev)
	wrongPlain := RenderPlainText(wrongPres)
	wrongNorm := strings.Join(strings.Fields(wrongPlain), " ")
	if wrongPres.Tone != ToneError || !strings.Contains(wrongNorm, "This voice channel is currently handled by another Cadence bot") || strings.Contains(wrongPlain, "[primary]") || strings.Contains(wrongPlain, "[secondary]") || strings.Contains(wrongPlain, "[Cadence]") {
		t.Fatalf("expected ownership rejection without identity prefix for bot2, got %+v / %q", wrongPres, wrongPlain)
	}

	// Allowed identity (bot1) executes slash /play mode:artist and queues FFDP's catalogue.
	deferredCh := make(chan ResponsePresentation, 1)
	reg.router.deferFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate) error { return nil }
	reg.router.updatePresFn = func(_ *Client, _ *events.ApplicationCommandInteractionCreate, p ResponsePresentation) error {
		deferredCh <- p
		return nil
	}
	reg.router.HandleInteraction(bot1.Client, ev)
	select {
	case p := <-deferredCh:
		if p.Tone != ToneSuccess || !strings.Contains(p.Title, "Queued Artist") {
			t.Fatalf("slash /play mode:artist outcome = %+v", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slash /play mode:artist")
	}
}
