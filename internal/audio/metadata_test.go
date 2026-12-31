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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveFFprobePath(t *testing.T) {
	emptyEnv := func(string) string { return "" }

	if got := ResolveFFprobePath(ProbeOptions{
		FFprobePath: "/custom/ffprobe",
		FFmpegPath:  "/usr/bin/ffmpeg",
		Getenv:      func(string) string { return "/env/ffprobe" },
	}); got != "/custom/ffprobe" {
		t.Fatalf("explicit FFprobePath = %q, want /custom/ffprobe", got)
	}

	if got := ResolveFFprobePath(ProbeOptions{
		FFmpegPath: "/usr/bin/ffmpeg",
		Getenv: func(k string) string {
			if k == "CADENCE_MEDIA_FFPROBE_PATH" {
				return "/env/ffprobe"
			}
			return ""
		},
	}); got != "/env/ffprobe" {
		t.Fatalf("env FFprobePath = %q, want /env/ffprobe", got)
	}

	if got := ResolveFFprobePath(ProbeOptions{
		FFmpegPath: "/opt/ffmpeg/bin/ffmpeg",
		Getenv:     emptyEnv,
	}); got != filepath.Join("/opt/ffmpeg/bin", "ffprobe") {
		t.Fatalf("derived FFprobePath = %q, want %q", got, filepath.Join("/opt/ffmpeg/bin", "ffprobe"))
	}

	if got := ResolveFFprobePath(ProbeOptions{
		FFmpegPath: "ffmpeg",
		Getenv:     emptyEnv,
	}); got != DefaultFFprobeBinary {
		t.Fatalf("bare ffmpeg derivation = %q, want %q", got, DefaultFFprobeBinary)
	}
}

func TestProbeLocalMetadata(t *testing.T) {
	dir := t.TempDir()
	mediaPath := filepath.Join(dir, "01_fallback_track.mp3")
	if err := os.WriteFile(mediaPath, []byte("stub-audio-bytes"), 0o600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	helperCmd := func(mode, payload string) func(context.Context, string, ...string) *exec.Cmd {
		return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", mode)
			cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
			return cmd
		}
	}

	t.Run("CompleteFormatMetadata", func(t *testing.T) {
		payload := `{"format":{"duration":"301.5","tags":{"TITLE":"Digital Love","Artist":"Daft Punk","album":"Discovery"}}}`
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("stdout", payload),
		})
		if meta.Title != "Digital Love" || meta.Artist != "Daft Punk" || meta.Album != "Discovery" ||
			meta.Duration != 301500*time.Millisecond || meta.Provider != "local" {
			t.Fatalf("unexpected metadata: %+v", meta)
		}
	})

	t.Run("StreamLevelTagsAndDurationFallback", func(t *testing.T) {
		payload := `{"format":{"tags":{}},"streams":[{"duration":"42.25","tags":{"title":"Opus Stream","album_artist":"Synth Collective","ALBUM":"Night"}}]}`
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("stdout", payload),
		})
		if meta.Title != "Opus Stream" || meta.Artist != "Synth Collective" || meta.Album != "Night" ||
			meta.Duration != 42250*time.Millisecond {
			t.Fatalf("unexpected stream-level metadata: %+v", meta)
		}
	})

	t.Run("MissingTagsFallsBackToFilename", func(t *testing.T) {
		payload := `{"format":{"duration":"10.0","tags":{"title":"   "}}}`
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("stdout", payload),
		})
		if meta.Title != "01_fallback_track.mp3" || meta.Duration != 10*time.Second || meta.Artist != "" || meta.Album != "" {
			t.Fatalf("unexpected fallback metadata: %+v", meta)
		}
	})

	t.Run("InvalidJSON", func(t *testing.T) {
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("stdout", "{not-valid-json"),
		})
		if meta.Title != "01_fallback_track.mp3" || meta.Provider != "local" || meta.Duration != 0 {
			t.Fatalf("unexpected invalid-json fallback: %+v", meta)
		}
	})

	t.Run("MissingExecutable", func(t *testing.T) {
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			FFprobePath: filepath.Join(dir, "nonexistent-ffprobe"),
		})
		if meta.Title != "01_fallback_track.mp3" || meta.Provider != "local" {
			t.Fatalf("unexpected missing-executable fallback: %+v", meta)
		}
	})

	t.Run("InvalidDuration", func(t *testing.T) {
		for _, dur := range []string{"N/A", "-5", "NaN", "Inf", "abc"} {
			payload := fmt.Sprintf(`{"format":{"duration":%q,"tags":{"title":"Valid Title"}}}`, dur)
			meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
				cmdFn: helperCmd("stdout", payload),
			})
			if meta.Title != "Valid Title" || meta.Duration != 0 {
				t.Fatalf("duration %q produced %+v", dur, meta)
			}
		}
	})

	t.Run("ContextTimeoutAndCancellation", func(t *testing.T) {
		start := time.Now()
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			Timeout: 80 * time.Millisecond,
			cmdFn:   helperCmd("sleep", ""),
		})
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("timeout took too long: %s", elapsed)
		}
		if meta.Title != "01_fallback_track.mp3" {
			t.Fatalf("unexpected timeout metadata: %+v", meta)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		metaCanceled := ProbeLocalMetadata(ctx, mediaPath, ProbeOptions{
			cmdFn: helperCmd("sleep", ""),
		})
		if metaCanceled.Title != "01_fallback_track.mp3" {
			t.Fatalf("unexpected canceled metadata: %+v", metaCanceled)
		}
	})

	t.Run("OversizedOutputBounded", func(t *testing.T) {
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("oversized", ""),
		})
		if meta.Title != "01_fallback_track.mp3" || meta.Provider != "local" {
			t.Fatalf("unexpected oversized output fallback: %+v", meta)
		}
	})

	t.Run("UnicodeMetadata", func(t *testing.T) {
		payload := `{"format":{"duration":"123.0","tags":{"title":"夜に駆ける 🎵","artist":"YOASOBI","album":"THE BOOK — Café"}}}`
		meta := ProbeLocalMetadata(context.Background(), mediaPath, ProbeOptions{
			cmdFn: helperCmd("stdout", payload),
		})
		if meta.Title != "夜に駆ける 🎵" || meta.Artist != "YOASOBI" || meta.Album != "THE BOOK — Café" {
			t.Fatalf("unexpected unicode metadata: %+v", meta)
		}
	})
}

func TestFFprobeHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_FFPROBE_HELPER") != "1" {
		return
	}
	idx := -1
	for i, arg := range os.Args {
		if arg == "--" && i+1 < len(os.Args) {
			idx = i + 1
			break
		}
	}
	if idx < 0 {
		os.Exit(2)
	}
	switch os.Args[idx] {
	case "stdout":
		_, _ = os.Stdout.WriteString(os.Getenv("FFPROBE_HELPER_PAYLOAD"))
		os.Exit(0)
	case "sleep":
		time.Sleep(5 * time.Second)
		os.Exit(0)
	case "oversized":
		chunk := strings.Repeat("x", 1024)
		for i := 0; i < 128; i++ {
			_, _ = os.Stdout.WriteString(chunk)
		}
		os.Exit(0)
	default:
		os.Exit(2)
	}
}

func TestProbeLocalMetadataTrackDiscAlbumArtistAndFilenameFallback(t *testing.T) {
	helperCmd := func(mode, payload string) func(context.Context, string, ...string) *exec.Cmd {
		return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestFFprobeHelperProcess", "--", mode)
			cmd.Env = append(os.Environ(), "GO_WANT_FFPROBE_HELPER=1", "FFPROBE_HELPER_PAYLOAD="+payload)
			return cmd
		}
	}

	mediaDir := t.TempDir()
	trackPath := filepath.Join(mediaDir, "07 - Around the World.flac")
	if err := os.WriteFile(trackPath, []byte("flac"), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	payload := `{
		"format": {
			"duration": "429.5",
			"tags": {
				"TITLE": "Around the World",
				"ARTIST": "Daft Punk feat. Guest",
				"ALBUM_ARTIST": "Daft Punk",
				"ALBUM": "Homework",
				"TRACK": "07/16",
				"DISC": "1/2"
			}
		}
	}`
	meta := ProbeLocalMetadata(context.Background(), trackPath, ProbeOptions{
		cmdFn: helperCmd("stdout", payload),
	})
	if meta.Title != "Around the World" || meta.Artist != "Daft Punk feat. Guest" || meta.AlbumArtist != "Daft Punk" {
		t.Fatalf("unexpected artist/title metadata: %+v", meta)
	}
	if meta.Album != "Homework" || meta.TrackNumber != 7 || meta.DiscNumber != 1 {
		t.Fatalf("unexpected album/track/disc metadata: %+v", meta)
	}

	// Malformed/absent track tag falls back to filename leading track number.
	badTagPayload := `{
		"format": {
			"tags": {
				"title": "Around the World",
				"track": "invalid",
				"disc": "2/2"
			}
		}
	}`
	metaFallback := ProbeLocalMetadata(context.Background(), trackPath, ProbeOptions{
		cmdFn: helperCmd("stdout", badTagPayload),
	})
	if metaFallback.TrackNumber != 7 || metaFallback.DiscNumber != 2 {
		t.Fatalf("expected filename TrackNumber=7 and tag DiscNumber=2, got %+v", metaFallback)
	}

	// Year prefixes (4 digits) must not be misread as track numbers.
	if got := ParseFilenameTrackNumber("2024 - Live Set.mp3"); got != 0 {
		t.Fatalf("ParseFilenameTrackNumber(2024 - Live Set.mp3) = %d, want 0", got)
	}
	if got := ParseFilenameTrackNumber("03.Track.mp3"); got != 3 {
		t.Fatalf("ParseFilenameTrackNumber(03.Track.mp3) = %d, want 3", got)
	}
}
