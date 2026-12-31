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
	"encoding/json"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultFFprobeBinary is the default ffprobe executable name resolved via PATH.
	DefaultFFprobeBinary = "ffprobe"
	// DefaultProbeTimeout bounds external ffprobe metadata extraction.
	DefaultProbeTimeout = 2 * time.Second

	maxFFprobeOutputBytes = 64 * 1024
)

// TrackMetadata holds provider-neutral metadata describing a playable audio track.
// Title always falls back to a filename or source label when embedded metadata is
// unavailable. All other fields are optional; zero values indicate unavailable data.
type TrackMetadata struct {
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	TrackNumber int
	DiscNumber  int
	Duration    time.Duration
	Provider    string
	SourceURL   string
	ArtworkURL  string
}

// ProbeOptions configures best-effort local file metadata extraction via ffprobe.
type ProbeOptions struct {
	FFprobePath string
	FFmpegPath  string
	Timeout     time.Duration
	Getenv      func(string) string

	// Deterministic test seam for subprocess creation.
	cmdFn func(ctx context.Context, name string, args ...string) *exec.Cmd
}

// ResolveFFprobePath determines which ffprobe executable to invoke using the
// precedence: explicit FFprobePath > CADENCE_MEDIA_FFPROBE_PATH > sibling of
// an explicit FFmpegPath > DefaultFFprobeBinary ("ffprobe").
func ResolveFFprobePath(opts ProbeOptions) string {
	if p := strings.TrimSpace(opts.FFprobePath); p != "" {
		return p
	}
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if envPath := strings.TrimSpace(getenv("CADENCE_MEDIA_FFPROBE_PATH")); envPath != "" {
		return envPath
	}
	if ffmpegPath := strings.TrimSpace(opts.FFmpegPath); ffmpegPath != "" {
		dir := filepath.Dir(ffmpegPath)
		if dir != "." && dir != "" {
			name := DefaultFFprobeBinary
			if strings.HasSuffix(strings.ToLower(ffmpegPath), ".exe") {
				name += ".exe"
			}
			return filepath.Join(dir, name)
		}
	}
	return DefaultFFprobeBinary
}

type ffprobeJSON struct {
	Format struct {
		Duration string            `json:"duration"`
		Tags     map[string]string `json:"tags"`
	} `json:"format"`
	Streams []struct {
		Duration string            `json:"duration"`
		Tags     map[string]string `json:"tags"`
	} `json:"streams"`
}

func fallbackTrackTitle(path string) string {
	base := filepath.Base(strings.TrimSpace(path))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return "unknown"
	}
	return base
}

// ProbeLocalMetadata performs best-effort metadata extraction on a local audio
// file using ffprobe without modifying or consuming the file. Missing executables,
// timeouts, cancellation, or malformed output never panic and fall back cleanly
// to filename-based Title metadata.
func ProbeLocalMetadata(ctx context.Context, path string, opts ProbeOptions) TrackMetadata {
	meta, _ := ProbeLocalMetadataResult(ctx, path, opts)
	return meta
}

// ProbeLocalMetadataResult performs best-effort metadata extraction on a local audio
// file using ffprobe, returning both fallback TrackMetadata and any probe failure
// (except when ffprobe is unavailable on the host, in which case filename fallback is used).
func ProbeLocalMetadataResult(ctx context.Context, path string, opts ProbeOptions) (TrackMetadata, error) {
	meta := TrackMetadata{
		Title:       fallbackTrackTitle(path),
		TrackNumber: ParseFilenameTrackNumber(path),
		Provider:    "local",
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return meta, err
	}
	if strings.TrimSpace(path) == "" || strings.ContainsRune(path, '\x00') {
		return meta, ErrInvalidMediaPath
	}
	info, err := os.Stat(path)
	if err != nil {
		return meta, err
	}
	if !info.Mode().IsRegular() {
		return meta, ErrInvalidMediaPath
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultProbeTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmdFn := opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}
	bin := ResolveFFprobePath(opts)
	cmd := cmdFn(
		probeCtx,
		bin,
		"-v", "quiet",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		path,
	)
	cmd.WaitDelay = 500 * time.Millisecond

	stdout := &limitedBuffer{max: maxFFprobeOutputBytes}
	stderr := &limitedBuffer{max: maxFFmpegStderrBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) || os.IsNotExist(err) {
			return meta, nil
		}
		return meta, err
	}
	if stdout.buf.Len() == 0 {
		return meta, errors.New("audio: ffprobe returned empty output")
	}

	var parsed ffprobeJSON
	if err := json.Unmarshal([]byte(stdout.String()), &parsed); err != nil {
		return meta, err
	}

	if title := firstTagValue(parsed, "title"); title != "" {
		meta.Title = title
	}
	if artist := firstTagValue(parsed, "artist", "album_artist"); artist != "" {
		meta.Artist = artist
	}
	if albumArtist := firstTagValue(parsed, "album_artist", "albumartist"); albumArtist != "" {
		meta.AlbumArtist = albumArtist
	}
	if album := firstTagValue(parsed, "album"); album != "" {
		meta.Album = album
	}
	if track := parseTagIndex(firstTagValue(parsed, "track", "tracknumber")); track > 0 {
		meta.TrackNumber = track
	}
	if disc := parseTagIndex(firstTagValue(parsed, "disc", "discnumber", "tpos")); disc > 0 {
		meta.DiscNumber = disc
	}
	if dur := parseFFprobeDuration(parsed); dur > 0 {
		meta.Duration = dur
	}
	return meta, nil
}

// ParseFilenameTrackNumber extracts a leading 1..999 track number from a filename
// (for example, "07 - Around the World.flac" -> 7), returning 0 when absent.
func ParseFilenameTrackNumber(path string) int {
	base := strings.TrimSpace(filepath.Base(strings.TrimSpace(path)))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return 0
	}
	i := 0
	for i < len(base) && base[i] >= '0' && base[i] <= '9' {
		i++
	}
	if i == 0 || i > 3 || i >= len(base) {
		return 0
	}
	next := base[i]
	if next != ' ' && next != '-' && next != '.' && next != '_' {
		return 0
	}
	n, err := strconv.Atoi(base[:i])
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

func parseTagIndex(raw string) int {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if slash := strings.IndexByte(s, '/'); slash >= 0 {
		s = strings.TrimSpace(s[:slash])
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

func firstTagValue(parsed ffprobeJSON, keys ...string) string {
	for _, key := range keys {
		if val := lookupTagCaseInsensitive(parsed.Format.Tags, key); val != "" {
			return val
		}
	}
	for _, stream := range parsed.Streams {
		for _, key := range keys {
			if val := lookupTagCaseInsensitive(stream.Tags, key); val != "" {
				return val
			}
		}
	}
	return ""
}

func lookupTagCaseInsensitive(tags map[string]string, target string) string {
	for k, v := range tags {
		if strings.EqualFold(strings.TrimSpace(k), target) {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func parseFFprobeDuration(parsed ffprobeJSON) time.Duration {
	if d := parseDurationSeconds(parsed.Format.Duration); d > 0 {
		return d
	}
	for _, stream := range parsed.Streams {
		if d := parseDurationSeconds(stream.Duration); d > 0 {
			return d
		}
	}
	return 0
}

func parseDurationSeconds(raw string) time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	sec, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(sec) || math.IsInf(sec, 0) || sec <= 0 {
		return 0
	}
	const maxSeconds = float64(math.MaxInt64) / float64(time.Second)
	if sec >= maxSeconds {
		return 0
	}
	return time.Duration(sec * float64(time.Second))
}
