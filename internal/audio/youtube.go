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
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultYTDLPBinary is the default yt-dlp executable resolved via PATH.
	DefaultYTDLPBinary = "yt-dlp"
	// DefaultYouTubeResolveTimeout bounds YouTube metadata resolution.
	DefaultYouTubeResolveTimeout = 10 * time.Second
	// DefaultYouTubePlaylistResolveTimeout bounds YouTube flat playlist extraction.
	DefaultYouTubePlaylistResolveTimeout = 2 * time.Minute
	// DefaultYouTubeTrackOpenTimeout is the authoritative default overall budget
	// for opening a YouTube track (direct FFmpeg attempt plus yt-dlp fallback).
	DefaultYouTubeTrackOpenTimeout = 25 * time.Second
	// DefaultYouTubeCloseTimeout bounds yt-dlp subprocess termination on Close.
	DefaultYouTubeCloseTimeout = 2 * time.Second
	// DefaultYouTubeStreamMaxAge bounds how long extracted direct-stream URLs remain eligible.
	DefaultYouTubeStreamMaxAge = 5 * time.Minute

	maxYouTubeMetadataBytes       = 8 << 20 // 8 MiB
	maxYTDLPDiagnosticBytes       = 512
	youtubeReadinessBufBytes      = 4096
	defaultYouTubeRadioMaxEntries = 1000
)

var (
	// ErrInvalidYouTubeURL indicates a URL is not a supported single YouTube video URL.
	ErrInvalidYouTubeURL = errors.New("audio: invalid or unsupported YouTube URL")
	// ErrYouTubePlaylistUnsupported indicates a playlist-only URL was provided in single-video mode.
	ErrYouTubePlaylistUnsupported = errors.New("audio: YouTube playlists are not supported yet")
	// ErrYouTubeRadioUnsupported indicates a YouTube radio or mix playlist (RD...) was provided.
	ErrYouTubeRadioUnsupported = errors.New("audio: YouTube radio and mix playlists are not supported")
	// ErrYouTubePlaylistEmpty indicates a YouTube playlist contains no playable videos.
	ErrYouTubePlaylistEmpty = errors.New("audio: YouTube playlist contains no playable videos")
	// ErrYouTubePlaylistTooLarge indicates a YouTube playlist exceeds the maximum supported entry count.
	ErrYouTubePlaylistTooLarge = errors.New("audio: YouTube playlist exceeds maximum supported size")
	// ErrYouTubeLiveStream indicates live YouTube streams are not supported.
	ErrYouTubeLiveStream = errors.New("audio: live YouTube streams are not supported")
	// ErrYouTubeUnavailable indicates the video is private, deleted, age-restricted, or region-locked.
	ErrYouTubeUnavailable = errors.New("audio: YouTube video is unavailable")
	// ErrYouTubeMetadataTooLarge indicates yt-dlp metadata exceeded maxYouTubeMetadataBytes.
	ErrYouTubeMetadataTooLarge = errors.New("audio: YouTube metadata exceeds size limit")
	// ErrYouTubeExtractorUnavailable indicates yt-dlp could not be started or found.
	ErrYouTubeExtractorUnavailable = errors.New("audio: YouTube extractor is unavailable")
	// ErrYouTubeCloseTimeout indicates yt-dlp reader/process did not exit within CloseTimeout.
	ErrYouTubeCloseTimeout = errors.New("audio: yt-dlp close timed out")
)

var (
	youtubeVideoIDPattern    = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)
	youtubePlaylistIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{2,128}$`)
	allowedYouTubeHosts      = map[string]struct{}{
		"youtube.com":              {},
		"www.youtube.com":          {},
		"m.youtube.com":            {},
		"music.youtube.com":        {},
		"youtu.be":                 {},
		"youtube-nocookie.com":     {},
		"www.youtube-nocookie.com": {},
	}
)

// LooksLikeHTTPURL reports whether s begins with http:// or https:// (case-insensitive).
func LooksLikeHTTPURL(s string) bool {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 7 {
		return false
	}
	lower := strings.ToLower(trimmed)
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

func parseYouTubeBaseURL(raw string) (*url.URL, string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, '\x00') || strings.HasPrefix(trimmed, "-") {
		return nil, "", "", fmt.Errorf("%w: invalid URL", ErrInvalidYouTubeURL)
	}
	u, err := url.Parse(trimmed)
	if err != nil || u == nil {
		return nil, "", "", fmt.Errorf("%w: malformed URL", ErrInvalidYouTubeURL)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return nil, "", "", fmt.Errorf("%w: only https YouTube URLs are supported", ErrInvalidYouTubeURL)
	}
	if u.User != nil || u.Port() != "" {
		return nil, "", "", fmt.Errorf("%w: unsupported URL authority", ErrInvalidYouTubeURL)
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if _, ok := allowedYouTubeHosts[host]; !ok {
		return nil, "", "", fmt.Errorf("%w: unsupported host %q", ErrInvalidYouTubeURL, host)
	}
	return u, host, strings.Trim(u.Path, "/"), nil
}

// ParseYouTubeVideoURL validates raw as a supported single YouTube video URL and returns
// its canonical https://www.youtube.com/watch?v=<id> form.
// Playlist-only URLs, channel URLs, non-HTTPS URLs, and non-YouTube hosts are rejected.
// URLs containing both v=<id> and list=<playlist> return only the individual video URL.
func ParseYouTubeVideoURL(raw string) (string, error) {
	u, host, cleanPath, err := parseYouTubeBaseURL(raw)
	if err != nil {
		return "", err
	}

	q := u.Query()
	var videoID string

	if host == "youtu.be" {
		if cleanPath == "" || strings.Contains(cleanPath, "/") {
			return "", fmt.Errorf("%w: invalid youtu.be path", ErrInvalidYouTubeURL)
		}
		videoID = cleanPath
	} else {
		switch {
		case cleanPath == "watch" || cleanPath == "":
			if v := strings.TrimSpace(q.Get("v")); v != "" {
				if listID := strings.TrimSpace(q.Get("list")); isRadioPlaylistID(listID) && youtubeVideoIDPattern.MatchString(v) && youtubePlaylistIDPattern.MatchString(listID) {
					return "", ErrYouTubePlaylistUnsupported
				}
				videoID = v
			} else if strings.TrimSpace(q.Get("list")) != "" {
				return "", ErrYouTubePlaylistUnsupported
			} else {
				return "", fmt.Errorf("%w: missing video id", ErrInvalidYouTubeURL)
			}
		case cleanPath == "playlist":
			return "", ErrYouTubePlaylistUnsupported
		case strings.HasPrefix(cleanPath, "shorts/"):
			rest := strings.TrimPrefix(cleanPath, "shorts/")
			if rest == "" || strings.Contains(rest, "/") {
				return "", fmt.Errorf("%w: invalid shorts path", ErrInvalidYouTubeURL)
			}
			videoID = rest
		case strings.HasPrefix(cleanPath, "embed/"):
			rest := strings.TrimPrefix(cleanPath, "embed/")
			if rest == "" || strings.Contains(rest, "/") {
				return "", fmt.Errorf("%w: invalid embed path", ErrInvalidYouTubeURL)
			}
			videoID = rest
		default:
			return "", fmt.Errorf("%w: unsupported YouTube path", ErrInvalidYouTubeURL)
		}
	}

	if !youtubeVideoIDPattern.MatchString(videoID) {
		return "", fmt.Errorf("%w: invalid video id", ErrInvalidYouTubeURL)
	}
	return "https://www.youtube.com/watch?v=" + videoID, nil
}

// ParseYouTubePlaylistURL validates raw as an ordinary YouTube playlist URL
// (/playlist?list=<id> or /watch?list=<id> without v=) or a seeded YouTube
// Radio/Mix URL (/watch?v=<videoID>&list=RD...) and returns its canonical URL.
// Seedless RD... URLs are rejected with ErrYouTubeRadioUnsupported, and ordinary
// playlist URLs with v= are rejected as single videos.
func ParseYouTubePlaylistURL(raw string) (string, error) {
	u, host, cleanPath, err := parseYouTubeBaseURL(raw)
	if err != nil {
		return "", err
	}
	if host == "youtu.be" {
		return "", fmt.Errorf("%w: youtu.be URLs are not playlists", ErrInvalidYouTubeURL)
	}
	if cleanPath != "playlist" && cleanPath != "watch" && cleanPath != "" {
		return "", fmt.Errorf("%w: unsupported YouTube playlist path", ErrInvalidYouTubeURL)
	}
	q := u.Query()
	listID := strings.TrimSpace(q.Get("list"))
	if listID == "" || !youtubePlaylistIDPattern.MatchString(listID) {
		return "", fmt.Errorf("%w: missing or invalid playlist id", ErrInvalidYouTubeURL)
	}
	v := strings.TrimSpace(q.Get("v"))
	if isRadioPlaylistID(listID) {
		if v == "" {
			return "", ErrYouTubeRadioUnsupported
		}
		if !youtubeVideoIDPattern.MatchString(v) {
			return "", fmt.Errorf("%w: invalid video id", ErrInvalidYouTubeURL)
		}
		return "https://www.youtube.com/watch?v=" + v + "&list=" + listID, nil
	}
	if v != "" {
		return "", fmt.Errorf("%w: video URLs with v= are handled as single videos", ErrInvalidYouTubeURL)
	}
	return "https://www.youtube.com/playlist?list=" + listID, nil
}

func isRadioPlaylistID(listID string) bool {
	return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(listID)), "RD")
}

// YouTubeOptions configures yt-dlp metadata resolution and audio stream extraction.
type YouTubeOptions struct {
	YTDLPPath              string
	CacheDir               string
	ResolveTimeout         time.Duration
	PlaylistResolveTimeout time.Duration
	PlaylistMaxEntries     int
	CloseTimeout           time.Duration
	DirectOpenTimeout      time.Duration
	StreamMaxAge           time.Duration
	Getenv                 func(string) string

	// Deterministic test seam for subprocess creation.
	cmdFn func(ctx context.Context, name string, args ...string) *exec.Cmd
}

var ytdlpCacheMu sync.Mutex

func resolveYTDLPCacheArgs(opts YouTubeOptions) []string {
	dir := strings.TrimSpace(opts.CacheDir)
	if dir == "" {
		dir = defaultYTDLPCacheDir()
	} else {
		dir = filepath.Clean(dir)
	}

	ytdlpCacheMu.Lock()
	defer ytdlpCacheMu.Unlock()

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return []string{"--no-cache-dir"}
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return []string{"--no-cache-dir"}
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return []string{"--no-cache-dir"}
	}
	if info.Mode().Perm()&0o077 != 0 {
		return []string{"--no-cache-dir"}
	}
	if !validateYTDLPCacheDirOwner(info) {
		return []string{"--no-cache-dir"}
	}
	return []string{"--cache-dir", dir}
}

// ResolveYTDLPPath determines which yt-dlp executable to invoke:
// explicit YTDLPPath > CADENCE_MEDIA_YTDLP_PATH > DefaultYTDLPBinary ("yt-dlp").
func ResolveYTDLPPath(opts YouTubeOptions) string {
	if p := strings.TrimSpace(opts.YTDLPPath); p != "" {
		return p
	}
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if envPath := strings.TrimSpace(getenv("CADENCE_MEDIA_YTDLP_PATH")); envPath != "" {
		return envPath
	}
	return DefaultYTDLPBinary
}

type ytdlpFormatJSON struct {
	FormatID    string            `json:"format_id"`
	URL         string            `json:"url"`
	Protocol    string            `json:"protocol"`
	Ext         string            `json:"ext"`
	ACodec      string            `json:"acodec"`
	VCodec      string            `json:"vcodec"`
	HTTPHeaders map[string]string `json:"http_headers"`
}

type ytdlpMetadataJSON struct {
	ID                 string            `json:"id"`
	Title              string            `json:"title"`
	Uploader           string            `json:"uploader"`
	Channel            string            `json:"channel"`
	Artist             string            `json:"artist"`
	Duration           float64           `json:"duration"`
	Thumbnail          string            `json:"thumbnail"`
	WebpageURL         string            `json:"webpage_url"`
	Extractor          string            `json:"extractor"`
	ExtractorKey       string            `json:"extractor_key"`
	IsLive             bool              `json:"is_live"`
	LiveStatus         string            `json:"live_status"`
	FormatID           string            `json:"format_id"`
	URL                string            `json:"url"`
	Protocol           string            `json:"protocol"`
	Ext                string            `json:"ext"`
	ACodec             string            `json:"acodec"`
	VCodec             string            `json:"vcodec"`
	HTTPHeaders        map[string]string `json:"http_headers"`
	RequestedDownloads []ytdlpFormatJSON `json:"requested_downloads"`
	RequestedFormats   []ytdlpFormatJSON `json:"requested_formats"`
}

// YouTubeStreamInfo holds transient, non-persisted direct-stream parameters
// extracted by yt-dlp for a single selected audio format.
// Callers must never persist, log, or expose URL or HTTPHeaders.
type YouTubeStreamInfo struct {
	FormatID    string
	URL         string
	Protocol    string
	Ext         string
	ACodec      string
	Extractor   string
	HTTPHeaders map[string]string
	ResolvedAt  time.Time
}

// DiagnosticAttrs returns non-sensitive format and extractor metadata for structured logs.
func (s *YouTubeStreamInfo) DiagnosticAttrs() []slog.Attr {
	if s == nil {
		return nil
	}
	attrs := []slog.Attr{
		slog.String("protocol", s.Protocol),
		slog.String("ext", s.Ext),
		slog.Bool("has_headers", len(s.HTTPHeaders) > 0),
		slog.Int("header_count", len(s.HTTPHeaders)),
	}
	if s.FormatID != "" {
		attrs = append(attrs, slog.String("format_id", s.FormatID))
	}
	if s.ACodec != "" {
		attrs = append(attrs, slog.String("acodec", s.ACodec))
	}
	if s.Extractor != "" {
		attrs = append(attrs, slog.String("extractor", s.Extractor))
	}
	return attrs
}

// IsFresh reports whether the extracted stream info is within maxAge.
func (s *YouTubeStreamInfo) IsFresh(now time.Time, maxAge time.Duration) bool {
	if s == nil || s.ResolvedAt.IsZero() {
		return false
	}
	if maxAge <= 0 {
		maxAge = DefaultYouTubeStreamMaxAge
	}
	age := now.Sub(s.ResolvedAt)
	return age >= 0 && age <= maxAge
}

// String redacts sensitive stream URLs and HTTP headers.
func (s YouTubeStreamInfo) String() string {
	return fmt.Sprintf("YouTubeStreamInfo{protocol:%q, ext:%q, has_url:%t, headers:%d}", s.Protocol, s.Ext, s.URL != "", len(s.HTTPHeaders))
}

// LogValue redacts sensitive stream URLs and HTTP headers for slog output.
func (s YouTubeStreamInfo) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("protocol", s.Protocol),
		slog.String("ext", s.Ext),
		slog.Bool("has_url", s.URL != ""),
		slog.Int("header_count", len(s.HTTPHeaders)),
	)
}

// ResolvedYouTubeVideo pairs TrackMetadata with optional transient direct-stream
// metadata when yt-dlp returned a validated progressive HTTPS audio stream.
type ResolvedYouTubeVideo struct {
	Metadata TrackMetadata
	Stream   *YouTubeStreamInfo
}

// YouTubePlaylistEntry represents a single validated, playable video entry
// extracted from a YouTube playlist for lazy streaming playback.
type YouTubePlaylistEntry struct {
	ID       string
	Metadata TrackMetadata
}

// PlaylistKind identifies whether an extracted YouTube playlist is a finite
// ordinary playlist or a dynamically generated Radio/Mix feed.
type PlaylistKind string

const (
	PlaylistKindOrdinary PlaylistKind = "ordinary"
	PlaylistKindRadioMix PlaylistKind = "radio_mix"
)

// YouTubePlaylistCompleteness describes whether a playlist extraction reached
// verified completion, hit a safety limit, or has uncertain completeness.
type YouTubePlaylistCompleteness string

const (
	PlaylistComplete  YouTubePlaylistCompleteness = "complete"
	PlaylistTruncated YouTubePlaylistCompleteness = "truncated"
	PlaylistUncertain YouTubePlaylistCompleteness = "uncertain"
)

// YouTubePlaylist represents an extracted YouTube playlist or Radio/Mix snapshot.
type YouTubePlaylist struct {
	ID             string
	Title          string
	Uploader       string
	SourceURL      string
	Kind           PlaylistKind
	Completeness   YouTubePlaylistCompleteness
	LimitApplied   int
	RawEntryCount  int
	DuplicateCount int
	Entries        []YouTubePlaylistEntry
	SkippedCount   int
}

type ytdlpPlaylistEntryJSON struct {
	ID           string  `json:"id"`
	Title        string  `json:"title"`
	Uploader     string  `json:"uploader"`
	Channel      string  `json:"channel"`
	Artist       string  `json:"artist"`
	Duration     float64 `json:"duration"`
	Thumbnail    string  `json:"thumbnail"`
	IEKey        string  `json:"ie_key"`
	Availability string  `json:"availability"`
	IsLive       bool    `json:"is_live"`
	LiveStatus   string  `json:"live_status"`
}

type ytdlpPlaylistJSON struct {
	ID           string                   `json:"id"`
	Title        string                   `json:"title"`
	Uploader     string                   `json:"uploader"`
	Channel      string                   `json:"channel"`
	Availability string                   `json:"availability"`
	Entries      []ytdlpPlaylistEntryJSON `json:"entries"`
}

// YouTubeResolver resolves YouTube video and playlist metadata via yt-dlp.
type YouTubeResolver struct {
	opts YouTubeOptions
}

// NewYouTubeResolver constructs a YouTubeResolver.
func NewYouTubeResolver(opts YouTubeOptions) *YouTubeResolver {
	return &YouTubeResolver{opts: opts}
}

// ResolveVideo validates rawURL and extracts bounded metadata for one YouTube video.
func (r *YouTubeResolver) ResolveVideo(ctx context.Context, rawURL string) (TrackMetadata, error) {
	resolved, err := r.ResolveVideoStream(ctx, rawURL)
	if err != nil {
		return TrackMetadata{}, err
	}
	return resolved.Metadata, nil
}

func (r *YouTubeResolver) runYTDLPJSON(ctx context.Context, timeout time.Duration, ytdlpArgs []string) ([]byte, error) {
	raw, _, err := r.runYTDLPJSONWithStderr(ctx, timeout, ytdlpArgs)
	return raw, err
}

func (r *YouTubeResolver) runYTDLPJSONWithStderr(ctx context.Context, timeout time.Duration, ytdlpArgs []string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmdFn := r.opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}
	bin := ResolveYTDLPPath(r.opts)
	cacheArgs := resolveYTDLPCacheArgs(r.opts)
	args := make([]string, 0, len(ytdlpArgs)+len(cacheArgs))
	args = append(args, ytdlpArgs[:len(ytdlpArgs)-2]...)
	args = append(args, cacheArgs...)
	args = append(args, ytdlpArgs[len(ytdlpArgs)-2:]...)
	cmd := cmdFn(runCtx, bin, args...)

	var stderr limitedBuffer
	stderr.max = maxFFmpegStderrBytes
	cmd.Stderr = &stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrYouTubeExtractorUnavailable, err)
	}
	if err := cmd.Start(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, "", ErrYouTubeExtractorUnavailable
		}
		return nil, "", fmt.Errorf("%w: %w", ErrYouTubeExtractorUnavailable, err)
	}

	raw, readErr := io.ReadAll(io.LimitReader(stdout, maxYouTubeMetadataBytes+1))
	oversized := len(raw) > maxYouTubeMetadataBytes
	if oversized {
		_ = stdout.Close()
		cancel()
	}
	waitErr := cmd.Wait()

	if oversized {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		return nil, "", ErrYouTubeMetadataTooLarge
	}
	if runCtx.Err() != nil {
		if diag := sanitizeYTDLPDiagnostic(stderr.String(), maxYTDLPDiagnosticBytes); diag != "" {
			return nil, "", fmt.Errorf("yt-dlp failed (%s): %w", diag, runCtx.Err())
		}
		return nil, "", runCtx.Err()
	}
	if readErr != nil {
		return nil, "", fmt.Errorf("read yt-dlp metadata: %w", readErr)
	}
	if waitErr != nil {
		return nil, "", classifyYTDLPError(waitErr, stderr.String())
	}
	return raw, stderr.String(), nil
}

// ResolveVideoStream validates rawURL and extracts bounded TrackMetadata along with
// optional transient stream metadata when a progressive HTTPS audio format is present.
// Unusable or unsupported direct-stream metadata is omitted (Stream == nil) without
// failing resolution so callers can fall back to yt-dlp streaming.
func (r *YouTubeResolver) ResolveVideoStream(ctx context.Context, rawURL string) (ResolvedYouTubeVideo, error) {
	canonicalURL, err := ParseYouTubeVideoURL(rawURL)
	if err != nil {
		return ResolvedYouTubeVideo{}, err
	}
	timeout := r.opts.ResolveTimeout
	if timeout <= 0 {
		timeout = DefaultYouTubeResolveTimeout
	}
	raw, err := r.runYTDLPJSON(ctx, timeout, []string{
		"--no-playlist",
		"--skip-download",
		"--dump-single-json",
		"-f", "bestaudio/best",
		"--no-warnings",
		"--", canonicalURL,
	})
	if err != nil {
		return ResolvedYouTubeVideo{}, err
	}

	var parsed ytdlpMetadataJSON
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ResolvedYouTubeVideo{}, fmt.Errorf("parse yt-dlp metadata: %w", err)
	}
	if parsed.IsLive || strings.EqualFold(strings.TrimSpace(parsed.LiveStatus), "is_live") {
		return ResolvedYouTubeVideo{}, ErrYouTubeLiveStream
	}

	title := strings.TrimSpace(parsed.Title)
	if title == "" {
		if id := strings.TrimSpace(parsed.ID); id != "" {
			title = "YouTube Video (" + id + ")"
		} else {
			title = canonicalURL
		}
	}
	artist := strings.TrimSpace(parsed.Artist)
	if artist == "" {
		artist = strings.TrimSpace(parsed.Channel)
	}
	if artist == "" {
		artist = strings.TrimSpace(parsed.Uploader)
	}
	var dur time.Duration
	if parsed.Duration > 0 {
		dur = time.Duration(parsed.Duration * float64(time.Second))
	}
	meta := TrackMetadata{
		Title:      title,
		Artist:     artist,
		Duration:   dur,
		Provider:   "youtube",
		SourceURL:  canonicalURL,
		ArtworkURL: strings.TrimSpace(parsed.Thumbnail),
	}
	return ResolvedYouTubeVideo{
		Metadata: meta,
		Stream:   extractValidatedStreamInfo(&parsed, time.Now()),
	}, nil
}

// ResolvePlaylist validates rawURL as an ordinary YouTube playlist or seeded
// Radio/Mix URL and extracts ordered, playable video entries via yt-dlp --flat-playlist
// without downloading media or resolving per-video streaming formats.
func (r *YouTubeResolver) ResolvePlaylist(ctx context.Context, rawURL string) (YouTubePlaylist, error) {
	canonicalURL, err := ParseYouTubePlaylistURL(rawURL)
	if err != nil {
		return YouTubePlaylist{}, err
	}
	kind := PlaylistKindOrdinary
	limitApplied := 0
	if u, parseErr := url.Parse(canonicalURL); parseErr == nil && isRadioPlaylistID(u.Query().Get("list")) {
		kind = PlaylistKindRadioMix
		limitApplied = defaultYouTubeRadioMaxEntries
	}

	timeout := r.opts.PlaylistResolveTimeout
	if timeout <= 0 {
		timeout = DefaultYouTubePlaylistResolveTimeout
	}
	ytdlpArgs := []string{
		"--flat-playlist",
		"--skip-download",
		"--dump-single-json",
		"--extractor-args", "youtube:raise_incomplete_data",
	}
	if kind == PlaylistKindRadioMix {
		ytdlpArgs = append(ytdlpArgs, "--playlist-end", strconv.Itoa(limitApplied+1))
	}
	ytdlpArgs = append(ytdlpArgs, "--", canonicalURL)

	raw, stderrOut, err := r.runYTDLPJSONWithStderr(ctx, timeout, ytdlpArgs)
	if err != nil {
		return YouTubePlaylist{}, err
	}

	var parsed ytdlpPlaylistJSON
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return YouTubePlaylist{}, fmt.Errorf("parse yt-dlp playlist metadata: %w", err)
	}

	rawEntries := parsed.Entries
	hitLimit := false
	if kind == PlaylistKindRadioMix && len(rawEntries) > limitApplied {
		hitLimit = true
		rawEntries = rawEntries[:limitApplied]
	}
	rawCount := len(rawEntries)

	entries := make([]YouTubePlaylistEntry, 0, len(rawEntries))
	seenIDs := make(map[string]struct{}, len(rawEntries))
	skipped := 0
	duplicates := 0
	for _, rawEntry := range rawEntries {
		if !isPlayableFlatPlaylistEntry(rawEntry) {
			skipped++
			continue
		}
		id := strings.TrimSpace(rawEntry.ID)
		if _, dup := seenIDs[id]; dup {
			duplicates++
		} else {
			seenIDs[id] = struct{}{}
		}
		videoURL := "https://www.youtube.com/watch?v=" + id
		title := strings.TrimSpace(rawEntry.Title)
		if title == "" {
			title = "YouTube Video (" + id + ")"
		}
		artist := strings.TrimSpace(rawEntry.Artist)
		if artist == "" {
			artist = strings.TrimSpace(rawEntry.Channel)
		}
		if artist == "" {
			artist = strings.TrimSpace(rawEntry.Uploader)
		}
		var dur time.Duration
		if rawEntry.Duration > 0 {
			dur = time.Duration(rawEntry.Duration * float64(time.Second))
		}
		entries = append(entries, YouTubePlaylistEntry{
			ID: id,
			Metadata: TrackMetadata{
				Title:      title,
				Artist:     artist,
				Duration:   dur,
				Provider:   "youtube",
				SourceURL:  videoURL,
				ArtworkURL: strings.TrimSpace(rawEntry.Thumbnail),
			},
		})
	}

	if len(entries) == 0 {
		if isUnavailableAvailability(parsed.Availability) {
			return YouTubePlaylist{}, ErrYouTubeUnavailable
		}
		return YouTubePlaylist{}, ErrYouTubePlaylistEmpty
	}
	if r.opts.PlaylistMaxEntries > 0 && len(entries) > r.opts.PlaylistMaxEntries {
		return YouTubePlaylist{}, fmt.Errorf("%w: playlist has %d playable entries (maximum %d)", ErrYouTubePlaylistTooLarge, len(entries), r.opts.PlaylistMaxEntries)
	}

	completeness := PlaylistComplete
	if kind == PlaylistKindRadioMix {
		if hitLimit {
			completeness = PlaylistTruncated
		} else {
			completeness = PlaylistUncertain
		}
	} else if hasYTDLPWarning(stderrOut) {
		completeness = PlaylistUncertain
	}

	plTitle := strings.TrimSpace(parsed.Title)
	if plTitle == "" {
		if kind == PlaylistKindRadioMix {
			plTitle = "YouTube Mix"
		} else {
			plTitle = "YouTube Playlist"
		}
	}
	uploader := strings.TrimSpace(parsed.Channel)
	if uploader == "" {
		uploader = strings.TrimSpace(parsed.Uploader)
	}
	return YouTubePlaylist{
		ID:             strings.TrimSpace(parsed.ID),
		Title:          plTitle,
		Uploader:       uploader,
		SourceURL:      canonicalURL,
		Kind:           kind,
		Completeness:   completeness,
		LimitApplied:   limitApplied,
		RawEntryCount:  rawCount,
		DuplicateCount: duplicates,
		Entries:        entries,
		SkippedCount:   skipped,
	}, nil
}

func hasYTDLPWarning(stderr string) bool {
	return strings.Contains(stderr, "WARNING:")
}

func isUnavailableAvailability(avail string) bool {
	switch strings.ToLower(strings.TrimSpace(avail)) {
	case "private", "needs_auth", "subscriber_only", "unavailable", "premium_only":
		return true
	default:
		return false
	}
}

func isPlayableFlatPlaylistEntry(e ytdlpPlaylistEntryJSON) bool {
	id := strings.TrimSpace(e.ID)
	if !youtubeVideoIDPattern.MatchString(id) {
		return false
	}
	if ie := strings.TrimSpace(e.IEKey); ie != "" && !strings.EqualFold(ie, "youtube") {
		return false
	}
	if e.IsLive || strings.EqualFold(strings.TrimSpace(e.LiveStatus), "is_live") {
		return false
	}
	if isUnavailableAvailability(e.Availability) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(e.Title)) {
	case "[private video]", "[deleted video]", "[unavailable video]", "[blocked video]":
		return false
	}
	return true
}

var allowedProgressiveAudioExts = map[string]struct{}{
	"webm": {},
	"m4a":  {},
	"mp4":  {},
	"ogg":  {},
	"opus": {},
	"mp3":  {},
}

func extractValidatedStreamInfo(parsed *ytdlpMetadataJSON, resolvedAt time.Time) *YouTubeStreamInfo {
	if parsed == nil || len(parsed.RequestedFormats) > 0 {
		return nil
	}
	var candidate ytdlpFormatJSON
	if len(parsed.RequestedDownloads) == 1 {
		candidate = parsed.RequestedDownloads[0]
	} else if len(parsed.RequestedDownloads) == 0 {
		candidate = ytdlpFormatJSON{
			FormatID:    parsed.FormatID,
			URL:         parsed.URL,
			Protocol:    parsed.Protocol,
			Ext:         parsed.Ext,
			ACodec:      parsed.ACodec,
			VCodec:      parsed.VCodec,
			HTTPHeaders: parsed.HTTPHeaders,
		}
	} else {
		return nil
	}

	rawURL := strings.TrimSpace(candidate.URL)
	if rawURL == "" || strings.ContainsAny(rawURL, "\x00\r\n \t") {
		return nil
	}
	proto := strings.ToLower(strings.TrimSpace(candidate.Protocol))
	if proto != "https" {
		return nil
	}
	ext := strings.ToLower(strings.TrimSpace(candidate.Ext))
	if _, ok := allowedProgressiveAudioExts[ext]; !ok {
		return nil
	}
	vcodec := strings.ToLower(strings.TrimSpace(candidate.VCodec))
	if vcodec != "" && vcodec != "none" {
		return nil
	}
	acodec := strings.ToLower(strings.TrimSpace(candidate.ACodec))
	if acodec == "none" {
		return nil
	}

	u, err := url.Parse(rawURL)
	if err != nil || u == nil || !strings.EqualFold(u.Scheme, "https") || u.User != nil || strings.TrimSpace(u.Hostname()) == "" {
		return nil
	}
	lowerPath := strings.ToLower(u.Path)
	if strings.HasSuffix(lowerPath, ".m3u8") || strings.HasSuffix(lowerPath, ".mpd") || strings.Contains(lowerPath, "manifest") {
		return nil
	}

	var headers map[string]string
	if len(candidate.HTTPHeaders) > 0 {
		headers = make(map[string]string, len(candidate.HTTPHeaders))
		for k, v := range candidate.HTTPHeaders {
			cleanK := strings.TrimSpace(k)
			if cleanK == "" || strings.ContainsAny(cleanK, "\x00\r\n: \t") || strings.ContainsAny(v, "\x00\r\n") {
				return nil
			}
			headers[cleanK] = v
		}
	}
	extractor := strings.TrimSpace(parsed.ExtractorKey)
	if extractor == "" {
		extractor = strings.TrimSpace(parsed.Extractor)
	}
	return &YouTubeStreamInfo{
		FormatID:    strings.TrimSpace(candidate.FormatID),
		URL:         rawURL,
		Protocol:    proto,
		Ext:         ext,
		ACodec:      strings.TrimSpace(candidate.ACodec),
		Extractor:   extractor,
		HTTPHeaders: headers,
		ResolvedAt:  resolvedAt,
	}
}

func classifyYTDLPError(waitErr error, stderrMsg string) error {
	lower := strings.ToLower(stderrMsg)
	switch {
	case strings.Contains(lower, "private video"),
		strings.Contains(lower, "video unavailable"),
		strings.Contains(lower, "has been removed"),
		strings.Contains(lower, "age-restricted"),
		strings.Contains(lower, "sign in to confirm"),
		strings.Contains(lower, "not available in your country"),
		strings.Contains(lower, "members-only"),
		strings.Contains(lower, "copyright"):
		return fmt.Errorf("%w: %s", ErrYouTubeUnavailable, sanitizeYTDLPMessage(stderrMsg))
	default:
		if msg := sanitizeYTDLPMessage(stderrMsg); msg != "" {
			return fmt.Errorf("yt-dlp failed: %s", msg)
		}
		return fmt.Errorf("yt-dlp failed: %w", waitErr)
	}
}

func sanitizeYTDLPMessage(s string) string {
	return sanitizeYTDLPDiagnostic(s, 200)
}

var (
	diagURLPattern          = regexp.MustCompile(`https?://[^\s"'<>]+`)
	diagHeaderPattern       = regexp.MustCompile(`(?i)\b(cookie|set-cookie|authorization|proxy-authorization|x-goog-authuser)\s*:\s*.*$`)
	diagAuthSchemePattern   = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+`)
	diagTokenAssignPattern  = regexp.MustCompile(`(?i)\b(sig|signature|s|n|pot|po_token|token|expire|key|auth|cookie)\s*([=:])\s*([^\s"'&,;]+)`)
	diagQueryChainPattern   = regexp.MustCompile(`&[A-Za-z0-9_]+=[^\s]+`)
	diagOpaqueBlobPattern   = regexp.MustCompile(`[A-Za-z0-9._~+/=-]{48,}`)
)

func stripControlChars(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
}

func sanitizeYTDLPDiagnostic(s string, maxLen int) string {
	if maxLen <= 0 {
		maxLen = maxYTDLPDiagnosticBytes
	}
	normalized := strings.ReplaceAll(s, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")

	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		clean := strings.TrimSpace(stripControlChars(line))
		if clean == "" {
			continue
		}
		clean = diagURLPattern.ReplaceAllString(clean, "[redacted-url]")
		clean = diagHeaderPattern.ReplaceAllString(clean, "$1: [redacted]")
		clean = diagAuthSchemePattern.ReplaceAllString(clean, "$1 [redacted]")
		clean = diagTokenAssignPattern.ReplaceAllString(clean, "$1$2[redacted]")

		// Fail closed: omit any line that still looks like an unredacted URL, query chain, or opaque token.
		if strings.Contains(clean, "://") || diagQueryChainPattern.MatchString(clean) {
			continue
		}
		if match := diagOpaqueBlobPattern.FindString(clean); match != "" {
			continue
		}
		kept = append(kept, clean)
	}
	out := strings.Join(kept, " | ")
	if len(out) > maxLen {
		if maxLen > 3 {
			out = out[:maxLen-3] + "..."
		} else {
			out = out[:maxLen]
		}
	}
	return out
}

// ytdlpOpenError wraps an OpenYouTubeAudioStream failure while preserving
// errors.Is/errors.As and user-facing Error() semantics, and ensuring all
// structured log representations sanitize stderr independently.
type ytdlpOpenError struct {
	err      error
	waitDur  time.Duration
	closeDur time.Duration
	stderr   string
}

func (e *ytdlpOpenError) Error() string {
	return e.err.Error()
}

func (e *ytdlpOpenError) Unwrap() error {
	return e.err
}

func (e *ytdlpOpenError) LogError() string {
	return sanitizeYTDLPDiagnostic(e.err.Error(), 200)
}

func (e *ytdlpOpenError) LogValue() slog.Value {
	return slog.StringValue(e.LogError())
}

func (e *ytdlpOpenError) DiagnosticAttrs() []slog.Attr {
	attrs := []slog.Attr{
		slog.Int64("ytdlp_wait_ms", e.waitDur.Milliseconds()),
		slog.Int64("ytdlp_close_ms", e.closeDur.Milliseconds()),
	}
	if e.stderr != "" {
		attrs = append(attrs, slog.String("ytdlp_stderr", e.stderr))
	}
	return attrs
}

// ytdlpReadCloser owns a running yt-dlp stdout audio stream.
// It guarantees cmd.Wait() is called by at most one owner only after all active
// stdout readers have completed.
type ytdlpReadCloser struct {
	procCancel   context.CancelFunc
	closeTimeout time.Duration
	cmd          *exec.Cmd
	stdout       io.ReadCloser
	stderr       *limitedBuffer

	mu          sync.Mutex
	closed      bool
	activeReads int
	readsDone   chan struct{}
	prefix      []byte

	closeOnce sync.Once
	closeErr  error
	waitOnce  sync.Once
	waitErr   error
}

func (r *ytdlpReadCloser) beginRead() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.activeReads++
	return true
}

func (r *ytdlpReadCloser) endRead() {
	r.mu.Lock()
	r.activeReads--
	if r.closed && r.activeReads == 0 && r.readsDone != nil {
		close(r.readsDone)
		r.readsDone = nil
	}
	r.mu.Unlock()
}

func (r *ytdlpReadCloser) Read(p []byte) (int, error) {
	if !r.beginRead() {
		return 0, ErrSourceClosed
	}
	defer r.endRead()

	r.mu.Lock()
	if len(r.prefix) > 0 {
		n := copy(p, r.prefix)
		r.prefix = r.prefix[n:]
		r.mu.Unlock()
		return n, nil
	}
	r.mu.Unlock()

	return r.stdout.Read(p)
}

// Close cancels yt-dlp, closes stdout to unblock active readers, waits boundedly for all
// active readers to finish, and only then calls cmd.Wait() once.
func (r *ytdlpReadCloser) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		var waitCh chan struct{}
		if r.activeReads > 0 {
			waitCh = make(chan struct{})
			r.readsDone = waitCh
		}
		r.mu.Unlock()

		r.procCancel()
		_ = r.stdout.Close()

		if waitCh != nil {
			timer := time.NewTimer(r.closeTimeout)
			select {
			case <-waitCh:
				timer.Stop()
			case <-timer.C:
				r.closeErr = ErrYouTubeCloseTimeout
				return
			}
		}

		r.waitOnce.Do(func() {
			r.waitErr = r.cmd.Wait()
		})
	})
	return r.closeErr
}

// OpenYouTubeAudioStream starts yt-dlp streaming bestaudio for rawURL and waits under
// openCtx for initial audio bytes before returning an owned io.ReadCloser.
// After OpenYouTubeAudioStream returns, yt-dlp's lifetime is governed by the returned
// io.ReadCloser.Close() rather than openCtx.
func OpenYouTubeAudioStream(openCtx context.Context, rawURL string, opts YouTubeOptions) (io.ReadCloser, error) {
	canonicalURL, err := ParseYouTubeVideoURL(rawURL)
	if err != nil {
		return nil, err
	}
	if openCtx == nil {
		openCtx = context.Background()
	}
	if err := openCtx.Err(); err != nil {
		return nil, err
	}

	closeTimeout := opts.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = DefaultYouTubeCloseTimeout
	}
	cmdFn := opts.cmdFn
	if cmdFn == nil {
		cmdFn = exec.CommandContext
	}
	bin := ResolveYTDLPPath(opts)
	cacheArgs := resolveYTDLPCacheArgs(opts)

	procCtx, procCancel := context.WithCancel(context.Background())
	args := make([]string, 0, 9+len(cacheArgs))
	args = append(args,
		"--no-playlist",
		"--no-part",
	)
	args = append(args, cacheArgs...)
	args = append(args,
		"--no-warnings",
		"-f", "bestaudio/best",
		"-o", "-",
		"--",
		canonicalURL,
	)
	cmd := cmdFn(procCtx, bin, args...)
	cmd.WaitDelay = closeTimeout

	stderr := &limitedBuffer{max: maxFFmpegStderrBytes}
	cmd.Stderr = stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		procCancel()
		return nil, fmt.Errorf("%w: %w", ErrYouTubeExtractorUnavailable, err)
	}
	streamStart := time.Now()
	if err := cmd.Start(); err != nil {
		procCancel()
		if errors.Is(err, exec.ErrNotFound) {
			return nil, ErrYouTubeExtractorUnavailable
		}
		return nil, fmt.Errorf("%w: %w", ErrYouTubeExtractorUnavailable, err)
	}

	rc := &ytdlpReadCloser{
		procCancel:   procCancel,
		closeTimeout: closeTimeout,
		cmd:          cmd,
		stdout:       stdout,
		stderr:       stderr,
	}

	type readyResult struct {
		data []byte
		err  error
	}
	readyCh := make(chan readyResult, 1)
	go func() {
		if !rc.beginRead() {
			readyCh <- readyResult{err: ErrSourceClosed}
			return
		}
		defer rc.endRead()
		var buf [youtubeReadinessBufBytes]byte
		n, rerr := rc.stdout.Read(buf[:])
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			readyCh <- readyResult{data: cp}
			return
		}
		readyCh <- readyResult{err: rerr}
	}()

	select {
	case <-openCtx.Done():
		waitDur := time.Since(streamStart)
		closeStart := time.Now()
		_ = rc.Close()
		<-readyCh
		closeDur := time.Since(closeStart)
		return nil, &ytdlpOpenError{
			err:      openCtx.Err(),
			waitDur:  waitDur,
			closeDur: closeDur,
			stderr:   sanitizeYTDLPDiagnostic(stderr.String(), maxYTDLPDiagnosticBytes),
		}
	case res := <-readyCh:
		if len(res.data) == 0 {
			waitDur := time.Since(streamStart)
			closeStart := time.Now()
			_ = rc.Close()
			closeDur := time.Since(closeStart)
			rawStderr := stderr.String()
			var underlying error
			if res.err != nil && !errors.Is(res.err, io.EOF) {
				underlying = fmt.Errorf("read yt-dlp stream: %w", res.err)
			} else {
				underlying = classifyYTDLPError(rc.waitErr, rawStderr)
			}
			return nil, &ytdlpOpenError{
				err:      underlying,
				waitDur:  waitDur,
				closeDur: closeDur,
				stderr:   sanitizeYTDLPDiagnostic(rawStderr, maxYTDLPDiagnosticBytes),
			}
		}
		rc.prefix = res.data
		return rc, nil
	}
}
