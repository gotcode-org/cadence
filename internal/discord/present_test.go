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
	"fmt"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	disgodiscord "github.com/disgoorg/disgo/discord"
	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
)

func TestToneColors(t *testing.T) {
	cases := []struct {
		tone ResponseTone
		want int
	}{
		{ToneInfo, colorInfo},
		{ToneSuccess, colorSuccess},
		{ToneWarning, colorWarning},
		{ToneError, colorError},
		{ResponseTone(99), colorInfo},
	}
	for _, tc := range cases {
		if got := toneColor(tc.tone); got != tc.want {
			t.Fatalf("toneColor(%d) = %#x, want %#x", tc.tone, got, tc.want)
		}
	}
}

func TestValidateMediaURL(t *testing.T) {
	valid := []string{
		"https://example.com/art.png",
		"http://cdn.example.org/cover.jpg?size=512",
		"  HTTPS://Example.COM/path ",
	}
	for _, raw := range valid {
		u, ok := ValidateMediaURL(raw)
		if !ok || u == "" {
			t.Fatalf("ValidateMediaURL(%q) = (%q, %v), want valid", raw, u, ok)
		}
	}

	invalid := []string{
		"",
		"   ",
		"file:///etc/passwd",
		"javascript:alert(1)",
		"data:image/png;base64,AAAA",
		"/local/media/song.mp3",
		"https://user:pass@example.com/art.png",
		"https://example.com/has space.png",
		"https://example.com/\nnewline",
		"https://",
		"https://example.com/" + strings.Repeat("a", maxMediaURLLen),
	}
	for _, raw := range invalid {
		if u, ok := ValidateMediaURL(raw); ok {
			t.Fatalf("ValidateMediaURL(%q) = (%q, true), want invalid", raw, u)
		}
	}
}

func TestRenderDiscordMessageSecurityAndParity(t *testing.T) {
	pres := ResponsePresentation{
		Tone:  ToneSuccess,
		Title: "Track [Fake](https://evil.test) *bold* `code`",
		TitleURL:    "https://music.example.com/track/1",
		Description: "@everyone @here <@12345> <@&67890>\nSecond line",
		Fields: []PresentationField{
			{Name: "Artist", Value: "Artist_Name", Inline: true},
			{Name: "Duration", Value: "03:45", Inline: true},
		},
		Thumbnail: "javascript:alert(1)", // Invalid artwork must be omitted, not fail.
		Image:     "https://cdn.example.com/cover.png",
		Footer:    "Requested by User",
		Links: []PresentationLink{
			{Label: "Source", URL: "https://music.example.com/source"},
			{Label: "Wiki", URL: "https://en.wikipedia.org/wiki/Song_(track)"},
			{Label: "Bad", URL: "file:///secret"},
		},
	}

	msg := RenderDiscordMessage(pres, true)
	if msg.Flags&disgodiscord.MessageFlagEphemeral == 0 {
		t.Fatal("expected MessageFlagEphemeral to be set")
	}
	if msg.AllowedMentions == nil || len(msg.AllowedMentions.Parse) != 0 || msg.AllowedMentions.RepliedUser {
		t.Fatalf("expected all mentions disabled, got %+v", msg.AllowedMentions)
	}
	if len(msg.Embeds) != 1 {
		t.Fatalf("len(Embeds) = %d, want 1", len(msg.Embeds))
	}
	emb := msg.Embeds[0]
	if emb.Author != nil {
		t.Fatalf("Author = %+v, want nil (no internal identity prefix)", emb.Author)
	}
	if emb.Color != colorSuccess {
		t.Fatalf("Color = %#x, want %#x", emb.Color, colorSuccess)
	}
	if emb.URL != "https://music.example.com/track/1" {
		t.Fatalf("URL = %q, want validated TitleURL", emb.URL)
	}
	if emb.Thumbnail != nil {
		t.Fatalf("expected invalid Thumbnail to be omitted, got %+v", emb.Thumbnail)
	}
	if emb.Image == nil || emb.Image.URL != "https://cdn.example.com/cover.png" {
		t.Fatalf("Image = %+v, want valid image URL", emb.Image)
	}
	if strings.Contains(emb.Title, "[Fake](https://evil.test)") {
		t.Fatalf("expected Markdown link in Title to be escaped, got %q", emb.Title)
	}
	if !strings.Contains(emb.Description, "[Source](https://music.example.com/source)") {
		t.Fatalf("expected valid Link in Description, got %q", emb.Description)
	}
	if !strings.Contains(emb.Description, "[Wiki](https://en.wikipedia.org/wiki/Song_(track%29)") {
		t.Fatalf("expected parentheses in Link URL to be escaped, got %q", emb.Description)
	}
	if strings.Contains(emb.Description, "file:///secret") {
		t.Fatalf("expected invalid link to be omitted from Description, got %q", emb.Description)
	}

	// Plain-text fallback preserves equivalent information within 2000 chars and narrow width.
	plain := RenderPlainText(pres)
	if len(plain) > discordMessageMaxLen {
		t.Fatalf("RenderPlainText length = %d, want <= %d", len(plain), discordMessageMaxLen)
	}
	if !strings.HasPrefix(plain, codeFenceOpen) || !strings.HasSuffix(plain, codeFenceClose) {
		t.Fatalf("expected fenced code block, got:\n%s", plain)
	}
	for _, want := range []string{"Track [Fake](https://evil.test)", "Artist: Artist_Name", "Duration: 03:45", "https://music.example.com/track/1", "https://en.wikipedia.org/wiki/Song_(track)", "Requested by User"} {
		if !strings.Contains(plain, want) {
			t.Fatalf("plain-text fallback missing %q:\n%s", want, plain)
		}
	}
	for _, forbidden := range []string{"[primary]", "[Cadence]"} {
		if strings.Contains(plain, forbidden) {
			t.Fatalf("plain-text fallback must not contain %q:\n%s", forbidden, plain)
		}
	}
}

func TestRenderDiscordMessageTextOnlyAndEmptyMetadata(t *testing.T) {
	msg := RenderDiscordMessage(ResponsePresentation{
		Tone:  ToneInfo,
		Style: StyleTextOnly,
		Title: "Paused playback.",
	}, false)
	if len(msg.Embeds) != 0 {
		t.Fatalf("expected 0 embeds for StyleTextOnly, got %d", len(msg.Embeds))
	}
	if !strings.Contains(msg.Content, "Paused playback.") || strings.Contains(msg.Content, "[secondary]") || strings.Contains(msg.Content, "[Cadence]") {
		t.Fatalf("unexpected text-only content:\n%s", msg.Content)
	}

	emptyMsg := RenderDiscordMessage(ResponsePresentation{}, false)
	if len(emptyMsg.Embeds) != 0 || emptyMsg.Content == "" {
		t.Fatalf("expected empty presentation to fall back to non-empty plain text, got %+v", emptyMsg)
	}

	blockPlain := RenderPlainText(ResponsePresentation{
		Title:      "Help",
		TextBlocks: []string{"Line one\nLine two", "Footer block"},
	})
	if !strings.Contains(blockPlain, "Help\n\nLine one\nLine two\n\nFooter block") || strings.Contains(blockPlain, "[primary]") {
		t.Fatalf("TextBlocks not preserved or leaked identity prefix in RenderPlainText:\n%s", blockPlain)
	}
}

func TestEmbedLimitsAndUTF8Truncation(t *testing.T) {
	multiByte := strings.Repeat("音", 1500) // 1500 runes, 4500 bytes
	pres := ResponsePresentation{
		Tone:        ToneInfo,
		Title:       strings.Repeat("界", 300),
		Description: multiByte + multiByte + multiByte,
		Footer:      strings.Repeat("♪", 2500),
	}
	for range 30 {
		pres.Fields = append(pres.Fields, PresentationField{
			Name:  strings.Repeat("名", 300),
			Value: strings.Repeat("値", 1200),
		})
	}

	msg := RenderDiscordMessage(pres, false)
	emb := msg.Embeds[0]
	if len(emb.Fields) > embedMaxFields {
		t.Fatalf("len(Fields) = %d, want <= %d", len(emb.Fields), embedMaxFields)
	}
	if got := utf8.RuneCountInString(emb.Title); got > embedMaxTitleLen {
		t.Fatalf("Title runes = %d, want <= %d", got, embedMaxTitleLen)
	}
	if got := utf8.RuneCountInString(emb.Description); got > embedMaxDescriptionLen {
		t.Fatalf("Description runes = %d, want <= %d", got, embedMaxDescriptionLen)
	}
	if got := embedRuneLen(emb); got > embedMaxTotalLen {
		t.Fatalf("total embed runes = %d, want <= %d", got, embedMaxTotalLen)
	}
	if !utf8.ValidString(emb.Title) || !utf8.ValidString(emb.Description) {
		t.Fatal("truncated embed fields contain invalid UTF-8")
	}

	// Partial field-value truncation when a single field crosses the 6000-rune budget.
	partial := ResponsePresentation{
		Tone:        ToneInfo,
		Description: strings.Repeat("d", 4000),
		Fields: []PresentationField{
			{Name: "F1", Value: strings.Repeat("x", 1000)},
			{Name: "F2", Value: strings.Repeat("y", 1000)},
			{Name: "F3", Value: strings.Repeat("z", 1000)},
		},
	}
	pMsg := RenderDiscordMessage(partial, false)
	pEmb := pMsg.Embeds[0]
	if got := embedRuneLen(pEmb); got > embedMaxTotalLen {
		t.Fatalf("partial trim total runes = %d, want <= %d", got, embedMaxTotalLen)
	}
	if len(pEmb.Fields) != 2 || utf8.RuneCountInString(pEmb.Fields[1].Value) == 0 {
		t.Fatalf("expected partial trim on 2nd field keeping non-empty value, got %+v", pEmb.Fields)
	}
}

func TestPresentUserErrorRedactsPaths(t *testing.T) {
	pathErr := &os.PathError{Op: "open", Path: "/secret/host/media/track.mp3", Err: os.ErrNotExist}
	got := presentUserError(pathErr)
	if strings.Contains(got, "/secret/host") {
		t.Fatalf("presentUserError leaked path: %q", got)
	}
	wrapped := fmt.Errorf("load track: %w", pathErr)
	if gotWrapped := presentUserError(wrapped); strings.Contains(gotWrapped, "/secret/host") {
		t.Fatalf("presentUserError leaked wrapped path: %q", gotWrapped)
	}
	if got := presentUserError(context.DeadlineExceeded); got != "operation timed out" {
		t.Fatalf("DeadlineExceeded = %q", got)
	}
	if got := presentUserError(errors.New("discord: voice: track queue full")); got != "track queue full" {
		t.Fatalf("cleanUserError passthrough = %q", got)
	}
}

func makeRestError(status int, code rest.JSONErrorCode, msg string, errsJSON string) *rest.Error {
	return &rest.Error{
		Response: &http.Response{StatusCode: status},
		Code:     code,
		Message:  msg,
		Errors:   json.RawMessage(errsJSON),
	}
}

func TestIsDefinitiveEmbedRejection(t *testing.T) {
	if !isDefinitiveEmbedRejection(makeRestError(400, rest.JSONErrorCodeInvalidFormBody, "Invalid Form Body", `{"embeds":{"0":{"_errors":[]}}}`)) {
		t.Fatal("expected 400/50035 on embeds to be definitive")
	}
	if !isDefinitiveEmbedRejection(makeRestError(403, rest.JSONErrorCodeLackPermissionsToPerformAction, "Missing Embed Links permission", "")) {
		t.Fatal("expected 403/50013 referencing embed to be definitive")
	}
	for _, err := range []error{
		makeRestError(400, rest.JSONErrorCodeInvalidFormBody, "Invalid Form Body", `{"content":{"_errors":[]}}`),
		makeRestError(403, rest.JSONErrorCodeLackPermissionsToPerformAction, "Missing Permissions", ""),
		makeRestError(500, 0, "Internal Server Error", ""),
		context.DeadlineExceeded,
		errors.New("dial tcp: timeout"),
	} {
		if isDefinitiveEmbedRejection(err) {
			t.Fatalf("expected %v NOT to be classified as definitive embed rejection", err)
		}
	}
}

func TestClientReplyAndPresentationDeliveryFallback(t *testing.T) {
	c, err := NewClient(ClientOptions{
		IdentityID: "primary",
		Token:      config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
		Gateway:    newStubGateway(),
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()

	var sent []disgodiscord.MessageCreate
	var nextErrs []error
	c.createMessageFn = func(_ context.Context, _ snowflake.ID, msg disgodiscord.MessageCreate) error {
		sent = append(sent, msg)
		if len(nextErrs) > 0 {
			err := nextErrs[0]
			nextErrs = nextErrs[1:]
			return err
		}
		return nil
	}

	// 1. String-based Client.Reply disables mention parsing.
	c.Reply(context.Background(), 100, "@everyone hello")
	if len(sent) != 1 || sent[0].Content != "@everyone hello" || sent[0].AllowedMentions == nil || len(sent[0].AllowedMentions.Parse) != 0 {
		t.Fatalf("Client.Reply sent unexpected message: %+v", sent)
	}

	// 2. StyleAuto sends embed; definitive 400/50035 on embeds falls back once to plain text.
	sent = nil
	nextErrs = []error{makeRestError(400, rest.JSONErrorCodeInvalidFormBody, "Invalid Form Body", `{"embeds":{}}`), nil}
	c.ReplyPresentation(context.Background(), 100, ResponsePresentation{
		Tone:  ToneInfo,
		Title: "Now Playing",
	})
	if len(sent) != 2 || len(sent[0].Embeds) != 1 || len(sent[1].Embeds) != 0 || sent[1].Content == "" {
		t.Fatalf("expected 1 embed attempt + 1 plain-text fallback, got %+v", sent)
	}

	// 3. Ambiguous network error or 5xx must NOT retry / duplicate.
	sent = nil
	nextErrs = []error{context.DeadlineExceeded}
	c.ReplyPresentation(context.Background(), 100, ResponsePresentation{
		Tone:  ToneInfo,
		Title: "Now Playing",
	})
	if len(sent) != 1 {
		t.Fatalf("expected 1 send attempt on timeout (no duplicate), got %d", len(sent))
	}

	// 4. StyleTextOnly sends plain text directly without embed.
	sent = nil
	c.ReplyPresentation(context.Background(), 100, ResponsePresentation{
		Tone:  ToneSuccess,
		Style: StyleTextOnly,
		Title: "Paused.",
	})
	if len(sent) != 1 || len(sent[0].Embeds) != 0 || !strings.Contains(sent[0].Content, "Paused.") {
		t.Fatalf("StyleTextOnly sent unexpected message: %+v", sent)
	}
}

func TestCommandRouterPresentationDeliveryPaths(t *testing.T) {
	reg, err := NewBotRegistry(RegistryOptions{
		Identities: []IdentitySpec{
			{
				ID:      "primary",
				Token:   config.Secret("MTIzNDU2Nzg5MDEyMzQ1Njc4.synthetic.token"),
				Gateway: newStubGateway(),
			},
		},
		MediaRootDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewBotRegistry() error: %v", err)
	}
	defer func() { _ = reg.Shutdown(context.Background()) }()

	router := reg.router
	src := reg.Identities()[0].Client

	// Prefix delivery prefers replyPresFn when Presentation is set, and falls back to replyFn for string-only.
	var gotPres atomic.Int32
	var gotStr atomic.Int32
	router.replyPresFn = func(_ *Client, _ context.Context, _ snowflake.ID, p ResponsePresentation) {
		gotPres.Add(1)
	}
	router.replyFn = func(_ *Client, _ context.Context, _ snowflake.ID, _ string) {
		gotStr.Add(1)
	}

	outPres := commandOutcome{Presentation: &ResponsePresentation{Title: "Embed"}}
	if outPres.Presentation != nil {
		router.replyPresFn(src, context.Background(), 1, *outPres.Presentation)
	}
	// Migrated !version now routes through replyPresFn.
	router.HandleMessage(src, &events.GuildMessageCreate{
		GenericGuildMessage: &events.GenericGuildMessage{
			Message: disgodiscord.Message{
				ID:      snowflake.ID(9991),
				Content: "!version",
				Author:  disgodiscord.User{ID: 42},
			},
			GuildID:   1,
			ChannelID: 2,
		},
	})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && gotPres.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if gotPres.Load() != 2 || gotStr.Load() != 0 {
		t.Fatalf("gotPres=%d gotStr=%d, want 2 and 0", gotPres.Load(), gotStr.Load())
	}

	// Immediate slash outcome preserves ephemeral and falls back on 403/50013 embed permission error.
	var slashMsgs []disgodiscord.MessageCreate
	err = respondInteractionPresentation(src, ResponsePresentation{Tone: ToneError, Title: "Err"}, true, func(msg disgodiscord.MessageCreate) error {
		slashMsgs = append(slashMsgs, msg)
		if len(slashMsgs) == 1 {
			return makeRestError(403, rest.JSONErrorCodeLackPermissionsToPerformAction, "Missing Embed Links", "")
		}
		return nil
	})
	if err != nil || len(slashMsgs) != 2 {
		t.Fatalf("respondInteractionPresentation = (%v, %d msgs), want (nil, 2)", err, len(slashMsgs))
	}
	if slashMsgs[0].Flags&disgodiscord.MessageFlagEphemeral == 0 || slashMsgs[1].Flags&disgodiscord.MessageFlagEphemeral == 0 {
		t.Fatal("expected ephemeral flag preserved across embed and fallback")
	}

	// Deferred update suppresses AllowedMentions and falls back on definitive 400 embed error.
	var updates []disgodiscord.MessageUpdate
	err = updateInteractionPresentation(src, ResponsePresentation{Tone: ToneSuccess, Title: "Done"}, func(upd disgodiscord.MessageUpdate) error {
		updates = append(updates, upd)
		if len(updates) == 1 {
			return makeRestError(400, rest.JSONErrorCodeInvalidFormBody, "Invalid Form Body", `{"embeds":{}}`)
		}
		return nil
	})
	if err != nil || len(updates) != 2 {
		t.Fatalf("updateInteractionPresentation = (%v, %d updates), want (nil, 2)", err, len(updates))
	}
	if updates[0].AllowedMentions == nil || updates[1].AllowedMentions == nil || updates[1].Content == nil || updates[1].Embeds == nil || len(*updates[1].Embeds) != 0 {
		t.Fatalf("unexpected deferred update payloads: %+v", updates)
	}
}

func TestStage3CommandPresentations(t *testing.T) {
	t.Run("HelpOverviewAndTopic", func(t *testing.T) {
		p, ok := PresentHelp("")
		if !ok || p.Tone != ToneInfo || len(p.Fields) != 3 {
			t.Fatalf("PresentHelp(\"\") = (%+v, %v), want 3 category fields", p, ok)
		}
		msg := RenderDiscordMessage(p, false)
		if len(msg.Embeds) != 1 || msg.Embeds[0].Title != "Cadence — Commands" {
			t.Fatalf("unexpected help embed: %+v", msg.Embeds)
		}
		plain := RenderPlainText(p)
		if len(plain) > discordMessageMaxLen || !strings.Contains(plain, "Playback:") {
			t.Fatalf("unexpected help plain text:\n%s", plain)
		}

		tp, ok := PresentHelp("play")
		if !ok || tp.Title != "PLAY (Playback)" || len(tp.Fields) < 2 {
			t.Fatalf("PresentHelp(play) = (%+v, %v)", tp, ok)
		}

		bad, ok := PresentHelp("missing")
		if ok || bad.Tone != ToneWarning {
			t.Fatalf("PresentHelp(missing) = (%+v, %v), want warning + false", bad, ok)
		}
	})

	t.Run("VersionEmbedAndPlainText", func(t *testing.T) {
		p := presentVersionReport("v0.1.0", "go1.27.5", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{
				GoVersion: "go1.27.5",
				Deps: []*debug.Module{
					{Path: "github.com/disgoorg/disgo", Version: "v0.20.1"},
				},
			}, true
		})
		msg := RenderDiscordMessage(p, false)
		if len(msg.Embeds) != 1 || msg.Embeds[0].Title != "Cadence v0.1.0" {
			t.Fatalf("unexpected version embed: %+v", msg.Embeds)
		}
		if !strings.Contains(msg.Embeds[0].Description, "https://github.com/gotcode-org/cadence") {
			t.Fatalf("expected clickable source URL in description, got %q", msg.Embeds[0].Description)
		}
		plain := RenderPlainText(p)
		if !strings.Contains(plain, "Cadence v0.1.0") || !strings.Contains(plain, "disgo: v0.20.1") {
			t.Fatalf("unexpected version plain text:\n%s", plain)
		}
	})

	t.Run("PlaybackMetadataArtworkAndInvalidURL", func(t *testing.T) {
		track := QueueTrack{
			Spec: TrackSpec{
				DisplayName: "song.mp3",
				Metadata: audio.TrackMetadata{
					Title:      "Midnight City",
					Artist:     "M83",
					Duration:   243 * time.Second,
					Provider:   "local",
					SourceURL:  "https://example.com/tracks/1",
					ArtworkURL: "javascript:alert(1)",
				},
			},
			RequestedByName: "Alice",
		}
		p := presentNowPlaying(PlaybackSnapshot{
			State:   PlaybackPlaying,
			Current: &track,
		}, PlaybackContext{ChannelName: "#music"})

		msg := RenderDiscordMessage(p, false)
		if len(msg.Embeds) != 1 {
			t.Fatalf("expected 1 embed, got %d", len(msg.Embeds))
		}
		emb := msg.Embeds[0]
		if emb.Author != nil {
			t.Fatalf("Author = %+v, want nil (no internal identity prefix)", emb.Author)
		}
		if emb.Title != "Midnight City" || emb.URL != "https://example.com/tracks/1" {
			t.Fatalf("unexpected title/URL: %q / %q", emb.Title, emb.URL)
		}
		if !strings.Contains(emb.Description, "Artist: M83") || !strings.Contains(emb.Description, "Duration: 04:03 • Source: Local Library") {
			t.Fatalf("expected prominent track metadata in Description, got %q", emb.Description)
		}
		if emb.Thumbnail != nil {
			t.Fatalf("invalid artwork URL must be omitted, got %+v", emb.Thumbnail)
		}
		// Empty Album must not produce an empty Album line or field.
		if strings.Contains(emb.Description, "Album:") {
			t.Fatalf("empty Album should be omitted from Description, got %q", emb.Description)
		}
		for _, f := range emb.Fields {
			if f.Name == "Album" || f.Name == "Artist" {
				t.Fatalf("unexpected track metadata field %+v; should be in Description", f)
			}
		}
		// Playback context fields are separated from track metadata.
		if len(emb.Fields) != 5 || emb.Fields[0].Name != "Channel" || emb.Fields[1].Name != "Requested" || emb.Fields[4].Name != "Progress" {
			t.Fatalf("unexpected playback context fields: %+v", emb.Fields)
		}

		// Valid artwork URL is preserved.
		track.Spec.Metadata.ArtworkURL = "https://cdn.example.com/art.png"
		q := presentQueue(PlaybackSnapshot{
			State:   PlaybackPlaying,
			Current: &track,
			Queue:   []QueueTrack{track},
		}, PlaybackContext{ChannelName: "#music"})
		qMsg := RenderDiscordMessage(q, false)
		if qMsg.Embeds[0].Thumbnail == nil || qMsg.Embeds[0].Thumbnail.URL != "https://cdn.example.com/art.png" {
			t.Fatalf("expected valid thumbnail on queue embed, got %+v", qMsg.Embeds[0].Thumbnail)
		}

		sk := presentSkip(track, &track)
		if sk.Tone != ToneInfo || sk.Title != "Skipped Track" {
			t.Fatalf("unexpected skip presentation: %+v", sk)
		}

		er := presentError("Unable to play track.", &os.PathError{Op: "open", Path: "/secret/a.mp3", Err: os.ErrNotExist})
		if er.Tone != ToneError || strings.Contains(er.Description, "/secret/a.mp3") {
			t.Fatalf("unexpected error presentation: %+v", er)
		}
	})

	t.Run("StopEmbedAndPlainTextFallback", func(t *testing.T) {
		p := presentStop()
		if p.Tone != ToneSuccess || p.Style != StyleAuto {
			t.Fatalf("presentStop() tone/style = (%v, %v), want (ToneSuccess, StyleAuto)", p.Tone, p.Style)
		}
		msg := RenderDiscordMessage(p, false)
		if len(msg.Embeds) != 1 {
			t.Fatalf("expected 1 embed for !stop, got %d", len(msg.Embeds))
		}
		emb := msg.Embeds[0]
		if emb.Color != colorSuccess || emb.Title != "Playback stopped." {
			t.Fatalf("unexpected stop embed color/title: %#x / %q", emb.Color, emb.Title)
		}
		if !strings.Contains(emb.Description, "Playback has stopped") ||
			!strings.Contains(emb.Description, "pending queue has been cleared") ||
			!strings.Contains(emb.Description, "Voice connection remains active.") {
			t.Fatalf("unexpected stop embed description: %q", emb.Description)
		}
		plain := RenderPlainText(p)
		if !strings.Contains(plain, "Playback stopped.") ||
			strings.Contains(plain, "[primary]") ||
			strings.Contains(plain, "[Cadence]") ||
			!strings.Contains(plain, "pending queue has") ||
			!strings.Contains(plain, "been cleared.") ||
			!strings.Contains(plain, "Voice connection remains active.") {
			t.Fatalf("unexpected stop plain-text fallback:\n%s", plain)
		}
		pText := p
		pText.Style = StyleTextOnly
		textMsg := RenderDiscordMessage(pText, false)
		if len(textMsg.Embeds) != 0 || !strings.Contains(textMsg.Content, "Voice connection remains active.") {
			t.Fatalf("unexpected StyleTextOnly stop message: %+v", textMsg)
		}
	})
}

func TestPresentTrackDetailsTitleURLValidation(t *testing.T) {
	validTrack := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			Source: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			Metadata: audio.TrackMetadata{
				Title:     "Test Track",
				Provider:  "youtube",
				SourceURL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			},
		},
	}
	pValid := presentNowPlaying(PlaybackSnapshot{
		State:   PlaybackPlaying,
		Current: &validTrack,
	}, PlaybackContext{})
	if pValid.TitleURL != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("TitleURL = %q, want validated YouTube URL", pValid.TitleURL)
	}
	msg := RenderDiscordMessage(pValid, false)
	if len(msg.Embeds) != 1 || msg.Embeds[0].URL != "https://www.youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("expected clickable embed URL, got %+v", msg.Embeds)
	}

	// Invalid / unsafe SourceURL must not populate TitleURL on ResponsePresentation or plain-text fallback.
	for _, badURL := range []string{"javascript:alert(1)", "https://user:pass@example.com/a", "file:///etc/passwd", "not a url"} {
		badTrack := validTrack
		badTrack.Spec.Metadata.SourceURL = badURL
		pBad := presentTrackDetails("Now Playing", ToneSuccess, badTrack, PlaybackContext{}, "", "")
		if pBad.TitleURL != "" {
			t.Fatalf("expected empty TitleURL for %q, got %q", badURL, pBad.TitleURL)
		}
		if plain := RenderPlainText(pBad); strings.Contains(plain, badURL) {
			t.Fatalf("plain-text fallback leaked invalid URL %q:\n%s", badURL, plain)
		}
	}
}

func TestFormatProgressBar(t *testing.T) {
	cases := []struct {
		name    string
		elapsed time.Duration
		total   time.Duration
		want    string
	}{
		{
			name:    "zero_percent",
			elapsed: 0,
			total:   210 * time.Second,
			want:    "[░░░░░░░░░░] 00:00 / 03:30 (0%) • -03:30",
		},
		{
			name:    "intermediate_50_percent",
			elapsed: 105 * time.Second,
			total:   210 * time.Second,
			want:    "[▓▓▓▓▓░░░░░] 01:45 / 03:30 (50%) • -01:45",
		},
		{
			name:    "complete_100_percent",
			elapsed: 210 * time.Second,
			total:   210 * time.Second,
			want:    "[▓▓▓▓▓▓▓▓▓▓] 03:30 / 03:30 (100%) • -00:00",
		},
		{
			name:    "negative_elapsed_clamped",
			elapsed: -15 * time.Second,
			total:   210 * time.Second,
			want:    "[░░░░░░░░░░] 00:00 / 03:30 (0%) • -03:30",
		},
		{
			name:    "elapsed_beyond_total_clamped",
			elapsed: 300 * time.Second,
			total:   210 * time.Second,
			want:    "[▓▓▓▓▓▓▓▓▓▓] 03:30 / 03:30 (100%) • -00:00",
		},
		{
			name:    "unknown_duration_zero_elapsed",
			elapsed: 0,
			total:   0,
			want:    "00:00 elapsed",
		},
		{
			name:    "unknown_duration_nonzero_elapsed",
			elapsed: 75 * time.Second,
			total:   0,
			want:    "01:15 elapsed",
		},
		{
			name:    "unknown_duration_negative_elapsed_clamped",
			elapsed: -5 * time.Second,
			total:   -10 * time.Second,
			want:    "00:00 elapsed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatProgressBar(tc.elapsed, tc.total); got != tc.want {
				t.Fatalf("formatProgressBar(%s, %s) = %q, want %q", tc.elapsed, tc.total, got, tc.want)
			}
		})
	}
}

func TestPresentNowPlayingProgressIntegration(t *testing.T) {
	known := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			Source: "song.mp3",
			Metadata: audio.TrackMetadata{
				Title:    "Song",
				Duration: 210 * time.Second,
				Provider: "local",
			},
		},
	}
	pKnown := presentNowPlaying(PlaybackSnapshot{
		State:   PlaybackPlaying,
		Current: &known,
		Elapsed: 105 * time.Second,
	}, PlaybackContext{})
	msgKnown := RenderDiscordMessage(pKnown, false)
	plainKnown := RenderPlainText(pKnown)
	if len(msgKnown.Embeds) != 1 || len(pKnown.Fields) == 0 ||
		pKnown.Fields[len(pKnown.Fields)-1].Value != "[▓▓▓▓▓░░░░░] 01:45 / 03:30 (50%) • -01:45" ||
		!strings.Contains(plainKnown, "[▓▓▓▓▓░░░░░] 01:45 / 03:30 (50%)") ||
		!strings.Contains(plainKnown, "-01:45") {
		t.Fatalf("expected progress bar in known-duration Now Playing, got:\n%s", plainKnown)
	}

	unknown := known
	unknown.Spec.Metadata.Duration = 0
	pUnknown := presentNowPlaying(PlaybackSnapshot{
		State:   PlaybackPlaying,
		Current: &unknown,
		Elapsed: 75 * time.Second,
	}, PlaybackContext{})
	if !strings.Contains(RenderPlainText(pUnknown), "01:15 elapsed") {
		t.Fatalf("expected elapsed-only progress in unknown-duration Now Playing, got:\n%s", RenderPlainText(pUnknown))
	}
}

func TestPresentSessionNowPlayingStatesAndUpNext(t *testing.T) {
	baseTrack := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName:     "Current Song",
			RequestedByName: "Alice",
			Metadata: audio.TrackMetadata{
				Title:      "Current Song",
				Artist:     "Artist X",
				Duration:   100 * time.Second,
				Provider:   "youtube",
				SourceURL:  "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
				ArtworkURL: "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg",
			},
		},
	}
	pctx := PlaybackContext{ChannelName: "music-vc"}

	// 1. Playing with 1, 2, 3, and 4 queued tracks.
	for _, n := range []int{1, 2, 3, 4} {
		q := make([]QueueTrack, n)
		for i := 0; i < n; i++ {
			q[i] = QueueTrack{ID: uint64(i + 2), Spec: TrackSpec{DisplayName: fmt.Sprintf("Next %d", i+1)}}
		}
		p := presentSessionNowPlaying(PlaybackSnapshot{
			State:   PlaybackPlaying,
			Current: &baseTrack,
			Queue:   q,
			Elapsed: 25 * time.Second,
		}, pctx, false)
		plain := RenderPlainText(p)
		if !strings.Contains(plain, "Playing") || !strings.Contains(plain, "25%") || !strings.Contains(plain, "music-vc") {
			t.Fatalf("n=%d missing playing/progress/channel:\n%s", n, plain)
		}
		if n > 3 && (!strings.Contains(plain, "+ 1") || !strings.Contains(plain, "more")) {
			t.Fatalf("n=4 expected '+ 1 ... more' in Up Next:\n%s", plain)
		}
		if n <= 3 && strings.Contains(plain, "more") {
			t.Fatalf("n=%d unexpected 'more' in Up Next:\n%s", n, plain)
		}
	}

	// 2. Paused, Idle, and Stopped states.
	pPaused := presentSessionNowPlaying(PlaybackSnapshot{State: PlaybackPaused, Current: &baseTrack, Elapsed: 50 * time.Second}, pctx, false)
	if !strings.Contains(RenderPlainText(pPaused), "Paused") || !strings.Contains(RenderPlainText(pPaused), "50%") {
		t.Fatalf("expected Paused 50%%:\n%s", RenderPlainText(pPaused))
	}
	pIdle := presentSessionNowPlaying(PlaybackSnapshot{State: PlaybackIdle}, pctx, false)
	if !strings.Contains(RenderPlainText(pIdle), "Playback Idle") {
		t.Fatalf("expected Idle message:\n%s", RenderPlainText(pIdle))
	}
	pStopped := presentSessionNowPlaying(PlaybackSnapshot{State: PlaybackIdle}, pctx, true)
	if !strings.Contains(RenderPlainText(pStopped), "Playback Stopped") {
		t.Fatalf("expected Playback Stopped:\n%s", RenderPlainText(pStopped))
	}

	// 3. Invalid source URL, missing artwork, unknown duration.
	badTrack := baseTrack
	badTrack.Spec.Metadata.SourceURL = "javascript:alert(1)"
	badTrack.Spec.Metadata.ArtworkURL = ""
	badTrack.Spec.Metadata.Duration = 0
	pBad := presentSessionNowPlaying(PlaybackSnapshot{State: PlaybackPlaying, Current: &badTrack, Elapsed: 10 * time.Second}, pctx, false)
	if pBad.TitleURL != "" || pBad.Thumbnail != "" {
		t.Fatalf("expected empty TitleURL and Thumbnail, got url=%q thumb=%q", pBad.TitleURL, pBad.Thumbnail)
	}
	if !strings.Contains(RenderPlainText(pBad), "00:10 elapsed") {
		t.Fatalf("expected unknown-duration elapsed:\n%s", RenderPlainText(pBad))
	}
}

func TestPresentSessionCompleted(t *testing.T) {
	pctx := PlaybackContext{GuildID: 1, ChannelName: "music-vc"}

	known := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Finished Song",
			Metadata: audio.TrackMetadata{
				Title:    "Finished Song",
				Artist:   "Artist",
				Duration: 230 * time.Second,
			},
		},
	}
	pKnown := presentSessionCompleted(known, pctx)
	plainKnown := RenderPlainText(pKnown)
	for _, want := range []string{"Completed", "03:50 / 03:50 (100%)", "-00:00"} {
		if !strings.Contains(plainKnown, want) {
			t.Fatalf("known duration missing %q in:\n%s", want, plainKnown)
		}
	}
	if strings.Contains(plainKnown, "Up Next") {
		t.Fatalf("expected empty Up Next on completed presentation:\n%s", plainKnown)
	}

	unknown := QueueTrack{
		ID: 2,
		Spec: TrackSpec{
			DisplayName: "Live Stream",
			Metadata:    audio.TrackMetadata{Title: "Live Stream", Duration: 0},
		},
	}
	pUnknown := presentSessionCompleted(unknown, pctx)
	plainUnknown := RenderPlainText(pUnknown)
	if !strings.Contains(plainUnknown, "Completed") || !strings.Contains(plainUnknown, "100%") {
		t.Fatalf("unknown duration missing Completed or 100%%:\n%s", plainUnknown)
	}
	if strings.Contains(plainUnknown, "elapsed") {
		t.Fatalf("unknown duration must not invent elapsed value:\n%s", plainUnknown)
	}
}

func TestNoInternalIdentityPrefixInDiscordMessages(t *testing.T) {
	pctx := PlaybackContext{GuildID: 1, ChannelName: "music-vc"}
	track := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Song",
			Metadata:    audio.TrackMetadata{Title: "Song", Artist: "Artist", Duration: 120 * time.Second},
		},
	}

	for _, id := range []string{"primary", "secondary", "tertiary"} {
		cases := []struct {
			name string
			pres ResponsePresentation
		}{
			{"NowPlaying", presentNowPlaying(PlaybackSnapshot{State: PlaybackPlaying, Current: &track}, pctx)},
			{"SessionNowPlaying", presentSessionNowPlaying(PlaybackSnapshot{State: PlaybackPlaying, Current: &track, Elapsed: 30 * time.Second}, pctx, false)},
			{"SessionCompleted", presentSessionCompleted(track, pctx)},
			{"PlaybackQueue", presentQueue(PlaybackSnapshot{State: PlaybackPlaying, Current: &track}, pctx)},
			{"Help", ResponsePresentation{Tone: ToneInfo, Title: "Help", TextBlocks: []string{"Cadence help text"}}},
			{"Status", presentStatus(ToneInfo, "Joined voice channel.")},
			{"Error", presentError("Unable to play track.", errors.New("boom"))},
		}

		for _, tc := range cases {
			msg := RenderDiscordMessage(tc.pres, false)
			if tc.pres.Style != StyleTextOnly {
				if len(msg.Embeds) != 1 {
					t.Fatalf("%s (%s): len(Embeds) = %d, want 1", tc.name, id, len(msg.Embeds))
				}
				if msg.Embeds[0].Author != nil {
					t.Fatalf("%s (%s): embed Author = %+v, want nil", tc.name, id, msg.Embeds[0].Author)
				}
				upd := RenderDiscordMessageUpdate(tc.pres)
				if upd.Embeds == nil || len(*upd.Embeds) != 1 || (*upd.Embeds)[0].Author != nil {
					t.Fatalf("%s (%s): update embed Author must be nil", tc.name, id)
				}
			}
			plain := RenderPlainText(tc.pres)
			badge := fmt.Sprintf("[%s]", id)
			if strings.Contains(plain, badge) || strings.Contains(plain, "[Cadence]") {
				t.Fatalf("%s (%s): plain text must not contain %q or [Cadence]:\n%s", tc.name, id, badge, plain)
			}
			if strings.Contains(msg.Content, badge) || strings.Contains(msg.Content, "[Cadence]") {
				t.Fatalf("%s (%s): message content must not contain %q or [Cadence]:\n%s", tc.name, id, badge, msg.Content)
			}
		}
	}
}

func TestPresentSessionSkipped(t *testing.T) {
	pctx := PlaybackContext{GuildID: 1, ChannelName: "music-vc"}

	known := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Skipped Song",
			Metadata: audio.TrackMetadata{
				Title:    "Skipped Song",
				Artist:   "Artist",
				Duration: 200 * time.Second,
			},
		},
	}

	// 1. Intermediate progress.
	pMid := presentSessionSkipped(known, pctx, 50*time.Second)
	plainMid := RenderPlainText(pMid)
	for _, want := range []string{"Skipped", "00:50 / 03:20 (25%)", "-02:30"} {
		if !strings.Contains(plainMid, want) {
			t.Fatalf("mid skipped missing %q in:\n%s", want, plainMid)
		}
	}
	if strings.Contains(plainMid, "100%") || strings.Contains(plainMid, "-00:00") || strings.Contains(plainMid, "Up Next") {
		t.Fatalf("mid skipped must not show 100%%, -00:00, or Up Next:\n%s", plainMid)
	}

	// 2. Boundary: elapsed == dur, elapsed > dur, and dur - elapsed < 1s.
	for _, elapsed := range []time.Duration{200 * time.Second, 205 * time.Second, 199*time.Second + 500*time.Millisecond} {
		pEdge := presentSessionSkipped(known, pctx, elapsed)
		plainEdge := RenderPlainText(pEdge)
		if !strings.Contains(plainEdge, "Skipped") || strings.Contains(plainEdge, "100%") || strings.Contains(plainEdge, "-00:00") {
			t.Fatalf("boundary skipped (%v) must show Skipped without 100%% or -00:00:\n%s", elapsed, plainEdge)
		}
		if elapsed >= 200*time.Second && !strings.Contains(plainEdge, formatElapsedDuration(elapsed)) {
			t.Fatalf("boundary skipped (%v) must preserve actual elapsed:\n%s", elapsed, plainEdge)
		}
	}

	// 3. Unknown/zero duration.
	unknown := QueueTrack{
		ID: 2,
		Spec: TrackSpec{
			DisplayName: "Stream",
			Metadata:    audio.TrackMetadata{Title: "Stream", Duration: 0},
		},
	}
	pUnknown := presentSessionSkipped(unknown, pctx, 42*time.Second)
	plainUnknown := RenderPlainText(pUnknown)
	if !strings.Contains(plainUnknown, "Skipped") || !strings.Contains(plainUnknown, "00:42 elapsed") {
		t.Fatalf("unknown duration skipped missing Skipped or 00:42 elapsed:\n%s", plainUnknown)
	}
}

func TestPresentYouTubeMixTitleDeduplication(t *testing.T) {
	tracks := []QueueTrack{
		{ID: 1, Spec: TrackSpec{DisplayName: "KMFDM - Megalomaniac"}},
		{ID: 2, Spec: TrackSpec{DisplayName: "Second Track"}},
	}

	// Immediate playback strips leading "Mix - " / "Mix — " from YouTube's mix title.
	for _, rawTitle := range []string{"Mix - KMFDM - Megalomaniac", "Mix — KMFDM - Megalomaniac", "mix: KMFDM - Megalomaniac", "KMFDM - Megalomaniac"} {
		pres := presentYouTubePlaylistPlay(audio.YouTubePlaylist{
			Title:        rawTitle,
			Kind:         audio.PlaylistKindRadioMix,
			Completeness: audio.PlaylistUncertain,
		}, 240*time.Second, BatchEnqueueResult{
			StartedNow: true,
			Tracks:     tracks,
		}, PlaybackContext{ChannelName: "music"})
		if pres.Title != "Now Playing Mix — KMFDM - Megalomaniac" {
			t.Fatalf("rawTitle=%q: Title = %q, want %q", rawTitle, pres.Title, "Now Playing Mix — KMFDM - Megalomaniac")
		}
	}

	// Queued mix playback also strips duplicate "Mix" prefix.
	qPres := presentYouTubePlaylistPlay(audio.YouTubePlaylist{
		Title:        "Mix - KMFDM - Megalomaniac",
		Kind:         audio.PlaylistKindRadioMix,
		Completeness: audio.PlaylistTruncated,
	}, 240*time.Second, BatchEnqueueResult{
		StartedNow:    false,
		FirstPosition: 3,
		Tracks:        tracks,
	}, PlaybackContext{})
	if qPres.Title != "Queued Mix #3–#4 — KMFDM - Megalomaniac" {
		t.Fatalf("queued mix Title = %q, want %q", qPres.Title, "Queued Mix #3–#4 — KMFDM - Megalomaniac")
	}

	// Empty or bare "Mix" title avoids "Mix — Mix".
	barePres := presentYouTubePlaylistPlay(audio.YouTubePlaylist{
		Title: "Mix",
		Kind:  audio.PlaylistKindRadioMix,
	}, 120*time.Second, BatchEnqueueResult{StartedNow: true, Tracks: tracks[:1]}, PlaybackContext{})
	if barePres.Title != "Now Playing Mix" {
		t.Fatalf("bare mix Title = %q, want %q", barePres.Title, "Now Playing Mix")
	}

	// Ordinary playlist title is never stripped.
	ordPres := presentYouTubePlaylistPlay(audio.YouTubePlaylist{
		Title:        "Mix - Best of 90s",
		Kind:         audio.PlaylistKindOrdinary,
		Completeness: audio.PlaylistComplete,
	}, 120*time.Second, BatchEnqueueResult{StartedNow: true, Tracks: tracks[:1]}, PlaybackContext{})
	if ordPres.Title != "Now Playing Playlist — Mix - Best of 90s" {
		t.Fatalf("ordinary playlist Title = %q, want %q", ordPres.Title, "Now Playing Playlist — Mix - Best of 90s")
	}
}

func TestPresentSessionStopped(t *testing.T) {
	pctx := PlaybackContext{GuildID: 1, ChannelName: "music-vc"}

	known := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Stopped Song",
			Metadata: audio.TrackMetadata{
				Title:    "Stopped Song",
				Artist:   "Artist",
				Duration: 200 * time.Second,
			},
		},
	}

	// 1. Intermediate progress preserves title, metadata, and elapsed time.
	pMid := presentSessionStopped(known, pctx, 50*time.Second)
	plainMid := RenderPlainText(pMid)
	for _, want := range []string{"Playback Stopped", "Stopped Song", "Artist", "Status: Stopped", "00:50 / 03:20 (25%)", "-02:30"} {
		if !strings.Contains(plainMid, want) {
			t.Fatalf("mid stopped missing %q in:\n%s", want, plainMid)
		}
	}
	if strings.Contains(plainMid, "Completed") || strings.Contains(plainMid, "100%") || strings.Contains(plainMid, "-00:00") || strings.Contains(plainMid, "Up Next") {
		t.Fatalf("mid stopped must not show Completed, 100%%, -00:00, or Up Next:\n%s", plainMid)
	}

	// 2. Boundary: elapsed == dur, elapsed > dur, and dur - elapsed < 1s.
	for _, elapsed := range []time.Duration{200 * time.Second, 205 * time.Second, 199*time.Second + 500*time.Millisecond} {
		pEdge := presentSessionStopped(known, pctx, elapsed)
		plainEdge := RenderPlainText(pEdge)
		if !strings.Contains(plainEdge, "Stopped") || strings.Contains(plainEdge, "Completed") || strings.Contains(plainEdge, "100%") || strings.Contains(plainEdge, "-00:00") {
			t.Fatalf("boundary stopped (%v) must show Stopped without Completed, 100%%, or -00:00:\n%s", elapsed, plainEdge)
		}
		if elapsed >= 200*time.Second && !strings.Contains(plainEdge, formatElapsedDuration(elapsed)) {
			t.Fatalf("boundary stopped (%v) must preserve actual elapsed:\n%s", elapsed, plainEdge)
		}
	}

	// 3. Unknown/zero duration.
	unknown := QueueTrack{
		ID: 2,
		Spec: TrackSpec{
			DisplayName: "Stream",
			Metadata:    audio.TrackMetadata{Title: "Stream", Duration: 0},
		},
	}
	pUnknown := presentSessionStopped(unknown, pctx, 42*time.Second)
	plainUnknown := RenderPlainText(pUnknown)
	if !strings.Contains(plainUnknown, "Stopped") || !strings.Contains(plainUnknown, "00:42 elapsed") {
		t.Fatalf("unknown duration stopped missing Stopped or 00:42 elapsed:\n%s", plainUnknown)
	}
}

func TestPresentStatusCompactEmbedsAndFallback(t *testing.T) {
	tones := []ResponseTone{ToneInfo, ToneSuccess, ToneWarning, ToneError}
	for _, tone := range tones {
		pres := presentStatus(tone, "  Playback *paused* @everyone.  ")
		if pres.Style != StyleAuto {
			t.Fatalf("tone %v: Style = %v, want StyleAuto", tone, pres.Style)
		}
		if pres.Title != "" || len(pres.Fields) != 0 || pres.Footer != "" {
			t.Fatalf("tone %v: expected compact status without extra title/fields/footer, got %+v", tone, pres)
		}
		msg := RenderDiscordMessage(pres, false)
		if len(msg.Embeds) != 1 || msg.Content != "" {
			t.Fatalf("tone %v: expected 1 embed and empty content, got embeds=%d content=%q", tone, len(msg.Embeds), msg.Content)
		}
		emb := msg.Embeds[0]
		if emb.Color != toneColor(tone) {
			t.Fatalf("tone %v: embed color = %d, want %d", tone, emb.Color, toneColor(tone))
		}
		if emb.Author != nil || emb.Title != "" || len(emb.Fields) != 0 || emb.Footer != nil {
			t.Fatalf("tone %v: unexpected extra embed elements: %+v", tone, emb)
		}
		if emb.Description != `Playback \*paused\* @everyone.` {
			t.Fatalf("tone %v: escaped Description = %q", tone, emb.Description)
		}
		if strings.Contains(emb.Description, "[primary]") || strings.Contains(emb.Description, "[Cadence]") {
			t.Fatalf("tone %v: status leaked identity: %q", tone, emb.Description)
		}
		if msg.AllowedMentions == nil || len(msg.AllowedMentions.Parse) != 0 {
			t.Fatalf("tone %v: AllowedMentions not disabled: %+v", tone, msg.AllowedMentions)
		}
		plain := RenderPlainText(pres)
		if !strings.HasPrefix(plain, "```text\n") || !strings.Contains(plain, "Playback *paused* @everyone.") {
			t.Fatalf("tone %v: plain-text fallback parity failed:\n%s", tone, plain)
		}
	}
}

func TestPresentPlayQueuedAndQueueProgress(t *testing.T) {
	// 1. presentPlayQueued aligns metadata description with presentTrackDetails and validates TitleURL.
	queued := presentPlayQueued(EnqueueResult{
		Position: 2,
		Track: QueueTrack{
			ID:              10,
			RequestedByName: "Alice",
			Spec: TrackSpec{
				DisplayName: "Song",
				Metadata: audio.TrackMetadata{
					Title:      "Song",
					Artist:     "Artist",
					Album:      "Album",
					Duration:   195 * time.Second,
					Provider:   "local",
					SourceURL:  "javascript:alert(1)",
					ArtworkURL: "https://cdn.example.com/art.png",
				},
			},
		},
	})
	if queued.Title != "Queued #2 — Song" || queued.TitleURL != "" {
		t.Fatalf("unexpected queued title/url: %+v", queued)
	}
	if !strings.Contains(queued.Description, "Artist: Artist") || !strings.Contains(queued.Description, "Album: Album") || !strings.Contains(queued.Description, "Duration: 03:15 • Source: Local Library") {
		t.Fatalf("unexpected queued description: %q", queued.Description)
	}
	if len(queued.Fields) != 1 || queued.Fields[0].Name != "Requested" || queued.Fields[0].Value != "Alice" {
		t.Fatalf("unexpected queued fields: %+v", queued.Fields)
	}

	// 2. presentQueue includes clamped progress and aggregate known duration.
	cur := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Current",
			Metadata:    audio.TrackMetadata{Title: "Current", Duration: 120 * time.Second},
		},
	}
	nextKnown := QueueTrack{
		ID: 2,
		Spec: TrackSpec{
			DisplayName: "Next",
			Metadata:    audio.TrackMetadata{Title: "Next", Duration: 90 * time.Second},
		},
	}
	nextUnknown := QueueTrack{
		ID: 3,
		Spec: TrackSpec{
			DisplayName: "Stream",
			Metadata:    audio.TrackMetadata{Title: "Stream", Duration: 0},
		},
	}
	q := presentQueue(PlaybackSnapshot{
		State:   PlaybackPlaying,
		Current: &cur,
		Elapsed: 150 * time.Second, // clamped to 02:00
		Queue:   []QueueTrack{nextKnown, nextUnknown},
	}, PlaybackContext{ChannelName: "music"})
	if !strings.Contains(q.Description, "Progress: 02:00 / 02:00") {
		t.Fatalf("expected clamped progress in queue description:\n%s", q.Description)
	}
	if q.Footer != "Total: 3 tracks • 03:30" {
		t.Fatalf("Footer = %q, want %q", q.Footer, "Total: 3 tracks • 03:30")
	}

	// 3. presentQueue handles zero/unknown durations gracefully.
	qUnknown := presentQueue(PlaybackSnapshot{
		State:   PlaybackPlaying,
		Current: &nextUnknown,
		Elapsed: 42 * time.Second,
	}, PlaybackContext{})
	if !strings.Contains(qUnknown.Description, "Progress: 00:42 elapsed") {
		t.Fatalf("expected elapsed-only progress:\n%s", qUnknown.Description)
	}
	if qUnknown.Footer != "Total: 1 track" {
		t.Fatalf("Footer = %q, want %q", qUnknown.Footer, "Total: 1 track")
	}
}

func TestPresentBatchPreviewSharedFormatting(t *testing.T) {
	tracks := make([]QueueTrack, 10)
	entries := make([]audio.MediaEntry, 10)
	for i := range tracks {
		art := ""
		if i == 3 {
			art = "https://cdn.example.com/batch.png"
		}
		meta := audio.TrackMetadata{
			Title:      fmt.Sprintf("Track %d", i+1),
			Album:      "Album X",
			Duration:   60 * time.Second,
			ArtworkURL: art,
		}
		tracks[i] = QueueTrack{
			ID:              uint64(i + 1),
			RequestedByName: "Bob",
			Spec:            TrackSpec{DisplayName: meta.Title, Metadata: meta},
		}
		entries[i] = audio.MediaEntry{Filename: meta.Title + ".mp3", Metadata: meta}
	}

	alb := presentAlbumPlay(audio.AlbumGroup{
		Title:         "Album X",
		Artist:        "Artist A",
		TrackCount:    10,
		TotalDuration: 600 * time.Second,
		Tracks:        entries,
	}, BatchEnqueueResult{StartedNow: true, Tracks: tracks}, PlaybackContext{ChannelName: "vc"})
	if alb.Title != "Now Playing Album — Album X" || alb.Thumbnail != "https://cdn.example.com/batch.png" || !strings.Contains(alb.Description, "...and 2 tracks more") {
		t.Fatalf("unexpected album batch presentation: %+v", alb)
	}

	artPres := presentArtistPlay(audio.ArtistGroup{
		Name:   "Artist A",
		Albums: []audio.AlbumGroup{{Title: "Album X"}},
	}, 600*time.Second, BatchEnqueueResult{StartedNow: false, FirstPosition: 2, Tracks: tracks}, PlaybackContext{})
	if artPres.Title != "Queued Artist #2–#11 — Artist A" || artPres.Thumbnail != "https://cdn.example.com/batch.png" || !strings.Contains(artPres.Description, "...and 2 tracks more") {
		t.Fatalf("unexpected artist batch presentation: %+v", artPres)
	}

	ytPres := presentYouTubePlaylistPlay(audio.YouTubePlaylist{
		Title:        "My List",
		Kind:         audio.PlaylistKindOrdinary,
		Completeness: audio.PlaylistComplete,
	}, 600*time.Second, BatchEnqueueResult{StartedNow: true, Tracks: tracks}, PlaybackContext{ChannelName: "vc"})
	if ytPres.Title != "Now Playing Playlist — My List" || ytPres.Thumbnail != "https://cdn.example.com/batch.png" || !strings.Contains(ytPres.Description, "...and 2 tracks more") {
		t.Fatalf("unexpected youtube playlist batch presentation: %+v", ytPres)
	}
}

func TestPresentSkipURLNormalization(t *testing.T) {
	skipped := QueueTrack{ID: 1, Spec: TrackSpec{DisplayName: "Prev"}}

	// Invalid URLs such as javascript: are stripped from TitleURL.
	badNext := QueueTrack{
		ID: 2,
		Spec: TrackSpec{
			DisplayName: "Bad Next",
			Metadata:    audio.TrackMetadata{Title: "Bad Next", SourceURL: "javascript:alert(1)"},
		},
	}
	skBad := presentSkip(skipped, &badNext)
	if skBad.TitleURL != "" {
		t.Fatalf("presentSkip invalid TitleURL = %q, want empty", skBad.TitleURL)
	}
	skWarnBad := presentSkipWarning(skipped, badNext, errors.New("warn"))
	if skWarnBad.TitleURL != "" {
		t.Fatalf("presentSkipWarning invalid TitleURL = %q, want empty", skWarnBad.TitleURL)
	}

	// Valid HTTP(S) URLs remain intact.
	goodNext := QueueTrack{
		ID: 3,
		Spec: TrackSpec{
			DisplayName: "Good Next",
			Metadata:    audio.TrackMetadata{Title: "Good Next", SourceURL: "https://youtube.com/watch?v=dQw4w9WgXcQ"},
		},
	}
	skGood := presentSkip(skipped, &goodNext)
	if skGood.TitleURL != "https://youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("presentSkip valid TitleURL = %q", skGood.TitleURL)
	}
	skWarnGood := presentSkipWarning(skipped, goodNext, errors.New("warn"))
	if skWarnGood.TitleURL != "https://youtube.com/watch?v=dQw4w9WgXcQ" {
		t.Fatalf("presentSkipWarning valid TitleURL = %q", skWarnGood.TitleURL)
	}
}

func TestPresentSessionEnded(t *testing.T) {
	pctx := PlaybackContext{GuildID: 1, ChannelName: "music-vc"}
	known := QueueTrack{
		ID: 1,
		Spec: TrackSpec{
			DisplayName: "Ended Song",
			Metadata: audio.TrackMetadata{
				Title:      "Ended Song",
				Artist:     "Artist",
				Duration:   200 * time.Second,
				ArtworkURL: "https://cdn.example.com/art.png",
			},
		},
	}

	pMid := presentSessionEnded(known, pctx, 50*time.Second)
	if pMid.Thumbnail != "https://cdn.example.com/art.png" {
		t.Fatalf("Thumbnail = %q, want preserved artwork", pMid.Thumbnail)
	}
	plainMid := RenderPlainText(pMid)
	for _, want := range []string{"Session Ended", "Ended Song", "Artist", "Status: Session ended", "00:50 / 03:20 (25%)", "-02:30"} {
		if !strings.Contains(plainMid, want) {
			t.Fatalf("mid ended missing %q in:\n%s", want, plainMid)
		}
	}
	if strings.Contains(plainMid, "Completed") || strings.Contains(plainMid, "100%") || strings.Contains(plainMid, "-00:00") || strings.Contains(plainMid, "Up Next") {
		t.Fatalf("mid ended must not show Completed, 100%%, -00:00, or Up Next:\n%s", plainMid)
	}

	pEdge := presentSessionEnded(known, pctx, 200*time.Second)
	plainEdge := RenderPlainText(pEdge)
	if !strings.Contains(plainEdge, "Session ended") || strings.Contains(plainEdge, "Completed") || strings.Contains(plainEdge, "100%") || strings.Contains(plainEdge, "-00:00") {
		t.Fatalf("boundary ended must show Session ended without Completed, 100%%, or -00:00:\n%s", plainEdge)
	}
}
