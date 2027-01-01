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
	"fmt"
	"strings"

	disgodiscord "github.com/disgoorg/disgo/discord"
)

// CommandDef describes one Cadence command for both prefix and slash help, plus
// native Discord slash command registration.
type CommandDef struct {
	Name        string
	Aliases     []string
	Category    string
	PrefixUsage string
	SlashUsage  string
	Summary     string
	Details     string
	Slash       bool
	Options     []disgodiscord.ApplicationCommandOption
}

var commandCatalog = []CommandDef{
	{
		Name:        "play",
		Category:    "Playback",
		PrefixUsage: "!play [--track|-t | --album|-a | --artist|-r] <query|local-file|youtube-url>",
		SlashUsage:  "/play query:<name, local-file, or youtube-url> [mode:auto|track|album|artist]",
		Summary:     "Play a local track, album, artist catalogue, or YouTube video/playlist URL.",
		Details:     "Starts or queues playback from your local media library or an https:// YouTube video, playlist, or seeded Radio/Mix URL (use !search or /search to browse local media without playing). Default mode plays a matching local track, exact relative file path (file:<path>), single YouTube video URL, ordinary YouTube playlist URL, or seeded YouTube Radio/Mix URL (watch?v=...&list=RD..., which may return dynamic or partial results; seedless RD... URLs and live streams are unsupported). Use --track (-t) for a single track or video, --album (-a) to queue a local album in disc/track order, or --artist (-r) to queue an artist's owned local catalogue. The queue holds up to 8,000 pending tracks.",
		Slash:       true,
		Options: []disgodiscord.ApplicationCommandOption{
			disgodiscord.ApplicationCommandOptionString{
				Name:        "query",
				Description: "Track, album, artist name, relative file path, or YouTube video/playlist URL.",
				Required:    true,
			},
			disgodiscord.ApplicationCommandOptionString{
				Name:        "mode",
				Description: "Playback mode: track (default), album, or artist.",
				Required:    false,
				Choices: []disgodiscord.ApplicationCommandOptionChoiceString{
					{Name: "auto", Value: "auto"},
					{Name: "track", Value: "track"},
					{Name: "album", Value: "album"},
					{Name: "artist", Value: "artist"},
				},
			},
		},
	},
	{
		Name:        "search",
		Category:    "Playback",
		PrefixUsage: "!search [--track|-t | --album|-a | --artist|-r] <query>",
		SlashUsage:  "/search [query:<text>] [artist:<name>] [album:<title>] [track:<title>]",
		Summary:     "Search the local media library without starting playback or modifying the queue.",
		Details:     "Discovers matching artists, albums, and tracks in the local media library without requiring a voice channel or modifying playback state. Use --artist (-r), --album (-a), or --track (-t) (or the corresponding slash options) to narrow results.",
		Slash:       true,
		Options: []disgodiscord.ApplicationCommandOption{
			disgodiscord.ApplicationCommandOptionString{
				Name:        "query",
				Description: "Search across artists, albums, and tracks.",
				Required:    false,
			},
			disgodiscord.ApplicationCommandOptionString{
				Name:        "artist",
				Description: "Search for artists by name.",
				Required:    false,
			},
			disgodiscord.ApplicationCommandOptionString{
				Name:        "album",
				Description: "Search for albums by title.",
				Required:    false,
			},
			disgodiscord.ApplicationCommandOptionString{
				Name:        "track",
				Description: "Search for tracks by title.",
				Required:    false,
			},
		},
	},
	{
		Name:        "nowplaying",
		Aliases:     []string{"np"},
		Category:    "Playback",
		PrefixUsage: "!np (or !nowplaying)",
		SlashUsage:  "/nowplaying",
		Summary:     "Show the currently playing track and playback state.",
		Details:     "Displays the active track's available metadata (title, artist, album, duration), requester, voice channel, playback state, and upcoming queue count.",
		Slash:       true,
	},
	{
		Name:        "queue",
		Category:    "Playback",
		PrefixUsage: "!queue",
		SlashUsage:  "/queue",
		Summary:     "Show the current track and upcoming queued tracks.",
		Details:     "Lists the currently active track followed by upcoming pending tracks in FIFO order.",
		Slash:       true,
	},
	{
		Name:        "skip",
		Category:    "Playback",
		PrefixUsage: "!skip",
		SlashUsage:  "/skip",
		Summary:     "Skip the current track and advance to the next queued track.",
		Details:     "Stops the current track and starts the next playable track in the queue (resuming playback if paused), or returns to idle if the queue is empty.",
		Slash:       true,
	},
	{
		Name:        "pause",
		Category:    "Playback",
		PrefixUsage: "!pause",
		SlashUsage:  "/pause",
		Summary:     "Pause active playback.",
		Details:     "Pauses the current track while preserving playback position and the pending queue across voice channel moves.",
		Slash:       true,
	},
	{
		Name:        "resume",
		Category:    "Playback",
		PrefixUsage: "!resume",
		SlashUsage:  "/resume",
		Summary:     "Resume paused playback.",
		Details:     "Resumes the currently paused track from its paused position.",
		Slash:       true,
	},
	{
		Name:        "clear",
		Category:    "Playback",
		PrefixUsage: "!clear",
		SlashUsage:  "/clear",
		Summary:     "Clear all upcoming tracks from the pending queue.",
		Details:     "Removes all pending tracks without stopping the currently playing track.",
		Slash:       true,
	},
	{
		Name:        "stop",
		Category:    "Playback",
		PrefixUsage: "!stop",
		SlashUsage:  "/stop",
		Summary:     "Stop playback and clear the pending queue.",
		Details:     "Stops the active track, clears all pending tracks, and leaves the bot connected in the voice channel.",
		Slash:       true,
	},
	{
		Name:        "join",
		Category:    "Voice",
		PrefixUsage: "!join",
		SlashUsage:  "",
		Summary:     "Join your current voice channel.",
		Details:     "Allocates an available bot identity and connects it to the voice channel you are currently in.",
		Slash:       false,
	},
	{
		Name:        "leave",
		Category:    "Voice",
		PrefixUsage: "!leave",
		SlashUsage:  "/leave",
		Summary:     "Stop playback, clear the queue, and disconnect from voice.",
		Details:     "Stops any active playback, clears the pending queue, disconnects the assigned bot identity from your voice channel, and releases it.",
		Slash:       true,
	},
	{
		Name:        "help",
		Category:    "General",
		PrefixUsage: "!help [topic]",
		SlashUsage:  "/help [topic:<command>]",
		Summary:     "Show supported commands or detailed help for a topic.",
		Details:     "Without a topic, lists all supported commands grouped by category. Provide a command name (e.g. play, np, skip) for detailed usage.",
		Slash:       true,
		Options: []disgodiscord.ApplicationCommandOption{
			disgodiscord.ApplicationCommandOptionString{
				Name:        "topic",
				Description: "Command name to inspect (e.g. play, np, queue, skip).",
				Required:    false,
			},
		},
	},
	{
		Name:        "version",
		Category:    "General",
		PrefixUsage: "!version",
		SlashUsage:  "",
		Summary:     "Show Cadence, Go runtime/toolchain, and dependency versions.",
		Details:     "Displays the running Cadence build version, Go runtime and toolchain versions, and resolved direct dependency versions from the compiled binary.",
		Slash:       false,
	},
	{
		Name:        "settings",
		Category:    "General",
		PrefixUsage: "!settings [show|empty-channel-grace <duration|default>]",
		SlashUsage:  "/settings <show|empty-channel-grace duration:<duration|default>>",
		Summary:     "View or update persistent per-server settings.",
		Details:     "View current server settings with !settings or /settings show. Server managers (Manage Server permission) can set empty-channel auto-leave grace period (e.g. 30s, 2m, 0s to disable, or default to inherit global config).",
		Slash:       true,
		Options: []disgodiscord.ApplicationCommandOption{
			disgodiscord.ApplicationCommandOptionSubCommand{
				Name:        "show",
				Description: "Show the current server settings.",
			},
			disgodiscord.ApplicationCommandOptionSubCommand{
				Name:        "empty-channel-grace",
				Description: "Set or reset the empty voice channel departure grace period.",
				Options: []disgodiscord.ApplicationCommandOption{
					disgodiscord.ApplicationCommandOptionString{
						Name:        "duration",
						Description: "Duration (e.g. 30s, 2m, 0s to disable, or default to inherit global).",
						Required:    true,
					},
				},
			},
		},
	},
}

// BuildSlashCommands returns the native Discord slash command definitions derived
// from the centralized command catalog.
func BuildSlashCommands() []disgodiscord.ApplicationCommandCreate {
	cmds := make([]disgodiscord.ApplicationCommandCreate, 0, len(commandCatalog))
	for _, def := range commandCatalog {
		if !def.Slash {
			continue
		}
		cmds = append(cmds, disgodiscord.SlashCommandCreate{
			Name:        def.Name,
			Description: def.Summary,
			Options:     def.Options,
		})
	}
	return cmds
}

// FormatHelp renders the grouped command overview or detailed help for topic
// inside a Discord fenced `text` code block using a narrow-window stacked layout.
// The boolean return is false when topic is non-empty and does not match any command.
func FormatHelp(topic string) (string, bool) {
	trimmed := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(topic, "!"), "/")))
	if trimmed == "" {
		categories := []string{"Playback", "Voice", "General"}
		usageFor := func(def CommandDef) string {
			if def.Slash {
				return fmt.Sprintf("%s | /%s", def.PrefixUsage, def.Name)
			}
			return def.PrefixUsage
		}

		var b strings.Builder
		b.WriteString("CADENCE — COMMANDS\n")
		for _, cat := range categories {
			b.WriteByte('\n')
			b.WriteString(strings.ToUpper(cat))
			b.WriteByte('\n')
			for _, def := range commandCatalog {
				if def.Category != cat {
					continue
				}
				b.WriteString(usageFor(def))
				b.WriteByte('\n')
				for _, line := range wrapTextWithIndent(def.Summary, narrowLineWidth, "  ", "  ") {
					b.WriteString(line)
					b.WriteByte('\n')
				}
			}
		}
		b.WriteByte('\n')
		for i, line := range wrapTextWithIndent("Use !help <topic> or /help topic:<command> for details.", narrowLineWidth, "", "") {
			if i > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(line)
		}
		return wrapCodeBlock(b.String()), true
	}

	for _, def := range commandCatalog {
		if def.Name == trimmed {
			return formatCommandHelp(def), true
		}
		for _, alias := range def.Aliases {
			if alias == trimmed {
				return formatCommandHelp(def), true
			}
		}
	}

	valid := make([]string, 0, len(commandCatalog))
	for _, def := range commandCatalog {
		valid = append(valid, def.Name)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Unknown help topic %q.\n", strings.TrimSpace(topic))
	for i, line := range wrapTextWithIndent("Valid topics: "+strings.Join(valid, ", "), narrowLineWidth, "", "") {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(line)
	}
	return wrapCodeBlock(b.String()), false
}

func formatCommandHelp(def CommandDef) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s (%s)\n\n", strings.ToUpper(def.Name), def.Category)
	for _, line := range wrapTextWithIndent(def.Details, narrowLineWidth, "", "") {
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	fmt.Fprintf(&b, "Prefix: %s", def.PrefixUsage)
	if def.SlashUsage != "" {
		fmt.Fprintf(&b, "\nSlash: %s", def.SlashUsage)
	}
	if len(def.Aliases) > 0 {
		fmt.Fprintf(&b, "\nAliases: %s", strings.Join(def.Aliases, ", "))
	}
	return wrapCodeBlock(b.String())
}

// PresentHelp builds a transport-agnostic ResponsePresentation for the help
// overview or a specific command topic. The boolean return is false when topic
// is non-empty and does not match any command.
func PresentHelp(topic string) (ResponsePresentation, bool) {
	trimmed := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(topic, "!"), "/")))
	if trimmed == "" {
		categories := []string{"Playback", "Voice", "General"}
		usageFor := func(def CommandDef) string {
			if def.Slash {
				return fmt.Sprintf("%s | /%s", def.PrefixUsage, def.Name)
			}
			return def.PrefixUsage
		}
		fields := make([]PresentationField, 0, len(categories))
		for _, cat := range categories {
			var lines []string
			for _, def := range commandCatalog {
				if def.Category != cat {
					continue
				}
				lines = append(lines, fmt.Sprintf("%s — %s", usageFor(def), def.Summary))
			}
			fields = append(fields, PresentationField{
				Name:  cat,
				Value: strings.Join(lines, "\n"),
			})
		}
		return ResponsePresentation{
			Tone:   ToneInfo,
			Title:  "Cadence — Commands",
			Fields: fields,
			Footer: "Use !help <topic> or /help topic:<command> for details.",
		}, true
	}

	for _, def := range commandCatalog {
		if def.Name == trimmed {
			return presentCommandHelp(def), true
		}
		for _, alias := range def.Aliases {
			if alias == trimmed {
				return presentCommandHelp(def), true
			}
		}
	}

	valid := make([]string, 0, len(commandCatalog))
	for _, def := range commandCatalog {
		valid = append(valid, def.Name)
	}
	return ResponsePresentation{
		Tone:        ToneWarning,
		Title:       fmt.Sprintf("Unknown help topic %q", strings.TrimSpace(topic)),
		Description: "Valid topics: " + strings.Join(valid, ", "),
	}, false
}

func presentCommandHelp(def CommandDef) ResponsePresentation {
	fields := []PresentationField{
		{Name: "Prefix", Value: def.PrefixUsage, Inline: true},
	}
	if def.SlashUsage != "" {
		fields = append(fields, PresentationField{Name: "Slash", Value: def.SlashUsage, Inline: true})
	}
	if len(def.Aliases) > 0 {
		fields = append(fields, PresentationField{Name: "Aliases", Value: strings.Join(def.Aliases, ", "), Inline: true})
	}
	return ResponsePresentation{
		Tone:        ToneInfo,
		Title:       fmt.Sprintf("%s (%s)", strings.ToUpper(def.Name), def.Category),
		Description: def.Details,
		Fields:      fields,
	}
}
