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
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
)

const (
	discordMessageMaxLen = 2000
	projectInfoSection   = "\nProject:\n" +
		"  Copyright (C) 2026 Justin Ovens\n" +
		"  Copyright (C) 2026 The GotCode Collective\n" +
		"  Copyright (C) 2026 GOTUNIX Networks\n" +
		"  License: GPL-3.0-or-later\n" +
		"  Project: https://gotcode.org/projects/cadence\n" +
		"  Source: https://github.com/gotcode-org/cadence\n"
)

// directModulePaths enumerates the direct require module paths in go.mod so
// debug.ReadBuildInfo().Deps can be filtered to direct dependencies without
// hardcoding any dependency versions.
var directModulePaths = map[string]string{
	"github.com/disgoorg/disgo":           "disgo",
	"github.com/disgoorg/godave":          "godave",
	"github.com/disgoorg/snowflake/v2":    "snowflake/v2",
	"github.com/pion/opus":                "pion/opus",
	"github.com/prometheus/client_golang": "prometheus/client_golang",
	"github.com/thomas-vilte/dave-go":     "dave-go",
	"go.yaml.in/yaml/v3":                  "yaml/v3",
	"modernc.org/sqlite":                  "sqlite",
}

type depInfo struct {
	Label   string
	Path    string
	Version string
}

// formatVersionReport formats Cadence build, Go runtime/toolchain, and direct
// dependency versions from the compiled binary without exceeding Discord's 2000-char limit.
func formatVersionReport(appVersion string, runtimeVersion string, readBuildInfo func() (*debug.BuildInfo, bool)) string {
	if strings.TrimSpace(runtimeVersion) == "" {
		runtimeVersion = runtime.Version()
	}
	if readBuildInfo == nil {
		readBuildInfo = debug.ReadBuildInfo
	}

	bi, ok := readBuildInfo()

	resolvedApp := strings.TrimSpace(appVersion)
	if resolvedApp == "" || resolvedApp == "dev" {
		if ok && bi != nil {
			mainVer := strings.TrimSpace(bi.Main.Version)
			if mainVer != "" && mainVer != "(devel)" {
				resolvedApp = mainVer
			}
		}
	}
	if resolvedApp == "" {
		resolvedApp = "dev"
	}

	sanitizeField := func(s string) string {
		s = strings.ReplaceAll(s, "\r", " ")
		s = strings.ReplaceAll(s, "\n", " ")
		return sanitizeCodeBlockText(strings.TrimSpace(s))
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Cadence %s\n\n", sanitizeField(resolvedApp))
	fmt.Fprintf(&b, "Go Runtime: %s\n", sanitizeField(runtimeVersion))

	if !ok || bi == nil {
		b.WriteString("Go Toolchain: unavailable\n")
		b.WriteString(projectInfoSection)
		b.WriteString("\nDependencies: unavailable")
		return wrapCodeBlock(b.String())
	}

	toolchain := sanitizeField(bi.GoVersion)
	if toolchain == "" {
		toolchain = "unavailable"
	}
	fmt.Fprintf(&b, "Go Toolchain: %s\n", toolchain)
	b.WriteString(projectInfoSection)

	deps := make([]depInfo, 0, len(directModulePaths))
	for _, mod := range bi.Deps {
		if mod == nil {
			continue
		}
		label, direct := directModulePaths[mod.Path]
		if !direct {
			continue
		}
		ver := strings.TrimSpace(mod.Version)
		if mod.Replace != nil {
			repPath := strings.TrimSpace(mod.Replace.Path)
			repVer := strings.TrimSpace(mod.Replace.Version)
			switch {
			case repPath != "" && repPath != mod.Path && repVer != "":
				ver = fmt.Sprintf("%s => %s %s", ver, repPath, repVer)
			case repPath != "" && repPath != mod.Path:
				ver = fmt.Sprintf("%s => %s", ver, repPath)
			case repVer != "":
				ver = fmt.Sprintf("%s (replaced: %s)", ver, repVer)
			default:
				ver = fmt.Sprintf("%s (replaced)", ver)
			}
		}
		ver = sanitizeField(ver)
		if ver == "" {
			ver = "unknown"
		}
		deps = append(deps, depInfo{
			Label:   label,
			Path:    mod.Path,
			Version: ver,
		})
	}

	sort.Slice(deps, func(i, j int) bool {
		if deps[i].Label != deps[j].Label {
			return deps[i].Label < deps[j].Label
		}
		return deps[i].Path < deps[j].Path
	})

	if len(deps) == 0 {
		b.WriteString("\nDependencies: unavailable")
		return wrapCodeBlock(b.String())
	}

	maxBody := discordMessageMaxLen - len(codeFenceOpen) - len(codeFenceClose)
	b.WriteString("\nDependencies:")
	for _, d := range deps {
		wrapped := wrapTextWithIndent(fmt.Sprintf("%s: %s", d.Label, d.Version), narrowLineWidth, "  ", "    ")
		entry := "\n" + strings.Join(wrapped, "\n")
		if b.Len()+len(entry)+len("\n  ...") > maxBody {
			b.WriteString("\n  ...")
			break
		}
		b.WriteString(entry)
	}
	return wrapCodeBlock(b.String())
}

// presentVersionReport builds a transport-agnostic ResponsePresentation for
// Cadence build, Go runtime/toolchain, project metadata, and direct dependencies.
func presentVersionReport(appVersion string, runtimeVersion string, readBuildInfo func() (*debug.BuildInfo, bool)) ResponsePresentation {
	if strings.TrimSpace(runtimeVersion) == "" {
		runtimeVersion = runtime.Version()
	}
	if readBuildInfo == nil {
		readBuildInfo = debug.ReadBuildInfo
	}

	bi, ok := readBuildInfo()

	resolvedApp := strings.TrimSpace(appVersion)
	if resolvedApp == "" || resolvedApp == "dev" {
		if ok && bi != nil {
			mainVer := strings.TrimSpace(bi.Main.Version)
			if mainVer != "" && mainVer != "(devel)" {
				resolvedApp = mainVer
			}
		}
	}
	if resolvedApp == "" {
		resolvedApp = "dev"
	}

	runtimeVal := strings.TrimSpace(runtimeVersion)
	if runtimeVal == "" {
		runtimeVal = "unavailable"
	}
	toolchain := "unavailable"
	if ok && bi != nil {
		if tc := strings.TrimSpace(bi.GoVersion); tc != "" {
			toolchain = tc
		}
	}

	fields := []PresentationField{
		{Name: "Go Runtime", Value: runtimeVal, Inline: true},
		{Name: "Go Toolchain", Value: toolchain, Inline: true},
		{Name: "License", Value: "GPL-3.0-or-later", Inline: true},
	}

	if ok && bi != nil {
		deps := make([]depInfo, 0, len(directModulePaths))
		for _, mod := range bi.Deps {
			if mod == nil {
				continue
			}
			label, direct := directModulePaths[mod.Path]
			if !direct {
				continue
			}
			ver := strings.TrimSpace(mod.Version)
			if mod.Replace != nil {
				repPath := strings.TrimSpace(mod.Replace.Path)
				repVer := strings.TrimSpace(mod.Replace.Version)
				switch {
				case repPath != "" && repPath != mod.Path && repVer != "":
					ver = fmt.Sprintf("%s => %s %s", ver, repPath, repVer)
				case repPath != "" && repPath != mod.Path:
					ver = fmt.Sprintf("%s => %s", ver, repPath)
				case repVer != "":
					ver = fmt.Sprintf("%s (replaced: %s)", ver, repVer)
				default:
					ver = fmt.Sprintf("%s (replaced)", ver)
				}
			}
			if ver == "" {
				ver = "unknown"
			}
			deps = append(deps, depInfo{
				Label:   label,
				Path:    mod.Path,
				Version: ver,
			})
		}

		sort.Slice(deps, func(i, j int) bool {
			if deps[i].Label != deps[j].Label {
				return deps[i].Label < deps[j].Label
			}
			return deps[i].Path < deps[j].Path
		})

		if len(deps) > 0 {
			lines := make([]string, 0, len(deps))
			for _, d := range deps {
				lines = append(lines, fmt.Sprintf("%s: %s", d.Label, d.Version))
			}
			fields = append(fields, PresentationField{
				Name:  "Dependencies",
				Value: strings.Join(lines, "\n"),
			})
		} else {
			fields = append(fields, PresentationField{
				Name:  "Dependencies",
				Value: "unavailable",
			})
		}
	} else {
		fields = append(fields, PresentationField{
			Name:  "Dependencies",
			Value: "unavailable",
		})
	}

	return ResponsePresentation{
		Tone:   ToneInfo,
		Title:  fmt.Sprintf("Cadence %s", resolvedApp),
		Fields: fields,
		Links: []PresentationLink{
			{Label: "Project", URL: "https://gotcode.org/projects/cadence"},
			{Label: "Source", URL: "https://github.com/gotcode-org/cadence"},
		},
		Footer: "Copyright (C) 2026 Justin Ovens • GotCode Collective • GOTUNIX Networks",
	}
}
