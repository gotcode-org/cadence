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
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
)

func TestDirectModulePathsMatchGoMod(t *testing.T) {
	goModPath := filepath.Join("..", "..", "go.mod")
	data, err := os.ReadFile(goModPath)
	if err != nil {
		t.Fatalf("ReadFile(%s) error: %v", goModPath, err)
	}

	directFromGoMod := make(map[string]struct{})
	inRequire := false
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "//") {
			continue
		}
		if strings.HasPrefix(line, "require (") {
			inRequire = true
			continue
		}
		if inRequire && line == ")" {
			inRequire = false
			continue
		}
		if inRequire {
			if strings.Contains(line, "// indirect") {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				directFromGoMod[fields[0]] = struct{}{}
			}
		} else if strings.HasPrefix(line, "require ") && !strings.Contains(line, "// indirect") {
			fields := strings.Fields(strings.TrimPrefix(line, "require "))
			if len(fields) >= 2 {
				directFromGoMod[fields[0]] = struct{}{}
			}
		}
	}

	if len(directFromGoMod) != len(directModulePaths) {
		t.Fatalf("directModulePaths count = %d, go.mod direct require count = %d", len(directModulePaths), len(directFromGoMod))
	}
	for path := range directFromGoMod {
		if _, ok := directModulePaths[path]; !ok {
			t.Fatalf("go.mod direct dependency %q missing from directModulePaths", path)
		}
	}
}

func TestFormatVersionReport(t *testing.T) {
	t.Run("InjectedVersionDirectDepsSortedAndReplace", func(t *testing.T) {
		bi := &debug.BuildInfo{
			GoVersion: "go1.27.5",
			Main:      debug.Module{Path: "gotcode.org/gotcode/cadence", Version: "(devel)"},
			Deps: []*debug.Module{
				{Path: "github.com/gorilla/websocket", Version: "v1.5.3"}, // indirect: excluded
				{Path: "go.yaml.in/yaml/v3", Version: "v3.0.6"},
				{
					Path:    "github.com/disgoorg/disgo",
					Version: "v0.20.1",
					Replace: &debug.Module{Path: "github.com/disgoorg/disgo", Version: "v0.20.1-local"},
				},
				{Path: "github.com/pion/opus", Version: "v0.2.0"},
			},
		}

		out := formatVersionReport("v0.1.0", "go1.27.0", func() (*debug.BuildInfo, bool) {
			return bi, true
		})

		if !strings.HasPrefix(out, "```text\n") || !strings.HasSuffix(out, "\n```") {
			t.Fatalf("expected fenced text code block, got:\n%s", out)
		}
		if !strings.Contains(out, "Cadence v0.1.0") {
			t.Fatalf("missing app version in %q", out)
		}
		if !strings.Contains(out, "Go Runtime: go1.27.0") || !strings.Contains(out, "Go Toolchain: go1.27.5") {
			t.Fatalf("missing runtime/toolchain in %q", out)
		}
		for _, want := range []string{
			"Copyright (C) 2026 Justin Ovens",
			"Copyright (C) 2026 The GotCode Collective",
			"Copyright (C) 2026 GOTUNIX Networks",
			"License: GPL-3.0-or-later",
			"Project: https://gotcode.org/projects/cadence",
			"Source: https://github.com/gotcode-org/cadence",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing project info %q in:\n%s", want, out)
			}
		}
		if strings.Contains(out, "websocket") {
			t.Fatalf("indirect dependency websocket leaked into output:\n%s", out)
		}
		if !strings.Contains(out, "  disgo: v0.20.1 (replaced: v0.20.1-local)") ||
			!strings.Contains(out, "  pion/opus: v0.2.0") ||
			!strings.Contains(out, "  yaml/v3: v3.0.6") {
			t.Fatalf("dependencies not formatted in compact narrow layout:\n%s", out)
		}
		if len(out) > discordMessageMaxLen {
			t.Fatalf("output len %d exceeds %d", len(out), discordMessageMaxLen)
		}

		// Verify deterministic alphabetical sort by label: dave-go/disgo < pion/opus < yaml/v3.
		idxDisgo := strings.Index(out, "disgo")
		idxPion := strings.Index(out, "pion/opus")
		idxYAML := strings.Index(out, "yaml/v3")
		if idxDisgo < 0 || idxDisgo >= idxPion || idxPion >= idxYAML {
			t.Fatalf("dependencies not sorted deterministically:\n%s", out)
		}
	})

	t.Run("DevBuildFallbackAndUnavailableBuildInfo", func(t *testing.T) {
		outNoBI := formatVersionReport("dev", "go1.27.0", func() (*debug.BuildInfo, bool) {
			return nil, false
		})
		if !strings.HasPrefix(outNoBI, "```text\n") || !strings.HasSuffix(outNoBI, "\n```") {
			t.Fatalf("expected fenced text code block on unavailable build info:\n%s", outNoBI)
		}
		if !strings.Contains(outNoBI, "Cadence dev") || !strings.Contains(outNoBI, "Dependencies: unavailable") {
			t.Fatalf("unexpected unavailable output:\n%s", outNoBI)
		}
		if len(outNoBI) > discordMessageMaxLen {
			t.Fatalf("unavailable output len %d exceeds %d", len(outNoBI), discordMessageMaxLen)
		}

		outMainVer := formatVersionReport("dev", "go1.27.0", func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{
				GoVersion: "go1.27.5",
				Main:      debug.Module{Version: "v0.1.0"},
			}, true
		})
		if !strings.HasPrefix(outMainVer, "```text\n") || !strings.HasSuffix(outMainVer, "\n```") {
			t.Fatalf("expected fenced text code block on empty deps:\n%s", outMainVer)
		}
		if !strings.Contains(outMainVer, "Cadence v0.1.0") {
			t.Fatalf("expected Main.Version fallback in:\n%s", outMainVer)
		}
		if len(outMainVer) > discordMessageMaxLen {
			t.Fatalf("empty deps output len %d exceeds %d", len(outMainVer), discordMessageMaxLen)
		}
	})

	t.Run("TruncationPreservesClosingFenceAndMaxLen", func(t *testing.T) {
		longReplace := strings.Repeat("a", 450)
		deps := make([]*debug.Module, 0, len(directModulePaths))
		for path := range directModulePaths {
			deps = append(deps, &debug.Module{
				Path:    path,
				Version: "v0.1.0",
				Replace: &debug.Module{Path: path + "/" + longReplace, Version: "v0.1.1"},
			})
		}
		bi := &debug.BuildInfo{
			GoVersion: "go1.27.5",
			Main:      debug.Module{Path: "gotcode.org/gotcode/cadence", Version: "v0.1.0"},
			Deps:      deps,
		}

		out := formatVersionReport("v0.1.0", "go1.27.5", func() (*debug.BuildInfo, bool) {
			return bi, true
		})
		if !strings.HasPrefix(out, "```text\n") || !strings.HasSuffix(out, "\n```") {
			t.Fatalf("expected valid fenced block after truncation:\n%s", out)
		}
		if !strings.Contains(out, "\n  ...\n```") {
			t.Fatalf("expected truncation ellipsis before closing fence:\n%s", out)
		}
		if len(out) > discordMessageMaxLen {
			t.Fatalf("truncated output len %d exceeds %d", len(out), discordMessageMaxLen)
		}
	})

	t.Run("SanitizesUnusualMetadataAgainstFenceEscape", func(t *testing.T) {
		bi := &debug.BuildInfo{
			GoVersion: "go1.27.5 ```evil```",
			Main:      debug.Module{Path: "gotcode.org/gotcode/cadence"},
			Deps: []*debug.Module{
				{
					Path:    "github.com/disgoorg/disgo",
					Version: "v0.20.1",
					Replace: &debug.Module{Path: "local/```mod```", Version: "v0.0.0\n```injected"},
				},
			},
		}
		out := formatVersionReport("v0.1.0```", "go1.27.0\n```", func() (*debug.BuildInfo, bool) {
			return bi, true
		})
		if !strings.HasPrefix(out, "```text\n") || !strings.HasSuffix(out, "\n```") {
			t.Fatalf("expected fenced text code block:\n%s", out)
		}
		inner := strings.TrimSuffix(strings.TrimPrefix(out, "```text\n"), "\n```")
		if strings.Contains(inner, "```") {
			t.Fatalf("triple backtick leaked inside version block:\n%s", out)
		}
		if len(out) > discordMessageMaxLen {
			t.Fatalf("output len %d exceeds %d", len(out), discordMessageMaxLen)
		}
	})
}
