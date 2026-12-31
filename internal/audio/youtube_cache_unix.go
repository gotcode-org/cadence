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

//go:build unix

package audio

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func defaultYTDLPCacheDir() string {
	return filepath.Join(os.TempDir(), fmt.Sprintf("cadence-ytdlp-cache-%d", os.Getuid()))
}

func validateYTDLPCacheDirOwner(info os.FileInfo) bool {
	if info == nil {
		return false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return false
	}
	return validateYTDLPCacheUID(st.Uid)
}

func validateYTDLPCacheUID(uid uint32) bool {
	return uid == uint32(os.Getuid())
}
