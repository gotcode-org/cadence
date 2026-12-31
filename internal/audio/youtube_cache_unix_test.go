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
	"os"
	"testing"
)

func TestYTDLPCacheOwnerValidationUnix(t *testing.T) {
	dir := t.TempDir()
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat(%q) error: %v", dir, err)
	}
	if !validateYTDLPCacheDirOwner(info) {
		t.Fatal("expected current process UID directory to pass owner validation")
	}
	if validateYTDLPCacheDirOwner(nil) {
		t.Fatal("expected nil FileInfo to fail owner validation")
	}
	otherUID := uint32(os.Getuid()) + 1
	if validateYTDLPCacheUID(otherUID) {
		t.Fatalf("expected mismatched UID %d to fail validation", otherUID)
	}
}
