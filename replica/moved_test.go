// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
)

// The files a takeover moved aside leave the Local the start decides on:
// its entries, named by base name, and its staged files, named by path.
func TestWithoutMoved(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app.db-replica", "stage")
	a, b := capture.FileName(2, 2), capture.FileName(3, 3)
	l := capture.Local{
		Entries: []capture.Entry{{Name: a}, {Name: b}},
		Staged:  []capture.StagedFile{{Name: filepath.Join(dir, a)}, {Name: filepath.Join(dir, b)}},
	}
	got := withoutMoved(l, capture.Moved{Files: []capture.Aside{{Name: b}}})
	if len(got.Entries) != 1 || got.Entries[0].Name != a {
		t.Errorf("entries %+v", got.Entries)
	}
	if len(got.Staged) != 1 || got.Staged[0].Name != filepath.Join(dir, a) {
		t.Errorf("staged %+v", got.Staged)
	}
	if len(l.Entries) != 2 || len(l.Staged) != 2 {
		t.Errorf("the Local given changed")
	}
}
