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

// processEnds ends t as the end of its process would, before its temporary
// folders are removed: the locks a replication that stopped keeps until
// the process ends (capture.StagingLock.Keep) go, and then no file in
// those folders may be open, as windows removes no open file (checked
// where the system lists the files open, openUnder). It makes the first
// temporary folder of t, if t has none yet, so that it runs before their
// removal and after every cleanup registered later.
func processEnds(t testing.TB) {
	t.Helper()
	root := filepath.Dir(t.TempDir())
	t.Cleanup(func() {
		capture.LetKeptGo()
		if open := openUnder(t, root); len(open) > 0 {
			t.Errorf("files open as the test ends, which windows does not remove: %v", open)
		}
	})
}
