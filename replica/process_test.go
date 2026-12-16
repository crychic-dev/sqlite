// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
)

// processEnds ends t as the end of its process would, before its temporary
// folders are removed: the locks a replication that stopped keeps until
// the process ends (capture.StagingLock.Keep) go, and then no file in
// those folders may be open, as windows removes no open file (checked
// where the system lists the files open, openUnder). It makes the first
// temporary folder of t, if t has none yet, so that it runs before their
// removal and after every cleanup registered later. Called again for the
// same t, as by a second testConfig, it does nothing: the first call
// already runs after every cleanup of the second.
func processEnds(t testing.TB) {
	t.Helper()
	if _, again := ending.LoadOrStore(t, true); again {
		return
	}
	root := filepath.Dir(t.TempDir())
	t.Cleanup(func() {
		ending.Delete(t)
		capture.LetKeptGo()
		if open := openUnder(t, root); len(open) > 0 {
			t.Errorf("files open as the test ends, which windows does not remove: %v", open)
		}
	})
}

// ending holds the tests processEnds was called for, until they end.
var ending sync.Map
