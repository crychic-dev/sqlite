// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
)

// SetIOWatch is told of the calls of a capturer on its files as it stages
// a commit: the reads of the WAL, the write and sync of the staged file and
// the sync of its folder, each as it begins and once it returns, with the
// same start.
func TestIOWatch(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)")
	c := open(t, name, testOptions(t))
	type seen struct {
		file string
		op   vfs.Op
	}
	var mu sync.Mutex
	running := map[time.Time]seen{}
	var got []seen
	SetIOWatch(func(path string, op vfs.Op, start time.Time, took time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		s := seen{path, op}
		if running[start] != s {
			t.Errorf("%v of %s ended, not told as it began", op, path)
		}
		delete(running, start)
		got = append(got, s)
	}, func(path string, op vfs.Op, start time.Time) {
		mu.Lock()
		running[start] = seen{path, op}
		mu.Unlock()
	})
	t.Cleanup(func() { SetIOWatch(nil, nil) })
	runOutside(t, name, "INSERT INTO t VALUES (1)")
	step(t, c)
	SetIOWatch(nil, nil)
	mu.Lock()
	defer mu.Unlock()
	has := func(file string, op vfs.Op) bool {
		for _, s := range got {
			if strings.HasSuffix(s.file, file) && s.op == op {
				return true
			}
		}
		return false
	}
	for _, w := range []struct {
		file string
		op   vfs.Op
	}{{"x.db-wal", vfs.OpRead}, {".tmp", vfs.OpWrite}, {".tmp", vfs.OpSync}, {filepath.Base(c.Dir()), vfs.OpSync}} {
		if !has(w.file, w.op) {
			t.Errorf("no %v of %s in %v", w.op, w.file, got)
		}
	}
	if len(running) != 0 {
		t.Errorf("began and never ended: %v", running)
	}
}
