// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// No file of the staging folder is removed, renamed or moved aside but by a
// verdict of a table (design 6.8): the fate of each staged file at a start
// (6.2), and the maintenance table (6.3) after a head, on damage and on a
// new replica. The run goes through each of those paths: a new replica at
// a new path with files of the old one staged, uploads, a damaged staged
// file, and a restart.
func TestNoStagedChangeWithoutVerdict(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true // only Sync and Close upload
	name := filepath.Join(t.TempDir(), "x.db")
	setUp(t, name)
	stage := capture.StageDir(realPath(t, name))

	var mu sync.Mutex
	verdicts := map[string][]string{} // by path in the staging folder
	var changes []capture.Change
	add := func(path, v string) {
		mu.Lock()
		verdicts[path] = append(verdicts[path], v)
		mu.Unlock()
	}
	fateHook = func(n string, f history.Fate) {
		switch f {
		case history.FateAside:
			add(filepath.Join(stage, n), "aside")
		case history.FateDelete:
			add(filepath.Join(stage, n), "remove")
		}
	}
	capture.SetKeepTrace(func(path string, k history.Keep) {
		switch k {
		case history.KeepAside:
			add(path, "aside")
		case history.KeepRemove:
			add(path, "remove")
		case history.KeepRename:
			add(path, "kept")
		}
	})
	capture.SetTrace(func(c capture.Change) {
		if filepath.Dir(c.Path) != stage || strings.HasSuffix(c.Path, ".tmp") {
			return // a file staged, or a write that did not finish
		}
		if c.Kind == capture.ChangeRemove || c.Kind == capture.ChangeRename {
			mu.Lock()
			changes = append(changes, c)
			mu.Unlock()
		}
	})
	t.Cleanup(func() {
		fateHook = nil
		capture.SetKeepTrace(nil)
		capture.SetTrace(nil)
	})

	// A replica at a first path, with a file staged and not uploaded.
	ctx := context.Background()
	r := newReplica(t, name, moved(t, cfg, "old"))
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	if err := r.c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// A new replica at another path: its files go aside once its head is
	// confirmed. Then uploads.
	r = newReplica(t, name, cfg)
	for i := range 3 {
		run(t, r.db, "INSERT INTO t VALUES (randomblob(4096))")
		if i == 1 {
			// A damaged staged file.
			if err := r.c.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			f, err := capture.ReadStaged(name, r.c.Durable())
			if err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(f.Name)
			if err != nil {
				t.Fatal(err)
			}
			b[lsr.HeaderSize+1] ^= 1
			if err := os.WriteFile(f.Name, b, 0o644); err != nil {
				t.Fatal(err)
			}
			run(t, r.db, "INSERT INTO t VALUES (randomblob(4096))")
		}
		syncNow(t, r)
	}
	if s := r.Status(); s.FullCopies == 0 {
		t.Fatal("no full copy for the damaged file")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// A restart.
	r = newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)

	mu.Lock()
	defer mu.Unlock()
	if len(changes) == 0 {
		t.Fatal("no change of the staging folder")
	}
	kinds := map[string]int{}
	for _, c := range changes {
		want := "remove"
		if c.Kind == capture.ChangeRename {
			switch {
			case strings.HasPrefix(c.To, capture.AsideDir(realPath(t, name))):
				want = "aside"
			case strings.HasSuffix(c.To, ".kept"):
				want = "kept"
			default:
				t.Errorf("%s renamed to %s, by no table", c.Path, c.To)
				continue
			}
		}
		kinds[want]++
		vs := verdicts[c.Path]
		i := slices.Index(vs, want)
		if i < 0 {
			t.Errorf("%s: %s with the verdicts %v", c.Path, want, vs)
			continue
		}
		verdicts[c.Path] = append(vs[:i], vs[i+1:]...)
	}
	if kinds["aside"] == 0 || kinds["remove"] == 0 {
		t.Errorf("the run did not cover the paths: %v", kinds)
	}
	t.Logf("changes of the staging folder: %v", kinds)
}
