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
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// A takeover moves the staged files the history does not name aside before
// it writes its head one (design 5.3, S6): a start that fails after the
// move leaves them aside, tells of the move, and names the folder in its
// error. The next start finds them gone and does not move them again.
func TestStartMovedAsideThenFails(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	if cfg.mem == nil {
		t.Skip("refuses requests of the store in memory")
	}
	nameA := filepath.Join(t.TempDir(), "app.db")
	setUp(t, nameA)
	r := newReplica(t, nameA, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	staged, err := os.ReadFile(stagedName(nameA, end+1))
	if err != nil {
		t.Fatal(err)
	}

	// Another machine, with an empty database, holds a staged file of the
	// replica that the history does not name.
	nameB := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, nameB)
	if err := os.MkdirAll(stageDir(nameB), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stagedName(nameB, end+1), staged, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if q.Op == "PUT" && strings.HasSuffix(q.Key, "/head") {
			return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
		}
		return s3mem.Fault{}
	})
	var got events
	b := cfg.with(AlwaysTakeOver(), OnEvent(got.add))
	_, err = start(context.Background(), db, b.store(), b.options())
	if err == nil {
		t.Fatal("Start with the head refused: no error")
	}
	if f := fencedOf(t, err); f != HeadNotWritten {
		t.Fatalf("Fenced %v, want %v (%v)", f, HeadNotWritten, err)
	}
	file := capture.FileName(end+1, end+1)
	if files := asideFiles(t, nameB); !slices.Contains(files, file) {
		t.Fatalf("aside %v, want %s", files, file)
	}
	if _, err := os.Stat(stagedName(nameB, end+1)); !os.IsNotExist(err) {
		t.Fatalf("the staged file is still staged: %v", err)
	}
	e := got.wait(t, EventMovedAside)
	if !slices.ContainsFunc(e.Moved, func(m MovedFile) bool { return m.Name == file }) {
		t.Fatalf("the event of the move: %+v", e)
	}
	if !strings.Contains(err.Error(), e.Dir) {
		t.Fatalf("the error does not name the folder %s: %v", e.Dir, err)
	}

	cfg.mem.SetFault(nil)
	if _, err := start(context.Background(), db, b.store(), b.options()); err != nil {
		t.Fatalf("Start again: %v", err)
	}
	n := 0
	for _, f := range asideFiles(t, nameB) {
		if f == file {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%s aside %d times", file, n)
	}
}
