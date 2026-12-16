// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// bigHistory writes a replica of a database of a hundred pages or so from
// a machine that then stops, and gives what the database holds.
func bigHistory(t *testing.T, cfg config) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) INSERT INTO t SELECT randomblob(3000) FROM n")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return dump(t, name)
}

// A new machine whose Start with RestoreIfEmpty is killed as it copies the
// replica into its empty database (design 5.4): the copy is one
// transaction, which the kill rolls back. The database is still empty, and
// the next Start fills it, with no person and no full copy.
func TestFillKilledDuringCopyRestarts(t *testing.T) {
	cfg := multiConfig(t)
	want := bigHistory(t, cfg)
	name := filepath.Join(t.TempDir(), "app.db")
	p := startProc(t, cfg)
	p.must("open " + name)
	if out, err := p.do("start-kill-copy " + cfg.URL); err == nil || !strings.Contains(err.Error(), "the proc ended") {
		t.Fatalf("Start killed as it copies: %q %v", out, err)
	}
	p.kill()
	// The copy wrote frames to the WAL, and no commit.
	if st, err := os.Stat(name + "-wal"); err != nil || st.Size() < 20*1024 {
		t.Fatalf("the WAL after the kill: %v, want frames of the copy in it", err)
	}
	db := openApp(t, name)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the database after the kill: %d objects, %v, want it empty", n, err)
	}
	r := startOn(t, db, cfg.with(RestoreIfEmpty()))
	if s := r.Status(); s.Restores != 1 || s.FullCopies != 0 {
		t.Fatalf("Start after the kill: %d restores, %d full copies, want one restore", s.Restores, s.FullCopies)
	}
	if got := dump(t, name); got != want {
		t.Fatalf("filled\n%s\nwant\n%s", got, want)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
}
