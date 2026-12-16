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

	"github.com/liustack/sqlite/replica/internal/capture"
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

// A new machine whose Start with RestoreIfEmpty is killed once the copy
// into its empty database committed, before page 1 is staged (design
// 5.4): the database is no longer empty, and is not the end of the replica
// (SQLite gave page 1 the counters of the database). Nothing proves it
// goes on from the end, the mark of the fill neither: the next Start makes
// a full copy, with no person, and the replica holds the database.
func TestFillKilledBeforePage1FullCopy(t *testing.T) {
	cfg := multiConfig(t)
	want := bigHistory(t, cfg)
	end := head(t, cfg).End.TXID
	name := filepath.Join(t.TempDir(), "app.db")
	p := startProc(t, cfg)
	p.must("open " + name)
	if out, err := p.do("start-kill-page1 " + cfg.URL); err == nil || !strings.Contains(err.Error(), "the proc ended") {
		t.Fatalf("Start killed as it stages page 1: %q %v", out, err)
	}
	p.kill()
	if _, ok, err := capture.ReadFill(realPath(t, name)); !ok || err != nil {
		t.Fatalf("the mark of the fill after the kill: %v %v", ok, err)
	}
	if got := dump(t, name); got != want {
		t.Fatalf("the database after the kill\n%s\nwant the copy\n%s", got, want)
	}
	db := openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	if s := r.Status(); s.FullCopies != 1 || s.Restores != 0 {
		t.Fatalf("Start after the kill: %d full copies, %d restores, want one full copy", s.FullCopies, s.Restores)
	}
	got.wait(t, EventFullCopy)
	syncNow(t, &testReplica{r, db})
	if txid := sameAs(t, cfg, name); txid != end+1 {
		t.Fatalf("the replica ends at %d, want the full copy after the end %d", txid, end)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}
