// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"path/filepath"
	"testing"
)

// ctxErr runs after every statement, of an Exec and of a batch: with no
// error it allocates nothing.
func TestCtxErrNoErrorAllocates(t *testing.T) {
	ctx := context.Background()
	if n := testing.AllocsPerRun(100, func() { _ = ctxErr(ctx, nil) }); n != 0 {
		t.Fatalf("ctxErr with no error: %v allocations, want 0", n)
	}
}

// An Exec of a kept write allocates no more than the run of the statement:
// execAll gives the result of the statement as it is.
func TestExecKeptAllocates(t *testing.T) {
	c := fileConn(t, filepath.Join(t.TempDir(), "a.db"))
	mustExec(t, c, `CREATE TABLE t(x)`)
	ctx := context.Background()
	const q = `INSERT INTO t VALUES (1)`
	mustExec(t, c, q)
	s := c.writes[q]
	if s == nil {
		t.Fatal("the write was not kept")
	}
	kept := testing.AllocsPerRun(100, func() {
		if _, err := c.execKept(ctx, q, s, nil); err != nil {
			t.Fatal(err)
		}
	})
	all := testing.AllocsPerRun(100, func() {
		if _, err := c.execAll(ctx, q, nil); err != nil {
			t.Fatal(err)
		}
	})
	if all != kept {
		t.Fatalf("execAll of a kept write: %v allocations, the write alone %v", all, kept)
	}
}

// BenchmarkExec is one autocommit INSERT through the driver's ExecContext,
// a kept write, as db.Exec runs it.
func BenchmarkExec(b *testing.B) {
	db, err := Open("file:" + filepath.ToSlash(filepath.Join(b.TempDir(), "b.db")) + "?_pragma=synchronous(NORMAL)")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, n INTEGER)`); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, err := db.Exec(`INSERT INTO t(name, n) VALUES (?, ?)`, "name", i); err != nil {
			b.Fatal(err)
		}
	}
}
