// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/replhook"
)

// gateBenchDB opens a database of 10,000 rows, its file gated as
// replica.SyncCommit gates it when gate is true.
func gateBenchDB(b *testing.B, gate bool) *sql.DB {
	name := filepath.Join(b.TempDir(), "g.db")
	if err := os.WriteFile(name, nil, 0o600); err != nil {
		b.Fatal(err)
	}
	db, err := sqlite.Open(name)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	if gate {
		g := &testGate{}
		detach, err := replhook.AttachGated(context.Background(), name, nil, nil, g.gate())
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(detach)
	}
	if _, err := db.Exec("CREATE TABLE t(x INTEGER PRIMARY KEY, y)"); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec("WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 10000) INSERT INTO t SELECT i, i FROM c"); err != nil {
		b.Fatal(err)
	}
	return db
}

// gateModes runs f with the file not gated, then gated.
func gateModes(b *testing.B, f func(b *testing.B, db *sql.DB)) {
	for _, m := range []struct {
		name string
		gate bool
	}{{"off", false}, {"on", true}} {
		b.Run(m.name, func(b *testing.B) { f(b, gateBenchDB(b, m.gate)) })
	}
}

// Reads on a file gated by SyncCommit cost what they cost on one that is
// not: a scan of 10,000 rows, and a read of one row by its key.
func BenchmarkGateScan(b *testing.B) {
	gateModes(b, func(b *testing.B, db *sql.DB) {
		for b.Loop() {
			rows, err := db.Query("SELECT y FROM t")
			if err != nil {
				b.Fatal(err)
			}
			var y int64
			for rows.Next() {
				if err := rows.Scan(&y); err != nil {
					b.Fatal(err)
				}
			}
			if err := rows.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGatePoint(b *testing.B) {
	gateModes(b, func(b *testing.B, db *sql.DB) {
		i := 0
		for b.Loop() {
			i++
			var y int64
			if err := db.QueryRow("SELECT y FROM t WHERE x = ?", i%10000+1).Scan(&y); err != nil {
				b.Fatal(err)
			}
		}
	})
}
