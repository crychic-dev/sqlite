// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package bench

import (
	"context"
	"database/sql"
	"runtime"
	"testing"
)

// The benchmarks of this file pass the SQL text on every call, as most
// programs do, instead of a statement prepared once. They time what a
// driver keeps between calls.

const pointSQL = `SELECT id, name, score, created FROM items WHERE id = ?`

// BenchmarkDirectPoint reads one row by key through db.QueryRow.
func BenchmarkDirectPoint(b *testing.B) {
	db := fixture(b, "items", fillItems)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var id, created int64
		var name string
		var score float64
		k := i%pointRows + 1
		if err := db.QueryRow(pointSQL, k).Scan(&id, &name, &score, &created); err != nil {
			b.Fatal(err)
		}
		if id != int64(k) {
			b.Fatalf("row %d: id %d", k, id)
		}
	}
}

// BenchmarkDirectReadTx reads three rows by key in a read-only transaction.
func BenchmarkDirectReadTx(b *testing.B) {
	db := fixture(b, "items", fillItems)
	opts := &sql.TxOptions{ReadOnly: true}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(context.Background(), opts)
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 3; j++ {
			var id, created int64
			var name string
			var score float64
			k := (i*3+j)%pointRows + 1
			if err := tx.QueryRow(pointSQL, k).Scan(&id, &name, &score, &created); err != nil {
				b.Fatal(err)
			}
			if id != int64(k) {
				b.Fatalf("row %d: id %d", k, id)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		// database/sql started a goroutine for the transaction and one for
		// each query, which end once they run. Let them run now, as a
		// program waiting for its next request would: on one P this loop
		// never blocks, and they would pile up by the ten thousand, whose
		// memory Go keeps for the rest of the process
		// (TestReadTxLeavesNoHeap).
		runtime.Gosched()
	}
}

// BenchmarkDirectInsert is one autocommit INSERT through db.Exec.
func BenchmarkDirectInsert(b *testing.B) {
	db := open(b)
	insertTable(b, db)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Exec(insertSQL, "name-0123456789abcd", 1.5, i); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDirectWriteTx is a short write transaction: one INSERT through
// tx.Exec with the SQL text, between BEGIN and COMMIT.
func BenchmarkDirectWriteTx(b *testing.B) {
	db := open(b)
	insertTable(b, db)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec(insertSQL, "name-0123456789abcd", 1.5, i); err != nil {
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		// As in BenchmarkDirectReadTx: let the goroutine database/sql
		// started for the transaction run and end.
		runtime.Gosched()
	}
	b.StopTimer()
	if n := count(b, db, "t"); n != b.N {
		b.Fatalf("%d rows, want %d", n, b.N)
	}
}
