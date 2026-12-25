// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"strings"
	"testing"
)

// A search table is made and written in the statements of group commit like
// any other table: its tokenizer is the same on every connection.
func TestMergeSearchTable(t *testing.T) {
	c := batchConn(t)
	if err := c.c.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1')`); err != nil {
		t.Fatal(err)
	}
	reqs := []*request{batchReq(`INSERT INTO ft VALUES ('one two')`), batchReq(`INSERT INTO ft VALUES ('two three')`)}
	if back := c.runBatch(reqs); len(back) != 0 {
		t.Fatalf("%d requests back to the queue", len(back))
	}
	for _, r := range reqs {
		if r.err != nil {
			t.Error(r.err)
		}
	}
	if n := batchCount(t, c, `SELECT count(*) FROM ft('two')`); n != 2 {
		t.Errorf("%d rows, want 2", n)
	}
}

// A statement that writes a search table of a newer version of the driver
// fails alone in its batch: it gets the error that says why, nothing of it
// stays, and the statements before and after it commit.
func TestMergeNewerSearchTable(t *testing.T) {
	for _, stmt := range []string{
		`INSERT INTO ft VALUES ('new')`,
		`INSERT OR FAIL INTO ft VALUES ('new')`,
		`INSERT INTO ft SELECT 'new' UNION ALL SELECT 'newer'`,
		`UPDATE ft SET b = 'new' WHERE rowid = 1`,
		`DELETE FROM ft WHERE rowid = 1`,
	} {
		c := batchConn(t)
		if err := c.c.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1'); CREATE TABLE beside(x);
			INSERT INTO ft VALUES ('seed');
			PRAGMA writable_schema = ON;
			UPDATE sqlite_schema SET sql = replace(sql, 'multilingual1', 'multilingual1 lemma') WHERE name = 'ft';
			PRAGMA writable_schema = RESET`); err != nil {
			t.Fatal(err)
		}
		pre, r, post := batchReq(`INSERT INTO beside VALUES (1)`), batchReq(stmt), batchReq(`INSERT INTO beside VALUES (2)`)
		if back := c.runBatch([]*request{pre, r, post}); len(back) != 0 {
			t.Errorf("%s: %d requests back to the queue, want none", stmt, len(back))
		}
		if r.err == nil || !strings.Contains(r.err.Error(), `does not know the argument "lemma"`) {
			t.Errorf("%s: %v", stmt, r.err)
		}
		if pre.err != nil || post.err != nil {
			t.Errorf("%s: the writes beside it: %v, %v", stmt, pre.err, post.err)
		}
		if c.c.Spent() {
			t.Errorf("%s: the connection is given up", stmt)
		}
		if n := batchCount(t, c, `SELECT count(*) FROM beside`); n != 2 {
			t.Errorf("%s: %d rows beside it, want 2", stmt, n)
		}
		if n := batchCount(t, c, `SELECT count(*) FROM ft_content WHERE c0 = 'seed'`); n != 1 {
			t.Errorf("%s: the row of the search table is gone", stmt)
		}
		if n := batchCount(t, c, `SELECT count(*) FROM ft_content`); n != 1 {
			t.Errorf("%s: %d rows in the search table, want 1", stmt, n)
		}
		if err := c.c.Exec(`PRAGMA writable_schema = ON;
			UPDATE sqlite_schema SET sql = replace(sql, ' lemma', '') WHERE name = 'ft';
			PRAGMA writable_schema = RESET`); err != nil {
			t.Fatal(err)
		}
		if err := c.c.Exec(`INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1)`); err != nil {
			t.Errorf("%s: %v", stmt, err)
		}
	}
}
