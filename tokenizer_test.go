// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"errors"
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
// ends the transaction of its batch: it gets the error that says why, those
// before it SQLITE_ABORT_ROLLBACK, and those after it run in the next batch.
func TestMergeNewerSearchTable(t *testing.T) {
	c := batchConn(t)
	if err := c.c.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1'); CREATE TABLE beside(x);
		INSERT INTO ft VALUES ('seed');
		PRAGMA writable_schema = ON;
		UPDATE sqlite_schema SET sql = replace(sql, 'multilingual1', 'multilingual1 stem') WHERE name = 'ft';
		PRAGMA writable_schema = RESET`); err != nil {
		t.Fatal(err)
	}
	pre, r, post := batchReq(`INSERT INTO beside VALUES (1)`), batchReq(`INSERT INTO ft VALUES ('new')`), batchReq(`INSERT INTO beside VALUES (2)`)
	back := c.runBatch([]*request{pre, r, post})
	if len(back) != 1 || back[0] != post {
		t.Errorf("%d requests back to the queue, want the last one", len(back))
	}
	if r.err == nil || !strings.Contains(r.err.Error(), `does not know the argument "stem"`) {
		t.Errorf("the write of the search table: %v", r.err)
	}
	var e *Error
	if !errors.As(pre.err, &e) || e.ExtendedCode() != ABORT_ROLLBACK {
		t.Errorf("the write before it: %v", pre.err)
	}
	if n := batchCount(t, c, `SELECT count(*) FROM ft_content`); n != 1 {
		t.Errorf("%d rows in the search table, want 1", n)
	}
}
