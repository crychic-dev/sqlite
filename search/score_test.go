// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"testing"
)

// Score is -bm25() of the row for the expression that found it, with the
// weights of the query, and the rows of a level come best first.
func TestHitScore(t *testing.T) {
	ctx := context.Background()
	db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(title, body, tokenize='multilingual1')`)
	for _, r := range [][2]string{
		{"sqlite on a server", "how to run it"},
		{"notes", "sqlite sqlite sqlite on a server"},
		{"a server", "with sqlite in a long text about many other things as well"},
		{"北京大学", "图书馆"},
		{"北京", "大学的图书馆"},
	} {
		exec(t, db, `INSERT INTO ft VALUES (?, ?)`, r[0], r[1])
	}
	for _, q := range []Query{
		{Table: "ft", Text: "sqlite"},
		{Table: "ft", Text: "sqlite", Weights: []float64{10, 1}},
		{Table: "ft", Text: "sqlite server"},
		{Table: "ft", Text: "北京大学图书馆"},
	} {
		hits, err := Find(ctx, db, q)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) == 0 {
			t.Fatalf("%q finds nothing", q.Text)
		}
		for i, h := range hits {
			if !(h.Score > 0) {
				t.Errorf("%q: row %d has score %v", q.Text, h.RowID, h.Score)
			}
			if i > 0 && hits[i-1].Match == h.Match && q.Text == "sqlite" && hits[i-1].Score < h.Score {
				t.Errorf("%q: row %d (%v) before row %d (%v)", q.Text, hits[i-1].RowID, hits[i-1].Score, h.RowID, h.Score)
			}
		}
		if q.Text != "sqlite" {
			continue
		}
		// The score of FTS5 for the same expression.
		f := finder{db: db, q: q}
		if err := f.table(ctx); err != nil {
			t.Fatal(err)
		}
		for _, h := range hits {
			var want float64
			if err := db.QueryRow(`SELECT -`+f.rank()+` FROM ft WHERE ft MATCH '"sqlite"' AND rowid = ?`, h.RowID).Scan(&want); err != nil {
				t.Fatal(err)
			}
			if h.Score != want {
				t.Errorf("weights %v: row %d has score %v, want %v", q.Weights, h.RowID, h.Score, want)
			}
		}
	}
	// The weight of the title puts the row with sqlite in its title first.
	hits, err := Find(ctx, db, Query{Table: "ft", Text: "sqlite", Weights: []float64{10, 1}})
	if err != nil || hits[0].RowID != 1 {
		t.Errorf("with the title weighed, %v, %v", hits, err)
	}
}
