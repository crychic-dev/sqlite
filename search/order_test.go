// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"math"
	"slices"
	"testing"
)

// Newest gives the rows each Match has, the larger rowid first, without a
// score: the same rows with the same Match as the best first, put in another
// order, and the same rows a page at a time.
func TestNewest(t *testing.T) {
	ctx := context.Background()
	texts := []string{
		"sqlite on a server", "a server with sqlite", "sqlite", "server notes",
		"how to run sqlite on a server", "nothing here", "on a server, sqlite runs",
		"北京大学的图书馆", "北京的大学", "图书馆在北京大学", "宣布什么时候出发", "布什访问北京",
		"大学图书馆", "北京 大学", "SQLite 北京",
	}
	if _, err := Find(ctx, nil, Query{Table: "ft", Text: "x", Order: Newest + 1}); err == nil {
		t.Error("an Order Find does not know gives no error")
	}
	for _, tokenize := range []string{"multilingual1", "chinese1"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		for _, s := range texts {
			exec(t, db, `INSERT INTO ft VALUES (?)`, s)
		}
		for _, text := range []string{"sqlite", "sqlite server", "on a server", "北京大学", "北京大学图书馆", "布什", "sqlite 北京", "server 图书馆 notes"} {
			all := Query{Table: "ft", Text: text, Limit: math.MaxInt32}
			best, err := Find(ctx, db, all)
			if err != nil {
				t.Fatal(err)
			}
			all.Order = Newest
			newest, err := Find(ctx, db, all)
			if err != nil {
				t.Fatal(err)
			}
			if len(newest) == 0 {
				t.Errorf("%s %q: nothing", tokenize, text)
			}
			match := map[int64]Match{}
			for _, h := range best {
				match[h.RowID] = h.Match
			}
			for i, h := range newest {
				if h.Score != 0 {
					t.Errorf("%s %q: row %d has score %v", tokenize, text, h.RowID, h.Score)
				}
				if m, ok := match[h.RowID]; !ok || m != h.Match {
					t.Errorf("%s %q: row %d is %v, best first it is %v", tokenize, text, h.RowID, h.Match, m)
				}
				if i > 0 {
					p := newest[i-1]
					if p.Match > h.Match || p.Match == h.Match && p.RowID <= h.RowID {
						t.Errorf("%s %q: %v before %v", tokenize, text, p, h)
					}
				}
			}
			if len(newest) != len(best) {
				t.Errorf("%s %q: %d rows, best first %d", tokenize, text, len(newest), len(best))
			}
			var pages []Hit
			for off := 0; ; off += 2 {
				page, err := Find(ctx, db, Query{Table: "ft", Text: text, Order: Newest, Limit: 2, Offset: off})
				if err != nil {
					t.Fatal(err)
				}
				if len(page) == 0 {
					break
				}
				pages = append(pages, page...)
			}
			if !slices.Equal(pages, newest) {
				t.Errorf("%s %q: pages %v, all %v", tokenize, text, pages, newest)
			}
		}
	}
}

// Of rows with the same score, the newest comes first, at every Match: a
// person who changed their mind wrote the later row last.
func TestBestTiesNewestFirst(t *testing.T) {
	ctx := context.Background()
	for _, tokenize := range []string{"multilingual1", "chinese1"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		for range 3 {
			for _, s := range []string{"先按八八折结算 sqlite server", "无关的内容"} {
				exec(t, db, `INSERT INTO ft VALUES (?)`, s)
			}
		}
		for _, text := range []string{"sqlite", "sqlite server", "八八折", "sqlite notes", "八八折 图书馆"} {
			hits, err := Find(ctx, db, Query{Table: "ft", Text: text})
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			for _, h := range hits {
				ids = append(ids, h.RowID)
			}
			if !slices.Equal(ids, []int64{5, 3, 1}) {
				t.Errorf("%s %q: %v, want 5 3 1", tokenize, text, hits)
			}
		}
	}
}
