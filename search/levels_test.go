// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// recorder keeps the expressions Find asks for rows in their order.
type recorder struct {
	Querier
	exprs []string
}

func (r *recorder) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if strings.Contains(query, " MATCH ? ORDER BY ") {
		r.exprs = append(r.exprs, args[len(args)-2].(string))
	}
	return r.Querier.QueryContext(ctx, query, args...)
}

// A text of several words that no row has is most of what people type as a
// question. On a table of chinese1, Find then asks first for what the rows
// of every level have, and asks for no level when no row has it.
func TestLoosestLevelFirst(t *testing.T) {
	db := zhTexts(t, "美国总统布什访问北京", "北京大学的图书馆", "明天会下雨")
	r := &recorder{Querier: db}
	got := find(t, r, Query{Text: "上海明天的天气怎么样"})
	if got == "" || strings.Contains(got, ":phrase") || strings.Contains(got, ":all") || strings.Contains(got, ":characters") {
		t.Fatalf("found %q: want rows with some of the words only", got)
	}
	// The loosest level, and then the rows with some of the words.
	if len(r.exprs) != 2 {
		t.Errorf("Find asked %d times: %q", len(r.exprs), r.exprs)
	}
	// A shorter text often fills the page at the first level, and asks
	// for that first.
	r.exprs = nil
	if got := find(t, r, Query{Text: "北京大学 图书馆"}); got != "2:all 1:some" || r.exprs[0] != `"北京大学 图书馆"` {
		t.Errorf("found %q, asked %q", got, r.exprs)
	}
}

// Asking the loosest level first changes no result.
func TestLoosestLevelSameRows(t *testing.T) {
	zh := zhTexts(t,
		"美国总统布什访问北京", "他宣布什么时候出发", "奥地利经济学派的著作", "奥地利的经济，和学派无关", "文化上的交流",
		"两国的文化交流很多", "北京大学的图书馆", "北京大学图书馆在海淀", "海淀的图书馆和北京的大学", "the iPhone case")
	// Rows of characters that are several in the index, with marks, of
	// other scripts, and with punctuation: each is asked for as it is
	// written, with spaces for its punctuation, and in part.
	mixed := []string{
		"㋀の予定は½だけ、㍿に連絡", "黄海、东海、南海，都在中国", "iPhone 15 Pro 在北京发布，售价 7999 元",
		"นี่มีน้ำดื่มสะอาดให้ผู้เข้าร่วม", "café 的 résumé 和 ｆｕｌｌｗｉｄｔｈ 文字", "臺灣的鴻蒙智行與問界M9",
	}
	texts := []string{
		"北京大学图书馆在海淀", "北京大学 图书馆 海淀", "海淀 图书馆 大学 北京", "奥地利经济学派的著作", "奥地利 经济 学派 无关", "布什 访问 上海",
		"美国 总统 布什 访问 北京", "iPhone case 北京", "上海明天的天气怎么样", "布什", "北京大学 图书馆",
	}
	for _, row := range mixed {
		exec(t, zh, `INSERT INTO ft VALUES (?)`, row)
		r := []rune(row)
		spaced := strings.Map(func(c rune) rune {
			if strings.ContainsRune("、，", c) {
				return ' '
			}
			return c
		}, row)
		texts = append(texts, row, spaced, string(r[:len(r)*2/3]), string(r[len(r)/3:]), spaced+" 上海")
	}
	defer func(from int) { loosestFrom = from }(loosestFrom)
	found := 0
	for _, text := range texts {
		loosestFrom = 1 << 30
		want := find(t, zh, Query{Text: text})
		if strings.Contains(want, ":phrase") || strings.Contains(want, ":all") {
			found++
		}
		for _, from := range []int{0, 4} {
			loosestFrom = from
			if got := find(t, zh, Query{Text: text}); got != want {
				t.Errorf("%q with the loosest level first from %d items: %q, want %q", text, from, got, want)
			}
		}
	}
	// The levels that the loosest one stands before find rows for most.
	if found < len(texts)*2/3 {
		t.Errorf("%d of %d texts find a row as typed or by all words", found, len(texts))
	}
}

// In a table of 1000 rows and more, a word in too many of the rows does not
// choose the rows with some of the words: more than a quarter of them on a
// table of chinese1, more than half on one of multilingual1. A word in just
// so many still does.
func TestCommonWordsChooseNoRows(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup string
		alpha [2]int // the rows with alpha, from and up to
		beta  [2]int
	}{
		{"chinese1", zhTable, [2]int{0, 299}, [2]int{300, 600}},
		{"multilingual1", table, [2]int{0, 599}, [2]int{599, 1199}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openDB(t, c.setup)
			exec(t, db, `WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 1199)
				INSERT INTO ft SELECT 'row'
					|| CASE WHEN i BETWEEN ?1 AND ?2 THEN ' alpha' ELSE '' END
					|| CASE WHEN i BETWEEN ?3 AND ?4 THEN ' beta' ELSE '' END
					|| CASE WHEN i BETWEEN 100 AND 149 THEN ' gamma' ELSE '' END FROM n`,
				c.alpha[0], c.alpha[1], c.beta[0], c.beta[1])
			r := &recorder{Querier: db}
			if got := find(t, r, Query{Text: "alpha beta gamma", Limit: 3}); !strings.HasSuffix(got, ":some") {
				t.Fatalf("found %q", got)
			}
			if last := r.exprs[len(r.exprs)-1]; last != `"alpha" OR "gamma"` {
				t.Errorf("the rows with some of the words were chosen by %s", last)
			}
		})
	}
}
