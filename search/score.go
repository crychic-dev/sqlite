// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/multilingual"
)

// The rows with only some of the words need a finer score than that of FTS5.
// Of a question in Chinese most pairs of characters are no words, and a row
// that has the characters in another way (北大 for 北京大学) gets nothing for
// them. So the best rows by FTS5 are read, and their single characters are
// scored too, by the same formula (BM25), and added.
const (
	// candidates is how many rows are read and scored again. It is fixed:
	// the order must be the same for every page.
	candidates = 100
	// maxRead is how many characters of a column are read.
	maxRead = 16384
	// k1 and b of BM25, as FTS5 has them.
	k1 = 1.2
	b  = 0.75
)

// some gives the best rows with any of the words, best first.
func (f *finder) some(ctx context.Context) ([]int64, error) {
	rowCount, sizes, err := f.sizes(ctx)
	if err != nil {
		return nil, err
	}
	expr, err := f.telling(ctx, rowCount)
	if err != nil {
		return nil, err
	}
	ids, err := f.score(ctx, expr, rowCount, sizes)
	if full := strings.Join(f.plan.some, " OR "); err == nil && len(ids) < candidates && expr != full {
		// Few rows have the other words, or In allows few of them.
		return f.score(ctx, full, rowCount, sizes)
	}
	return ids, err
}

// score gives the best rows that match expr, best first.
func (f *finder) score(ctx context.Context, expr string, rowCount uint64, sizes []uint64) ([]int64, error) {
	ones := f.plan.ones
	if len(ones) == 0 {
		// Words between spaces, or a table of chinese1, which has each
		// character as a word: the score of FTS5 is all there is.
		return f.ids(ctx, expr, candidates)
	}
	// The columns the index has words of, their weights, and the mean size
	// of a row in words. A column that is UNINDEXED has none.
	var weights []float64
	mean := 0.0
	read := ""
	for i, c := range f.columns {
		if i >= len(sizes) || sizes[i] == 0 {
			continue
		}
		w := 1.0
		if i < len(f.q.Weights) {
			w = f.q.Weights[i]
		}
		weights = append(weights, w)
		mean += float64(sizes[i]) / float64(rowCount)
		read += fmt.Sprintf(", substr(d.%s, 1, %d)", name(c), maxRead)
	}
	if mean == 0 {
		// The table is empty, or what is in it was written in this
		// transaction: FTS5 writes the sizes as it commits.
		return f.ids(ctx, expr, candidates)
	}
	args := append(slices.Clone(f.q.Args), expr, candidates)
	rows, err := f.db.QueryContext(ctx, `WITH _liustack_search(id, score) AS MATERIALIZED (SELECT rowid, `+f.rank()+f.matching()+` LIMIT ?)
		SELECT s.id, s.score`+read+` FROM _liustack_search AS s JOIN `+name(f.q.Table)+` AS d ON d.rowid = s.id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	idf := make([]float64, len(ones))
	for i, o := range ones {
		n := max(1, share(o)*float64(rowCount))
		idf[i] = max(1e-6, math.Log((float64(rowCount)-n+0.5)/(n+0.5)))
	}
	type scored struct {
		id    int64
		score float64
	}
	var found []scored
	var id int64
	var rank sql.NullFloat64
	texts := make([]sql.RawBytes, len(weights))
	dest := []any{&id, &rank}
	for i := range texts {
		dest = append(dest, &texts[i])
	}
	count := make([]float64, len(ones))
	var t multilingual.Tokenizer
	if f.tokenizer.camelCase {
		// The size is in places, as FTS5 counts it: a whole word is at
		// the place of its first part.
		t.Split = multilingual.SplitIndex
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		clear(count)
		size := 0
		for i, text := range texts {
			for t.Reset(text, false); t.Next(); {
				if t.Colocated() {
					continue
				}
				size++
				// Each character starts one word of the index: a pair, or
				// itself at the end of a run.
				if n, first := t.Chars(); n > 0 {
					for j, o := range ones {
						if o == string(first) {
							count[j] += weights[i]
						}
					}
				}
			}
		}
		score := -rank.Float64
		for j, c := range count {
			if c > 0 {
				score += idf[j] * c * (k1 + 1) / (c + k1*(1-b+b*float64(size)/mean))
			}
		}
		found = append(found, scored{id, score})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(found, func(a, b scored) int {
		if a.score > b.score || a.score == b.score && a.id < b.id {
			return -1
		}
		return 1
	})
	ids := make([]int64, len(found))
	for i, s := range found {
		ids[i] = s.id
	}
	return ids, nil
}

// share is in how many of the texts of its language the character is, from 0
// to 1.
func share(char string) float64 {
	r, _ := utf8.DecodeRuneInString(char)
	level := len(common)
	for i, chars := range common {
		if strings.ContainsRune(chars, r) {
			level = i
			break
		}
	}
	return math.Exp(-(float64(level) + 0.5) / 4)
}

// scored says that a character is scored on its own: those of Chinese,
// Japanese and Korean are. In Thai and the like one says too little.
func scored(char string) bool {
	r, _ := utf8.DecodeRuneInString(char)
	return char != "" && r >= 0x3000 && (r < 0xa980 || r >= 0xab00)
}

// telling asks for any of the words but those in too many of the rows
// (plan.common), such as the and of. FTS5 gives such a word little or no
// score, but scores every row that has it, which is most of the time of a
// question.
func (f *finder) telling(ctx context.Context, rowCount uint64) (string, error) {
	all := strings.Join(f.plan.some, " OR ")
	if rowCount < 1000 {
		return all, nil
	}
	var telling []string
	// Counting stops one row past the bound: FTS5 reads every row it
	// counts, and a word in most of the rows is the one that is left out.
	most := rowCount / f.plan.common
	for _, s := range f.plan.some {
		rows, err := f.db.QueryContext(ctx, "SELECT count(*) FROM (SELECT 1 FROM "+name(f.q.Table)+" WHERE "+name(f.q.Table)+" MATCH ? LIMIT ?)", s, most+1)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		var n uint64
		if rows.Next() {
			if err := rows.Scan(&n); err != nil {
				return "", err
			}
		}
		if err := rows.Close(); err != nil {
			return "", err
		}
		if err := rows.Err(); err != nil {
			return "", err
		}
		if n <= most {
			telling = append(telling, s)
		}
	}
	if len(telling) == 0 {
		return all, nil
	}
	return strings.Join(telling, " OR "), nil
}

// ones gives the characters of what was typed that are scored on their own,
// each once.
func (c *cutText) ones() []string {
	var ones []string
	for _, t := range c.terms {
		if !t.chars {
			continue
		}
		for _, s := range []string{t.first, strings.TrimPrefix(t.token, t.first)} {
			if scored(s) && !slices.Contains(ones, s) {
				ones = append(ones, s)
			}
		}
	}
	return ones
}

// sizes gives how many rows the index holds, and how many words each column
// has in all of them. FTS5 keeps them in row 1 of its table _data, as
// varints of SQLite.
func (f *finder) sizes(ctx context.Context) (rowCount uint64, words []uint64, err error) {
	rows, err := f.db.QueryContext(ctx, `SELECT block FROM `+name(f.q.Table+"_data")+` WHERE id = 1`)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	var block []byte
	if rows.Next() {
		if err := rows.Scan(&block); err != nil {
			return 0, nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}
	for first := true; len(block) > 0; first = false {
		v, n := varint(block)
		if n == 0 {
			return 0, nil, fmt.Errorf("search: the record of the sizes of table %s is cut short", f.q.Table)
		}
		block = block[n:]
		if first {
			rowCount = v
		} else {
			words = append(words, v)
		}
	}
	return rowCount, words, nil
}

// varint reads a varint of SQLite and gives its length, 0 when b ends in it.
func varint(b []byte) (v uint64, n int) {
	for i := 0; i < len(b); i++ {
		if i == 8 {
			return v<<8 | uint64(b[i]), 9
		}
		v = v<<7 | uint64(b[i]&0x7f)
		if b[i] < 0x80 {
			return v, i + 1
		}
	}
	return 0, 0
}
