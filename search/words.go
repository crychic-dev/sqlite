// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"encoding/json"
)

// count sets Words and Matched of the hits, for Query.CountWords. Each word
// is asked once, of the rows of the hits. The rowid has a + so that FTS5
// reads the rows of the word once: without it, it looks for the word again
// at each rowid, about 30 µs a row.
func (f *finder) count(ctx context.Context, hits []Hit) error {
	if len(hits) == 0 {
		return nil
	}
	ids := make([]int64, len(hits))
	at := make(map[int64]int, len(hits))
	for i, h := range hits {
		ids[i] = h.RowID
		at[h.RowID] = i
		hits[i].Words = len(f.plan.words)
	}
	list, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	t := name(f.q.Table)
	q := `SELECT rowid FROM ` + t + ` WHERE ` + t + ` MATCH ? AND +rowid IN (SELECT value FROM json_each(?))`
	for _, w := range f.plan.words {
		rows, err := f.db.QueryContext(ctx, q, w, string(list))
		if err != nil {
			return err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			hits[at[id]].Matched++
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
