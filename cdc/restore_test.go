// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/liustack/sqlite/queue"
)

// A position read in a generation with no change yet gives an error in a
// copy restored from before that generation, where the table is watched
// again and its generation has the same number: the copy has another
// history, and its changes are not those the position was read before.
func TestFollowAfterRestoreSameGen(t *testing.T) {
	db, path := openDB(t)
	watch(t, db, "orders")
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (1, 'base')`)
	copyPath := filepath.Join(filepath.Dir(path), "copy.db")
	mustExec(t, db, `VACUUM INTO ?`, copyPath)
	mustExec(t, db, `UPDATE orders SET status = 'branch'`)
	q := watch(t, db, "orders")
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openPath(t, copyPath)
	q = watch(t, db, "orders")
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (2, 'after')`)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error {
		return errors.New("handed over a change")
	})
	if !errors.Is(err, queue.ErrGap) && !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Follow in the copy from a position of the original: %v, want ErrGap or ErrStopped", err)
	}
}
