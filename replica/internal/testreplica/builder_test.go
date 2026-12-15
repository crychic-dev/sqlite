// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testreplica

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// db is a database of n pages of size bytes, page p holding v+p.
func db(size uint32, n int, v byte) DB {
	d := DB{PageSize: size}
	for p := range n {
		page := make([]byte, size)
		page[0], page[size-1] = v+byte(p), byte(p)
		d.Pages = append(d.Pages, page)
	}
	return d
}

// TestBuilder runs each operation of the builder once: each version it
// writes passed history.CheckNext, and the store holds what it names.
func TestBuilder(t *testing.T) {
	store := s3mem.New()
	b, err := New(store, "bkt/db", db(512, 2, 0), time.UnixMilli(1_800_000_000_000))
	if err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		name string
		do   func() error
	}{
		{"commit", func() error { return b.Commit(db(512, 3, 1), db(512, 5, 2), db(512, 2, 3)) }},
		{"merge L1", func() error { return b.Merge(history.L1, 2, 3) }},
		{"merge L1 again", func() error { return b.Merge(history.L1, 4, 4) }},
		{"merge L2", func() error { return b.Merge(history.L2, 2, 4) }},
		{"drop L0", func() error { return b.DropL0(1, 4) }},
		{"commit full", func() error { return b.CommitFull(db(1024, 3, 4)) }},
		{"snapshot", func() error { return b.Snapshot(5) }},
		{"new epoch", func() error { return b.NewEpoch() }},
		{"the new epoch begins with its fence", func() error {
			h := b.Meta().Head
			r := h.Runs[len(h.Runs)-1]
			if r.Epoch != 2 || r.FLo != r.FHi || r.FHi != h.End.Seq || !r.Empty() || !slices.Contains(store.Keys(), b.Layout().Log(r.FLo)) {
				return fmt.Errorf("runs %+v, end %+v", h.Runs, h.End)
			}
			return nil
		}},
		{"commit in epoch 2", func() error { return b.Commit(db(1024, 4, 5)) }},
		{"retain", func() error { return b.Retain(5) }},
	}
	for _, s := range steps {
		if err := s.do(); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
	}
	if b.End() != 6 || b.Epoch() != 2 {
		t.Errorf("end %d epoch %d", b.End(), b.Epoch())
	}
	gone, err := b.Sweep()
	if err != nil {
		t.Fatal(err)
	}
	keys := store.Keys()
	for _, k := range b.Named() {
		if !slices.Contains(keys, k) {
			t.Errorf("%s is named and not in the store", k)
		}
	}
	if len(gone) == 0 {
		t.Error("the sweep deleted nothing")
	}
	if !b.DB(6).Equal(db(1024, 4, 5)) {
		t.Error("the state of TXID 6 is not the one committed")
	}
}
