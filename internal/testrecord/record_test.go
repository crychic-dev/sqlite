// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testrecord

import (
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
)

// IODuring counts the reads, writes, syncs and truncates of the files of
// the directory that took over 5ms, each moment once, and nothing else.
func TestIODuring(t *testing.T) {
	var r Record
	at := time.Now()
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	call := func(file string, op vfs.Op, from, to int) {
		r.addIO("/d", file, op, ms(from), ms(to).Sub(ms(from)))
	}
	call("/d/a.db-wal", vfs.OpWrite, 0, 100)
	call("/d/a.db-wal", vfs.OpSync, 50, 200) // overlaps the write
	call("/d/a.db", vfs.OpRead, 300, 350)
	call("/d/a.db", vfs.OpTruncate, 400, 420)
	call("/d/a.db", vfs.OpSync, 500, 504)         // 5ms or less
	call("/e/b.db", vfs.OpSync, 600, 700)         // another directory
	call("/d/a.db-shm", vfs.OpShmUnmap, 700, 800) // may wait for locks
	call("/d/a.db", vfs.OpClose, 800, 900)
	call("/d/a.db-journal", vfs.OpDelete, 900, 1000)
	if got, want := r.IODuring(ms(0), ms(1000)), 270*time.Millisecond; got != want {
		t.Errorf("IODuring %v, want %v", got, want)
	}
	if got, want := r.IODuring(ms(150), ms(310)), 60*time.Millisecond; got != want {
		t.Errorf("IODuring of a part %v, want %v", got, want)
	}
}
