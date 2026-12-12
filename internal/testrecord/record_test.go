// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testrecord

import (
	"strings"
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

// A call under way counts in IODuring until now once it ran over 5ms, and
// once it returned, as it took.
func TestIODuringUnderWay(t *testing.T) {
	var r Record
	ended, began := r.IOWatch("/d")
	start := time.Now().Add(-100 * time.Millisecond)
	began("/d/a.db-wal", vfs.OpRead, start)
	began("/d/a.db", vfs.OpSync, time.Now()) // under way for less than 5ms
	began("/e/b.db", vfs.OpSync, start)      // another directory
	if got := r.IODuring(start, time.Now()); got < 100*time.Millisecond {
		t.Errorf("IODuring %v with a read under way for 100ms", got)
	}
	if s := r.During(start, time.Now()); !strings.Contains(s, "read of a.db-wal, under way") || strings.Count(s, "\n") != 0 {
		t.Errorf("During gives\n%s\nwant the read under way only", s)
	}
	ended("/d/a.db-wal", vfs.OpRead, start, 150*time.Millisecond)
	if got, want := r.IODuring(start, start.Add(time.Second)), 150*time.Millisecond; got != want {
		t.Errorf("IODuring %v once the read took %v", got, want)
	}
	if s := r.During(start, start.Add(time.Second)); strings.Contains(s, "under way") {
		t.Errorf("During gives\n%s\nonce the read returned", s)
	}
}
