// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testrecord

import (
	"bytes"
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

// ResetDuring counts the stalls in which the race detector reset its
// memory, each moment once, and no other stall or call.
func TestResetDuring(t *testing.T) {
	var r Record
	at := time.Now()
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	r.events = append(r.events,
		event{from: ms(0), to: ms(60), what: "the heartbeat stalled", reset: true},
		event{from: ms(40), to: ms(80), what: "the heartbeat stalled", reset: true}, // overlaps
		event{from: ms(100), to: ms(200), what: "the heartbeat stalled"},
	)
	r.addIO("/d", "/d/a.db-wal", vfs.OpSync, ms(300), 100*time.Millisecond)
	if got, want := r.ResetDuring(ms(0), ms(1000)), 80*time.Millisecond; got != want {
		t.Errorf("ResetDuring %v, want %v", got, want)
	}
	if got, want := r.ResetDuring(ms(50), ms(150)), 30*time.Millisecond; got != want {
		t.Errorf("ResetDuring of a part %v, want %v", got, want)
	}
}

// ResetOrSyncDuring counts the stalls in which the race detector reset its
// memory and the syncs over 5ms of the files named, each moment once, and
// no other stall or call.
func TestResetOrSyncDuring(t *testing.T) {
	var r Record
	at := time.Now()
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	r.events = append(r.events,
		event{from: ms(0), to: ms(60), what: "the heartbeat stalled", reset: true},
		event{from: ms(100), to: ms(200), what: "the heartbeat stalled"},
	)
	r.addIO("/d", "/d/a.db-wal", vfs.OpSync, ms(40), 40*time.Millisecond) // overlaps the reset
	r.addIO("/d", "/d/a.db", vfs.OpSync, ms(300), 100*time.Millisecond)
	r.addIO("/d", "/d/a.db", vfs.OpWrite, ms(500), 100*time.Millisecond)       // not a sync
	r.addIO("/d", "/d/stage/1.lsr", vfs.OpSync, ms(700), 100*time.Millisecond) // not named
	if got, want := r.ResetOrSyncDuring(ms(0), ms(1000), "a.db", "a.db-wal"), 180*time.Millisecond; got != want {
		t.Errorf("ResetOrSyncDuring %v, want %v", got, want)
	}
	if got, want := r.ResetOrSyncDuring(ms(50), ms(350), "a.db", "a.db-wal"), 80*time.Millisecond; got != want {
		t.Errorf("ResetOrSyncDuring of a part %v, want %v", got, want)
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

// What Send writes, Receive adds to the record of another process: the
// events, the calls under way when sent, merged with their end once they
// returned, and nothing from other lines.
func TestSendReceive(t *testing.T) {
	var a, b Record
	ended, began := a.IOWatch("/d")
	start := time.Now().Add(-time.Second)
	a.Add(start, start.Add(20*time.Millisecond), "the heartbeat stalled")
	ended("/d/a.db", vfs.OpSync, start.Add(10*time.Millisecond), 50*time.Millisecond)
	read := start.Add(100 * time.Millisecond)
	began("/d/a.db-wal", vfs.OpRead, read)
	var out bytes.Buffer
	a.Send(&out)() // the read is under way
	ended("/d/a.db-wal", vfs.OpRead, read, 300*time.Millisecond)
	a.Send(&out)() // it returned, and the other events go again
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if b.Receive("committed 3") {
		t.Error("Receive took a line of another kind")
	}
	for _, l := range lines {
		if !b.Receive(l) {
			t.Fatalf("Receive refused %q", l)
		}
	}
	if got, want := b.IODuring(start, start.Add(time.Second)), 350*time.Millisecond; got != want {
		t.Errorf("IODuring %v, want %v", got, want)
	}
	want := "\t0.0ms to 20.0ms (20.0ms): the heartbeat stalled\n" +
		"\t10.0ms to 60.0ms (50.0ms): sync of a.db\n" +
		"\t100.0ms to 400.0ms (300.0ms): read of a.db-wal"
	// A pause of the collector as Send ran may be there too.
	var got []string
	for _, l := range strings.Split(b.During(start, start.Add(time.Second)), "\n") {
		if !strings.Contains(l, "the collector stopped") {
			got = append(got, l)
		}
	}
	if s := strings.Join(got, "\n"); s != want {
		t.Errorf("During gives\n%s\nwant\n%s", s, want)
	}
}

// SendAs puts what it is given before what each event says, the events of
// IO and the pauses of the collector too, and Receive keeps it.
func TestSendAs(t *testing.T) {
	var a, b Record
	start := time.Now()
	a.Add(start, start.Add(20*time.Millisecond), "the heartbeat stalled")
	ended, _ := a.IOWatch("/d")
	ended("/d/a.db", vfs.OpSync, start.Add(10*time.Millisecond), 50*time.Millisecond)
	var out bytes.Buffer
	a.SendAs(&out, "the other process: ")()
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if !b.Receive(l) {
			t.Fatalf("Receive refused %q", l)
		}
		if !strings.Contains(l, " the other process: ") {
			t.Errorf("SendAs wrote %q, without what it was given", l)
		}
	}
	if got, want := b.IODuring(start, start.Add(time.Second)), 50*time.Millisecond; got != want {
		t.Errorf("IODuring %v, want %v", got, want)
	}
	if got := b.During(start, start.Add(time.Second)); !strings.Contains(got, "(20.0ms): the other process: the heartbeat stalled") || !strings.Contains(got, "(50.0ms): the other process: sync of a.db") {
		t.Errorf("During gives\n%s", got)
	}
}
