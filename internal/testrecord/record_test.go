// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testrecord

import (
	"bytes"
	"strings"
	"sync/atomic"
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

// ResetOrDiskDuring counts the stalls in which the race detector reset its
// memory and the reads, writes and syncs over 5ms of the files named, each
// moment once, and no other stall or call: not a truncate, not a call on
// another file, not one of IOWatchAs named as another's. ResetOrDiskCounts
// counts them.
func TestResetOrDiskDuring(t *testing.T) {
	var r Record
	at := time.Now()
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	r.events = append(r.events,
		event{from: ms(0), to: ms(60), what: "the heartbeat stalled", reset: true},
		event{from: ms(100), to: ms(200), what: "the heartbeat stalled"},
	)
	r.addIO("/d", "/d/a.db-wal", vfs.OpSync, ms(40), 40*time.Millisecond) // overlaps the reset
	r.addIO("/d", "/d/a.db", vfs.OpSync, ms(300), 100*time.Millisecond)
	r.addIO("/d", "/d/a.db", vfs.OpWrite, ms(500), 100*time.Millisecond)
	r.addIO("/d", "/d/a.db-wal", vfs.OpRead, ms(550), 100*time.Millisecond)                       // overlaps the write
	r.addIO("/d", "/d/a.db-wal", vfs.OpTruncate, ms(700), 50*time.Millisecond)                    // not taken
	r.addIO("/d", "/d/stage/1.lsr", vfs.OpSync, ms(750), 100*time.Millisecond)                    // not named
	r.addIOAs("/d", "the replicator's ", "/d/a.db-wal", vfs.OpRead, ms(900), 50*time.Millisecond) // another's
	if got, want := r.ResetOrDiskDuring(ms(0), ms(1000), "a.db", "a.db-wal"), 330*time.Millisecond; got != want {
		t.Errorf("ResetOrDiskDuring %v, want %v", got, want)
	}
	if got, want := r.ResetOrDiskDuring(ms(50), ms(350), "a.db", "a.db-wal"), 80*time.Millisecond; got != want {
		t.Errorf("ResetOrDiskDuring of a part %v, want %v", got, want)
	}
	if got, want := r.ResetOrDiskCounts(ms(0), ms(1000), "a.db", "a.db-wal"), (DiskCounts{Resets: 1, Reads: 1, Writes: 1, Syncs: 2}); got != want {
		t.Errorf("ResetOrDiskCounts %v, want %v", got, want)
	}
	if got, want := r.ResetOrDiskCounts(ms(350), ms(560), "a.db", "a.db-wal"), (DiskCounts{Reads: 1, Writes: 1, Syncs: 1}); got != want {
		t.Errorf("ResetOrDiskCounts of a part %v, want %v", got, want)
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

// A stalled heartbeat says what the system counted of the process meanwhile:
// its CPU, its wait for a CPU and the page faults that read the disk, with
// "?" for what it does not know, and whether the system ran it.
func TestStallWhat(t *testing.T) {
	ms := func(f float64) time.Duration { return time.Duration(f * float64(time.Millisecond)) }
	for _, c := range []struct {
		s    stall
		want string
	}{
		{stall{span: ms(860), procs: 4, cpu: ms(1.3), wait: ms(12.2), waitSpan: ms(859.6), pages: 214},
			"the heartbeat stalled, the system did not run the process: it used under a tenth of the CPU it could (it used 1.3ms of CPU on 4 procs, its threads waited for a CPU 12.2ms in the last 859.6ms, page faults that read the disk 214 in the last 859.6ms)"},
		{stall{span: ms(53.8), procs: 4, cpu: ms(21.1), wait: ms(64.2), waitSpan: ms(60.7), pages: 0},
			"the heartbeat stalled, the system did not run the process: its threads waited for a CPU as long as the stall (it used 21.1ms of CPU on 4 procs, its threads waited for a CPU 64.2ms in the last 60.7ms, page faults that read the disk 0 in the last 60.7ms)"},
		{stall{span: ms(11.6), procs: 4, cpu: ms(8.9), wait: ms(5.5), waitSpan: ms(11.6), pages: 0},
			"the heartbeat stalled, the process ran (it used 8.9ms of CPU on 4 procs, its threads waited for a CPU 5.5ms in the last 11.6ms, page faults that read the disk 0 in the last 11.6ms)"},
		{stall{span: ms(20), procs: 2, cpu: -1, wait: -1, waitSpan: ms(20), pages: -1},
			"the heartbeat stalled, whether the system ran the process is not known (it used ? of CPU on 2 procs, its threads waited for a CPU ?, page faults that read the disk ?)"},
	} {
		if got := c.s.what(); got != c.want {
			t.Errorf("%+v gives\n%s\nwant\n%s", c.s, got, c.want)
		}
	}
}

// A record read as soon as what it explains ends holds a stall of the
// heartbeat that has not ended yet (caughtUp).
func TestStallUnderWay(t *testing.T) {
	var r Record
	var held atomic.Bool
	release := make(chan struct{})
	r.beforeBeat = func() {
		if held.Load() {
			<-release
		}
	}
	r.Beat(t)
	time.Sleep(20 * time.Millisecond)
	held.Store(true)
	from := time.Now()
	time.Sleep(100 * time.Millisecond) // the heartbeat is held
	to := time.Now()
	time.AfterFunc(50*time.Millisecond, func() {
		held.Store(false)
		close(release)
	})
	if s := r.During(from, to); !strings.Contains(s, "the heartbeat stalled") {
		t.Fatalf("During gives\n%s\nwant the stall of the heartbeat held", s)
	}
}
