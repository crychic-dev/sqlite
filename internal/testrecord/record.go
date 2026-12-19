// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

// Package testrecord keeps what happened in a test whose bound is a time,
// so that a call past its bound says what it waited for: each event with
// when it began and ended, on the clock of the process. Only tests import
// it.
package testrecord

import (
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/procstat"
	"github.com/liustack/sqlite/internal/vfs"
)

// A Record holds the events of a test. Its zero value is ready to use.
type Record struct {
	mu     sync.Mutex
	events []event
	runs   map[string]int // the last event of each run (AddRun)
	// running holds the calls on files under way (IOWatch), received the
	// event of each call another process sent (Receive).
	running  map[ioCall]struct{}
	received map[call]int
	// beats counts the heartbeats that run (StartBeat), and beatAt is when
	// one last ran: each stall up to then is in events (caughtUp).
	beats  int
	beatAt time.Time
	// beforeBeat, when a test of the package sets it before StartBeat, runs
	// as each beat begins, and may hold the heartbeat up there.
	beforeBeat func()
}

// An ioCall is a call on a file under way, as goes before its name in
// the record (IOWatchAs).
type ioCall struct {
	start time.Time
	path  string
	op    vfs.Op
	as    string
}

// event is c under way until now.
func (c ioCall) event(now time.Time) event {
	return event{from: c.start, to: now, what: c.as + callName(c.path, c.op), io: diskOp(c.op), under: true}
}

// A call is an event another process sent, known by when it began and
// what it is.
type call struct {
	start time.Time
	what  string
}

type event struct {
	from, to time.Time
	what     string
	// Of a run: how many it holds, the longest of them and the longest
	// time between two of them.
	n            int
	longest, gap time.Duration
	// io says it is a read, write, sync or truncate of a file that took
	// over 5ms (IO): IODuring counts it. under says it had not returned
	// when last heard of (Receive). reset says it is a stall in which the
	// race detector reset its memory (Beat): ResetDuring counts it.
	io, under, reset bool
}

// Add adds an event from from to to.
func (r *Record) Add(from, to time.Time, format string, args ...any) {
	r.mu.Lock()
	r.events = append(r.events, event{from: from, to: to, what: fmt.Sprintf(format, args...)})
	r.mu.Unlock()
}

// AddRun adds an event of a run, such as the transactions of another
// process one after the other: one that begins within 1ms of the end of
// the last of the run joins it.
func (r *Record) AddRun(from, to time.Time, what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.runs == nil {
		r.runs = map[string]int{}
	}
	if i, ok := r.runs[what]; ok {
		if e := &r.events[i]; from.Sub(e.to) < time.Millisecond {
			e.n++
			e.gap = max(e.gap, from.Sub(e.to))
			e.longest = max(e.longest, to.Sub(from))
			e.to = to
			return
		}
	}
	r.runs[what] = len(r.events)
	r.events = append(r.events, event{from: from, to: to, what: what, n: 1, longest: to.Sub(from)})
}

// all is the events of r, with the calls under way that began over 5ms
// before now, as events to now: once the heartbeat ran at to or after,
// or now when to is later (caughtUp).
func (r *Record) all(to time.Time) []event {
	if now := time.Now(); to.After(now) {
		to = now
	}
	r.caughtUp(to)
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	all := slices.Clone(r.events)
	for c := range r.running {
		if now.Sub(c.start) > 5*time.Millisecond {
			all = append(all, c.event(now))
		}
	}
	return all
}

// During gives the events that overlap from to to, in the order they
// began, each with its times from from. A call on a file under way is
// there until now.
func (r *Record) During(from, to time.Time) string {
	var in []event
	for _, e := range r.all(to) {
		if e.to.After(from) && e.from.Before(to) {
			in = append(in, e)
		}
	}
	slices.SortFunc(in, func(a, b event) int { return a.from.Compare(b.from) })
	if len(in) == 0 {
		return "\tnothing"
	}
	var b strings.Builder
	for i, e := range in {
		if i > 0 {
			b.WriteByte('\n')
		}
		what := e.what
		if e.n == 1 {
			what = "one of the " + e.what
		} else if e.n > 1 {
			what = fmt.Sprintf("%d %s, one after the other: the longest %s, the longest time between two %s", e.n, e.what, MS(e.longest), MS(e.gap))
		}
		if e.under {
			what += ", under way when last heard of"
		}
		fmt.Fprintf(&b, "\t%s to %s (%s): %s", MS(e.from.Sub(from)), MS(e.to.Sub(from)), MS(e.to.Sub(e.from)), what)
	}
	return b.String()
}

// IODuring is how much of the time from from to to a read, write, sync or
// truncate of the files that took over 5ms (IO) was under way: the time the
// disk kept the process waiting, each moment counted once however many calls
// ran then. A call that has not returned counts until now, once it ran over
// 5ms, and one another process sent until it was last heard of (Receive).
// The closes, deletes and detaches from a wal-index IO records are not
// counted: the time of a close or a detach holds waits for locks of the
// process, and in WAL mode a commit or a checkpoint deletes no file.
func (r *Record) IODuring(from, to time.Time) time.Duration {
	return r.during(from, to, func(e event) bool { return e.io })
}

// ResetDuring is how much of the time from from to to the race detector
// held the process as it reset its memory (Beat), each moment counted once.
func (r *Record) ResetDuring(from, to time.Time) time.Duration {
	return r.during(from, to, func(e event) bool { return e.reset })
}

// during is how much of the time from from to to the events that keep
// were under way, each moment counted once however many were.
func (r *Record) during(from, to time.Time, keep func(event) bool) time.Duration {
	var in []event
	for _, e := range r.all(to) {
		if keep(e) && e.to.After(from) && e.from.Before(to) {
			in = append(in, e)
		}
	}
	slices.SortFunc(in, func(a, b event) int { return a.from.Compare(b.from) })
	var d time.Duration
	at := from // counted up to here
	for _, e := range in {
		if e.to.After(at) {
			end := e.to
			if end.After(to) {
				end = to
			}
			if e.from.After(at) {
				at = e.from
			}
			d += end.Sub(at)
			at = end
		}
	}
	return d
}

// MS writes d in milliseconds, to a tenth.
func MS(d time.Duration) string {
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}

// Beat records the times the goroutines of the process did not run: a
// heartbeat due each millisecond that comes more than 10ms late. With it
// go the CPU time the process used meanwhile, GOMAXPROCS, and how long its
// threads waited for a CPU and how many of its page faults read the disk
// (procstat) in a span that ends with the stall and holds it, read each
// 10ms or so, as on linux it reads a file for each thread. A stall in which
// the process used little CPU, or its threads waited for a CPU as long as
// the span, is one in which the system did not run the process: its threads
// waited for a CPU, or in the system, as for the disk to page in the memory
// they touched, which the page faults tell. In one in which it ran, the Go
// runtime did not run the heartbeat: the collector stopped every goroutine,
// or a timer came late. With the race detector on, a stall in which the
// memory of the process in RAM fell by resetFall or more is one in which
// the race detector reset its memory (linux only): ResetDuring counts it.
// It runs until t ends.
func (r *Record) Beat(t testing.TB) {
	t.Cleanup(r.StartBeat())
}

// A stall is what Beat knows of a stalled heartbeat: how long it was late
// (span), GOMAXPROCS, the CPU the process used meanwhile, and how long its
// threads waited for a CPU and how many of its page faults read the disk
// in waitSpan, which ends with the stall and holds it. A count not known
// is -1.
type stall struct {
	span     time.Duration
	procs    int
	cpu      time.Duration
	wait     time.Duration
	waitSpan time.Duration
	pages    int64
}

// what is what the record says of s.
func (s stall) what() string {
	c, w, p, ran := "?", "?", "?", "whether the system ran the process is not known"
	if s.cpu >= 0 {
		c = MS(s.cpu)
		ran = "the process ran"
		if 10*s.cpu < s.span*time.Duration(s.procs) {
			ran = "the system did not run the process: it used under a tenth of the CPU it could"
		}
	}
	if s.wait >= 0 {
		w = fmt.Sprintf("%s in the last %s", MS(s.wait), MS(s.waitSpan))
		if s.wait >= max(s.span, s.waitSpan) {
			ran = "the system did not run the process: its threads waited for a CPU as long as the stall"
		}
	}
	if s.pages >= 0 {
		p = fmt.Sprintf("%d in the last %s", s.pages, MS(s.waitSpan))
	}
	return fmt.Sprintf("the heartbeat stalled, %s (it used %s of CPU on %d procs, its threads waited for a CPU %s, page faults that read the disk %s)", ran, c, s.procs, w, p)
}

// StartBeat is Beat until stop, for a process that runs no test.
func (r *Record) StartBeat() (stop func()) {
	step := ClockStep()
	before := r.beforeBeat
	r.mu.Lock()
	r.beats++
	r.beatAt = time.Now()
	r.mu.Unlock()
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		read := func(f func() (time.Duration, error)) time.Duration {
			if d, err := f(); err == nil {
				return d
			}
			return -1
		}
		count := func(f func() (int64, error)) int64 {
			if n, err := f(); err == nil {
				return n
			}
			return -1
		}
		last, cpu := time.Now(), read(procstat.CPU)
		waitAt, wait, pages := last, read(procstat.Wait), count(procstat.PageIns)
		res := resident()
		for {
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
			if before != nil {
				before()
			}
			now, used := time.Now(), read(procstat.CPU)
			if now.Sub(last) > 10*time.Millisecond+step {
				s := stall{span: now.Sub(last.Add(step)), procs: runtime.GOMAXPROCS(0), cpu: -1, wait: -1, waitSpan: now.Sub(waitAt), pages: -1}
				if used >= 0 && cpu >= 0 {
					s.cpu = used - cpu
				}
				waited, paged := read(procstat.Wait), count(procstat.PageIns)
				if waited >= 0 && wait >= 0 {
					s.wait = waited - wait
				}
				if paged >= 0 && pages >= 0 {
					s.pages = paged - pages
				}
				waitAt, wait, pages = now, waited, paged
				e := event{from: last.Add(step), to: now, what: s.what()}
				was := res
				if res = resident(); was >= 0 && res >= 0 && was-res >= resetFall {
					e.what += fmt.Sprintf(", and its memory in RAM fell by %dMB: the race detector reset its shadow memory", (was-res)>>20)
					e.reset = true
				}
				r.mu.Lock()
				r.events = append(r.events, e)
				r.mu.Unlock()
			} else if now.Sub(waitAt) >= 10*time.Millisecond {
				waitAt, wait, pages = now, read(procstat.Wait), count(procstat.PageIns)
				res = resident()
			}
			last, cpu = now, used
			r.mu.Lock()
			r.beatAt = now
			r.mu.Unlock()
		}
	}()
	return func() {
		close(done)
		<-stopped
		r.mu.Lock()
		r.beats--
		r.mu.Unlock()
	}
}

// resident is the memory of the process in RAM (procstat.Resident) with
// the race detector on, -1 without it or when it cannot be read: Beat reads
// it only to tell the stalls of the race detector.
func resident() int64 {
	if !raceBuild {
		return -1
	}
	n, err := procstat.Resident()
	if err != nil {
		return -1
	}
	return n
}

// resetFall is how far the memory of the process in RAM falls in a stall
// for Beat to take it for a reset of the race detector. The race detector
// (ThreadSanitizer) resets its clocks once they run out, after a number of
// synchronizing events of the program: it maps its shadow memory anew,
// which drops it from RAM, while the other threads wait for it. In TestOutage
// on linux, amd64 with 4 cores, a reset held the process 25 to 75ms and
// dropped 210 to 620MB. Other drops seen there were under 120MB, and out of
// stalls: the collector gives memory back in the background, a little at a
// time, and SQLite unmaps its spans of 256 KiB one by one.
const resetFall = 128 << 20

// ClockStep is how far apart readings of the clock of Go are at least: a
// few nanoseconds on most systems, a tick of the system's timer (up to
// 15.625ms) on windows.
func ClockStep() time.Duration {
	if runtime.GOOS == "windows" {
		return 15625 * time.Microsecond
	}
	return 0
}

// Pauses records the pauses of the collector, which stop every goroutine:
// the last 256 of them, so it is called as the test ends. A pause under 1ms
// is left out: it explains no bound, and the race detector makes many.
func (r *Record) Pauses(since time.Time) {
	var s debug.GCStats
	s.PauseQuantiles = nil
	debug.ReadGCStats(&s)
	for i, end := range s.PauseEnd {
		if end.Before(since) || s.Pause[i] < time.Millisecond {
			continue
		}
		r.Add(end.Add(-s.Pause[i]), end, "the collector stopped the process")
	}
}

// IO records each call on a file in dir that took over 5ms, until t ends:
// reads, writes, syncs and truncates, closes, deletes, and detaches from a
// wal-index (vfs.SetIOWatch, with IOWatch).
func (r *Record) IO(t testing.TB, dir string) {
	vfs.SetIOWatch(r.IOWatch(dir))
	t.Cleanup(func() { vfs.SetIOWatch(nil, nil) })
}

// IOWatch gives the functions of a SetIOWatch that record the calls on the
// files in dir: began keeps each under way, which During and IODuring count
// until now once it ran over 5ms, and ended records each that took over
// 5ms. Besides vfs.SetIOWatch, other code that calls files may take them.
func (r *Record) IOWatch(dir string) (ended func(path string, op vfs.Op, start time.Time, took time.Duration), began func(path string, op vfs.Op, start time.Time)) {
	return r.IOWatchAs(dir, "")
}

// IOWatchAs is IOWatch with as before the name of each call, such as "the
// replicator's ", for the calls of code other than SQLite: ResetOrDiskDuring
// and ResetOrDiskCounts take only the calls named without it.
func (r *Record) IOWatchAs(dir, as string) (ended func(path string, op vfs.Op, start time.Time, took time.Duration), began func(path string, op vfs.Op, start time.Time)) {
	ended = func(path string, op vfs.Op, start time.Time, took time.Duration) {
		if !strings.HasPrefix(path, dir) {
			return
		}
		r.mu.Lock()
		delete(r.running, ioCall{start, path, op, as})
		r.mu.Unlock()
		r.addIOAs(dir, as, path, op, start, took)
	}
	began = func(path string, op vfs.Op, start time.Time) {
		if !strings.HasPrefix(path, dir) {
			return
		}
		r.mu.Lock()
		if r.running == nil {
			r.running = map[ioCall]struct{}{}
		}
		r.running[ioCall{start, path, op, as}] = struct{}{}
		r.mu.Unlock()
	}
	return ended, began
}

var opNames = map[vfs.Op]string{vfs.OpRead: "read", vfs.OpWrite: "write", vfs.OpSync: "sync", vfs.OpTruncate: "truncate", vfs.OpClose: "close", vfs.OpDelete: "delete", vfs.OpShmUnmap: "unmap"}

// callName is what During calls a call of op on the file path.
func callName(path string, op vfs.Op) string {
	return fmt.Sprintf("%s of %s", opNames[op], filepath.Base(path))
}

// diskOp says IODuring counts a call of op: a read, write, sync or
// truncate.
func diskOp(op vfs.Op) bool {
	return op == vfs.OpRead || op == vfs.OpWrite || op == vfs.OpSync || op == vfs.OpTruncate
}

// addIO records a call of IO.
func (r *Record) addIO(dir, file string, op vfs.Op, start time.Time, took time.Duration) {
	r.addIOAs(dir, "", file, op, start, took)
}

// addIOAs records a call of IOWatchAs.
func (r *Record) addIOAs(dir, as, file string, op vfs.Op, start time.Time, took time.Duration) {
	if took <= 5*time.Millisecond || !strings.HasPrefix(file, dir) {
		return
	}
	r.mu.Lock()
	r.events = append(r.events, event{from: start, to: start.Add(took), what: as + callName(file, op), io: diskOp(op)})
	r.mu.Unlock()
}

// sendPrefix begins each line of Send.
const sendPrefix = "testrecord "

// Send writes to w each 5ms what the record got since it last wrote: its
// events, the pauses of the collector of 1ms or more (Pauses), and the
// calls on files under way for over 5ms with the time they were still
// under way, one line each, for Receive in another process. A process the
// test kills tells so what held it up to 5ms before it died. stop writes
// once more, and returns once Send writes no more. Each line is one Write,
// so that the lines other goroutines write to the same os.File do not
// break it. A run (AddRun) goes as it was when written.
func (r *Record) Send(w io.Writer) (stop func()) { return r.SendAs(w, "") }

// SendAs is Send with as before what each event says, such as "the other
// process: ", for a test that keeps the events of two processes in one
// record.
func (r *Record) SendAs(w io.Writer, as string) (stop func()) {
	sent, since := 0, time.Now()
	send := func() {
		now := time.Now()
		var lines []string
		line := func(e event) {
			lines = append(lines, fmt.Sprintf("%s%d %d %d %d %s\n", sendPrefix, e.from.UnixNano(), e.to.UnixNano(), b2i(e.io), b2i(e.under), strings.ReplaceAll(as+e.what, "\n", " ")))
		}
		var s debug.GCStats
		debug.ReadGCStats(&s)
		for i, end := range s.PauseEnd {
			if end.After(since) && s.Pause[i] >= time.Millisecond {
				line(event{from: end.Add(-s.Pause[i]), to: end, what: "the collector stopped the process"})
			}
		}
		if len(s.PauseEnd) > 0 && s.PauseEnd[0].After(since) {
			since = s.PauseEnd[0] // the latest
		}
		r.mu.Lock()
		for _, e := range r.events[sent:] {
			line(e)
		}
		sent = len(r.events)
		for c := range r.running {
			if now.Sub(c.start) > 5*time.Millisecond {
				line(c.event(now))
			}
		}
		r.mu.Unlock()
		for _, l := range lines {
			w.Write([]byte(l))
		}
	}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-done:
				send()
				return
			case <-time.After(5 * time.Millisecond):
				send()
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Receive adds what a line of Send says, and reports whether it was one.
// A call sent under way and sent again is one event: until the time it
// was last heard of, or until it returned.
func (r *Record) Receive(line string) bool {
	rest, ok := strings.CutPrefix(line, sendPrefix)
	if !ok {
		return false
	}
	f := strings.SplitN(rest, " ", 5)
	if len(f) != 5 {
		return false
	}
	var n [4]int64
	for i := range n {
		v, err := strconv.ParseInt(f[i], 10, 64)
		if err != nil {
			return false
		}
		n[i] = v
	}
	e := event{from: time.Unix(0, n[0]), to: time.Unix(0, n[1]), io: n[2] == 1, under: n[3] == 1, what: f[4]}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.received == nil {
		r.received = map[call]int{}
	}
	k := call{e.from, e.what}
	if i, ok := r.received[k]; ok {
		// The end of a call wins over a report of it under way.
		if old := &r.events[i]; !e.under || old.under && e.to.After(old.to) {
			old.to, old.under = e.to, e.under
		}
		return true
	}
	r.received[k] = len(r.events)
	r.events = append(r.events, e)
	return true
}

// ResetOrDiskDuring is how much of the time from from to to the race
// detector held the process as it reset its memory (Beat), or a read, write
// or sync over 5ms of one of the files of IO named ran, each moment counted
// once. names are base names, such as "app.db" and "app.db-wal". The calls
// of IOWatchAs with a name of their own before are not taken.
func (r *Record) ResetOrDiskDuring(from, to time.Time, names ...string) time.Duration {
	calls := diskCalls(names)
	return r.during(from, to, func(e event) bool { return e.reset || calls[e.what] != "" })
}

// DiskCounts counts what ResetOrDiskCounts found: the resets of the race
// detector, and the reads, writes and syncs over 5ms of the files named.
type DiskCounts struct{ Resets, Reads, Writes, Syncs int }

func (c DiskCounts) String() string {
	return fmt.Sprintf("%d resets, %d reads, %d writes, %d syncs", c.Resets, c.Reads, c.Writes, c.Syncs)
}

// ResetOrDiskCounts counts the events ResetOrDiskDuring takes that overlap
// from to to.
func (r *Record) ResetOrDiskCounts(from, to time.Time, names ...string) DiskCounts {
	calls := diskCalls(names)
	var c DiskCounts
	for _, e := range r.all(to) {
		if !e.to.After(from) || !e.from.Before(to) {
			continue
		}
		if e.reset {
			c.Resets++
		}
		switch calls[e.what] {
		case "read":
			c.Reads++
		case "write":
			c.Writes++
		case "sync":
			c.Syncs++
		}
	}
	return c
}

// diskCalls gives the name of each read, write and sync of the files names
// (base names) the record has, with the kind of call it is.
func diskCalls(names []string) map[string]string {
	calls := map[string]string{}
	for _, n := range names {
		for _, op := range []vfs.Op{vfs.OpRead, vfs.OpWrite, vfs.OpSync} {
			calls[callName(n, op)] = opNames[op]
		}
	}
	return calls
}

// caughtUp waits, while a heartbeat runs (StartBeat), until it ran at to
// or after, so that each stall up to to is in the events. A stall is known
// only once the heartbeat runs again: after a time the process could not
// run, the goroutine that reads the record and the heartbeat are woken at
// once, and the first may read it before the other wrote the stall.
func (r *Record) caughtUp(to time.Time) {
	for {
		r.mu.Lock()
		done := r.beats == 0 || !r.beatAt.Before(to)
		r.mu.Unlock()
		if done {
			return
		}
		time.Sleep(time.Millisecond)
	}
}
