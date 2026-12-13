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
}

// An ioCall is a call on a file under way.
type ioCall struct {
	start time.Time
	path  string
	op    vfs.Op
}

// event is c under way until now.
func (c ioCall) event(now time.Time) event {
	return event{from: c.start, to: now, what: callName(c.path, c.op), io: diskOp(c.op), under: true}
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
	// when last heard of (Receive).
	io, under bool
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
// before now, as events to now.
func (r *Record) all(now time.Time) []event {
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
	for _, e := range r.all(time.Now()) {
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
	var in []event
	for _, e := range r.all(time.Now()) {
		if e.io && e.to.After(from) && e.from.Before(to) {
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
// threads waited for a CPU (procstat) in a span that ends with the stall
// and holds it, read each 10ms or so, as on linux it reads a file for each
// thread. A stall in which the process used little CPU, or its threads
// waited for a CPU as long as the span, is one in which the system did not
// run the process. In one in which it ran, the Go runtime did not run the
// heartbeat: the collector stopped every goroutine, or a timer came late.
// It runs until t ends.
func (r *Record) Beat(t testing.TB) {
	t.Cleanup(r.StartBeat())
}

// StartBeat is Beat until stop, for a process that runs no test.
func (r *Record) StartBeat() (stop func()) {
	step := ClockStep()
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		read := func(f func() (time.Duration, error)) time.Duration {
			if d, err := f(); err == nil {
				return d
			}
			return -1
		}
		last, cpu := time.Now(), read(procstat.CPU)
		waitAt, wait := last, read(procstat.Wait)
		for {
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
			now, used := time.Now(), read(procstat.CPU)
			if now.Sub(last) > 10*time.Millisecond+step {
				span, procs := now.Sub(last.Add(step)), runtime.GOMAXPROCS(0)
				c, w, ran := "?", "?", "whether the system ran the process is not known"
				if used >= 0 && cpu >= 0 {
					c = MS(used - cpu)
					ran = "the process ran"
					if 10*(used-cpu) < span*time.Duration(procs) {
						ran = "the system did not run the process: it used under a tenth of the CPU it could"
					}
				}
				waited := read(procstat.Wait)
				if waited >= 0 && wait >= 0 {
					w = fmt.Sprintf("%s in the last %s", MS(waited-wait), MS(now.Sub(waitAt)))
					if waited-wait >= max(span, now.Sub(waitAt)) {
						ran = "the system did not run the process: its threads waited for a CPU as long as the stall"
					}
				}
				waitAt, wait = now, waited
				r.Add(last.Add(step), now, "the heartbeat stalled, %s (it used %s of CPU on %d procs, its threads waited for a CPU %s)", ran, c, procs, w)
			} else if now.Sub(waitAt) >= 10*time.Millisecond {
				waitAt, wait = now, read(procstat.Wait)
			}
			last, cpu = now, used
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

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
	ended = func(path string, op vfs.Op, start time.Time, took time.Duration) {
		if !strings.HasPrefix(path, dir) {
			return
		}
		r.mu.Lock()
		delete(r.running, ioCall{start, path, op})
		r.mu.Unlock()
		r.addIO(dir, path, op, start, took)
	}
	began = func(path string, op vfs.Op, start time.Time) {
		if !strings.HasPrefix(path, dir) {
			return
		}
		r.mu.Lock()
		if r.running == nil {
			r.running = map[ioCall]struct{}{}
		}
		r.running[ioCall{start, path, op}] = struct{}{}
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
	if took <= 5*time.Millisecond || !strings.HasPrefix(file, dir) {
		return
	}
	r.mu.Lock()
	r.events = append(r.events, event{from: start, to: start.Add(took), what: callName(file, op), io: diskOp(op)})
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
func (r *Record) Send(w io.Writer) (stop func()) {
	sent, since := 0, time.Now()
	send := func() {
		now := time.Now()
		var lines []string
		line := func(e event) {
			lines = append(lines, fmt.Sprintf("%s%d %d %d %d %s\n", sendPrefix, e.from.UnixNano(), e.to.UnixNano(), b2i(e.io), b2i(e.under), strings.ReplaceAll(e.what, "\n", " ")))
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
