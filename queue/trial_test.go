// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/queuehook"
	"github.com/liustack/sqlite/internal/vfs"
)

// A trial is one run of a test whose bounds wait on commits. A commit can
// wait on the disk, and the disk of a test machine is shared: on the CI
// runners, beside the tests of the other packages, one sync of a WAL took
// up to 1.5s, and on a linux machine with the same load one write of it
// took 280ms. So a trial keeps the reads, writes, syncs and truncates of
// the files of its database that took over 10ms, the times the process
// could not run (roundTrace), and for a test that waits for a commit of
// another process, how late each tick of the poller of the driver ran
// (pollTicks). A test runs again (trials) only when each of its failures
// is explained by them, as late and holdEnded say. A failure with no such
// cause fails the test at once, with what was recorded.
type trial struct {
	rt *roundTrace

	mu    sync.Mutex
	fails []trialFail
	// calls are the closes, deletes and detaches from the wal-index of the
	// files of the database that took over 10ms: told, not counted.
	calls []stallRec
}

type trialFail struct {
	msg       string
	explained bool
}

// trials runs f up to three times, each time with a new trial: again only
// while each failure of the trial was explained.
func trials(t *testing.T, f func(t *testing.T, tr *trial)) {
	t.Helper()
	for n := 1; ; n++ {
		tr := runTrial(t, f)
		if !tr.failed() {
			return
		}
		if !tr.explained() || n == 3 {
			t.Fatalf("trial %d:\n%s", n, tr)
		}
		t.Logf("trial %d, run again:\n%s", n, tr)
	}
}

// runTrial runs f once, with a new trial, and gives the trial.
func runTrial(t *testing.T, f func(t *testing.T, tr *trial)) *trial {
	t.Helper()
	tr := &trial{rt: &roundTrace{}}
	tr.rt.beat(t)
	f(t, tr)
	return tr
}

// watch has tr keep the reads, writes, syncs and truncates of the files of
// db, a database of the test's own directory, that take over 10ms, and
// the closes, deletes and detaches from the wal-index (calls).
func (tr *trial) watch(t *testing.T, db *sql.DB) {
	t.Helper()
	var path string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	ops := map[vfs.Op]string{vfs.OpRead: "read", vfs.OpWrite: "write", vfs.OpSync: "sync", vfs.OpTruncate: "truncate"}
	watchIO(t, filepath.Dir(path), func(file string, op vfs.Op, start time.Time, took time.Duration) {
		if took <= 10*time.Millisecond {
			return
		}
		if name, ok := ops[op]; ok {
			tr.rt.mu.Lock()
			tr.rt.syncs = append(tr.rt.syncs, stallRec{from: start, to: start.Add(took), cpu: -1, sync: filepath.Base(file) + " " + name})
			tr.rt.mu.Unlock()
			return
		}
		name := map[vfs.Op]string{vfs.OpClose: "close", vfs.OpDelete: "delete", vfs.OpShmUnmap: "unmap"}[op]
		tr.mu.Lock()
		tr.calls = append(tr.calls, stallRec{from: start, to: start.Add(took), cpu: -1, sync: filepath.Base(file) + " " + name})
		tr.mu.Unlock()
	})
}

// pollTicks has tr keep the ticks of the poller of the driver on the file
// of q (queuehook.Ticks), for a test whose wait ends at one: a Consume or
// a Follow that waits for a commit of another process. A tick that ran late
// is then explained time, as a stall is (latePolls). before, when not nil,
// runs as each tick begins (Ticks.Before). Call it before anyone
// watches the signal of q, so that the first tick knows when it was due.
func (tr *trial) pollTicks(t *testing.T, q *Queue, before func()) {
	t.Helper()
	q.sig.SetTicks(&queuehook.Ticks{Before: before, Done: func(k queuehook.Tick) {
		tr.rt.mu.Lock()
		tr.rt.polls = append(tr.rt.polls, k)
		tr.rt.mu.Unlock()
	}})
	t.Cleanup(func() { q.sig.SetTicks(nil) })
}

// held gives how long, of the time from from to to, the disk held the
// database, the process could not run or a tick of the poller of the
// driver ran late (pollTicks), and what did. It also tells of the stalls
// of the heartbeat in which the process ran, and of the calls of tr, which
// it does not count.
func (tr *trial) held(from, to time.Time) (time.Duration, string) {
	in := func(s stallRec) time.Duration {
		a, b := s.from, s.to
		if a.Before(from) {
			a = from
		}
		if b.After(to) {
			b = to
		}
		return max(b.Sub(a), 0)
	}
	var lost time.Duration
	for _, s := range tr.rt.starved() {
		lost += in(s)
	}
	tr.rt.mu.Lock()
	defer tr.rt.mu.Unlock()
	var seen []string
	for _, s := range tr.rt.syncs {
		if in(s) > 0 {
			seen = append(seen, fmt.Sprintf("%s %v at %v", s.sync, s.to.Sub(s.from).Round(time.Millisecond), s.from.Sub(from).Round(time.Millisecond)))
		}
	}
	for _, s := range tr.rt.latePolls() {
		if in(s) > 0 {
			seen = append(seen, fmt.Sprintf("a poll tick %v late at %v (it %s)", s.to.Sub(s.from).Round(time.Millisecond), s.from.Sub(from).Round(time.Millisecond), s.poll))
		}
	}
	tr.mu.Lock()
	for _, s := range tr.calls {
		if in(s) > 0 {
			seen = append(seen, fmt.Sprintf("%s %v at %v (not counted)", s.sync, s.to.Sub(s.from).Round(time.Millisecond), s.from.Sub(from).Round(time.Millisecond)))
		}
	}
	tr.mu.Unlock()
	for _, s := range tr.rt.stalls {
		if in(s) <= 0 {
			continue
		}
		stall := fmt.Sprintf("a stall %v at %v", s.to.Sub(s.from).Round(time.Millisecond), s.from.Sub(from).Round(time.Millisecond))
		if !s.starving() {
			// Not counted, but told: the heartbeat did not run while the
			// process did, as when the whole process stops for the
			// collector.
			stall += fmt.Sprintf(" in which the process ran (not counted: %v of CPU on %d procs, %v waiting for a CPU in %v)",
				s.cpu.Round(time.Millisecond), s.procs, s.wait.Round(time.Millisecond), s.waitSpan.Round(time.Millisecond))
		}
		seen = append(seen, stall)
	}
	if len(seen) == 0 {
		return lost, "nothing"
	}
	return lost, strings.Join(seen, ", ")
}

// late checks that what came from from to to, within lo to hi. Late by more
// than hi, it is explained when the disk held the database, the process
// could not run or a tick of the poller ran late (pollTicks) for as long
// as it was late, or longer, in that time: else what came would have been
// in time. Early is never explained. It says whether what came was out of
// the bounds.
func (tr *trial) late(what string, from, to time.Time, lo, hi time.Duration) bool {
	d := to.Sub(from)
	if d >= lo && d <= hi {
		return false
	}
	msg := fmt.Sprintf("%s %v after, want %v to %v", what, d, lo, hi)
	if d < lo {
		tr.fail("%s", msg)
		return true
	}
	lost, seen := tr.held(from, to)
	tr.add(trialFail{fmt.Sprintf("%s: the disk held the database, the process could not run or a poll tick ran late for %v of it: %s", msg, lost.Round(time.Millisecond), seen), lost >= d-hi})
	return true
}

// by checks that what came at at came no later than slack after due, as
// late does with no lower bound: due is when a timer of Consume fires.
func (tr *trial) by(what string, due, at time.Time, slack time.Duration) {
	d := at.Sub(due)
	if d <= slack {
		return
	}
	lost, seen := tr.held(due, at)
	tr.add(trialFail{fmt.Sprintf("%s %v after it was due, want %v at most: the disk held the database or the process could not run for %v of it: %s", what, d, slack, lost.Round(time.Millisecond), seen), lost >= d-slack})
}

// holdEnded tells of what a hold that could not be renewed in time did at
// at: a handler cancelled (errHoldNotRenewed), or a message taken ahead
// given back. That is a renewal before the hold ends, with lease and renew
// the timing of the Consume, and the renewals had lease-2*renew before: the
// last one that wrote started lease-renew before, and the next started
// within renew of it. It is explained when, of that time, the disk held
// the database or the process could not run for all but a renewal at most.
func (tr *trial) holdEnded(what string, at time.Time, lease, renew time.Duration) {
	tr.heldSince(what, at.Add(-(lease - 2*renew)), at, renew)
}

// heldSince tells of what a hold that could not be renewed in time did at
// at, as holdEnded does, when the renewal that would have kept it was due
// at due: a test whose first tries fail on purpose knows when. It is
// explained when, of the time from due to at, the disk held the database
// or the process could not run for all but slack at most.
func (tr *trial) heldSince(what string, due, at time.Time, slack time.Duration) {
	had := at.Sub(due)
	lost, seen := tr.held(due, at)
	tr.add(trialFail{fmt.Sprintf("%s, as the hold could not be renewed: in the %v before, the disk held the database or the process could not run for %v: %s", what, had, lost.Round(time.Millisecond), seen), lost >= had-slack})
}

// fail records a failure that no wait explains.
func (tr *trial) fail(format string, args ...any) {
	tr.add(trialFail{fmt.Sprintf(format, args...), false})
}

func (tr *trial) add(f trialFail) {
	tr.mu.Lock()
	tr.fails = append(tr.fails, f)
	tr.mu.Unlock()
}

// failed says whether the trial failed.
func (tr *trial) failed() bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return len(tr.fails) > 0
}

// explained says whether each failure of the trial was explained.
func (tr *trial) explained() bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, f := range tr.fails {
		if !f.explained {
			return false
		}
	}
	return true
}

func (tr *trial) String() string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, f := range tr.fails {
		mark := "not explained"
		if f.explained {
			mark = "explained"
		}
		out = append(out, fmt.Sprintf("\t%s (%s)", f.msg, mark))
	}
	return strings.Join(out, "\n")
}

// A tick of the poller of the driver that ran late explains a wait that
// ends at it by as long as it was late, and by no more: a wait late by
// just that much is explained, one late by a millisecond more is not, and
// neither is one with no late tick in it. The trial keeps no heartbeat and
// no record of the disk here, so that the tick alone explains.
func TestTrialLateTick(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	rt := &roundTrace{step: clockStep()}
	tr := &trial{rt: rt}
	const held = 80 * time.Millisecond
	var n atomic.Int32
	tr.pollTicks(t, q, func() {
		if n.Add(1) == 3 {
			time.Sleep(held)
		}
	})
	defer q.sig.Watch()()
	var prev, k queuehook.Tick
	for deadline := time.Now().Add(5 * time.Second); k.Ran.IsZero(); {
		if time.Now().After(deadline) {
			t.Fatal("no third tick of the poller in 5s")
		}
		time.Sleep(time.Millisecond)
		rt.mu.Lock()
		if len(rt.polls) >= 3 {
			prev, k = rt.polls[1], rt.polls[2]
		}
		rt.mu.Unlock()
	}
	if k.Due.IsZero() || k.Ran.Sub(k.Due) < held {
		t.Fatalf("the third tick: due %v, ran %v, want it at least %v late", k.Due, k.Ran, held)
	}
	// What counts is from a clock step after it was due to when it ran. The
	// tick before ran before the third was set to be due: the wait from
	// then to the third has the lateness of the third in it and nothing
	// else.
	late := k.Ran.Sub(k.Due.Add(rt.step))
	from, to := prev.Ran, k.Ran
	if !from.Before(k.Due) {
		t.Fatalf("the tick before ran at %v, after the third was due at %v", from, k.Due)
	}
	lost, seen := tr.held(from, to)
	if lost != late || !strings.Contains(seen, "a poll tick") {
		t.Fatalf("held %v: %s, want the tick %v late", lost, seen, late)
	}
	d := to.Sub(from)
	in := &trial{rt: rt}
	in.late("came", from, to, 0, d-late)
	if !in.failed() || !in.explained() {
		t.Errorf("late by the lateness of the tick: %s, want it explained", in)
	}
	more := &trial{rt: rt}
	more.late("came", from, to, 0, d-late-time.Millisecond)
	if !more.failed() || more.explained() {
		t.Errorf("late by a millisecond more than the tick: %s, want it not explained", more)
	}
	none := &trial{rt: rt}
	none.late("came", from, k.Due, 0, k.Due.Sub(from)/2)
	if !none.failed() || none.explained() {
		t.Errorf("late with no late tick: %s, want it not explained", none)
	}
	t.Logf("%s\n%s\n%s", in, more, none)
}

// A wait read as soon as it ends holds a stall of the heartbeat that has
// not ended yet: the process that could not run wakes the goroutine of
// the wait and the heartbeat at once, and the one that ran first must
// not find a record without the stall. The record is read once the
// heartbeat ran after the wait (caughtUp).
func TestTrialStallUnderWay(t *testing.T) {
	rt := &roundTrace{}
	var held atomic.Bool
	release := make(chan struct{})
	rt.beforeBeat = func() {
		if held.Load() {
			<-release
		}
	}
	rt.beat(t)
	time.Sleep(20 * time.Millisecond)
	held.Store(true)
	from := time.Now()
	time.Sleep(100 * time.Millisecond) // the heartbeat is held
	to := time.Now()
	time.AfterFunc(50*time.Millisecond, func() {
		held.Store(false)
		close(release)
	})
	tr := &trial{rt: rt}
	tr.late("came", from, to, 0, 10*time.Millisecond)
	if !strings.Contains(tr.String(), "a stall") {
		t.Fatalf("the record of a wait in which the heartbeat was held: %s, want the stall", tr)
	}
}
