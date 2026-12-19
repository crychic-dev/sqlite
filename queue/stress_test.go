// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/procstat"
	"github.com/liustack/sqlite/internal/queuehook"
	"github.com/liustack/sqlite/internal/vfs"
)

// The tests of this file push the queue to the extreme cases its docs
// give: a large backlog, large messages, many rows to clean up, many
// subscriptions, a subscription nobody handles, a handler that always
// fails, a disk that is full. They run small by default. With
// QUEUE_STRESS set they run at the sizes of the docs, a million messages
// and more, which takes minutes:
//
//	QUEUE_STRESS=1 go test -run 'Test(Backlog|ConsumerMemory|CleanupKeepsUp|FileStopsGrowing|KeysSteady|ManySubscriptions|StoppedSubscription|DeadCapped|CrashingHandler)' -timeout 1h ./queue
//
// The tests that mostly wait, and set no hook of the package, run in
// parallel with each other, after the others: those that time a call or
// measure memory run alone.

// stress says whether QUEUE_STRESS is set.
func stress() bool { return os.Getenv("QUEUE_STRESS") != "" }

// sized is short, or long with QUEUE_STRESS.
func sized(short, long int) int {
	if stress() {
		return long
	}
	return short
}

// backlog adds n messages of size random bytes to queue, waiting in each
// of its subscriptions, as Publish leaves them.
func backlog(t *testing.T, db *sql.DB, queue string, n, size int) {
	t.Helper()
	now := ms(time.Now())
	each := max(1, min(10_000, (64<<20)/size))
	for n > 0 {
		k := min(n, each)
		_, err := db.Exec(`WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?3)
			INSERT INTO `+defaultTable+` (queue, run_at, body, published_at)
			SELECT ?1, ?2, randomblob(?4), ?2 FROM c`, queue, now, k, size)
		if err != nil {
			t.Fatal(err)
		}
		n -= k
	}
	checkpoint(t, db)
}

// checkpoint copies the WAL into the database and starts it over, so that
// the checkpoint of a large write does not fall into what a test times.
// A reader or a writer can block it, and it says so in its first column:
// then it tries again, for up to 10 seconds.
func checkpoint(t *testing.T, db *sql.DB) {
	t.Helper()
	end := time.Now().Add(10 * time.Second)
	for {
		var busy, frames, copied int
		if err := db.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &frames, &copied); err != nil {
			t.Fatal(err)
		}
		if busy == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the checkpoint was blocked for 10s: %d of %d frames copied", copied, frames)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// look is count for a goroutine other than the test's: it reports an
// error with t.Error, and gives -1.
func look(t *testing.T, db *sql.DB, query string) int {
	var n int
	if err := db.QueryRow(query).Scan(&n); err != nil {
		t.Errorf("%s: %v", query, err)
		return -1
	}
	return n
}

// pages is how many pages the database has.
func pages(t *testing.T, db *sql.DB) int {
	t.Helper()
	return count(t, db, `PRAGMA page_count`)
}

// liveHeap is the bytes of the Go heap in use after a collection: where
// the bodies of the messages a process holds are.
func liveHeap() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// timings is how long each of some calls took.
type timings []time.Duration

// at is the p-th quantile, p from 0 to 1.
func (d timings) at(p float64) time.Duration {
	s := slices.Clone(d)
	slices.Sort(s)
	return s[int(p*float64(len(s)-1))]
}

// timePublish publishes n messages one after the other, and gives how long
// each took. Message i is body with i written over its first bytes.
func timePublish(t *testing.T, q *Queue, n int, body []byte, opts ...PublishOption) timings {
	t.Helper()
	d, _ := timePublishAt(t, q, n, body, opts...)
	return d
}

// timePublishAt is timePublish, and also gives when each Publish started.
func timePublishAt(t *testing.T, q *Queue, n int, body []byte, opts ...PublishOption) (timings, []time.Time) {
	t.Helper()
	d := make(timings, 0, n)
	at := make([]time.Time, 0, n)
	for i := range n {
		b := slices.Clone(body)
		copy(b, strconv.Itoa(i))
		start := time.Now()
		if err := q.Publish(t.Context(), b, opts...); err != nil {
			t.Fatal(err)
		}
		d = append(d, time.Since(start))
		at = append(at, start)
	}
	return d, at
}

// timeTakes runs a Consume of one worker and gives how long it takes for
// each message, over n messages after a few that warm it up, and when
// those n began and ended.
func timeTakes(t *testing.T, q *Queue, n int) (took time.Duration, from, to time.Time) {
	t.Helper()
	handled := make(chan struct{}, n+50)
	r := consume(t, q, func(context.Context, *Message) error {
		handled <- struct{}{}
		return nil
	}, Workers(1))
	for range 50 {
		recv(t, handled, "a message is handled")
	}
	from = time.Now()
	for range n {
		recv(t, handled, "a message is handled")
	}
	to = time.Now()
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	return to.Sub(from) / time.Duration(n), from, to
}

// A backlog makes neither Publish nor a take slower, and takes no memory
// of the process: both go by the index, and Consume holds only what its
// workers handle. 100,000 messages wait, a million with QUEUE_STRESS. A
// time past its bound is explained by the disk or a stall (trials): the
// takes when, without the time the disk held the database or the process
// could not run, they are within it, and Publish when the median of those
// the disk and the CPU did not hold is, or they held most.
func TestBacklog(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		n := sized(100_000, 1_000_000)
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		body := make([]byte, 100)
		emptyPub := timePublish(t, q, 300, body).at(0.5)
		emptyTake, _, _ := timeTakes(t, q, 200)
		heap0 := liveHeap()

		backlog(t, db, "jobs", n, 100)
		full, starts := timePublishAt(t, q, 300, body)
		fullPub := full.at(0.5)
		fullTake, from, to := timeTakes(t, q, 200)
		heap1 := liveHeap()
		t.Logf("empty: Publish %v, a take and its result %v. %d waiting: %v, %v. Go heap %+d KiB",
			emptyPub, emptyTake, n, fullPub, fullTake, (heap1-heap0)>>10)
		if most := 3*emptyPub + 2*time.Millisecond; fullPub > most {
			var free timings
			for i, d := range full {
				if lost, _ := tr.held(starts[i], starts[i].Add(d)); lost == 0 {
					free = append(free, d)
				}
			}
			msg := fmt.Sprintf("with %d messages waiting Publish takes %v, want about the %v of an empty queue, %v at most. %d of 300 were not held by the disk or a stall", n, fullPub, emptyPub, most, len(free))
			tr.add(trialFail{msg, len(free) < len(full)/3 || free.at(0.5) <= most})
		}
		if most := 3*emptyTake + 2*time.Millisecond; fullTake > most {
			lost, seen := tr.held(from, to)
			tr.add(trialFail{fmt.Sprintf("with %d messages waiting a take takes %v, want about the %v of an empty queue, %v at most: of the %v of 200, the disk held the database or the process could not run for %v: %s", n, fullTake, emptyTake, most, to.Sub(from), lost.Round(time.Millisecond), seen), (to.Sub(from)-lost)/200 <= most})
		}
		if heap1-heap0 > 8<<20 {
			t.Errorf("the Go heap grew by %d KiB with %d messages waiting", (heap1-heap0)>>10, n)
		}
	})
}

// Consume runs at most Workers handlers at once and holds at most Workers
// messages, so a backlog of the largest messages takes no more memory than
// Workers of them: 100 messages of 1 MiB wait, 2,000 with QUEUE_STRESS.
// The handlers count themselves, so that one more for a moment is seen,
// and a sampler reads the rows held and the Go heap.
func TestConsumerMemory(t *testing.T) {
	n := sized(100, 2000)
	const workers = 4
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	backlog(t, db, "jobs", n, maxBody)
	base := liveHeap()

	var peak, held atomic.Int64
	stopSample := sample(t, 10*time.Millisecond, func() {
		if h := liveHeap() - base; h > peak.Load() {
			peak.Store(h)
		}
		if h := int64(look(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1`)); h > held.Load() {
			held.Store(h)
		}
	})
	var handled, running, most atomic.Int64
	done := make(chan struct{})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		now := running.Add(1)
		defer running.Add(-1)
		for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
		}
		if len(m.Body) != maxBody {
			return NoRetry(fmt.Errorf("a body of %d bytes", len(m.Body)))
		}
		time.Sleep(2 * time.Millisecond)
		if handled.Add(1) == int64(n) {
			close(done)
		}
		return nil
	}, Workers(workers))
	select {
	case <-done:
	case <-time.After(5 * time.Minute):
		t.Fatalf("%d of %d handled", handled.Load(), n)
	}
	stopSample()
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d messages of 1 MiB: at most %d handlers at once and %d messages held, the Go heap at most %d KiB over before",
		n, most.Load(), held.Load(), peak.Load()>>10)
	if most.Load() > workers {
		t.Errorf("%d handlers ran at once, want at most Workers (%d)", most.Load(), workers)
	}
	if held.Load() > workers {
		t.Errorf("%d messages held at once, want at most Workers (%d)", held.Load(), workers)
	}
	if limit := int64(4*workers*maxBody + 8<<20); peak.Load() > limit {
		t.Errorf("the Go heap grew by %d KiB, want at most %d KiB for %d workers", peak.Load()>>10, limit>>10, workers)
	}
}

// Cleanup keeps up with the messages handled with a key: 300,000 keys
// no longer kept (a million with QUEUE_STRESS) are deleted a batch at a
// time, and a Publish waits for no more than a few statements
// of cleanup. Each Publish, before and during the round, has a key of its
// own and writes a row. The bound on a Publish follows the longest
// statement of cleanup, so that a slow disk does not fail the test, and a
// round that keeps the write lock over many statements does.
//
// A Publish waits for the write lock up to the busy timeout. When one
// commit of a writer ahead of it takes that long, as one sync can on a
// shared disk under load, it fails with "database is locked": the disk
// held the database. So the test runs as a trial: a Publish that failed
// so, or took longer than its bound, and a round slower than its rate, are
// explained when the disk held the database or the process could not run
// for the time they were over. With no such cause they fail the test at
// once, as does any other error of a Publish.
func TestCleanupKeepsUp(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		n := sized(300_000, 1_000_000)
		// The driver checkpoints while it holds the write lock, each time
		// the WAL grew by 1000 pages, and a Publish that comes then waits
		// for it. Cleanup changes pages all over the table, so a
		// checkpoint while it runs copies up to a thousand pages to the
		// database file: tens of milliseconds on a fast disk, seconds on
		// one that writes a few hundred pages a second. That wait is the
		// driver's, the same for any write of as many pages. The times the
		// test logs are those the queue holds the lock for, so the WAL is
		// not checkpointed while it runs.
		db := openDB(t, "_pragma=wal_autocheckpoint(0)", "_wal_limit=0")
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		// The round the test times is the only one: no Publish starts one.
		// On a slow disk the test takes more than a minute (every) to get
		// to the round, and a Publish would start a round of its own,
		// which would delete the rows meant for the timed one while the
		// Publishes before it are timed.
		q.cl.next.Store(math.MaxInt64)
		// Keys freed just over the time a key is kept.
		freed := ms(time.Now()) - q.lim.keepKey.Milliseconds() - 1
		for left := n; left > 0; left -= 10_000 {
			_, err := db.Exec(`WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?3)
			INSERT INTO `+keysTable+` (queue, dedup_key, freed_at)
			SELECT 'jobs', 'k' || (?2 + i), ?1 FROM c`, freed, n-left, min(left, 10_000))
			if err != nil {
				t.Fatal(err)
			}
		}
		checkpoint(t, db)
		body := make([]byte, 100)
		// span is when a Publish or a statement of cleanup ran.
		type span struct {
			from, to time.Time
			rows     int64
		}
		// The Publishes that waited the busy timeout for the write lock and
		// failed. They wrote nothing.
		var waitedOut []span
		var errs []error
		// timeKeyed publishes a message with key, and says whether it was
		// published.
		timeKeyed := func(key string) (span, bool) {
			start := time.Now()
			err := q.Publish(t.Context(), body, Dedup(key))
			s := span{from: start, to: time.Now()}
			if err != nil {
				if s.to.Sub(s.from) < q.wait {
					t.Fatal(err)
				}
				waitedOut = append(waitedOut, s)
				errs = append(errs, err)
				return s, false
			}
			return s, true
		}
		var before timings
		for i := range 300 {
			if s, ok := timeKeyed(fmt.Sprint("before", i)); ok {
				before = append(before, s.to.Sub(s.from))
			}
		}

		var mu sync.Mutex
		var runs []span
		q.hook = &cleanHook{run: func(_ string, start time.Time, d time.Duration, rows int64) {
			mu.Lock()
			runs = append(runs, span{start, start.Add(d), rows})
			mu.Unlock()
		}}
		cleaned := make(chan error, 1)
		start := time.Now()
		go func() { cleaned <- q.clean(context.Background()) }()
		var during []span
		var took time.Duration
		t.Cleanup(func() {
			if took == 0 {
				<-cleaned // before the database closes
			}
		})
		var roundErr error
		for i := 0; took == 0; i++ {
			if s, ok := timeKeyed(fmt.Sprint("during", i)); ok {
				during = append(during, s)
			}
			select {
			case roundErr = <-cleaned:
				took = time.Since(start)
			default:
			}
		}
		mu.Lock()
		defer mu.Unlock()
		// The statement that failed, when the round failed, is the last it ran.
		done := runs
		if roundErr != nil && len(runs) > 0 {
			done = runs[:len(runs)-1]
		}
		var deleted int64
		var stmts timings
		for _, r := range done {
			deleted += r.rows
			stmts = append(stmts, r.to.Sub(r.from))
		}
		var longest time.Duration
		if len(stmts) > 0 {
			longest = stmts.at(1)
		}
		// A Publish waits for the statement of cleanup that holds the write
		// lock as it comes, at most one more that may run in one batch with
		// it, and its own commit, which takes about as long as one of them:
		// 3 of the longest statement, and the longest Publish before the
		// round. The times are read on the clock of Go, which moves a tick
		// of the system's timer at a time on windows: the Publish may read a
		// step long, and the longest Publish before a step short. A round
		// that kept the write lock over several statements makes a Publish
		// wait for all of them, however fast each one is. A statement of
		// cleanup waits for a Publish as a Publish waits for it.
		step := clockStep()
		limit := 3*longest + before.at(1) + 2*step
		why := fmt.Sprintf("3 of the longest statement of cleanup (%v), the longest Publish before (%v) and 2 steps of the clock (%v)", longest, before.at(1), step)
		over := func(what string, s span) {
			d := s.to.Sub(s.from)
			lost, seen := tr.held(s.from, s.to)
			tr.add(trialFail{fmt.Sprintf("%s after %v, want at most %v: %s. The disk held the database or the process could not run for %v of it: %s",
				what, d, limit, why, lost.Round(time.Millisecond), seen), lost >= d-limit})
		}
		for _, s := range during {
			if s.to.Sub(s.from) > limit {
				over("a Publish returned while cleanup ran", s)
			}
		}
		for i, s := range waitedOut {
			over(fmt.Sprintf("a Publish failed (%v)", errs[i]), s)
		}
		if roundErr != nil {
			if s := runs[len(runs)-1]; s.to.Sub(s.from) >= q.wait {
				over(fmt.Sprintf("a statement of cleanup failed (%v)", roundErr), s)
				return
			}
			t.Fatal(roundErr)
		}
		if left := count(t, db, `SELECT count(*) FROM `+keysTable); left != 0 {
			t.Fatalf("%d keys kept left after a round", left)
		}
		if got, want := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 0`), len(before)+len(during); got != want {
			t.Fatalf("%d messages waiting, want the %d published", got, want)
		}
		if deleted != int64(n) {
			t.Fatalf("the round deleted %d rows, want the %d keys kept: another round deleted the others", deleted, n)
		}
		for _, r := range runs {
			if r.rows > int64(q.lim.batch) {
				t.Fatalf("a statement of cleanup changed %d rows, want at most a batch (%d)", r.rows, q.lim.batch)
			}
		}
		var durings timings
		for _, s := range during {
			durings = append(durings, s.to.Sub(s.from))
		}
		rate := float64(n) / took.Seconds()
		t.Logf("%d rows deleted in %v, %.0f a second, in %d statements: %v median, %v at 99%%, %v at most. Publish before: %v median, %v at 99%%, %v at most. During: %d, %v, %v, %v. A step of the clock: %v",
			n, took, rate, len(runs), stmts.at(0.5), stmts.at(0.99), stmts.at(1),
			before.at(0.5), before.at(0.99), before.at(1), len(during), durings.at(0.5), durings.at(0.99), durings.at(1), step)
		// A queue that handles messages as fast as Consume can makes a few
		// tens of thousands of rows a second at most: cleanup goes faster.
		if rate < 10_000 {
			lost, seen := tr.held(start, start.Add(took))
			tr.add(trialFail{fmt.Sprintf("cleanup deleted %.0f rows a second, want more than 10,000: of the %v of the round, the disk held the database or the process could not run for %v: %s",
				rate, took, lost.Round(time.Millisecond), seen), float64(n)/(took-lost).Seconds() >= 10_000})
		}
	})
}

// clockStep is how far apart readings of the clock of Go are at least: a
// few nanoseconds on most systems, a tick of the system's timer on windows.
// It is the median of 20 steps between readings that differ.
func clockStep() time.Duration {
	var steps timings
	last := time.Now()
	for len(steps) < 20 {
		if d := time.Since(last); d > 0 {
			steps = append(steps, d)
			last = last.Add(d)
		}
	}
	return steps.at(0.5)
}

// The file does not shrink when messages are deleted, and the pages they
// leave are used again: after a burst of 10,000 messages is handled (a
// million with QUEUE_STRESS), the file is as large as with the burst in
// it, and the next burst makes it no larger.
func TestFileStopsGrowing(t *testing.T) {
	t.Parallel()
	n := sized(10_000, 1_000_000)
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	body := make([]byte, 100)
	// burst gives the pages with the burst waiting, and once it is handled.
	burst := func() (peak, after int) {
		for left := n; left > 0; left -= 1000 {
			func() {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback() // when it fails
				for range min(left, 1000) {
					if err := q.PublishTx(t.Context(), tx, body); err != nil {
						t.Fatal(err)
					}
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}()
		}
		checkpoint(t, db)
		peak = pages(t, db)
		var handled atomic.Int64
		done := make(chan struct{})
		start := time.Now()
		r := consume(t, q, func(context.Context, *Message) error {
			if handled.Add(1) == int64(n) {
				close(done)
			}
			return nil
		}, Workers(64))
		// A million messages take minutes on one core: the test waits as
		// long as messages are handled, and fails once none was for a
		// minute.
		for last, lastAt := int64(0), time.Now(); ; {
			select {
			case <-done:
			case <-time.After(time.Second):
				if h := handled.Load(); h != last {
					last, lastAt = h, time.Now()
				} else if time.Since(lastAt) > time.Minute {
					t.Fatalf("%d of %d handled in %v, none in the last minute", h, n, time.Since(start).Round(time.Second))
				}
				continue
			}
			break
		}
		t.Logf("%d handled in %v", n, time.Since(start).Round(time.Millisecond))
		if err := r.stop(t, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		if left := count(t, db, `SELECT count(*) FROM `+view(defaultTable)); left != 0 {
			t.Fatalf("%d rows left", left)
		}
		checkpoint(t, db)
		return peak, pages(t, db)
	}
	var peaks, afters [3]int
	for i := range 3 {
		peaks[i], afters[i] = burst()
	}
	t.Logf("pages with each burst of %d waiting: %v, once handled: %v", n, peaks, afters)
	for i := range 3 {
		if afters[i] < peaks[i] {
			t.Errorf("burst %d: the file shrank from %d pages to %d once handled, want it kept for the next", i+1, peaks[i], afters[i])
		}
	}
	if limit := peaks[0] + peaks[0]/50 + 8; peaks[1] > limit || peaks[2] > limit || afters[2] > limit {
		t.Errorf("the file grew from %d pages to %d and %d, want the pages used again", peaks[0], peaks[1], peaks[2])
	}
}

// sample runs f each every until stop is called or the test ends, also when
// it ends with Fatal. stop may be called more than once.
func sample(t *testing.T, every time.Duration, f func()) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			f()
			select {
			case <-quit:
				return
			case <-time.After(every):
			}
		}
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() { close(quit) })
		<-done
	}
	t.Cleanup(stop)
	return stop
}

// point is what a test of a steady state saw at a time: how many messages
// came by then (published, or for one test died), and how many rows of
// its kind there were.
type point struct {
	at   time.Time
	came int64
	rows int
}

// steady checks, at each point after warm, that the rows are no more than
// the messages that came within window before it, plus slack: the rows
// stay at what that window brings, however long the test runs. It gives
// the time of the first point that fails, or the zero time. The window of
// a point is longer by the stalls of starved within it, times the process
// could not run, in order, none overlapping (nil: none).
func steady(t *testing.T, what string, points []point, warm time.Time, window time.Duration, slack int, starved []stallRec) time.Time {
	t.Helper()
	checked := 0
	for i, p := range points {
		if p.at.Before(warm) {
			continue
		}
		start := windowStart(p.at, window, starved)
		// The count at the start of the window: the one of the last point
		// before it, at most the count then: what came in the window counts.
		from := int64(0)
		for _, e := range points[:i] {
			if e.at.Before(start) {
				from = e.came
			}
		}
		if limit := int(p.came-from) + slack; p.rows > limit {
			span := window.String()
			if d := p.at.Sub(start); d > window {
				span = fmt.Sprintf("%v (%v and %v the process could not run, the disk held a commit or a round did not begin)", d, window, d-window)
			}
			t.Errorf("%v in: %d %s, want at most %d, what came in the last %s and %d", p.at.Sub(points[0].at), p.rows, what, limit, span, slack)
			return p.at
		}
		checked++
	}
	if checked < 10 {
		t.Fatalf("%d points checked", checked)
	}
	last := points[len(points)-1]
	t.Logf("%d came in %v, %d %s at the end", last.came, last.at.Sub(points[0].at), last.rows, what)
	return time.Time{}
}

// windowStart is when the window of window before at starts, once the
// stalls of starved within it are left out: it holds window of the time
// the process got CPU. With no stall in it, it is window before at.
func windowStart(at time.Time, window time.Duration, starved []stallRec) time.Time {
	need, cur := window, at
	for i := len(starved) - 1; i >= 0; i-- {
		s := starved[i]
		if !s.from.Before(cur) {
			continue
		}
		to := s.to
		if to.After(cur) {
			to = cur
		}
		ran := cur.Sub(to)
		if ran >= need {
			break
		}
		need -= ran
		cur = s.from
	}
	return cur.Add(-need)
}

// The window of steady is longer by the stalls within it, and only by
// them.
func TestWindowStart(t *testing.T) {
	t.Parallel()
	at := time.Unix(1000, 0)
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	stall := func(from, to int) stallRec { return stallRec{from: ms(from), to: ms(to)} }
	for _, c := range []struct {
		name    string
		starved []stallRec
		want    int // ms from at
	}{
		{"no stall", nil, -150},
		{"a stall before the window", []stallRec{stall(-400, -200)}, -150},
		{"a stall after at", []stallRec{stall(10, 50)}, -150},
		{"a stall within", []stallRec{stall(-100, -40)}, -210},
		{"a stall across the start", []stallRec{stall(-170, -120)}, -200},
		{"a stall up to at", []stallRec{stall(-180, 5)}, -330},
		{"two stalls within", []stallRec{stall(-180, -160), stall(-100, -40)}, -230},
		{"a stall that only the longer window reaches", []stallRec{stall(-240, -200), stall(-100, -40)}, -250},
		{"a stall before the longer window", []stallRec{stall(-300, -250), stall(-100, -40)}, -210},
	} {
		if got := windowStart(at, 150*time.Millisecond, c.starved); !got.Equal(ms(c.want)) {
			t.Errorf("%s: the window starts at %v, want %v", c.name, got.Sub(at), ms(c.want).Sub(at))
		}
	}
}

// A round held before it began counts from when it was due, or from when
// the round before it ended if later, and only over 10ms and after a round
// that did not fail.
func TestRoundHeld(t *testing.T) {
	t.Parallel()
	at := time.Unix(1000, 0)
	ms := func(n int) time.Time { return at.Add(time.Duration(n) * time.Millisecond) }
	round := func(due, start, end int, err error) *roundRec {
		return &roundRec{by: "consume", due: ms(due), start: ms(start), end: ms(end), err: err}
	}
	failed := errors.New("failed")
	for _, c := range []struct {
		name   string
		rounds []*roundRec
		want   [][2]int // from, to in ms from at
	}{
		{"on time", []*roundRec{round(0, 1, 5, nil), round(25, 26, 30, nil)}, nil},
		{"10ms late", []*roundRec{round(0, 10, 15, nil)}, nil},
		{"held", []*roundRec{round(0, 1, 5, nil), round(25, 225, 230, nil)}, [][2]int{{25, 225}}},
		{"due while the round before ran", []*roundRec{round(0, 1, 40, nil), round(25, 90, 95, nil)}, [][2]int{{40, 90}}},
		{"after a round that failed", []*roundRec{round(0, 1, 5, failed), round(25, 225, 230, nil)}, nil},
		{"the first", []*roundRec{round(0, 50, 55, nil)}, [][2]int{{0, 50}}},
	} {
		rt := &roundTrace{rounds: c.rounds}
		var got [][2]int
		for _, s := range rt.held() {
			got = append(got, [2]int{int(s.from.Sub(at) / time.Millisecond), int(s.to.Sub(at) / time.Millisecond)})
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: held %v, want %v", c.name, got, c.want)
		}
	}
}

// waitPoints waits at least run, and until the sampler took 20 points from
// warmUp after its first, calling each meanwhile, every 20ms: a slow
// machine takes longer, not fewer points.
func waitPoints(t *testing.T, mu *sync.Mutex, points *[]point, warmUp, run time.Duration, each func()) {
	t.Helper()
	start := time.Now()
	for {
		each()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		warm := 0
		if len(*points) > 0 {
			from := (*points)[0].at.Add(warmUp)
			for _, p := range *points {
				if !p.at.Before(from) {
					warm++
				}
			}
		}
		mu.Unlock()
		if took := time.Since(start); took >= run && warm >= 20 {
			return
		} else if took > run+time.Minute {
			t.Fatalf("%d points after the warm up in %v", warm, took)
		}
	}
}

// alive fails the test if the Consume of r returned.
func (r *running) alive(t *testing.T) {
	t.Helper()
	select {
	case <-r.ended:
		t.Fatalf("Consume returned: %v", r.err)
	default:
	}
}

// publishFor publishes from one goroutine, a message each every, until the
// test stops it or ends, giving the count so far. Message i has body i.
func publishFor(t *testing.T, q *Queue, every time.Duration, opts func(i int64) []PublishOption) (published *atomic.Int64, stop func()) {
	published = new(atomic.Int64)
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for i := int64(0); ; i++ {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			if err := q.Publish(context.Background(), fmt.Append(nil, i), opts(i)...); err != nil {
				t.Error(err)
				return
			}
			published.Add(1)
		}
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() { close(quit) })
		<-done
	}
	t.Cleanup(stop)
	return published, stop
}

// The rows kept for the keys of messages handled stay at about what
// keepKey brings: 24 hours of messages, here made 150 milliseconds. Each
// message has a key of its own and is handled at once. And a key is kept
// for that time: a message published again with the key of one handled
// less than keepKey before is not let in.
func TestKeysSteady(t *testing.T) {
	t.Parallel()
	run := time.Duration(sized(1000, 20_000)) * time.Millisecond
	keep, every := 150*time.Millisecond, 25*time.Millisecond
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.keepKey, l.every = keep, every }))
	rt := traceRounds(t, db, q)
	type done struct {
		key string
		at  time.Time // before the handler returned, so before its result
	}
	var mu sync.Mutex
	var recent []done
	again := map[string]bool{} // the bodies of messages published again that a handler got
	r := consume(t, q, func(_ context.Context, m *Message) error {
		mu.Lock()
		defer mu.Unlock()
		b := string(m.Body)
		if strings.HasPrefix(b, "again") {
			again[b] = true
			return nil
		}
		recent = append(recent, done{b, time.Now()})
		if len(recent) > 1000 {
			recent = slices.Delete(recent, 0, 500)
		}
		return nil
	}, Workers(4))
	published, stopPub := publishFor(t, q, 2*time.Millisecond, func(i int64) []PublishOption { return []PublishOption{Dedup(fmt.Sprint(i))} })
	var points []point
	stopSample := sample(t, 20*time.Millisecond, func() {
		p := point{at: time.Now(), came: published.Load()}
		p.rows = look(t, db, `SELECT count(*) FROM `+view(defaultTable))
		mu.Lock()
		points = append(points, p)
		mu.Unlock()
	})
	// Each 20ms, the key of a message handled 10ms or more before is
	// published again. When Publish returned less than keep after the
	// handler of the first, the key was kept when it ran (kept for keep
	// from its result), and the message must not be let in.
	var mustDrop []string
	tries := 0
	publishAgain := func() {
		mu.Lock()
		var d done
		for i := len(recent) - 1; i >= 0; i-- {
			if time.Since(recent[i].at) >= 10*time.Millisecond {
				d = recent[i]
				break
			}
		}
		mu.Unlock()
		if d.key == "" {
			return
		}
		tries++
		body := fmt.Sprint("again", tries)
		if err := q.Publish(t.Context(), []byte(body), Dedup(d.key)); err != nil {
			t.Fatal(err)
		}
		if time.Since(d.at) < keep {
			mustDrop = append(mustDrop, body)
		}
	}
	waitPoints(t, &mu, &points, keep+2*every, run, publishAgain)
	// Where a commit is slow, a Publish waits behind the other writes, and
	// fewer of them return within keep: it goes on until 10 did.
	for deadline := time.Now().Add(time.Minute); len(mustDrop) < 10; {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d keys published again in time", len(mustDrop), tries)
		}
		publishAgain()
		time.Sleep(20 * time.Millisecond)
	}
	stopPub()
	stopSample()
	r.alive(t)
	// A key goes once keepKey passed and then a round of cleanup, which
	// starts each every and may wait a little for the write lock. Cleanup
	// cannot run while the process cannot or the disk holds a commit:
	// the window is longer by each time that happened within it, measured
	// in this run, as for the dead messages (TestDeadCapped).
	starved := rt.starved()
	t.Logf("%d times the process could not run, the disk held a commit or a round did not begin", len(starved))
	if at := steady(t, "rows", points, points[0].at.Add(keep+2*every), keep+6*every, 50, starved); !at.IsZero() {
		rt.log(t, points, at, "rows")
	}
	for _, b := range mustDrop {
		mu.Lock()
		got := again[b]
		mu.Unlock()
		if got || count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE CAST(body AS TEXT) = ?`, b) != 0 {
			t.Fatalf("%s, published with the key of a message handled less than %v before, was let in", b, keep)
		}
	}
	t.Logf("%d keys published again in time, none let in", len(mustDrop))
}

// A queue of 64 subscriptions keeps each message once, with a small row
// for each subscription: the file grows by one body and 64 of those rows
// for a message, not 64 bodies. Publish is still one statement, and its
// time grows with the 64 rows it writes, not with the commit.
func TestManySubscriptions(t *testing.T) {
	n := sized(200, 2000)
	db := openDB(t)
	var names []string
	for i := range maxSubscriptions {
		names = append(names, fmt.Sprintf("s%02d", i))
	}
	one := newQueue(t, db, "one")
	many := newQueue(t, db, "many")
	subscribe(t, many, names...)
	body := make([]byte, 1024)
	checkpoint(t, db)
	p0 := pages(t, db)
	oneTook := timePublish(t, one, n, body)
	checkpoint(t, db)
	p1 := pages(t, db)
	manyTook := timePublish(t, many, n, body)
	checkpoint(t, db)
	p2 := pages(t, db)
	t.Logf("%d messages of 1 KiB. One subscription: Publish %v median, %v at 99%%, %d pages. 64: %v, %v, %d pages",
		n, oneTook.at(0.5), oneTook.at(0.99), p1-p0, manyTook.at(0.5), manyTook.at(0.99), p2-p1)
	// Each subscription has each message.
	rows, err := db.Query(`SELECT sub, count(*), count(DISTINCT body) FROM ` + view(defaultTable) + `
		WHERE queue = 'many' AND length(body) = 1024 GROUP BY sub ORDER BY sub`)
	if err != nil {
		t.Fatal(err)
	}
	var subs []string
	for rows.Next() {
		var sub string
		var all, distinct int
		if err := rows.Scan(&sub, &all, &distinct); err != nil {
			t.Fatal(err)
		}
		if all != n || distinct != n {
			t.Errorf("subscription %s has %d rows of %d messages, want one of each of the %d", sub, all, distinct, n)
		}
		subs = append(subs, sub)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(subs, names) {
		t.Errorf("the messages are in subscriptions %v, want %v", subs, names)
	}
	if got := count(t, db, `SELECT count(DISTINCT body) FROM `+view(defaultTable)+` WHERE queue = 'many'`); got != n {
		t.Errorf("%d messages in the queue, want %d", got, n)
	}
	if got := count(t, db, `SELECT count(*) FROM main.`+defaultTable+` WHERE queue = 'many'`); got != n {
		t.Errorf("%d bodies kept for the %d messages, want one each", got, n)
	}
	// A body of 1 KiB and 64 rows of some 50 bytes: about 4 times the pages
	// of one subscription, 64 with a body for each.
	if grew := float64(p2-p1) / float64(p1-p0); grew > 8 {
		t.Errorf("64 subscriptions took %.1f times the pages of one, want under 8: the body once", grew)
	}
	if manyTook.at(0.5) > 4*oneTook.at(0.5)+10*time.Millisecond {
		t.Errorf("Publish to 64 subscriptions took %v, to one %v", manyTook.at(0.5), oneTook.at(0.5))
	}
}

// A subscription that nobody handles does not make the table grow without
// end: its messages are dead once they waited for stale, and the dead go
// after deadFor. Here 7 days are 100 milliseconds and 30 days 300, and
// the test runs for 1.5 seconds, 105 of those days (20 seconds with
// QUEUE_STRESS). The rows of the subscription stay at what stale and
// deadFor bring, and the file stops growing. Each message of the
// subscription is seen waiting, then dead, then gone, in that order.
func TestStoppedSubscription(t *testing.T) {
	t.Parallel()
	stoppedSubscription(t, vfs.OpSync, 0)
}

// A sync of the WAL that takes 500ms, once the run is warm, holds every
// write of the database, cleanup too, while the process has CPU: the
// window is longer by it, as by a time the process could not run.
func TestStoppedSubscriptionSlowSync(t *testing.T) {
	stoppedSubscription(t, vfs.OpSync, 500*time.Millisecond)
}

// A write of the WAL that takes 500ms holds them as a slow sync does: the
// commit that makes it holds the write lock until it returns.
func TestStoppedSubscriptionSlowWrite(t *testing.T) {
	stoppedSubscription(t, vfs.OpWrite, 500*time.Millisecond)
}

// stoppedSubscription runs the test with the first slowOp of the WAL, once
// the run is warm, taking slow, unless slow is 0.
func stoppedSubscription(t *testing.T, slowOp vfs.Op, slow time.Duration) {
	run := time.Duration(sized(1500, 20_000)) * time.Millisecond
	stale, deadFor, every := 100*time.Millisecond, 300*time.Millisecond, 25*time.Millisecond
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) {
		l.stale, l.deadFor, l.every = stale, deadFor, every
	}))
	subscribe(t, q, "live", "stopped")
	for _, s := range []string{
		`CREATE TABLE counts (name TEXT PRIMARY KEY, n INTEGER NOT NULL) STRICT`,
		`INSERT INTO counts VALUES ('probe', 0)`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	commit := commitTime(t, db)
	rt := traceRounds(t, db, q)
	r := consume(t, subOf(t, q, "live"), func(context.Context, *Message) error { return nil })
	published, stopPub := publishFor(t, q, 2*time.Millisecond, func(int64) []PublishOption { return nil })
	const gone = -1
	type trace struct {
		first  time.Time
		states []int // as seen, each once: 0 waiting, 3 dead, gone
	}
	var mu sync.Mutex
	var points []point
	var sizes []int
	traces := map[string]*trace{}
	stopSample := sample(t, 20*time.Millisecond, func() {
		p := point{at: time.Now(), came: published.Load()}
		now := map[string]int{}
		rows, err := db.Query(`SELECT CAST(body AS TEXT), state FROM ` + view(defaultTable) + ` WHERE sub = 'stopped'`)
		if err != nil {
			t.Error(err)
			return
		}
		for rows.Next() {
			var b string
			var s int
			if err := rows.Scan(&b, &s); err != nil {
				t.Error(err)
			}
			now[b] = s
		}
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
		p.rows = look(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'stopped'`)
		size := look(t, db, `PRAGMA page_count`)
		mu.Lock()
		defer mu.Unlock()
		points = append(points, p)
		sizes = append(sizes, size)
		for b, s := range now {
			tr := traces[b]
			if tr == nil {
				tr = &trace{first: p.at}
				traces[b] = tr
			}
			if n := len(tr.states); n == 0 || tr.states[n-1] != s {
				tr.states = append(tr.states, s)
			}
		}
		for b, tr := range traces {
			if _, ok := now[b]; !ok && tr.states[len(tr.states)-1] != gone {
				tr.states = append(tr.states, gone)
			}
		}
	})
	warmUp := stale + deadFor + 2*every
	if slow > 0 {
		var path string
		if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
			t.Fatal(err)
		}
		var armed, fired atomic.Bool
		vfs.SetFault(func(p string, op vfs.Op) int {
			if op == slowOp && strings.HasSuffix(p, "-wal") && strings.Contains(p, filepath.Base(filepath.Dir(path))) && armed.Load() && fired.CompareAndSwap(false, true) {
				time.Sleep(slow)
			}
			return vfs.OK
		})
		t.Cleanup(func() { vfs.SetFault(nil) })
		time.AfterFunc(warmUp+stale, func() { armed.Store(true) })
	}
	waitPoints(t, &mu, &points, warmUp, run, func() {})
	// Where a commit is slow, fewer messages come in the run: enough of
	// them for the check of their states.
	eventually(t, time.Minute, "40 messages published", func() bool { return published.Load() >= 40 })
	stopPub()
	mu.Lock()
	inRun := len(points) // the points of the run, for the checks of rows and pages
	mu.Unlock()
	// The slower of a commit before the run and one after it, while cleanup
	// and the consumer still run. Not within the run: its writes would wait
	// for the write lock with those of cleanup.
	commit = max(commit, commitTime(t, db))
	// Each message of the subscription goes in the end: the sampler goes
	// on until it saw each go. A message dies and goes at a round of
	// cleanup after stale and deadFor. Where a commit is slow, a round
	// waits for the write lock behind the other writes, statement by
	// statement, and a message can go half a second late or more.
	eventually(t, time.Minute, "each message of the stopped subscription gone", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, tr := range traces {
			if tr.states[len(tr.states)-1] != gone {
				return false
			}
		}
		return true
	})
	stopSample()
	r.alive(t)
	points, sizes = points[:inRun], sizes[:inRun]
	warm := points[0].at.Add(warmUp)
	// Cleanup cannot run while the process cannot: the window is longer by
	// each time that happened within it, measured in this run.
	// A failure says how long a commit took, before the run and in it, and
	// what each round of cleanup did.
	starved := rt.starved()
	t.Logf("a commit takes %v, and %d times the process could not run, the disk held a commit or a round did not begin", commit, len(starved))
	if at := steady(t, "rows of the stopped subscription", points, warm, stale+deadFor+6*every, 50, starved); !at.IsZero() {
		rt.log(t, points, at, "rows of the stopped subscription")
	}
	// The messages first seen after the first point: seen from their start.
	rank := map[int]int{stateWaiting: 0, stateDead: 1, gone: 2}
	var eligible, whole int
	for b, tr := range traces {
		if !tr.first.After(points[0].at) {
			continue
		}
		eligible++
		for i, s := range tr.states {
			r, ok := rank[s]
			if !ok || i > 0 && r <= rank[tr.states[i-1]] || i == len(tr.states)-1 && s != gone {
				t.Fatalf("message %s of the stopped subscription was seen in states %v, want waiting (0), then dead (3), then gone (%d)", b, tr.states, gone)
			}
		}
		if len(tr.states) == 3 {
			whole++
		}
	}
	t.Logf("%d messages seen from their start to their end, %d of them waiting, then dead, then gone", eligible, whole)
	if eligible < 20 || whole < eligible/2 {
		t.Fatalf("%d messages seen from their start to their end, %d of them waiting, then dead, then gone: want 20 or more, and half of them", eligible, whole)
	}
	// The pages at the end of the warm up, and the most after.
	var atWarm, most int
	for i, p := range points {
		if p.at.Before(warm.Add(stale + deadFor)) {
			atWarm = sizes[i]
		} else {
			most = max(most, sizes[i])
		}
	}
	t.Logf("pages: %d once warm, %d at most after", atWarm, most)
	if most > atWarm+atWarm/5+16 {
		t.Errorf("the file grew from %d pages to %d", atWarm, most)
	}
}

// A handler that always fails, while messages keep coming, leaves at most
// maxDead dead messages, and those that died since the last round of
// cleanup: 200 here, with a round each 25ms, and the 10,000 of the docs
// with QUEUE_STRESS.
func TestDeadCapped(t *testing.T) {
	t.Parallel()
	deadCapped(t, false)
}

// A round that took the cleaner and then did not run for a while, once
// the run is warm, holds cleanup while the process runs and the disk is
// fast. On CI a round of the Consume began 199ms after it was due so, and
// traces of a starved process show why: its timer fired late, and the
// collector parked it as it allocated in claim, until marking got a CPU.
// The window is longer by the time from when the round was due to when it
// began, as by a time the process could not run (held).
func TestDeadCappedRoundHeld(t *testing.T) {
	t.Parallel()
	deadCapped(t, true)
}

// deadCapped runs the test, holding one round between its claim and its
// begin, once the run is warm, if hold.
func deadCapped(t *testing.T, hold bool) {
	maxDead, every := 200, 25*time.Millisecond
	if stress() {
		maxDead = defaultLimits().maxDead
	}
	n := 4 * maxDead
	// The messages come over 20 rounds.
	pause := 20 * every / time.Duration(n/10)
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.maxDead, l.every = maxDead, every }))
	for _, s := range []string{
		`CREATE TABLE counts (name TEXT PRIMARY KEY, n INTEGER NOT NULL) STRICT`,
		`INSERT INTO counts VALUES ('probe', 0)`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	commit := commitTime(t, db)
	rt := traceRounds(t, db, q)
	// armed: the next round, once a quarter of the messages came, is held
	// after it took the cleaner and before it begins.
	var armed, fired atomic.Bool
	if hold {
		// Twice the window as a commit makes it before the run (below):
		// far more messages die in the hold than in the window.
		held := 2 * max(6*every, every+12*commit)
		begin := q.hook.begin
		q.hook.begin = func(by string) {
			if armed.Load() && fired.CompareAndSwap(false, true) {
				time.Sleep(held)
			}
			begin(by)
		}
		defer func() {
			if !fired.Load() {
				t.Fatal("no round was held")
			}
		}()
	}
	consume(t, q, func(context.Context, *Message) error { return errors.New("always fails") }, MaxAttempts(1), Workers(8))
	dead := func() int {
		return look(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE dead_at IS NOT NULL`)
	}
	var mu sync.Mutex
	var points []point
	// Each message dies: those that died by now are those published and
	// no longer waiting or held. pubMu keeps a commit, and its count, from
	// falling between the count of those published and the read of the
	// table, and the one read sees the messages alive and the dead at the
	// same time.
	var pubMu sync.Mutex
	published := 0
	var commits timings
	stopSample := sample(t, 20*time.Millisecond, func() {
		p := point{at: time.Now()}
		var alive int
		pubMu.Lock()
		err := db.QueryRow(`SELECT count(*) FILTER (WHERE state IN (0, 1)), count(*) FILTER (WHERE dead_at IS NOT NULL) FROM `+view(defaultTable)).Scan(&alive, &p.rows)
		p.came = int64(published - alive)
		pubMu.Unlock()
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		points = append(points, p)
		mu.Unlock()
	})
	for i := range n / 10 {
		if i == n/40 {
			armed.Store(hold)
		}
		func() {
			pubMu.Lock()
			defer pubMu.Unlock()
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback() // when it fails
			for range 10 {
				if err := q.PublishTx(t.Context(), tx, []byte("m")); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			commits = append(commits, time.Since(start))
			published += 10
		}()
		time.Sleep(pause)
	}
	eventually(t, time.Minute, "every message is dead or dropped", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state IN (0, 1)`) == 0
	})
	eventually(t, 10*time.Second, fmt.Sprintf("%d dead messages are left", maxDead), func() bool { return dead() == maxDead })
	stopSample()
	// The dead messages over maxDead are those that died since a round of
	// cleanup last dropped them. One that dies just after the over
	// statement of a round waits for the rest of that round (keys), for
	// the next round, which starts up to every later, and for its
	// statements up to over (stale twice, and expired): 5 writes. Each
	// waits for the write lock behind at most one batch of the handlers'
	// writes, which commits once, and then commits: 10 commits, and 12 with
	// the reads of the round. So the window is every and 12 commits, and no
	// less than the 6 every that a fast disk needs. A commit is as long as
	// it takes in this run, on this disk and under the load of the other
	// tests: the slower of the median of 30 timed before the messages
	// come, and the median of those that publish them.
	commit = max(commit, commits.at(0.5))
	window := max(6*every, every+12*commit)
	t.Logf("a commit takes %v: a window of %v", commit, window)
	for i := range points {
		points[i].rows -= maxDead
	}
	// Cleanup cannot run while the process cannot, so the window is longer
	// by each time that happened within it, and by nothing else: the
	// heartbeat ran over 10ms late, and meanwhile the process used less
	// than a tenth of the CPU its threads could have used, or the system
	// kept its threads waiting for a CPU as long as that (starving). Each
	// such time is measured as it happens, in this run: the window does
	// not assume a slow machine. A stall while the process used the CPU,
	// for a busy loop of its own say, on cores it did not wait for, does
	// not count, and with no stall the window is as above. Nor can cleanup
	// write while the disk holds the commit or the checkpoint of another
	// connection: the window is longer by each write, sync or truncate of
	// the database that took over 10ms, measured as it happens too. And a
	// round that was due may not begin while the process runs, its own
	// goroutine held by a late timer or by the collector: the window is
	// longer by each time from when a round was due to when it began, over
	// 10ms (held).
	starved := rt.starved()
	var lost time.Duration
	for _, s := range starved {
		lost += s.to.Sub(s.from)
	}
	t.Logf("%d times the process could not run, the disk held a commit or a round did not begin, %v in all", len(starved), lost)
	if at := steady(t, "dead messages over maxDead", points, points[0].at, window, 10, starved); !at.IsZero() {
		rt.log(t, points, at, "dead over maxDead")
	}
}

// A roundTrace keeps what cleanup of a queue did, for a test to say when it
// fails: each round, who started it, when it began and ended, how many
// dead messages there were as it began, and what each statement of it
// changed, and each tick of the ticker of a Consume, with how late it came.
// And when the goroutines of the process did not run: a heartbeat due each
// millisecond that runs over 10ms late, with the CPU time the process used
// meanwhile and the time its threads waited for a CPU, which say whether
// the process could not run or used the CPU for something else.
type roundTrace struct {
	every time.Duration
	names map[string]string
	// step is how far apart readings of the clock are at least (beat).
	step time.Duration

	mu     sync.Mutex
	rounds []*roundRec
	cur    *roundRec
	// due is when the round a tick of the Consume started was due, until
	// that round begins.
	due    time.Time
	ticks  []tickRec
	stalls []stallRec
	// syncs are the writes, syncs and truncates of the files of the
	// database that took over 10ms, as a stall of the heartbeat does (for
	// a trial, the reads too).
	syncs []stallRec
	// polls are the ticks of the poller of the driver, for a trial
	// (trial.pollTicks).
	polls []queuehook.Tick
	// beating says the heartbeat runs, and beatAt is when it last ran:
	// each stall up to then is in stalls (caughtUp).
	beating bool
	beatAt  time.Time
	// beforeBeat, when a test sets it before beat, runs as each beat
	// begins, and may hold the heartbeat up there.
	beforeBeat func()
}

// A roundRec is a round of cleanup. due is when it was due to begin: the
// tick that started it, for a round of a Consume after its first, and
// else when it took the cleaner (cleaner.claim).
type roundRec struct {
	by              string
	due, start, end time.Time
	dead            int
	stmts           []string
	err             error
}

type tickRec struct {
	due, got time.Time
	started  bool
}

// A stallRec is a time the heartbeat did not run, from from to to, the CPU
// time the process used meanwhile (-1 when it could not be read),
// GOMAXPROCS then, and how long the threads of the process waited for a
// CPU in waitSpan, a span that ends at to and holds the stall (-1 when the
// system does not say: procstat.Wait). Or, with sync set, a write, sync or
// truncate of a file of the database (for a trial, a read too), named in
// sync, that took from from to to: the disk held the commit that made it,
// and every write of the database waited for it. Or, with round set, a
// round of cleanup by round that was due at from and began at to (held).
// Or, with poll set, a tick of the poller of the driver that was due at
// from and ran at to (latePolls), poll telling whether it fired.
type stallRec struct {
	from, to time.Time
	cpu      time.Duration
	procs    int
	wait     time.Duration
	waitSpan time.Duration
	sync     string
	round    string
	poll     string
}

// noCPU says whether the process got no CPU in the stall: it used less
// than a tenth of what its threads running Go code could have used.
func (s stallRec) noCPU() bool {
	return s.cpu >= 0 && 10*s.cpu < s.to.Sub(s.from)*time.Duration(s.procs)
}

// starving says whether the process could not run in the stall: it got no
// CPU, or the system kept its threads, ready to run, waiting for one: as
// long in all as the time the wait was measured over, as if one of them
// waited all along. That time holds the stall and is a little longer at
// most (beat). A process busy with work of its own, on a machine with
// cores to spare, waits for none: such a stall does not count.
func (s stallRec) starving() bool {
	if s.noCPU() {
		return true
	}
	return s.wait >= 0 && s.wait >= max(s.to.Sub(s.from), s.waitSpan)
}

// starved gives the stalls in which the process could not run (starving),
// the operations of the disk that held a commit of the database (syncs),
// the rounds of cleanup held before they began (held) and the ticks of the
// poller of the driver that ran late (latePolls), in order, none
// overlapping: two that overlap are one.
func (rt *roundTrace) starved() []stallRec {
	rt.caughtUp(time.Now())
	rt.mu.Lock()
	defer rt.mu.Unlock()
	var out []stallRec
	for _, s := range rt.stalls {
		if s.starving() {
			out = append(out, s)
		}
	}
	out = append(out, rt.syncs...)
	out = append(out, rt.held()...)
	out = append(out, rt.latePolls()...)
	slices.SortFunc(out, func(a, b stallRec) int { return a.from.Compare(b.from) })
	var merged []stallRec
	for _, s := range out {
		if n := len(merged); n > 0 && !s.from.After(merged[n-1].to) {
			if s.to.After(merged[n-1].to) {
				merged[n-1].to = s.to
			}
			continue
		}
		merged = append(merged, s)
	}
	return merged
}

// held gives the times, over 10ms, a round of cleanup was due and did not
// begin: from when it was due, or from when the round before it ended if
// that is later, to when it began. The queue waits for nothing in that
// time: it receives a tick, takes the cleaner under a mutex held only for
// that (cleaner.claim), and for a round of Publish starts a goroutine. So
// the goroutine of the round did not run, and no heartbeat shows it: the
// timer of a tick can fire late while the heartbeat runs on another
// thread, and the collector parks a goroutine that allocates, as claim
// does, until its marking gets a CPU. On CI a round of a Consume began
// 199ms after it was due while the heartbeat ran. On a Mac that starved
// the process, traces showed the timer of a tick firing 48ms late and the
// collector parking claim for 39 to 57ms. None counts after a round that
// failed: the Consume tells of its error before it waits for the next
// tick. As in a stall, a reading of the clock may be a step late. rt.mu is
// held.
func (rt *roundTrace) held() []stallRec {
	var out []stallRec
	for i, r := range rt.rounds {
		from := r.due
		if i > 0 {
			prev := rt.rounds[i-1]
			if prev.err != nil {
				continue
			}
			if prev.end.After(from) {
				from = prev.end
			}
		}
		if r.start.Sub(from) > 10*time.Millisecond+rt.step {
			out = append(out, stallRec{from: from.Add(rt.step), to: r.start, cpu: -1, round: r.by})
		}
	}
	return out
}

// latePolls gives the ticks of the poller of the driver (polls) that ran
// over 10ms after they were due, each from when it was due to when it ran.
// A commit of another process fires the signal at the first tick after it,
// so a tick that ran late kept the commit from those that wait as long:
// its timer waits for the P it is on, which a goroutine or the collector
// can keep busy while the heartbeat runs on another (golang/go#45632). A
// trace on a loaded Mac showed ticks 145ms and 223ms late. A tick that
// does not know when it was due counts for nothing. As in a stall, a
// reading of the clock may be a step late. rt.mu is held.
func (rt *roundTrace) latePolls() []stallRec {
	var out []stallRec
	for _, k := range rt.polls {
		if k.Due.IsZero() || k.Ran.Sub(k.Due) <= 10*time.Millisecond+rt.step {
			continue
		}
		poll := "found nothing new"
		if k.Fired {
			poll = "fired"
		}
		out = append(out, stallRec{from: k.Due.Add(rt.step), to: k.Ran, cpu: -1, poll: poll})
	}
	return out
}

// beat runs the heartbeat of rt until t ends: it is due each 1ms, and a
// time it did not run for more than 10ms is a stall. The clock of Go moves
// a step at a time: two readings a step apart may be a step longer apart
// than they say, or a step shorter. So a stall is more than 10ms and a
// step between two readings, and is a step shorter than they say: it is
// never longer than the time the heartbeat did not run. On windows the
// step is a tick of the system's timer, which any process may change
// while the test runs: the longest tick there is, 15.625ms.
func (rt *roundTrace) beat(t *testing.T) {
	step := 15625 * time.Microsecond
	if runtime.GOOS != "windows" {
		step = clockStep()
	}
	rt.step = step
	before := rt.beforeBeat
	rt.mu.Lock()
	rt.beating, rt.beatAt = true, time.Now()
	rt.mu.Unlock()
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		cpu := func() time.Duration {
			d, err := procstat.CPU()
			if err != nil {
				return -1
			}
			return d
		}
		wait := func() time.Duration {
			d, err := procstat.Wait()
			if err != nil {
				return -1
			}
			return d
		}
		last, lastCPU := time.Now(), cpu()
		// The wait is read each 10ms or so, not at each beat: on linux it
		// reads a file for each thread.
		waitAt, waited := last, wait()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			if before != nil {
				before()
			}
			now, used := time.Now(), cpu()
			if now.Sub(last) > 10*time.Millisecond+step {
				r := stallRec{from: last.Add(step), to: now, cpu: -1, procs: runtime.GOMAXPROCS(0)}
				if used >= 0 && lastCPU >= 0 {
					r.cpu = used - lastCPU
				}
				r.wait = -1
				if w := wait(); w >= 0 && waited >= 0 {
					r.wait, r.waitSpan = w-waited, now.Sub(waitAt)
					waitAt, waited = now, w
				}
				rt.mu.Lock()
				rt.stalls = append(rt.stalls, r)
				rt.mu.Unlock()
			} else if now.Sub(waitAt) >= 10*time.Millisecond {
				waitAt, waited = now, wait()
			}
			last, lastCPU = now, used
			rt.mu.Lock()
			rt.beatAt = now
			rt.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-stopped
		rt.mu.Lock()
		rt.beating = false
		rt.mu.Unlock()
	})
}

// caughtUp waits, while the heartbeat runs, until it ran at to or after, so
// that each stall up to to is in rt.stalls. A stall is known only once the
// heartbeat runs again: after a time the process could not run, the
// goroutine of a wait that ended in it and the heartbeat are woken at
// once, and the first may read the record before the other wrote it.
func (rt *roundTrace) caughtUp(to time.Time) {
	for {
		rt.mu.Lock()
		done := !rt.beating || !rt.beatAt.Before(to)
		rt.mu.Unlock()
		if done {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// A heartbeat that runs as due has no stall in which the process could not
// run, on windows too, where the clock of Go moves a tick of the system's
// timer at a time: a heartbeat of an idle process sees it move 15.6ms at
// once, in which the process used no CPU. Half the time of the test lets
// a real stall or two be.
func TestBeatSteps(t *testing.T) {
	rt := &roundTrace{}
	rt.beat(t)
	const run = 500 * time.Millisecond
	time.Sleep(run)
	var lost time.Duration
	for _, s := range rt.starved() {
		lost += s.to.Sub(s.from)
	}
	if lost > run/2 {
		t.Errorf("the process could not run for %v of %v, by %d stalls of the heartbeat", lost, run, len(rt.starved()))
	}
}

// A stall is time the process could not run when it got no CPU, or when
// the system kept its threads waiting for one at least as long as the
// stall: as on a runner with 4 cores shared with the tests of 3 other
// packages, where the heartbeat stalled 86ms while the process used 52ms
// of CPU, more than a tenth of what 4 threads could have used.
func TestStallStarving(t *testing.T) {
	t.Parallel()
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	at := time.Now()
	stall := func(d, cpu, wait time.Duration) stallRec {
		return stallRec{from: at, to: at.Add(d), cpu: cpu, procs: 4, wait: wait}
	}
	spanned := func(s stallRec, span time.Duration) stallRec {
		s.waitSpan = span
		return s
	}
	for _, c := range []struct {
		name string
		s    stallRec
		want bool
	}{
		{"no CPU, the wait unknown", stall(ms(86), ms(1), -1), true},
		{"no CPU, no wait", stall(ms(86), ms(1), 0), true},
		{"CPU, the wait unknown", stall(ms(86), ms(52), -1), false},
		{"CPU, a short wait", stall(ms(86), ms(52), ms(85)), false},
		{"CPU, a wait as long as the stall", stall(ms(86), ms(52), ms(86)), true},
		{"CPU, a longer wait", stall(ms(86), ms(52), ms(300)), true},
		{"the CPU unknown, a long wait", stall(ms(86), -1, ms(300)), true},
		{"a wait as long as the stall, read over more", spanned(stall(ms(86), ms(52), ms(90)), ms(96)), false},
		{"a wait as long as the time read over", spanned(stall(ms(86), ms(52), ms(96)), ms(96)), true},
	} {
		if got := c.s.starving(); got != c.want {
			t.Errorf("%s: starving() = %v, want %v", c.name, got, c.want)
		}
	}
}

// The time the threads of the process waited for a CPU can be read where
// the system says it: on darwin and linux.
func TestProcessWait(t *testing.T) {
	t.Parallel()
	d, err := procstat.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if d < 0 && runtime.GOOS != "windows" {
		t.Fatalf("no wait read on %s", runtime.GOOS)
	}
	t.Logf("the threads waited %v for a CPU so far", d)
}

// traceRounds has the cleanup of q told to a roundTrace, and runs its
// heartbeat until t ends. It counts the dead messages as each round
// begins, on db.
func traceRounds(t *testing.T, db *sql.DB, q *Queue) *roundTrace {
	s := q.cleanSQL()
	rt := &roundTrace{every: q.lim.every, names: map[string]string{
		s.stale: "stale", s.expired: "expired", s.over: "over", s.keys: "keys",
	}}
	rt.beat(t)
	var path string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	// A write, sync or truncate of a file of the database is made by the
	// connection that holds the write lock: a commit, or the checkpoint
	// the driver runs as it gives the lock back. One the disk holds over
	// 10ms holds every write of the database. A read is not counted: the
	// readers make them too, holding no lock.
	ops := map[vfs.Op]string{vfs.OpWrite: "write", vfs.OpSync: "sync", vfs.OpTruncate: "truncate"}
	watchIO(t, filepath.Dir(path), func(file string, op vfs.Op, start time.Time, took time.Duration) {
		name, ok := ops[op]
		if !ok || took <= 10*time.Millisecond {
			return
		}
		rt.mu.Lock()
		rt.syncs = append(rt.syncs, stallRec{from: start, to: start.Add(took), cpu: -1, sync: filepath.Base(file) + " " + name})
		rt.mu.Unlock()
	})
	// New may have started a round, if every passed within it: it reads
	// the hook.
	q.cl.wait()
	q.hook = &cleanHook{
		tick: func(due, got time.Time, started bool) {
			rt.mu.Lock()
			rt.ticks = append(rt.ticks, tickRec{due, got, started})
			if started {
				rt.due = due
			}
			rt.mu.Unlock()
		},
		begin: func(by string) {
			r := &roundRec{by: by, start: time.Now(), dead: -1}
			// The round took the cleaner, and none takes it again before
			// the round ends. When it took it is a time of the wall clock:
			// as one of the monotonic clock, that much before the start.
			q.cl.mu.Lock()
			claimed := q.cl.last
			q.cl.mu.Unlock()
			r.due = r.start.Add(-time.Duration(r.start.UnixNano() - claimed))
			rt.mu.Lock()
			if by == "consume" && !rt.due.IsZero() {
				r.due, rt.due = rt.due, time.Time{}
			}
			rt.mu.Unlock()
			db.QueryRow(`SELECT count(*) FROM ` + view(defaultTable) + ` WHERE dead_at IS NOT NULL`).Scan(&r.dead)
			rt.mu.Lock()
			rt.cur = r
			rt.mu.Unlock()
		},
		end: func(_ string, err error) {
			rt.mu.Lock()
			if r := rt.cur; r != nil {
				r.end, r.err = time.Now(), err
				rt.rounds = append(rt.rounds, r)
			}
			rt.cur = nil
			rt.mu.Unlock()
		},
		run: func(query string, _ time.Time, d time.Duration, rows int64) {
			name := rt.names[query]
			if name == "" {
				name = "other"
			}
			rt.mu.Lock()
			if r := rt.cur; r != nil {
				r.stmts = append(r.stmts, fmt.Sprintf("%s %v %d", name, d.Round(10*time.Microsecond), rows))
			}
			rt.mu.Unlock()
		},
	}
	return rt
}

// log logs the rounds, the ticks and the stalls, by their time from the
// first point, and the points of the last 500ms up to failed, the time of
// the point that failed, with rows, what the rows of a point count. A tick
// is due when the ticker's period says, the time it sends.
func (rt *roundTrace) log(t *testing.T, points []point, failed time.Time, rows string) {
	t.Helper()
	rt.mu.Lock()
	defer rt.mu.Unlock()
	zero := points[0].at
	type line struct {
		at   time.Time
		text string
	}
	var lines []line
	ms := func(at time.Time) string { return fmt.Sprintf("%+.1fms", float64(at.Sub(zero).Microseconds())/1000) }
	for _, r := range rt.rounds {
		text := fmt.Sprintf("round by %s, %d dead as it began, ran %v: %s", r.by, r.dead, r.end.Sub(r.start).Round(10*time.Microsecond), strings.Join(r.stmts, ", "))
		if r.err != nil {
			text += fmt.Sprintf(", failed: %v", r.err)
		}
		lines = append(lines, line{r.start, text})
	}
	var prev time.Time
	for _, k := range rt.ticks {
		text := fmt.Sprintf("tick due %s", ms(k.due))
		if !prev.IsZero() {
			text += fmt.Sprintf(", %v after the one before (every %v)", k.due.Sub(prev).Round(10*time.Microsecond), rt.every)
		}
		text += fmt.Sprintf(", received %v late", k.got.Sub(k.due).Round(10*time.Microsecond))
		if !k.started {
			text += ", started no round"
		}
		prev = k.due
		lines = append(lines, line{k.got, text})
	}
	for _, s := range rt.syncs {
		text := fmt.Sprintf("%s took %v (until %s): the disk held a commit of the database, the window is longer for it", s.sync, s.to.Sub(s.from).Round(10*time.Microsecond), ms(s.to))
		lines = append(lines, line{s.from, text})
	}
	for _, s := range rt.held() {
		text := fmt.Sprintf("a round by %s was due and did not begin for %v (until %s): its goroutine did not run, the window is longer for it", s.round, s.to.Sub(s.from).Round(10*time.Microsecond), ms(s.to))
		lines = append(lines, line{s.from, text})
	}
	for _, s := range rt.stalls {
		text := fmt.Sprintf("stall: the heartbeat, due each 1ms, did not run for %v (until %s), ", s.to.Sub(s.from).Round(10*time.Microsecond), ms(s.to))
		if s.cpu < 0 {
			text += "the CPU time of the process could not be read"
		} else {
			text += fmt.Sprintf("the process used %v of CPU meanwhile (GOMAXPROCS %d)", s.cpu.Round(10*time.Microsecond), s.procs)
		}
		if s.wait >= 0 {
			text += fmt.Sprintf(", and its threads waited %v for a CPU in %v", s.wait.Round(10*time.Microsecond), max(s.to.Sub(s.from), s.waitSpan).Round(10*time.Microsecond))
		}
		switch {
		case s.noCPU():
			text += ": no CPU, the window is longer for it"
		case s.starving():
			text += ": no CPU for its threads, the window is longer for it"
		default:
			text += ": it could run, the window is not longer for it"
		}
		lines = append(lines, line{s.from, text})
	}
	for _, p := range points {
		if !p.at.Before(failed.Add(-500*time.Millisecond)) && !p.at.After(failed) {
			lines = append(lines, line{p.at, fmt.Sprintf("point: %d came, %d %s", p.came, p.rows, rows)})
		}
	}
	slices.SortStableFunc(lines, func(a, b line) int { return a.at.Compare(b.at) })
	var b strings.Builder
	for _, l := range lines {
		fmt.Fprintf(&b, "\n%s %s", ms(l.at), l.text)
	}
	t.Logf("what cleanup did:%s", b.String())
}

// When the disk is full, Consume tries again, from 10ms apart to 50ms here,
// and does not return however long it lasts. sqlite.Stats shows the errors
// of the full disk meanwhile, OnError gets only those, and once there is
// room again the same Consume handles the message.
func TestConsumeDiskFull(t *testing.T) {
	// The VFS knows a file by the name it was opened with, links followed.
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "q.db")
	db := openPath(t, path)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	var full atomic.Bool
	var failed atomic.Int64 // writes that found the disk full
	full.Store(true)
	vfs.SetFault(func(p string, op vfs.Op) int {
		if full.Load() && op == vfs.OpWrite && strings.HasPrefix(p, path) {
			failed.Add(1)
			return vfs.Full
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	handled := make(chan string, 1)
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		handled <- string(m.Body)
		return nil
	}, rs.option(), timed(shortRetry))
	time.Sleep(time.Second)
	r.alive(t)
	// About 25 tries in a second, which make about 40 writes that fail: 3
	// is far from what a slow machine makes.
	t.Logf("%d writes found the disk full", failed.Load())
	if n := failed.Load(); n < 3 {
		t.Fatalf("%d writes found the disk full, want Consume to try again", n)
	}
	select {
	case b := <-handled:
		t.Fatalf("%s handled with the disk full", b)
	default:
	}
	if c := reportedConsume(t, path); c.Errors == 0 || c.LastError == nil || !strings.Contains(c.LastError.Error(), "full") {
		t.Fatalf("sqlite.Stats of the Consume: %+v, want it failing on a full disk", c)
	}
	full.Store(false)
	if b := recv(t, handled, "the message is handled once there is room"); b != "x" {
		t.Fatalf("handled %q", b)
	}
	eventually(t, 5*time.Second, "the message is gone", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	for _, e := range databaseErrors(t, rs) {
		if !strings.Contains(e.Err.Error(), "full") {
			t.Fatalf("OnError got %v, want the errors of a full disk", rs.errors())
		}
	}
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check: %q, %v", ok, err)
	}
}

// ioWatchers are the functions that watchIO set, by the directory of their
// database, as the path of the directory ends: one function of the VFS
// (vfs.SetIOWatch) tells them all, set while there are any.
var ioWatchers struct {
	sync.RWMutex
	m map[string]func(file string, op vfs.Op, start time.Time, took time.Duration)
}

// watchIO has f told of each read, write, sync and truncate of a file in dir
// until t ends: its name, the operation, when it began and how long it took.
func watchIO(t *testing.T, dir string, f func(file string, op vfs.Op, start time.Time, took time.Duration)) {
	key := string(filepath.Separator) + filepath.Join(filepath.Base(filepath.Dir(dir)), filepath.Base(dir)) + string(filepath.Separator)
	ioWatchers.Lock()
	if ioWatchers.m == nil {
		ioWatchers.m = map[string]func(string, vfs.Op, time.Time, time.Duration){}
		vfs.SetIOWatch(func(file string, op vfs.Op, start time.Time, took time.Duration) {
			ioWatchers.RLock()
			defer ioWatchers.RUnlock()
			for k, f := range ioWatchers.m {
				if strings.Contains(file, k) {
					f(file, op, start, took)
				}
			}
		}, nil)
	}
	ioWatchers.m[key] = f
	ioWatchers.Unlock()
	t.Cleanup(func() {
		ioWatchers.Lock()
		delete(ioWatchers.m, key)
		if len(ioWatchers.m) == 0 {
			vfs.SetIOWatch(nil, nil)
			ioWatchers.m = nil
		}
		ioWatchers.Unlock()
	})
}
