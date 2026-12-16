// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// dirSize is the size of the files in the staging folder dir that
// StagingLimit bounds: all but those kept after their upload for the merges
// (capture.KeptName), which went up already and stay by a rule of their own.
func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), capture.KeptName("")) {
			continue
		}
		if info, err := e.Info(); err == nil {
			n += info.Size()
		}
	}
	return n
}

// While the store is down under writes, the writes take as long as before
// (not counting the time the race detector holds every thread, nor the
// reads, writes and syncs of the database and its WAL over 5ms),
// the WAL and the staging folder stay bounded, requests back off, and once
// the store is back the replica restores to the database.
func TestOutage(t *testing.T) {
	cfg := testConfig(t)
	cfg, cnt := countingStore(t, cfg)
	cfg.SyncInterval = 20 * time.Millisecond
	cfg.StagingLimit = 2 << 20
	cfg.checkpointFrames = 1000
	// What held the commits, for their bound and its failure: the stalls of
	// the process, resets of the race detector among them, the calls on the
	// files of the database and the staging over 5ms, the pauses of the
	// collector and the requests to the store over 20ms.
	var rec testrecord.Record
	rec.Beat(t)
	began := time.Now()
	if cfg.api == nil {
		api, _, err := cfg.store().open()
		if err != nil {
			t.Fatal(err)
		}
		cfg.api = api
	}
	cfg.api = timedStore{cfg.api, &rec}
	var stops atomic.Int64
	cfg.OnError = func(err error) {
		if errors.Is(err, ErrStagingFull) {
			stops.Add(1)
		}
		t.Logf("replica: %v", err)
	}
	name := filepath.Join(t.TempDir(), "x.db")
	rec.IO(t, filepath.Dir(name))
	// The calls of the capturer on the files are its own, not SQLite's:
	// they stay in the time of a commit.
	capture.SetIOWatch(rec.IOWatchAs(filepath.Dir(name), "the capturer's "))
	t.Cleanup(func() { capture.SetIOWatch(nil, nil) })
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")

	// Writers, each commit timed, in phases.
	var mu sync.Mutex
	phase := 0
	type commit struct {
		start time.Time
		d     time.Duration
	}
	took := map[int][]commit{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var once sync.Once
	stopWriters := func() {
		once.Do(func() { close(stop) })
		wg.Wait()
	}
	defer stopWriters()
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				if _, err := db.Exec("INSERT INTO t VALUES (randomblob(2000))"); err != nil {
					t.Error(err)
					return
				}
				d := time.Since(start)
				mu.Lock()
				took[phase] = append(took[phase], commit{start, d})
				mu.Unlock()
				time.Sleep(500 * time.Microsecond)
			}
		})
	}
	setPhase := func(p int) {
		mu.Lock()
		phase = p
		mu.Unlock()
	}
	// The WAL holds about CheckpointFrames (1000) frames, and what is
	// written until the next checkpoint, which takes longer under -race.
	// Without checkpoints, the outage alone writes more than this.
	walBound := int64(4000 * (4096 + 24))
	// Once the store is back, the full copy that follows what was staged
	// stays staged too, until the next change: one more database.
	check := func(when string, copies int64) {
		var db int64
		if st, err := os.Stat(name); err == nil {
			db = st.Size()
		}
		if s := r.Status(); s.Pending > cfg.StagingLimit+walBound {
			t.Fatalf("%s: %d bytes pending, the limit is %d", when, s.Pending, cfg.StagingLimit)
		}
		if n := dirSize(t, capture.StageDir(name)); n > cfg.StagingLimit+walBound+copies*db {
			t.Fatalf("%s: %d bytes staged, the limit is %d", when, n, cfg.StagingLimit)
		}
		if st, err := os.Stat(name + "-wal"); err == nil && st.Size() > walBound {
			t.Fatalf("%s: the WAL has %d bytes", when, st.Size())
		}
	}

	time.Sleep(time.Second)
	if n := stops.Load(); n != 0 {
		t.Fatalf("staging stopped %d times with the store up", n)
	}
	setPhase(1)
	down := time.Now()
	before := cnt.n.Load()
	cnt.down.Store(1)
	for i := range 30 {
		if i == 15 {
			cnt.down.Store(2)
		}
		time.Sleep(100 * time.Millisecond)
		check("down", 0)
	}
	requests := cnt.n.Load() - before
	// The store stays down until staging stopped: a machine that commits
	// slowly, as under -race beside other tests, stages less than
	// StagingLimit in 3s. The commits of that time, phase 3, are not
	// timed against those of the store up: the load of such a machine
	// changes over a time that long.
	setPhase(3)
	for end := time.Now().Add(time.Minute); stops.Load() == 0 && time.Now().Before(end); {
		time.Sleep(100 * time.Millisecond)
		check("down", 0)
	}
	cnt.down.Store(0)
	setPhase(2)
	time.Sleep(time.Second)
	stopWriters()
	if t.Failed() {
		return
	}
	// The retries back off: a second, two, four. In 3s that is the first
	// try that fails and those 1s and 3s after it. Each is one PUT and the
	// HEAD that asks whether it landed, which the client of S3 sends once.
	// Go's HTTP transport sends a HEAD again by itself when the connection
	// it reused closes, as the store that answers nothing does in its
	// second half (1.5s on), and at most one of the 3 tries falls in it:
	// 2+2+3. One more is a request under way as the store went down, the
	// check read of the last PUT that went through.
	if requests > 8 {
		t.Fatalf("%d requests in 3s of a store that is down", requests)
	}
	if stops.Load() == 0 {
		s := r.Status()
		t.Fatalf("staging never stopped at the limit: %d commits in the first 3s of the outage and %d after, %d before it, %d bytes pending, %d bytes in the staging folder", len(took[1]), len(took[3]), len(took[0]), s.Pending, dirSize(t, capture.StageDir(name)))
	}
	// A commit is timed without the time the race detector held the process
	// as it reset its memory (testrecord.Beat), which holds every writer. It
	// does so after a number of synchronizing events of the process, so the
	// 3s of the outage, three times as long as the 1s before it and with more
	// commits, get more of them. Without the race detector, there are none.
	// Nor the reads, writes and syncs over 5ms that SQLite makes of the
	// database and its WAL, as a commit or a checkpoint does with the store
	// up or down: how long one takes is the disk's. A sync waits for the
	// disk (the slowest commits of a run on linux/arm64 each waited for one
	// of 11ms to 16ms, and nothing else over 5ms). A read or a write of a
	// page that is in memory waits for the journal of the file system: on
	// ext4 under relatime, the read of page 1 as a write transaction begins
	// updates the access time of the WAL, which its writes keep older than
	// the time it was changed, and that update waits until the journal
	// commit that holds the inode has written it, a commit that any fsync on
	// the file system starts and that lasts as long as that fsync (kernel
	// stacks on linux/amd64 showed such reads in touch_atime, waiting in
	// do_get_write_access, for up to 273ms). O_NOATIME only moves the wait to
	// the write that follows, which updates the time the WAL was changed.
	// The staging writes as much with the store down as up, and its own
	// calls over 5ms stay in the time of a commit, as do the waits for its
	// locks. The record of a commit past the bound still says what was taken
	// out, and the log says how many of each there were in each phase.
	base := filepath.Base(name)
	bare := func(c commit) time.Duration {
		return c.d - rec.ResetOrDiskDuring(c.start, c.start.Add(c.d), base, base+"-wal")
	}
	// taken is what bare takes out of the commits of phase p: how many
	// commits it changes, and the events it takes in the time they ran.
	taken := func(p int) string {
		cs := took[p]
		if len(cs) == 0 {
			return "nothing"
		}
		from, to, n := cs[0].start, cs[0].start, 0
		for _, c := range cs {
			if c.start.Before(from) {
				from = c.start
			}
			if end := c.start.Add(c.d); end.After(to) {
				to = end
			}
			if bare(c) < c.d {
				n++
			}
		}
		return fmt.Sprintf("%d commits, %v", n, rec.ResetOrDiskCounts(from, to, base, base+"-wal"))
	}
	whole := func(c commit) time.Duration { return c.d }
	p99 := func(p int, of func(commit) time.Duration) time.Duration {
		d := make([]time.Duration, len(took[p]))
		for i, c := range took[p] {
			d[i] = of(c)
		}
		slices.Sort(d)
		return d[len(d)*99/100]
	}
	t.Logf("p99 of a commit: %v up (%d), %v in the first 3s down (%d), %v back (%d); %d requests in those 3s, %d commits down after them until staging stopped; without the resets of the race detector and the reads, writes and syncs of the database over 5ms: %v up (taken out of %s), %v down (taken out of %s)",
		p99(0, whole), len(took[0]), p99(1, whole), len(took[1]), p99(2, whole), len(took[2]), requests, len(took[3]), p99(0, bare), taken(0), p99(1, bare), taken(1))
	if bound := 3*p99(0, bare) + 5*time.Millisecond; p99(1, bare) > bound {
		rec.Pauses(began)
		slow := slices.Clone(took[1])
		slices.SortFunc(slow, func(a, b commit) int { return cmp.Compare(bare(b), bare(a)) })
		var b strings.Builder
		for _, c := range slow[:min(len(slow), 8)] {
			fmt.Fprintf(&b, "\na commit %s into the outage took %s, %s without resets and calls of the database, during which:\n%s",
				testrecord.MS(c.start.Sub(down)), testrecord.MS(c.d), testrecord.MS(bare(c)), rec.During(c.start, c.start.Add(c.d)))
		}
		t.Fatalf("p99 of a commit without the resets of the race detector and the reads, writes and syncs of the database over 5ms: %v with the store down (taken out of %s), %v up (taken out of %s), over %v. The slowest down:%s", p99(1, bare), taken(1), p99(0, bare), taken(0), bound, b.String())
	}
	// Back: a Sync uploads what was staged, then the full copy that follows
	// it, while the uploads in the background still wait to try again.
	if err := r.Sync(context.Background()); err != nil {
		t.Fatalf("Sync with the store back: %v", err)
	}
	if s := r.Status(); s.Uploaded != s.Staged || s.Pending != 0 {
		t.Fatalf("not caught up: %+v", s)
	}
	// What counted stays staged until a head names it, as the next merge
	// into L1 writes one: write it now.
	writeHeadNow(t, r)
	check("back", 1)
	out, txid := restoreTo(t, cfg, restoreAt{})
	if txid != r.Status().Uploaded || dump(t, out) != dump(t, name) {
		t.Fatal("the replica does not restore the database")
	}
}

// A Sync while staging is stopped uploads what is staged and goes on: it
// does not wait for the uploads in the background to try again.
func TestSyncStopped(t *testing.T) {
	cfg := testConfig(t)
	cfg, cnt := countingStore(t, cfg)
	cfg.StagingLimit = 1
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	syncNow(t, r)
	cnt.down.Store(1)
	run(t, db, "INSERT INTO t VALUES (1)")
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync with the store down")
	}
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := r.c.Sync(context.Background()); !errors.Is(err, capture.ErrStagingFull) {
		t.Fatalf("staging past the limit: %v, want ErrStagingFull", err)
	}
	cnt.down.Store(0)
	syncNow(t, r)
	if s := r.Status(); s.Uploaded != s.Staged || s.Pending != 0 {
		t.Fatalf("not caught up: %+v", s)
	}
	sameAs(t, cfg, name)
}

// TestSoak runs for the time REPLICA_SOAK says (such as 10m), and is
// skipped without it: writers, a store that goes down and comes back at
// random and a small staging limit. Staging and the WAL stay bounded
// throughout, and at the end every point the replica still has restores
// to the database as it was.
func TestSoak(t *testing.T) {
	d, err := time.ParseDuration(os.Getenv("REPLICA_SOAK"))
	if err != nil {
		t.Skip("REPLICA_SOAK is not a duration")
	}
	cfg := testConfig(t)
	cfg, cnt := countingStore(t, cfg)
	cfg.SyncInterval = 50 * time.Millisecond
	cfg.StagingLimit = 8 << 20
	cfg.checkpointFrames = 1000
	cfg.Retention = 20 * time.Second
	cfg.schedule = func(s *schedule) {
		s.l1, s.l2 = time.Second, 5*time.Second
		s.l0Keep, s.l1Keep = 2*time.Second, 8*time.Second
		s.snapshots = 10 * time.Second
		s.grace, s.sweep = time.Second, 5*time.Second
	}
	var stops, copies atomic.Int64
	cfg.OnError = func(err error) {
		switch {
		case errors.Is(err, capture.ErrFullCopy):
			copies.Add(1)
		case errors.Is(err, ErrStagingFull):
			stops.Add(1)
		}
	}
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	db.SetMaxOpenConns(8)
	run(t, db, "CREATE TABLE t(x)")

	var stop atomic.Bool
	var wg sync.WaitGroup
	var pause sync.RWMutex // held to write, taken alone to record a point
	for w := range 4 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 1))
			for !stop.Load() {
				pause.RLock()
				k := rng.IntN(5000)
				var q string
				switch rng.IntN(10) {
				case 0:
					q = fmt.Sprintf("DELETE FROM t WHERE rowid BETWEEN %d AND %d", k, k+20)
				case 1, 2:
					q = fmt.Sprintf("UPDATE t SET x = randomblob(%d) WHERE rowid %% 97 = %d", rng.IntN(800), k%97)
				default:
					q = fmt.Sprintf("INSERT OR REPLACE INTO t(rowid, x) VALUES (%d, randomblob(%d))", k, rng.IntN(3000))
				}
				_, err := db.Exec(q)
				pause.RUnlock()
				if err != nil {
					t.Error(err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()

	// The WAL starts over about every CheckpointFrames frames, but while the
	// replicator reads the database for a full copy or a snapshot it grows by
	// what is written meanwhile, more on a slow machine. Past _wal_limit (64
	// MiB by default) the checkpoint waits for the readers. Without
	// checkpoints, as when they stopped with the store down, the writers
	// pass it within seconds.
	walBound := int64(64 << 20)
	points := map[uint64]string{}
	rng := rand.New(rand.NewPCG(7, 7))
	for start := time.Now(); time.Since(start) < d && !t.Failed(); {
		// The store goes down a quarter of the time, for up to 2 seconds.
		if rng.IntN(4) == 0 {
			cnt.down.Store(int32(1 + rng.IntN(2)))
		} else {
			cnt.down.Store(0)
		}
		end := time.Now().Add(time.Duration(rng.IntN(2000)) * time.Millisecond)
		for time.Now().Before(end) {
			time.Sleep(100 * time.Millisecond)
			if n := r.Status().Pending; n > cfg.StagingLimit+walBound {
				t.Fatalf("%d bytes pending, the limit is %d", n, cfg.StagingLimit)
			}
			if st, err := os.Stat(name + "-wal"); err == nil && st.Size() > walBound {
				t.Fatalf("the WAL has %d bytes", st.Size())
			}
		}
		// A point: the database at a staged TXID.
		func() {
			pause.Lock()
			defer pause.Unlock()
			if err := r.c.Sync(context.Background()); err == nil {
				points[r.c.Durable()] = dump(t, name)
			}
		}()
	}
	cnt.down.Store(0)
	stop.Store(true)
	wg.Wait()
	if t.Failed() {
		return
	}
	deadline := time.Now().Add(time.Minute)
	for {
		err := r.Sync(context.Background())
		if s := r.Status(); err == nil && s.Uploaded == s.Staged && s.Pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not caught up: %+v %v", r.Status(), err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	points[r.c.Durable()] = dump(t, name)
	// The work on the replica waits while the points restore: it takes off
	// the lists the files that end at a point once later files hold it.
	r.busy <- struct{}{}
	held := true
	release := func() {
		if held {
			held = false
			<-r.busy
		}
	}
	defer release()
	v := meta(t, cfg)
	checked := 0
	for txid, want := range points {
		if _, err := v.Plan(txid); err != nil {
			continue
		}
		out, got := restoreTo(t, cfg, restoreAt{TXID: uint64(txid)})
		if got != uint64(txid) || dump(t, out) != want {
			t.Fatalf("the restore of TXID %d", txid)
		}
		checked++
	}
	release()
	t.Logf("%d points, %d restored, %d requests, %d stops at the limit, %d full copies, files by level %v",
		len(points), checked, cnt.n.Load(), stops.Load(), copies.Load(), levels(v))
	if checked == 0 {
		t.Fatal("no point restored")
	}
}

// Close uploads what was committed while staging was stopped at the limit,
// once the store is back: what is staged goes up first, then a full copy.
func TestCloseStagingStopped(t *testing.T) {
	cfg, _, r, name := stopStaging(t, testConfig(t))
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// When Close cannot upload what is staged before the capturer closes, what
// was committed while staging was stopped is not staged: Close says so, and
// the next New stages it as a full copy.
func TestCloseStagingStoppedFails(t *testing.T) {
	cfg, cnt, r, name := stopStaging(t, testConfig(t))
	// The first PUT of Close fails, and the HEAD that would tell whether
	// it landed: each is sent once.
	cnt.fail.Store(2)
	if err := r.Close(); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Close: %v, want ErrStagingFull", err)
	}
	r = newReplica(t, name, cfg)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// Staging stopped at the limit with the staged files kept, and a database
// moved over the name while the program was stopped: it follows the replica
// as a full copy after its end, and nothing staged from the old file is
// uploaded.
func TestStartReplacedFileStagingStopped(t *testing.T) {
	cfg, cnt, r, name := stopStaging(t, testConfig(t))
	// The first PUT of Close fails, and the HEAD after it.
	cnt.fail.Store(2)
	if err := r.Close(); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Close: %v, want ErrStagingFull", err)
	}
	before := head(t, cfg)

	other := filepath.Join(t.TempDir(), "other.db")
	setUp(t, other, "INSERT INTO t VALUES (99)")
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := os.Remove(name + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if err := os.Rename(other, name); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, cfg)
	if r.c.FullCopies() != 1 {
		t.Fatalf("%d full copies, want 1", r.c.FullCopies())
	}
	syncNow(t, r)
	if got := r.Status().Uploaded; got != before.End.TXID+1 {
		t.Fatalf("the replica went from TXID %d to %d, want the full copy right after", before.End.TXID, got)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// stopStaging gives a replicator whose staging stopped at the limit while
// the store was down, with a row committed since, the store back up and the
// database closed.
func stopStaging(t *testing.T, cfg config) (config, *counter, *testReplica, string) {
	t.Helper()
	cfg, cnt := countingStore(t, cfg)
	cfg.StagingLimit = 1
	cfg.manual = true // only Sync and Close upload
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	syncNow(t, r)
	cnt.down.Store(1)
	run(t, db, "INSERT INTO t VALUES (1)")
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync with the store down")
	}
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := r.c.Sync(context.Background()); !errors.Is(err, capture.ErrStagingFull) {
		t.Fatalf("staging past the limit: %v, want ErrStagingFull", err)
	}
	cnt.down.Store(0)
	db.Close()
	return cfg, cnt, r, name
}
