// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// fakeClock is the clock of the writer in a test that moves it: the wall
// clock of the replica and the clock of the grace before a delete.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

// newClock is a clock at the start of an hour, so that the minutes and
// hours of the work on the replica fall where the test expects.
func newClock() *fakeClock {
	return &fakeClock{t: time.Now().Truncate(time.Hour).Add(-48 * time.Hour)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// use makes the schedule run on c.
func (c *fakeClock) use(s *schedule) { s.now = c.Now }

// maintainNow does the work on the replica that is due, as the work in the
// background does.
func maintainNow(t *testing.T, r *testReplica) {
	t.Helper()
	if _, err := r.maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// meta is the version of the head of the replica of cfg, with its
// manifest. The files it names are its Files: those of the manifest and
// of the delta of the head.
func meta(t *testing.T, cfg config) history.Meta {
	t.Helper()
	h := head(t, cfg)
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	m := history.Meta{Head: h}
	if r := h.Manifest; r != nil {
		l := history.Layout{Path: path, Replica: h.Replica}
		raw, _, err := c.GetObject(context.Background(), l.Manifest(r.Epoch, r.N), 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		if m.Manifest, err = history.DecodeManifest(raw, r.SHA256); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

// named is the keys the version m of the replica of cfg names.
func named(t *testing.T, cfg config, m history.Meta) map[string]bool {
	t.Helper()
	_, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	l := history.Layout{Path: path, Replica: m.Head.Replica}
	out := map[string]bool{l.Head(): true}
	if r := m.Head.Manifest; r != nil {
		out[l.Manifest(r.Epoch, r.N)] = true
	}
	for _, f := range m.Files() {
		out[l.Key(f.Key())] = true
	}
	for _, r := range m.Head.Runs {
		for s := r.FLo; s <= r.Hi && !r.Open(); s++ {
			out[l.Log(s)] = true
		}
	}
	return out
}

// endSpanOnly checks that the level 0 files m names are those after the
// last merged file that ends before the end, up to the end: the level 0
// file of the end stays named, and no other is left once due.
func endSpanOnly(t *testing.T, m history.Meta) {
	t.Helper()
	end := m.Head.End.TXID
	var from uint64
	for _, f := range m.Files() {
		if f.Max < end {
			from = max(from, f.Max+1)
		}
	}
	for _, r := range m.Head.Runs {
		if r.Empty() {
			continue
		}
		if r.First() != from || r.Last() != end {
			t.Fatalf("the run %d to %d, want %d to %d (runs %v)", r.First(), r.Last(), from, end, m.Head.Runs)
		}
	}
}

// levels counts the files of m by level, level 0 included.
func levels(m history.Meta) map[int]int {
	out := map[int]int{}
	for _, f := range m.Files() {
		out[f.Level]++
	}
	for _, r := range m.Head.Runs {
		if !r.Empty() {
			out[0] += int(r.Last() - r.First() + 1)
		}
	}
	return out
}

// maintained is a replica the test drives with a clock of its own: it
// commits, syncs and runs the work due, and remembers the database at each
// TXID, when it was staged, and when each key left the lists.
type maintained struct {
	t      *testing.T
	cfg    config
	clock  *fakeClock
	r      *testReplica
	name   string
	dumps  map[uint64]string
	staged map[uint64]time.Time
	// left is when each key left the lists of the head.
	left  map[string]time.Time
	names map[string]bool
}

func newMaintained(t *testing.T, cfg config) *maintained {
	clock := newClock()
	cfg.manual = true
	cfg.schedule = clock.use
	m := &maintained{t: t, cfg: cfg, clock: clock, name: filepath.Join(t.TempDir(), "x.db"),
		dumps: map[uint64]string{}, staged: map[uint64]time.Time{}, left: map[string]time.Time{}, names: map[string]bool{}}
	m.r = newReplica(t, m.name, cfg)
	// TXID 1, the snapshot Start made of the database.
	m.staged[1], m.dumps[1] = clock.Now(), dump(t, m.name)
	run(t, m.r.db, "CREATE TABLE t(x)")
	return m
}

// commit inserts a row, syncs, notes the state, moves the clock by step and
// runs the work due.
func (m *maintained) commit(i int, step time.Duration) {
	m.t.Helper()
	run(m.t, m.r.db, fmt.Sprintf("INSERT INTO t VALUES (randomblob(%d))", 100+i%7*40), "DELETE FROM t WHERE rowid % 9 = 0")
	syncNow(m.t, m.r)
	txid := m.r.Status().Uploaded
	m.staged[txid] = m.clock.Now()
	m.dumps[txid] = dump(m.t, m.name)
	m.note()
	m.clock.Add(step)
	m.maintain()
}

// maintain runs the work due and notes what left the lists. A sync takes
// off the lists too: commit notes it as well.
func (m *maintained) maintain() {
	m.t.Helper()
	maintainNow(m.t, m.r)
	m.note()
}

// note notes the keys that left the lists of the head since the last look.
func (m *maintained) note() {
	m.t.Helper()
	now := named(m.t, m.cfg, meta(m.t, m.cfg))
	for k := range m.names {
		if !now[k] {
			if _, ok := m.left[k]; !ok {
				m.left[k] = m.clock.Now()
			}
		}
	}
	for k := range now {
		m.names[k] = true
	}
}

// checkDeletes: a key off the lists for less than the grace is in the
// store, one off for longer is gone, and every key named is there.
func (m *maintained) checkDeletes() {
	m.t.Helper()
	there := map[string]bool{}
	for _, k := range keys(m.t, m.cfg) {
		there[k] = true
	}
	for k := range named(m.t, m.cfg, meta(m.t, m.cfg)) {
		if !there[k] {
			m.t.Fatalf("%s is named and gone", k)
		}
	}
	for k, at := range m.left {
		age := m.clock.Now().Sub(at)
		if age < 10*time.Minute && !there[k] {
			m.t.Fatalf("%s gone %v after it left the lists", k, age)
		}
		if age > 11*time.Minute && there[k] {
			m.t.Fatalf("%s still there %v after it left the lists", k, age)
		}
	}
}

// restores checks that TXID txid restores to the database as it was.
func (m *maintained) restores(txid uint64) {
	m.t.Helper()
	out, got := restoreTo(m.t, m.cfg, restoreAt{TXID: txid})
	if got != txid || dump(m.t, out) != m.dumps[txid] {
		m.t.Fatalf("the restore of TXID %d", txid)
	}
}

// The work on the replica over 70 minutes of commits every 20 seconds:
// level 0 files merge into L1 files each minute and those into L2 each
// hour, the level 0 files leave the lists 30 minutes after an L1 holds
// them, and are deleted 10 minutes after that. Every TXID of the last 30
// minutes restores, and the end of each L1.
func TestMaintain(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 210 {
		m.commit(i, 20*time.Second)
	}
	v := meta(t, m.cfg)
	lv := levels(v)
	t.Logf("files by level %v, runs %v", lv, v.Head.Runs)
	if lv[1] < 30 || lv[2] < 1 || lv[0] > 100 {
		t.Fatalf("files by level %v", lv)
	}
	if v.Head.Runs[len(v.Head.Runs)-1].First() < 50 {
		t.Fatalf("the level 0 files of the first minutes are still named: %v", v.Head.Runs)
	}
	m.checkDeletes()
	if len(m.left) < 50 {
		t.Fatalf("%d keys left the lists", len(m.left))
	}
	now := m.clock.Now()
	for txid, at := range m.staged {
		if now.Sub(at) < 30*time.Minute {
			m.restores(txid)
		}
	}
	for _, f := range v.Files() {
		if f.Level == history.L1 && f.Max%5 == 0 {
			m.restores(f.Max)
		}
	}
	sameAs(t, m.cfg, m.name)
}

// Restores by time after the work on the replica: every staged state of
// the last 30 minutes, the minute within a day, the hour before.
func TestRestorePrecision(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retention = 72 * time.Hour
	m := newMaintained(t, cfg)
	start := m.clock.Now()
	const step = 15 * time.Second
	for i := range int(2 * time.Hour / step) {
		m.commit(i, step)
	}
	// at checks that a restore to the time at gives the last state staged
	// by then, or one staged at most within before it.
	at := func(when time.Time, within time.Duration) {
		t.Helper()
		out, got := restoreTo(t, m.cfg, restoreAt{At: when})
		if dump(t, out) != m.dumps[got] {
			t.Fatalf("the restore of %v gives TXID %d, not as it was", when, got)
		}
		var want uint64
		for txid, s := range m.staged {
			if !s.After(when) && txid > want {
				want = txid
			}
		}
		if got > want || m.staged[want].Sub(m.staged[got]) > within {
			t.Fatalf("the restore of %v gives TXID %d staged at %v, the last staged by then is %d at %v",
				when.Sub(start), got, m.staged[got].Sub(start), want, m.staged[want].Sub(start))
		}
	}
	now := m.clock.Now()
	// The last 30 minutes: every state, exactly, by time.
	for _, s := range m.staged {
		if now.Sub(s) < 29*time.Minute {
			at(s.Add(time.Millisecond), 0)
		}
	}
	for d := 7 * time.Minute; d < 90*time.Minute; d += 7 * time.Minute {
		at(start.Add(d), time.Minute+step)
	}
	// A day later: the L1 files of the first hour went, those of the
	// second stay. The L2 of the end of the second hour was made as the
	// loop ended, and its L1 files go 24 hours after that. The level 0
	// files left are those after the last merged file before the end: the
	// level 0 file of the end stays named.
	for range 23 {
		m.clock.Add(time.Hour)
		m.maintain()
	}
	m.clock.Add(30 * time.Minute)
	m.maintain()
	v := meta(t, m.cfg)
	t.Logf("a day later, files by level %v", levels(v))
	endSpanOnly(t, v)
	for d := 65 * time.Minute; d < 2*time.Hour; d += 4 * time.Minute {
		at(start.Add(d), time.Minute+step)
	}
	for d := 5 * time.Minute; d < time.Hour; d += 11 * time.Minute {
		at(start.Add(d), time.Hour+step)
	}
	m.checkDeletes()
}

// Over thirteen hours, a pass every 20 minutes and a retention of three
// hours: the state of a retention ago restores, and each state after the
// oldest snapshot. Old snapshots go, the newest always stays.
func TestRetention(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retention = 3 * time.Hour
	m := newMaintained(t, cfg)
	made := map[string]bool{}
	for i := range 40 {
		m.commit(i, 20*time.Minute)
		v := meta(t, m.cfg)
		var snaps []history.File
		for _, f := range v.Files() {
			if f.Level == history.Snapshot {
				snaps = append(snaps, f)
				made[f.Key().String()] = true
			}
		}
		if last := snaps[len(snaps)-1]; last.Max < v.Head.End.TXID && m.clock.Now().Sub(time.UnixMilli(last.Made)) > 3*time.Hour+20*time.Minute {
			t.Fatalf("pass %d: the newest snapshot, of TXID %d, is %v old", i, last.Max, m.clock.Now().Sub(time.UnixMilli(last.Made)))
		}
		if len(snaps) > 3 {
			t.Fatalf("pass %d: %d snapshots", i, len(snaps))
		}
		// The state of a retention ago.
		line := m.clock.Now().Add(-cfg.Retention)
		var back uint64
		for txid, s := range m.staged {
			if !s.After(line) && txid > back {
				back = txid
			}
		}
		if back > 0 {
			m.restores(back)
		}
		oldest := snaps[0].Max
		for txid := range m.staged {
			if txid >= oldest && txid%3 == 0 {
				m.restores(txid)
			}
		}
		// The merges into L1 read what the head named before them, which
		// takes in the commits with the work: one more level 0 file.
		if lv := levels(v); lv[0] > 4 {
			t.Fatalf("pass %d: %d level 0 files", i, lv[0])
		}
	}
	v := meta(t, m.cfg)
	kept := 0
	for _, f := range v.Files() {
		if f.Level == history.Snapshot {
			kept++
		}
	}
	if kept == len(made) {
		t.Fatalf("no snapshot went: %d made", len(made))
	}
	if _, err := restoreOut(context.Background(), filepath.Join(t.TempDir(), "x.db"), m.cfg, restoreAt{TXID: 2}); !errors.Is(err, history.ErrBeforeSnapshot) {
		t.Fatalf("the restore of TXID 2, before the oldest snapshot: %v", err)
	}
	m.checkDeletes()
	sameAs(t, m.cfg, m.name)
}

// A writer that starts again and stays idle takes a snapshot of the end
// the one before left, once it is due.
func TestIdleRestartSnapshot(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 20 {
		m.commit(i, 20*time.Second)
	}
	end := m.r.Status().Uploaded
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	r := newReplica(t, m.name, m.cfg)
	m.r = r
	if h := head(t, m.cfg); h.Epoch != 2 || h.End.TXID != end {
		t.Fatalf("head of epoch %d at %d after the restart", h.Epoch, h.End.TXID)
	}
	m.clock.Add(25 * time.Hour)
	m.maintain()
	v := meta(t, m.cfg)
	i := slices.IndexFunc(v.Files(), func(f history.File) bool { return f.Level == history.Snapshot && f.Max == end })
	if i < 0 || v.Files()[i].Epoch != 2 {
		t.Fatalf("no snapshot of TXID %d of epoch 2: %v", end, v.Files())
	}
	if v.Head.End.TXID != end {
		t.Fatalf("the end moved to %d with no write", v.Head.End.TXID)
	}
	// Then it is idle: no version more.
	version := v.Head.Version
	for range 3 {
		m.clock.Add(time.Hour)
		m.maintain()
	}
	m.clock.Add(25 * time.Hour)
	m.maintain()
	m.maintain()
	if h := head(t, m.cfg); h.Version > version+3 {
		t.Fatalf("version %d of an idle replica, after %d", h.Version, version)
	}
	sameAs(t, m.cfg, m.name)
	m.restores(end)
}

// The orphan sweep: the first comes the grace after Start, and deletes
// the objects of the epochs before that no version names: not the ones
// named, and not keys it cannot read as keys of this replica.
func TestOrphanSweep(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 5 {
		m.commit(i, time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	v := meta(t, m.cfg)
	c, path, err := m.cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	l := history.Layout{Path: path, Replica: v.Head.Replica}
	orphan := l.File(1, history.L1, 3, 4, 999)
	junk := []string{
		l.Epochs() + "0000000000000001/0/junk",                                             // no key of the replica
		l.Epochs() + "0000000000000001/1/0001-0002.1.lsr",                                  // no key of the replica
		path + "/probe/orders/head",                                                        // another replica set under the path
		path + "/" + history.ID{1}.String() + "/e/0000000000000001/0/0000000000000002.lsr", // of another replica ID
	}
	for _, k := range append([]string{orphan}, junk...) {
		if _, err := c.PutObject(context.Background(), k, bytes.NewReader([]byte("x")), 1, s3.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	m.r = newReplica(t, m.name, m.cfg)
	there := func(k string) bool {
		_, err := c.Head(context.Background(), k)
		return err == nil
	}
	m.clock.Add(9 * time.Minute)
	m.maintain()
	if !there(orphan) {
		t.Fatal("the orphan went before the grace after Start")
	}
	m.clock.Add(2 * time.Minute)
	m.maintain()
	if there(orphan) {
		t.Fatal("the orphan is there after the grace")
	}
	for _, k := range junk {
		if !there(k) {
			t.Fatalf("the sweep deleted %s", k)
		}
	}
	// The manifest of the epoch before, which the head still names, stays.
	for k := range named(t, m.cfg, meta(t, m.cfg)) {
		if !there(k) {
			t.Fatalf("the sweep deleted %s, which the head names", k)
		}
	}
	sameAs(t, m.cfg, m.name)
}

// A list change confirmed, then the process ends before the grace: the
// keys it took off stay, and the sweep of the next process deletes them,
// the grace after it starts.
func TestCrashBeforeDelete(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 120 {
		m.commit(i, 20*time.Second)
	}
	if len(m.left) == 0 {
		t.Fatal("nothing left the lists")
	}
	// The keys that left the lists in the last minutes are not deleted yet.
	var waiting []string
	for k, at := range m.left {
		if m.clock.Now().Sub(at) < 5*time.Minute {
			waiting = append(waiting, k)
		}
	}
	if len(waiting) == 0 {
		t.Fatal("no key left the lists in the last 5 minutes")
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.clock.Add(time.Hour)
	m.r = newReplica(t, m.name, m.cfg)
	c, _, err := m.cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	gone := func(k string) bool {
		_, err := c.Head(context.Background(), k)
		return errors.Is(err, s3.ErrNotFound)
	}
	m.clock.Add(5 * time.Minute)
	m.maintain()
	for _, k := range waiting {
		if gone(k) {
			t.Fatalf("%s deleted before the grace after Start", k)
		}
	}
	m.clock.Add(6 * time.Minute)
	m.maintain()
	for _, k := range waiting {
		if !gone(k) {
			t.Fatalf("%s is there after the sweep", k)
		}
	}
	// What this process took off the lists waits for its grace.
	m.checkDeletes()
	sameAs(t, m.cfg, m.name)
}

// The sweep of the log deletes below the floor: a key at or below it that no
// version names goes, a key after the end of the head stays, as the tail
// does that the uploader put and no version names yet.
func TestSweepLogBelowFloor(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 120 {
		m.commit(i, 20*time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	v := meta(t, m.cfg)
	if v.Head.Floor == 0 {
		t.Fatal("the floor is 0")
	}
	c, path, err := m.cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	l := history.Layout{Path: path, Replica: v.Head.Replica}
	below, after := l.Log(v.Head.Floor), l.Log(v.Head.End.Seq+100)
	for _, k := range []string{below, after} {
		if _, err := c.PutObject(context.Background(), k, bytes.NewReader([]byte("x")), 1, s3.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	m.clock.Add(11 * time.Minute)
	m.maintain()
	if _, err := c.Head(context.Background(), below); !errors.Is(err, s3.ErrNotFound) {
		t.Fatalf("the key at the floor is there after the sweep: %v", err)
	}
	if _, err := c.Head(context.Background(), after); err != nil {
		t.Fatalf("the key after the end: %v", err)
	}
}

// A PUT of a level 0 file held back lands after its key was merged, taken
// off the lists and deleted: the key is never named again, and the sweep
// of the next process deletes it.
func TestLatePutRecreates(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("holds a request in the store in memory")
	}
	m := newMaintained(t, cfg)
	m.commit(0, 20*time.Second)
	var hold atomic.Bool
	hold.Store(true)
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if q.Op == "PUT" && strings.Contains(q.Key, "/log/") && hold.CompareAndSwap(true, false) {
			return s3mem.Fault{Action: s3mem.Late}
		}
		return s3mem.Fault{}
	})
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	if err := m.r.Sync(context.Background()); err == nil {
		// The upload with no answer is sent again, in a round of its own.
		t.Log("Sync went through the PUT held")
	}
	syncNow(t, m.r)
	held := cfg.mem.Held()
	if len(held) != 1 {
		t.Fatalf("%d requests held", len(held))
	}
	key := held[0].Request().Key
	for i := range 150 {
		m.commit(i, 20*time.Second)
	}
	if _, ok := m.left[key]; !ok {
		t.Fatalf("%s did not leave the lists", key)
	}
	m.checkDeletes()
	if _, _, ok := cfg.mem.Object(key); ok {
		t.Fatalf("%s is there before the late PUT", key)
	}
	if err := held[0].Release(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := cfg.mem.Object(key); !ok {
		t.Fatal("the late PUT did not land")
	}
	for i := range 30 {
		m.commit(i, 20*time.Second)
		if named(t, m.cfg, meta(t, m.cfg))[key] {
			t.Fatalf("%s is named again", key)
		}
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	m.clock.Add(11 * time.Minute)
	m.maintain()
	if _, _, ok := cfg.mem.Object(key); ok {
		t.Fatal("the sweep left the key the late PUT made")
	}
	sameAs(t, m.cfg, m.name)
}

// Another machine takes the replica over while a merge runs: the merged
// file is never named, the machine taken over stops, and the sweep of the
// new writer deletes the file.
func TestTakeoverDuringMerge(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	m := newMaintained(t, cfg)
	for i := range 10 {
		m.commit(i, 5*time.Second)
	}
	// The head takes the commits in, for the next merge to read.
	m.clock.Add(time.Minute)
	m.maintain()
	other := filepath.Join(t.TempDir(), "x.db")
	var b *testReplica
	var mergedKey string
	var once sync.Once
	put := func(key string) {
		if !strings.Contains(key, "/1/") {
			return
		}
		once.Do(func() {
			mergedKey = key
			var err error
			b, err = New(context.Background(), other, m.cfg.with(RestoreIfEmpty()))
			if err != nil {
				t.Error(err)
			}
		})
	}
	cnt.put.Store(&put)
	m.clock.Add(time.Minute)
	_, err := m.r.maintain(context.Background())
	cnt.put.Store(nil)
	if b == nil {
		t.Fatalf("no merge: %v", err)
	}
	defer b.Close()
	if !errors.Is(err, ErrTakenOver) {
		t.Fatalf("the merge as another machine took over: %v", err)
	}
	if _, err := m.r.db.Exec("INSERT INTO t VALUES (1)"); !errors.Is(err, ErrStopped) {
		t.Fatalf("a write of the machine taken over: %v", err)
	}
	if named(t, m.cfg, meta(t, m.cfg))[mergedKey] {
		t.Fatal("the merged file of the machine taken over is named")
	}
	c := must(t, m.cfg)
	if _, err := c.Head(context.Background(), mergedKey); err != nil {
		t.Fatalf("the merged file before the sweep: %v", err)
	}
	// The new writer's sweep deletes it, the grace after its start.
	m.clock.Add(11 * time.Minute)
	if _, err := b.maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Head(context.Background(), mergedKey); !errors.Is(err, s3.ErrNotFound) {
		t.Fatalf("the merged file of the machine taken over after the sweep: %v", err)
	}
	sameAs(t, m.cfg, other)
}

// must is the store of cfg.
func must(t *testing.T, cfg config) storeAPI {
	t.Helper()
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// A version whose maintenance fails its checks, a bug: the version goes
// without it, the commits go on, the bug is reported, and maintenance
// stops until the next Start.
func TestMaintainCheckFails(t *testing.T) {
	cfg := testConfig(t)
	var reported atomic.Pointer[error]
	cfg.OnError = func(err error) {
		if strings.Contains(err.Error(), "bug") {
			reported.Store(&err)
		}
	}
	bug := true
	cfg.maintHook = func(m *history.Meta) {
		if bug {
			// Every snapshot taken away: the version does not restore.
			*m = m.WithFiles(slices.DeleteFunc(slices.Clone(m.Files()), func(f history.File) bool { return f.Level == history.Snapshot }))
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k history.Mark) bool { return k.Snapshot })
		}
	}
	m := newMaintained(t, cfg)
	for i := range 10 {
		m.commit(i, 10*time.Second)
	}
	if reported.Load() == nil {
		t.Fatal("the bug was not reported")
	}
	if s := m.r.Status(); s.Err != nil || s.Phase != PhaseReplicating {
		t.Fatalf("status %+v", s)
	}
	if lv := levels(meta(t, m.cfg)); lv[1] != 0 {
		t.Fatalf("files by level %v after the bug", lv)
	}
	sameAs(t, m.cfg, m.name)
	m.restores(m.r.Status().Uploaded)
}

// A pass that comes late, once the L1 files under an L2 may go and the
// level 0 files of the last of them too (a process that was down, or a
// pass that took long): the run of level 0 files starts inside the L2, and
// the L1 files stay until it went past them. Taking them first left the
// run with no way in, a version that failed its checks.
func TestLatePassKeepsWayIntoRun(t *testing.T) {
	cfg := testConfig(t)
	var reported atomic.Pointer[error]
	cfg.OnError = func(err error) {
		t.Logf("replica: %v", err)
		if strings.Contains(err.Error(), "bug") {
			reported.Store(&err)
		}
	}
	m := newMaintained(t, cfg)
	start := m.clock.Now()
	to := func(d time.Duration) { m.clock.Add(start.Add(d).Sub(m.clock.Now())) }
	m.commit(0, time.Minute+time.Second) // the head takes it in
	m.clock.Add(time.Minute)
	m.maintain() // the first L1
	to(40 * time.Minute)
	m.maintain() // its level 0 files leave the run
	m.commit(1, time.Minute)
	m.clock.Add(time.Minute)
	m.maintain() // the second L1
	v := meta(t, m.cfg)
	run := v.Head.Runs[len(v.Head.Runs)-1]
	if lv := levels(v); lv[history.L1] != 2 || run.First() != run.Last() {
		t.Fatalf("files by level %v, runs %v", lv, v.Head.Runs)
	}
	to(61 * time.Minute)
	m.maintain() // the L2 of both L1 files
	if lv := levels(meta(t, m.cfg)); lv[history.L2] != 1 {
		t.Fatalf("files by level %v", lv)
	}
	to(26 * time.Hour)
	m.maintain()
	m.maintain()
	if p := reported.Load(); p != nil {
		t.Fatal(*p)
	}
	// The level 0 file of the end stays named, and with the run starting
	// inside the L2, the L1 files under it stay too.
	v = meta(t, m.cfg)
	endSpanOnly(t, v)
	if lv := levels(v); lv[history.L1] != 2 || lv[0] != 1 {
		t.Fatalf("files by level %v, runs %v", lv, v.Head.Runs)
	}
	m.restores(m.r.Status().Uploaded)
	sameAs(t, m.cfg, m.name)
}

// An idle database makes no requests once the work due is done, and the
// work in the background merges, takes snapshots and deletes.
func TestIdle(t *testing.T) {
	cfg := testConfig(t)
	cfg, cnt := countingStore(t, cfg)
	cfg.SyncInterval = 20 * time.Millisecond
	cfg.Retention = 600 * time.Millisecond
	var bgErrs atomic.Int64
	cfg.OnError = func(err error) {
		bgErrs.Add(1)
		t.Logf("replica: %v", err)
	}
	cfg.schedule = func(s *schedule) {
		s.l1, s.l2 = 100*time.Millisecond, 300*time.Millisecond
		s.l0Keep, s.l1Keep = 200*time.Millisecond, 400*time.Millisecond
		s.grace = 100 * time.Millisecond
		s.sweep = time.Hour
	}
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	for start := time.Now(); time.Since(start) < 2*time.Second; {
		run(t, r.db, "INSERT INTO t VALUES (randomblob(100))")
	}
	// Settle: merges, snapshots, retention and the deletes.
	time.Sleep(3 * time.Second)
	before := cnt.n.Load()
	time.Sleep(2 * time.Second)
	if n := cnt.n.Load() - before; n != 0 {
		t.Fatalf("%d requests in 2s of an idle database", n)
	}
	if s := r.Status(); s.Err != nil {
		t.Fatal(s.Err)
	}
	if n := bgErrs.Load(); n > 0 {
		t.Fatalf("%d errors in the background", n)
	}
	v := meta(t, cfg)
	lv := levels(v)
	t.Logf("files by level %v", lv)
	made := map[string]int{}
	cnt.puts.Range(func(k, _ any) bool {
		for _, level := range []string{"/1/", "/2/", "/9/"} {
			if strings.Contains(k.(string), level) {
				made[level]++
			}
		}
		return true
	})
	if made["/1/"] == 0 || made["/2/"] == 0 || made["/9/"] < 2 {
		t.Fatalf("files made by level %v", made)
	}
	// Retention keeps one snapshot before the end: the newest snapshot is
	// of the end, whose level 0 file stays named, and the files after the
	// floor need one before them. What came due after the last version
	// written stays named on an idle database, until the next version a
	// write brings: the lists, as that version would take them, hold one.
	snapsBefore := func(m history.Meta) int {
		n := 0
		for _, f := range m.Files() {
			if f.Level == history.Snapshot && f.Max < m.Head.End.TXID {
				n++
			}
		}
		return n
	}
	trimmed, _ := v.Trim(r.sched.rules(r.sched.now()), r.c.Durable())
	if n, kept := snapsBefore(trimmed), snapsBefore(v); n != 1 || kept < n {
		t.Fatalf("%d snapshots before the end %d kept, %d once what is due comes off", kept, v.Head.End.TXID, n)
	}
	deleted := 0
	cnt.puts.Range(func(k, _ any) bool {
		if _, err := r.client.Head(context.Background(), k.(string)); errors.Is(err, s3.ErrNotFound) {
			deleted++
		}
		return true
	})
	if deleted == 0 {
		t.Fatal("nothing was deleted")
	}
	if txid := sameAs(t, cfg, name); txid != r.Status().Uploaded {
		t.Fatalf("the replica ends at %d, the database at %d", txid, r.Status().Uploaded)
	}
}

// A store that refuses every DELETE: the deletes fail, are reported and
// tried again, and the merges go on being named, also with no commit to
// name them.
func TestDeletesFail(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("makes the store in memory refuse the deletes")
	}
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if q.Op == "DELETE" {
			return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
		}
		return s3mem.Fault{}
	})
	m := newMaintained(t, cfg)
	failed := 0
	for i := range 150 {
		run(t, m.r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, m.r)
		m.clock.Add(19 * time.Second)
		if _, err := m.r.maintain(context.Background()); err != nil {
			if !strings.Contains(err.Error(), "AccessDenied") {
				t.Fatal(err)
			}
			failed++
		}
	}
	if failed == 0 {
		t.Fatal("no delete failed")
	}
	// Idle: the first pass takes the last commits into the head, the
	// second merges them and names the merged file itself.
	for range 2 {
		m.clock.Add(time.Minute)
		if _, err := m.r.maintain(context.Background()); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("the pass with the deletes due: %v", err)
		}
	}
	v := meta(t, m.cfg)
	if i := slices.IndexFunc(v.Files(), func(f history.File) bool { return f.Level == history.L1 && f.Max == v.Head.End.TXID }); i < 0 {
		t.Fatalf("no L1 file ends at %d", v.Head.End.TXID)
	}
	lv := levels(meta(t, m.cfg))
	if lv[1] < 40 || lv[0] > 100 {
		t.Fatalf("files by level %v, %d passes failed", lv, failed)
	}
	sameAs(t, m.cfg, m.name)
}

// A pass with no work of its own due leaves the staged files to the
// uploads, which back off on their own while the store is down: it would
// send them again at its own pace.
func TestMaintainLeavesUploads(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	m.commit(0, time.Second)
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	if err := m.r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	end := head(t, m.cfg).End.TXID
	if m.r.c.Durable() <= end {
		t.Fatalf("staged %d, the replica ends at %d", m.r.c.Durable(), end)
	}
	m.clock.Add(time.Second)
	maintainNow(t, m.r)
	if got := head(t, m.cfg).End.TXID; got != end {
		t.Fatalf("a pass with nothing due uploaded up to %d", got)
	}
}

// Twins (design 9), cloned while a write of the head that appends a TXID
// was out. That write lands. The first twin builds a manifest over the
// version before it, uploads it, and finds the write it holds pending
// landed: the manifest is named by no version it confirmed. The other, at
// the same clock and with the same count of objects, builds the same
// manifest over the version that landed: its PUT gets a 412 from an object
// with its own SHA-256, which it takes for its own, and it names it in a
// version it confirms. The first never deletes the manifest in its epoch,
// so the head the other confirmed restores.
func TestTwinNamesUnconfirmedManifest(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("holds a request in the store in memory")
	}
	// Each version with maintenance names a manifest of its own.
	maxDelta = 0
	defer func() { maxDelta = 64 }()
	ctx := context.Background()
	m := newMaintained(t, cfg)
	for i := range 3 {
		m.commit(i, 20*time.Second)
	}
	// A level 0 file the merge of the next minute takes.
	m.commit(3, time.Second)
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if q.Op == "PUT" && strings.HasSuffix(q.Key, "/head") {
			return s3mem.Fault{Action: s3mem.Late}
		}
		return s3mem.Fault{}
	})
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	if err := m.r.c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.r.upload(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.r.held(ctx, func() error { return m.r.writeHead(ctx) }); !errors.Is(err, headcas.ErrNotConfirmed) {
		t.Fatalf("the write of the head that is held: %v", err)
	}
	held := cfg.mem.Held()
	if len(held) != 1 {
		t.Fatalf("%d requests held", len(held))
	}
	// The write lands. The first twin uploads its manifest, and every
	// manifest after fails: it confirms no version of its own.
	var manKey string
	var manBody []byte
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if q.Op == "PUT" && strings.Contains(q.Key, "/m/") {
			if manKey == "" {
				manKey, manBody = q.Key, q.Body
				return s3mem.Fault{}
			}
			return s3mem.Fault{Action: s3mem.Fail, Status: 500, Code: "InternalError"}
		}
		return s3mem.Fault{}
	})
	if err := held[0].Release(); err != nil {
		t.Fatal(err)
	}
	m.clock.Add(time.Minute)
	if _, err := m.r.maintain(ctx); err == nil {
		t.Fatal("the pass with the manifests failing went through")
	}
	if manKey == "" {
		t.Fatal("no manifest was built")
	}
	h := head(t, cfg)
	_, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	l := history.Layout{Path: path, Replica: h.Replica}
	raw, etag, ok := cfg.mem.Object(l.Head())
	if !ok || !bytes.Equal(raw, held[0].Request().Body) {
		t.Fatal("the head is not the write that was held")
	}
	// The other twin names the manifest in the next version.
	k, err := l.Parse(manKey)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(manBody)
	man, err := history.DecodeManifest(manBody, sum)
	if err != nil {
		t.Fatal(err)
	}
	next := h
	next.Version++
	next.Prev = sha256.Sum256(raw)
	next.Writer.Attempt = history.ID{7}
	next.Manifest = &history.ManifestRef{Epoch: k.Epoch, N: k.N, SHA256: sum}
	if err := (history.Meta{Head: next, Manifest: man}).Validate(); err != nil {
		t.Fatalf("the version of the other twin: %v", err)
	}
	b, err := history.EncodeHead(next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.mem.PutObject(ctx, l.Head(), bytes.NewReader(b), int64(len(b)), s3.PutOptions{IfMatch: new(etag)}); err != nil {
		t.Fatal(err)
	}
	// Past the grace, the first twin runs a pass.
	m.clock.Add(11 * time.Minute)
	_, err = m.r.maintain(ctx)
	t.Logf("the pass of the first twin: %v", err)
	if _, _, ok := cfg.mem.Object(manKey); !ok {
		t.Fatalf("%s, which the head names, was deleted", manKey)
	}
	if got := sameAs(t, cfg, m.name); got != h.End.TXID {
		t.Fatalf("the replica restores TXID %d, the head ends at %d", got, h.End.TXID)
	}
}

// The time of a snapshot is when its last TXID was staged, not when it was
// taken. A restore to a time after that TXID was staged and before the
// snapshot was taken gives that TXID, also while no merged file ends
// there: the merge of the pass that took the snapshot planned from the
// version before it.
func TestSnapshotTime(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retention = time.Hour
	ctx := context.Background()
	m := newMaintained(t, cfg)
	for i := range 11 {
		m.commit(i, 5*time.Minute)
	}
	// 59 minutes 30 seconds on: a merge, then a level 0 file the merge of
	// the next minute takes, then a TXID staged and not uploaded as the
	// snapshot comes due.
	m.clock.Add(4*time.Minute + 30*time.Second)
	m.commit(11, 10*time.Second)
	m.commit(12, 10*time.Second)
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	if err := m.r.c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	staged, txid := m.clock.Now(), m.r.c.Durable()
	m.dumps[txid] = dump(t, m.name)
	m.clock.Add(40 * time.Second)
	m.maintain()
	// The next TXID, before the next merge.
	m.commit(13, time.Second)
	v := meta(t, m.cfg)
	if got := m.r.Status().Uploaded; got != txid+1 {
		t.Fatalf("the replica ends at %d, not %d", got, txid+1)
	}
	i := slices.IndexFunc(v.Files(), func(f history.File) bool { return f.Level == history.Snapshot && f.Max == txid })
	if i < 0 {
		t.Fatalf("no snapshot of TXID %d: %v", txid, v.Files())
	}
	if slices.ContainsFunc(v.Files(), func(f history.File) bool { return f.Level != history.Snapshot && f.Max >= txid }) {
		t.Fatalf("a merged file ends at TXID %d or after", txid)
	}
	if f := v.Files()[i]; f.Time != staged.UnixMilli() {
		t.Errorf("the snapshot of TXID %d has the time %v after it was staged", txid, time.UnixMilli(f.Time).Sub(staged))
	}
	out, got := restoreTo(t, m.cfg, restoreAt{At: staged.Add(time.Second)})
	if got != txid || dump(t, out) != m.dumps[txid] {
		t.Fatalf("the restore of a second after TXID %d was staged gives TXID %d", txid, got)
	}
}

// A commit wakes the work on the replica only when the end moving can
// make work due: none while the next merge and snapshot are only waiting
// for their time.
func TestCommitsWakeMaintenance(t *testing.T) {
	cfg := testConfig(t)
	cfg.SyncInterval = time.Hour
	var passes atomic.Int64
	cfg.Options = append(cfg.Options, func(o *options) { o.passHook = func() { passes.Add(1) } })
	cfg.schedule = func(s *schedule) {
		s.l1, s.l2, s.snapshots = time.Hour, 24*time.Hour, 24*time.Hour
	}
	r := newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg)
	// The first pass ends waiting for the end to move. A commit confirmed
	// before it looks would only move the end it reads.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		r.busy <- struct{}{}
		armed := r.maint.wakeOnEnd
		<-r.busy
		if armed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the first pass does not wait for the end to move")
		}
	}
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	// The first commits make a merge and a snapshot possible: the work on
	// the replica looks again.
	for deadline := time.Now().Add(10 * time.Second); passes.Load() < 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d passes after the first commit", passes.Load())
		}
	}
	time.Sleep(100 * time.Millisecond)
	before := passes.Load()
	for i := range 50 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	time.Sleep(100 * time.Millisecond)
	if n := passes.Load() - before; n > 1 {
		t.Fatalf("%d passes of the work on the replica for 50 commits", n)
	}
}

// The merges read the files this process has on its disk: the level 0
// files it staged and uploaded, which stay until an L1 holds them, and the
// L1 files it merged, which stay until an L2 holds them. Each is checked
// against the SHA-256 of what went up first. A file changed on the disk
// is downloaded. What stays on disk is bounded.
func TestMergesReadLocal(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	var mu sync.Mutex
	gets := map[string]int{}
	get := func(key string) {
		mu.Lock()
		gets[key]++
		mu.Unlock()
	}
	cnt.get.Store(&get)
	m := newMaintained(t, cfg)
	stage := capture.StageDir(m.name)
	files := func(dir string) int {
		entries, err := os.ReadDir(dir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return len(entries)
	}
	most := 0
	for i := range 200 {
		m.commit(i, 20*time.Second)
		most = max(most, files(stage))
		if i == 150 {
			// A level 0 file changed on the disk after its upload goes
			// down from the store.
			name := filepath.Join(stage, capture.FileName(m.r.Status().Uploaded, m.r.Status().Uploaded))
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			b[len(b)/2] ^= 1
			if err := os.WriteFile(name, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	v := meta(t, m.cfg)
	if lv := levels(v); lv[1] < 30 || lv[2] < 1 {
		t.Fatalf("files by level %v", lv)
	}
	var l0, l1 []string
	mu.Lock()
	for k := range gets {
		switch {
		case strings.Contains(k, "/log/"):
			l0 = append(l0, k)
		case strings.Contains(k, "/1/"):
			l1 = append(l1, k)
		}
	}
	mu.Unlock()
	t.Logf("downloaded %d level 0 and %d L1 files, at most %d files staged, %d merged files kept", len(l0), len(l1), most, files(mergedDir(m.name)))
	if len(l0) != 1 || len(l1) != 0 {
		t.Fatalf("downloaded level 0 files %v, L1 files %v", l0, l1)
	}
	// Commits every 20 seconds, merged each minute.
	if most > 10 {
		t.Fatalf("%d files staged", most)
	}
	if n := files(mergedDir(m.name)); n > 60 {
		t.Fatalf("%d merged files kept", n)
	}
	for _, f := range v.Files() {
		if f.Level == history.L1 && f.Max%3 == 0 {
			m.restores(f.Max)
		}
	}
	sameAs(t, m.cfg, m.name)
}

// listedStore remembers the keys each LIST gave the replicator.
type listedStore struct {
	storeAPI
	mu     sync.Mutex
	listed []string
}

func (s *listedStore) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	return func(yield func(s3.Object, error) bool) {
		for o, err := range s.storeAPI.List(ctx, prefix, startAfter) {
			if err == nil {
				s.mu.Lock()
				s.listed = append(s.listed, o.Key)
				s.mu.Unlock()
			}
			if !yield(o, err) {
				return
			}
		}
	}
}

// The sweep of the orphans reads the keys of the epochs before this one,
// and stops at the first key of this epoch: the keys are in the order of
// their epochs.
func TestOrphanSweepStopsAtEpoch(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("looks at what the store in memory lists")
	}
	ls := &listedStore{storeAPI: cfg.api}
	cfg.api = ls
	m := newMaintained(t, cfg)
	for i := range 5 {
		m.commit(i, time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	for i := range 20 {
		m.commit(i, time.Second)
	}
	epoch := m.r.com.Epoch()
	ls.mu.Lock()
	ls.listed = nil
	ls.mu.Unlock()
	m.clock.Add(11 * time.Minute)
	m.maintain()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	l := m.r.com.Layout()
	before, this := 0, 0
	for _, k := range ls.listed {
		key, err := l.Parse(k)
		switch {
		case err != nil:
		case key.Epoch < epoch:
			before++
		default:
			this++
		}
	}
	t.Logf("listed %d keys of the epochs before %d, %d of it", before, epoch, this)
	if before == 0 || this > 1 {
		t.Fatalf("listed %d keys of the epochs before %d, %d of it", before, epoch, this)
	}
}

// With every upload of an L2 refused, the L1 files kept for the merges
// into L2 stay within their bounds, by count and by bytes (StagingLimit),
// and the snapshot due still goes up.
func TestMergedBoundedL2Fails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
	}{
		{"by count", 0},
		{"by bytes", 48 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			if cfg.mem == nil {
				t.Skip("makes the store in memory refuse the L2 files")
			}
			cfg = cfg.with(Retention(2 * time.Hour))
			if tc.limit > 0 {
				cfg = cfg.with(StagingLimit(tc.limit))
			}
			cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
				if q.Op == "PUT" && strings.Contains(q.Key, "/2/") {
					return s3mem.Fault{Action: s3mem.Fail, Status: 400, Code: "EntityTooLarge"}
				}
				return s3mem.Fault{}
			})
			m := newMaintained(t, cfg)
			dir := mergedDir(m.name)
			start := m.clock.Now()
			most, mostBytes := 0, int64(0)
			for i := range 200 {
				run(t, m.r.db, fmt.Sprintf("INSERT INTO t VALUES (randomblob(%d))", 200+i%7*40))
				syncNow(t, m.r)
				m.clock.Add(time.Minute)
				m.r.maintain(context.Background()) // fails at each merge into L2
				entries, err := os.ReadDir(dir)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				var bytes int64
				for _, e := range entries {
					info, err := e.Info()
					if err != nil {
						t.Fatal(err)
					}
					bytes += info.Size()
				}
				most, mostBytes = max(most, len(entries)), max(mostBytes, bytes)
			}
			v := meta(t, m.cfg)
			t.Logf("at most %d merged files kept, %d bytes, files by level %v", most, mostBytes, levels(v))
			// More L1 files than mergedKept wait for an L2, so the bound is what
			// holds the folder. How many depends on the hour the clock starts:
			// snapshots come on even hours of UTC, so from an odd hour the
			// snapshot of minute 60 is past Retention at minute 200, and the first
			// snapshot goes with the 60 L1 files only it needs (140 stay). From
			// an even hour all 200 stay.
			if lv := levels(v); lv[1] <= mergedKept || lv[2] != 0 {
				t.Fatalf("files by level %v", lv)
			}
			if most > mergedKept+2 {
				t.Fatalf("%d merged files kept", most)
			}
			if tc.limit > 0 && mostBytes > tc.limit+8<<10 {
				t.Fatalf("%d bytes of merged files kept, the limit is %d", mostBytes, tc.limit)
			}
			snaps := v.Snapshots()
			if newest := snaps[len(snaps)-1]; time.UnixMilli(newest.Made).Before(start.Add(time.Hour)) {
				t.Fatalf("no snapshot since %v while the L2 files failed: the newest was made %v", start, time.UnixMilli(newest.Made))
			}
		})
	}
}

// A snapshot is taken of the last staged TXID as the files before it wait
// for their upload. One of those is found damaged: the full copy in its
// place takes its TXID, and the TXIDs after it are given out again, to
// other states. The snapshot of the numbering before is never named for
// the TXID it had.
func TestSnapshotAfterRenumber(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retention = time.Hour
	ctx := context.Background()
	m := newMaintained(t, cfg)
	for i := range 11 {
		m.commit(i, 5*time.Minute)
	}
	m.clock.Add(4*time.Minute + 30*time.Second)
	m.commit(11, 10*time.Second)
	m.commit(12, 10*time.Second)
	var txids []uint64
	for _, q := range []string{"INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"} {
		run(t, m.r.db, q)
		if err := m.r.c.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		txids = append(txids, m.r.c.Durable())
	}
	b, err := os.ReadFile(stagedName(m.name, txids[0]))
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0x10
	if err := os.WriteFile(stagedName(m.name, txids[0]), b, 0o644); err != nil {
		t.Fatal(err)
	}
	m.clock.Add(40 * time.Second)
	m.maintain()
	m.commit(13, time.Second)
	m.commit(14, 2*time.Minute)
	if s := m.r.Status(); s.FullCopies != 1 {
		t.Fatalf("%d full copies, want the one in place of the damaged file", s.FullCopies)
	}
	v := meta(t, m.cfg)
	for _, f := range v.Files() {
		if f.Level != history.Snapshot {
			continue
		}
		if s, ok := v.StateAt(f.Max); !ok || s != f.Post {
			t.Fatalf("the snapshot of TXID %d is not of the state the replica has there", f.Max)
		}
	}
	sameAs(t, m.cfg, m.name)
}
