// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"iter"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// TestModel runs machines that write one replica on the store in memory,
// at random from a seed: they write, sync, run the work on the replica as
// the clock moves, crash, close, start again, take the replica over with
// the tokens their errors give, put their database after the replica,
// remove it, clone their disk, and have twins write the head under them.
// Their requests are held and land later, or land and lose their answer.
// After each step the store and the restores are checked against the
// guarantees that show from outside: every version of the head the store
// took was written over the one before and follows it, its lists taking in
// a prefix of the log after its end and restoring from each snapshot (I1,
// I3, I9). The log above the floor is a chain with no gap, and the objects
// after the end of the head are bounded (I2, I14). What the head names is
// there (I7), a key is deleted only the grace after a version took it off
// the lists (I6), every start mark restores (I10), a Sync that returned
// nil restores (I5), a restore gives a state some machine staged, the same
// each time (I1, I8), and at the end the replica restores to the database
// of the machine that writes it (I12). The others are about the code and
// not what it leaves (I4, I11, I13, I15, I17), or about the staging folder
// of each disk (I16), and have tests of their own.
//
// The normal run takes a few seeds. REPLICA_MODEL_SEEDS runs that many
// seeds of longer runs, from the clock, as the weekly workflow does, and
// REPLICA_MODEL_SEED runs the one seed a failure names (the name of its
// subtest).
func TestModel(t *testing.T) {
	seeds, steps := []uint64{1, 2, 3}, 160
	if testing.Short() {
		seeds, steps = seeds[:1], 80
	}
	if s := os.Getenv("REPLICA_MODEL_SEEDS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			t.Fatalf("REPLICA_MODEL_SEEDS=%q", s)
		}
		seeds, steps = nil, 400
		first := uint64(time.Now().UnixNano())
		for i := range n {
			seeds = append(seeds, first+uint64(i))
		}
	}
	if s := os.Getenv("REPLICA_MODEL_SEED"); s != "" {
		seed, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("REPLICA_MODEL_SEED=%q", s)
		}
		seeds, steps = []uint64{seed}, 400
	}
	for _, seed := range seeds {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			newModel(t, seed).run(steps)
		})
	}
}

// stateKey is a TXID of a replica.
type stateKey struct {
	replica string
	txid    uint64
}

type model struct {
	t     *testing.T
	ctx   context.Context
	rng   *mrand.Rand
	mem   *s3mem.Store
	clock *fakeClock
	// cfg is what the machines replicate with, and what the checks read
	// the store with: the store in memory, with no fault.
	cfg  config
	path string // of the replica in the bucket
	dir  string
	n    int // names the folders and files the model makes

	machines []*machine

	// staged is what a database held at each TXID a machine staged, and
	// seen what the first restore of each TXID gave.
	staged map[stateKey]map[string]bool
	seen   map[stateKey]string
	synced []synced

	// The versions of the head checked so far, the last of them, and the
	// keys a version took off the lists, which none names again.
	checked int
	prev    history.Meta
	gone    map[history.Key]bool

	// held is the requests held, which land when a step releases them,
	// faults draws the fate of each request, and crashed is the processes
	// that crashed, closed as the test ends.
	mu      sync.Mutex
	held    []func()
	bugs    []error
	faults  *mrand.Rand
	crashed []*incarnation
}

// A machine is a disk: a folder with the database and its staging folder.
// It runs one process at a time (an incarnation), each on a copy of the
// disk as the one before left it, as a process that starts again after a
// crash finds it.
type machine struct {
	id   int
	disk string // the database, as the last process left it, "" for none yet
	live *incarnation
	// otherWriter and needsRestore say the last Start of the machine
	// failed with ErrOtherWriter or ErrNeedsRestore: the next one runs
	// Restore first, most of the time.
	otherWriter, needsRestore bool
	// dumps is what the database held at each TXID it staged.
	dumps map[uint64]string
}

type incarnation struct {
	r       *testReplica
	api     *modelAPI
	name    string
	durable uint64
	stopped bool // seen stopped
	twinned bool // a twin wrote the head over its base
}

// synced is a Sync that returned nil: the state of the TXID it staged.
type synced struct {
	key  stateKey
	dump string
}

func newModel(t *testing.T, seed uint64) *model {
	processEnds(t)
	clock := newClock()
	mem := s3mem.New()
	mem.SetNow(clock.Now)
	m := &model{t: t, ctx: context.Background(), rng: mrand.New(mrand.NewPCG(seed, seed^0x5eed)), faults: mrand.New(mrand.NewPCG(seed, 1)), mem: mem, clock: clock,
		dir: t.TempDir(), staged: map[stateKey]map[string]bool{}, seen: map[stateKey]string{}, gone: map[history.Key]bool{}}
	m.cfg = config{
		URL:          "s3://test/model",
		SyncInterval: time.Hour,
		Retention:    2 * time.Hour,
		mem:          mem,
		api:          mem,
		manual:       true,
		schedule:     clock.use,
	}
	_, path, err := m.cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	m.path = path
	for i := range 2 + m.rng.IntN(3) {
		m.machines = append(m.machines, &machine{id: i, dumps: map[uint64]string{}})
	}
	t.Cleanup(m.closeAll)
	return m
}

// newPath is a new database path in a folder of its own.
func (m *model) newPath() string {
	m.n++
	d := filepath.Join(m.dir, fmt.Sprintf("p%d", m.n))
	if err := os.MkdirAll(d, 0o755); err != nil {
		m.t.Fatal(err)
	}
	return filepath.Join(d, "x.db")
}

func (m *model) coin(p float64) bool { return m.rng.Float64() < p }

func (m *model) run(steps int) {
	t := m.t
	// The first machine makes the replica, on a store that answers.
	m.start(m.machines[0])
	if m.machines[0].live == nil {
		t.Fatal("the first machine did not start")
	}
	for step := range steps {
		op := m.step()
		t.Logf("step %d: %s", step, op)
		m.noteAll()
		m.checkStore()
		if step%10 == 9 {
			m.checkRestores()
		}
	}
	m.finish()
}

// step runs one step at random, and says what it did.
func (m *model) step() string {
	live := m.liveMachines()
	idle := slices.DeleteFunc(slices.Clone(m.machines), func(mc *machine) bool { return mc.live != nil })
	pick := func(ms []*machine) *machine { return ms[m.rng.IntN(len(ms))] }
	var writing []*machine
	for _, mc := range live {
		if mc.live.r.stopped.Load() == nil {
			writing = append(writing, mc)
		}
	}
	m.mu.Lock()
	held := len(m.held)
	m.mu.Unlock()
	disks := slices.ContainsFunc(m.machines, func(mc *machine) bool { return mc.disk != "" })
	// The steps that can run now, each with its weight: with no machine
	// that writes, a start is likely.
	type op struct {
		weight int
		run    func() string
	}
	var ops []op
	if len(live) > 0 {
		ops = append(ops,
			op{25, func() string { mc := pick(live); m.write(mc); return fmt.Sprintf("machine %d writes", mc.id) }},
			op{15, func() string { mc := pick(live); m.sync(mc); return fmt.Sprintf("machine %d syncs", mc.id) }},
			op{3, func() string { mc := pick(live); m.crash(mc); return fmt.Sprintf("machine %d crashes", mc.id) }},
			op{3, func() string { mc := pick(live); m.close(mc); return fmt.Sprintf("machine %d closes", mc.id) }},
			op{5, func() string { return m.flaky(pick(live)) }},
			op{2, func() string { return m.twin(pick(live)) }},
		)
	}
	ops = append(ops, op{12, func() string {
		d := []time.Duration{0, 10 * time.Second, time.Minute, 5 * time.Minute, 11 * time.Minute, 31 * time.Minute, 61 * time.Minute}[m.rng.IntN(7)]
		m.clock.Add(d)
		for _, mc := range live {
			m.maintain(mc)
		}
		return fmt.Sprintf("the clock moves %v, and the work on the replica runs", d)
	}})
	if len(idle) > 0 {
		w := 8
		if len(writing) == 0 {
			w = 60
		}
		ops = append(ops, op{w, func() string {
			mc := pick(idle)
			m.start(mc)
			return fmt.Sprintf("machine %d starts: %v", mc.id, mc.live != nil)
		}})
		if disks {
			ops = append(ops, op{1, func() string {
				mc := pick(idle)
				m.removeLocal(mc)
				return fmt.Sprintf("machine %d removes its database", mc.id)
			}})
		}
	}
	if held > 0 {
		ops = append(ops, op{8, m.release})
	}
	if len(m.machines) < 4 && disks {
		ops = append(ops, op{2, m.clone})
	}
	sum := 0
	for _, o := range ops {
		sum += o.weight
	}
	n := m.rng.IntN(sum)
	for _, o := range ops {
		if n < o.weight {
			return o.run()
		}
		n -= o.weight
	}
	panic("no step")
}

// flaky makes the process of mc hold some of its writes, and lose the
// answers of some, or stops that.
func (m *model) flaky(mc *machine) string {
	a := mc.live.api
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.hold+a.lose > 0 {
		a.hold, a.lose = 0, 0
	} else {
		a.hold, a.lose = 0.3, 0.2
	}
	return fmt.Sprintf("machine %d holds %v and loses %v of its writes", mc.id, a.hold, a.lose)
}

func (m *model) liveMachines() []*machine {
	var out []*machine
	for _, mc := range m.machines {
		if mc.live != nil {
			out = append(out, mc)
		}
	}
	return out
}

// start starts a process on a copy of the disk of mc, after the exit the
// last error of its Start names, most of the time: Restore with TakeOver
// after ErrOtherWriter, keeping the database of the disk half of those
// times (design 6.9), and Restore after ErrNeedsRestore.
func (m *model) start(mc *machine) {
	t := m.t
	name := m.newPath()
	if mc.disk != "" {
		copyDisk(t, mc.disk, name)
	}
	mc.disk = name
	api := &modelAPI{m: m, mem: m.mem}
	cfg := m.cfg
	cfg.api = api
	cfg.OnError = m.onError
	switch {
	case mc.otherWriter && m.coin(0.8):
		m.restore(mc, name, cfg, true, m.coin(0.5))
	case mc.needsRestore && m.coin(0.8):
		m.restore(mc, name, cfg, false, false)
	}
	var opts []Option
	if m.coin(0.1) {
		opts = append(opts, RestoreIfEmpty())
	}
	r, err := startReplica(m.ctx, name, cfg.with(opts...))
	if err != nil {
		var ow *OtherWriterError
		mc.otherWriter, mc.needsRestore = errors.As(err, &ow), errors.Is(err, ErrNeedsRestore)
		if ow != nil && ow.Fork != nil {
			m.checkFork(mc, *ow.Fork)
		}
		m.checkErr("Start", err)
		t.Logf("machine %d: Start: %v", mc.id, err)
		return
	}
	mc.otherWriter, mc.needsRestore = false, false
	mc.live = &incarnation{r: r, api: api, name: name}
	m.note(mc)
}

// restore runs Restore on the disk of mc at name, as a person does after
// the error of a Start: it moves the database aside, restores the latest
// state, with takeOver when another machine wrote the replica last, and
// with keep puts the database of the disk back over it, which the next
// Start uploads as a full copy. When Restore fails, the database of the
// disk goes back as it was.
func (m *model) restore(mc *machine, name string, cfg config, takeOver, keep bool) {
	t := m.t
	files := []string{"", "-wal", "-shm"}
	move := func(from, to string) {
		for _, s := range files {
			if err := os.Rename(from+s, to+s); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
	}
	mine := name + ".mine"
	move(name, mine)
	var opts []RestoreOption
	if takeOver {
		opts = append(opts, TakeOver())
	}
	p, err := Restore(m.ctx, name, cfg.store(), opts...)
	if err != nil {
		m.checkErr("Restore", err)
		t.Logf("machine %d: Restore: %v", mc.id, err)
		keep = true
	} else {
		t.Logf("machine %d: Restore (take over %v, keep %v) at TXID %d", mc.id, takeOver, keep, p.TXID)
		// The TXIDs after the end of the replica are given out again.
		mc.dumps = map[uint64]string{}
	}
	if keep {
		for _, s := range files {
			if err := os.Remove(name + s); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
		move(mine, name)
	}
}

// write writes to the database of mc: it fails with ErrStopped once
// replication stopped, and goes through before.
func (m *model) write(mc *machine) {
	inc := mc.live
	stopped := inc.r.stopped.Load() != nil
	q := fmt.Sprintf("CREATE TABLE IF NOT EXISTS t(x); INSERT INTO t(x) VALUES (randomblob(%d))", 50+m.rng.IntN(3000))
	if m.coin(0.2) {
		q += fmt.Sprintf("; DELETE FROM t WHERE rowid %% 7 = %d", m.rng.IntN(7))
	}
	_, err := inc.r.db.Exec(q)
	switch {
	case stopped && !errors.Is(err, ErrStopped):
		m.t.Fatalf("machine %d: a write after replication stopped: %v", mc.id, err)
	case !stopped && err != nil:
		m.t.Fatalf("machine %d: write: %v", mc.id, err)
	}
}

// sync syncs mc: nil only while replication goes on, and then the state of
// the database restores at the TXID staged (I5).
func (m *model) sync(mc *machine) {
	inc := mc.live
	stopped := inc.r.stopped.Load() != nil
	before := dumpDB(m.t, inc.r.db)
	err := inc.r.Sync(m.ctx)
	m.note(mc)
	if err != nil {
		if stopped && !errors.Is(err, ErrStopped) {
			m.t.Fatalf("machine %d: Sync after replication stopped: %v", mc.id, err)
		}
		m.checkErr("Sync", err)
		return
	}
	if stopped {
		m.t.Fatalf("machine %d: Sync returned nil after replication stopped", mc.id)
	}
	st := inc.r.Status()
	key := stateKey{st.Replica, inc.r.c.Durable()}
	if st.Latest.TXID < key.txid {
		m.t.Fatalf("machine %d: Sync returned nil with TXID %d staged and %d confirmed", mc.id, key.txid, st.Latest.TXID)
	}
	s := synced{key: key, dump: before}
	m.synced = append(m.synced, s)
	m.checkSynced(s, true)
}

func (m *model) maintain(mc *machine) {
	_, err := mc.live.r.maintain(m.ctx)
	m.note(mc)
	if err != nil {
		m.checkErr("the work on the replica", err)
	}
}

// crash ends the process of mc where it is: from now on, none of its
// requests reaches the store, but those held still land when released.
func (m *model) crash(mc *machine) {
	inc := mc.live
	inc.api.mu.Lock()
	inc.api.dead = true
	inc.api.mu.Unlock()
	mc.live = nil
	m.crashed = append(m.crashed, inc)
}

// close ends the process of mc with db.Close, which uploads what is left.
func (m *model) close(mc *machine) {
	inc := mc.live
	before := dumpDB(m.t, inc.r.db)
	err := inc.r.Close()
	mc.live = nil
	if d := inc.r.c.Durable(); d != inc.durable {
		m.noteDump(mc, inc, d, before)
	}
	if err != nil {
		m.checkErr("db.Close", err)
	}
}

// release lands a request held, at random.
func (m *model) release() string {
	m.mu.Lock()
	if len(m.held) == 0 {
		m.mu.Unlock()
		return "nothing held to release"
	}
	i := m.rng.IntN(len(m.held))
	f := m.held[i]
	m.held = slices.Delete(m.held, i, i+1)
	m.mu.Unlock()
	f()
	return "a held request lands"
}

// clone makes a new machine from an image of the disk of another, as it
// is now: while its process runs, or as it left it.
func (m *model) clone() string {
	var from []*machine
	for _, mc := range m.machines {
		if mc.disk != "" {
			from = append(from, mc)
		}
	}
	if len(from) == 0 {
		return "nothing to clone"
	}
	src := from[m.rng.IntN(len(from))]
	name := m.newPath()
	copyDisk(m.t, src.disk, name)
	mc := &machine{id: len(m.machines), disk: name, dumps: cloneDumps(src.dumps)}
	m.machines = append(m.machines, mc)
	return fmt.Sprintf("machine %d is an image of the disk of machine %d", mc.id, src.id)
}

// twin has a twin of mc, a clone of its memory, write the next version of
// the head over the version mc wrote last: the same lists, an attempt of
// its own. mc then stops at its next write of the head, with a fork that
// is a lower bound.
func (m *model) twin(mc *machine) string {
	inc := mc.live
	if inc.r.stopped.Load() != nil {
		return fmt.Sprintf("machine %d stopped: no twin", mc.id)
	}
	key := m.path + "/head"
	raw, etag, ok := m.mem.Object(key)
	if !ok {
		m.t.Fatal("no head")
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		m.t.Fatal(err)
	}
	if inc.r.com.Base().Head.Version != h.Version {
		return fmt.Sprintf("machine %d does not write the head now: no twin", mc.id)
	}
	next := h
	next.Version++
	next.Prev = sha256.Sum256(raw)
	if _, err := rand.Read(next.Writer.Attempt[:]); err != nil {
		m.t.Fatal(err)
	}
	b, err := history.EncodeHead(next)
	if err != nil {
		m.t.Fatal(err)
	}
	if _, err := m.mem.PutObject(m.ctx, key, bytes.NewReader(b), int64(len(b)), s3.PutOptions{IfMatch: new(etag)}); err != nil {
		m.t.Fatal(err)
	}
	inc.twinned = true
	return fmt.Sprintf("a twin of machine %d writes version %d of the head", mc.id, next.Version)
}

// removeLocal runs RemoveLocal on the disk of mc, which no process runs
// on: the next Start makes a new staging folder, of a new lineage.
func (m *model) removeLocal(mc *machine) {
	if mc.disk == "" {
		return
	}
	name := m.newPath()
	copyDisk(m.t, mc.disk, name)
	mc.disk = name
	rm, err := RemoveLocal(m.ctx, name, m.cfg.store())
	if err != nil {
		m.checkErr("RemoveLocal", err)
		m.t.Logf("machine %d: RemoveLocal: %v", mc.id, err)
		return
	}
	if rm.Fork != nil {
		m.checkFork(mc, *rm.Fork)
	}
	mc.dumps = map[uint64]string{}
	mc.otherWriter, mc.needsRestore = false, false
}

// finish lands every request held, has each machine that runs sync, and
// checks the store and the restores once more, then closes the machines:
// the replica restores to the database of the one that writes it.
func (m *model) finish() {
	t := m.t
	m.mu.Lock()
	held := m.held
	m.held = nil
	m.mu.Unlock()
	for _, f := range held {
		f()
	}
	for _, mc := range m.liveMachines() {
		a := mc.live.api
		a.mu.Lock()
		a.hold, a.lose = 0, 0
		a.mu.Unlock()
		m.sync(mc)
	}
	m.noteAll()
	m.checkStore()
	m.checkRestores()
	for _, s := range m.synced {
		m.checkSynced(s, false)
	}
	// The writer: the process that wrote the head now. Another may not
	// know yet that it was taken over, as it wrote no head since.
	var writer *machine
	version := head(t, m.cfg).Version
	for _, mc := range m.liveMachines() {
		if mc.live.r.stopped.Load() == nil && mc.live.r.com.Base().Head.Version == version {
			if writer != nil {
				t.Fatalf("machines %d and %d both write the replica", writer.id, mc.id)
			}
			writer = mc
		}
	}
	if writer == nil {
		return
	}
	want := dumpDB(t, writer.live.r.db)
	m.close(writer)
	m.checkStore()
	out, _ := restoreTo(t, m.cfg, restoreAt{})
	if got := dump(t, out); got != want {
		t.Fatalf("the replica restores\n%s\nmachine %d, which writes it, holds\n%s", got, writer.id, want)
	}
}

// closeAll closes every process the model started, its requests failing.
func (m *model) closeAll() {
	for _, mc := range m.machines {
		if mc.live != nil {
			m.crash(mc)
		}
	}
	for _, inc := range m.crashed {
		inc.r.Close()
	}
}

// onError is OnError of the machines: an error that says a version failed
// its checks is a bug.
func (m *model) onError(err error) {
	if errors.Is(err, headcas.ErrCheck) {
		m.mu.Lock()
		m.bugs = append(m.bugs, err)
		m.mu.Unlock()
	}
}

// checkErr fails the test on an error that only a bug gives: a version
// that fails its checks, a head that is missing (no step deletes it), or
// a store taken for one that does not keep conditional writes.
func (m *model) checkErr(what string, err error) {
	m.t.Helper()
	if errors.Is(err, headcas.ErrCheck) || errors.Is(err, ErrHeadMissing) || errors.Is(err, ErrNoConditionalWrites) {
		m.t.Fatalf("%s: %v", what, err)
	}
}

// note notes what the database of mc held at the TXID its process staged
// last, when that moved on.
func (m *model) note(mc *machine) {
	inc := mc.live
	if inc == nil {
		return
	}
	if d := inc.r.c.Durable(); d != inc.durable {
		m.noteDump(mc, inc, d, dumpDB(m.t, inc.r.db))
	}
	if st := inc.r.Status(); st.Err != nil {
		m.checkErr("Status", st.Err)
	}
	if !inc.stopped && inc.r.stopped.Load() != nil {
		inc.stopped = true
		m.stoppedNow(mc)
	}
}

func (m *model) noteAll() {
	for _, mc := range m.machines {
		m.note(mc)
	}
	m.mu.Lock()
	bugs := m.bugs
	m.mu.Unlock()
	if len(bugs) > 0 {
		m.t.Fatalf("a bug: %v", errors.Join(bugs...))
	}
}

func (m *model) noteDump(mc *machine, inc *incarnation, txid uint64, dump string) {
	inc.durable = txid
	key := stateKey{inc.r.Status().Replica, txid}
	if m.staged[key] == nil {
		m.staged[key] = map[string]bool{}
	}
	m.staged[key][dump] = true
	mc.dumps[txid] = dump
}

// stoppedNow checks a process whose replication stopped: another machine
// or a twin took the replica over, and the fork point restores to what
// the database held there.
func (m *model) stoppedNow(mc *machine) {
	t := m.t
	inc := mc.live
	st := inc.r.Status()
	var to *TakenOverError
	if !errors.As(st.Err, &to) {
		t.Fatalf("machine %d stopped: %v", mc.id, st.Err)
	}
	if st.Fork == nil || *st.Fork != to.Fork {
		t.Fatalf("machine %d: Status.Fork %v, the error %v", mc.id, st.Fork, to.Fork)
	}
	if inc.twinned && !to.Fork.LowerBound && !to.Fork.BeforeOldest {
		// Another machine may have taken over after the twin: then the
		// fork is its start mark.
		t.Logf("machine %d, under a twin, stopped with the fork %v", mc.id, to.Fork)
	}
	m.checkFork(mc, to.Fork)
}

// checkFork checks that the fork point f of mc restores, to what its
// database held there when it staged that TXID.
func (m *model) checkFork(mc *machine, f ForkPoint) {
	if f.BeforeOldest || f.TXID == 0 {
		return
	}
	got, ok := m.restoreAt(f.TXID)
	if !ok {
		return
	}
	if want, ok := mc.dumps[f.TXID]; ok && got != want {
		m.t.Fatalf("machine %d: the fork point %v restores\n%s\nthe database held\n%s", mc.id, f, got, want)
	}
}

// checkSynced checks that the state of a Sync that returned nil restores:
// at once (now), or later, when retention or a merge may have made the
// TXID one no restore stops at.
func (m *model) checkSynced(s synced, now bool) {
	if h := head(m.t, m.cfg); h.Replica.String() != s.key.replica {
		return
	}
	got, ok := m.restoreAt(s.key.txid)
	if !ok {
		if now {
			m.t.Fatalf("TXID %d, which Sync returned nil for, does not restore", s.key.txid)
		}
		return
	}
	if got != s.dump {
		m.t.Fatalf("TXID %d, which Sync returned nil for, restores\n%s\nthe database held\n%s", s.key.txid, got, s.dump)
	}
}

// checkStore checks every version of the head the store took since the
// last check, what the head names now, and its start marks.
func (m *model) checkStore() {
	t := m.t
	t.Helper()
	vs := m.mem.Versions(m.path + "/head")
	for ; m.checked < len(vs); m.checked++ {
		i := m.checked
		v := vs[i]
		meta := m.metaOf(i, v.Body)
		if v.IfNoneMatch {
			if i > 0 {
				t.Fatalf("version %d of the head made a new replica", i)
			}
			if err := history.CheckFirst(meta); err != nil {
				t.Fatalf("the first version of the head: %v", err)
			}
		} else {
			if i == 0 || v.IfMatch != vs[i-1].ETag {
				t.Fatalf("version %d of the head written over %q, not over the version before (R1)", i, v.IfMatch)
			}
			if err := history.CheckNext(m.prev, meta, m.rules(meta, v.Time)); err != nil {
				t.Fatalf("version %d of the head after the one before (I1, I3, I9): %v\nbefore: %+v\nafter: %+v", i, err, m.prev.Head, meta.Head)
			}
			for _, k := range modelNamedFiles(m.prev) {
				if !slices.Contains(modelNamedFiles(meta), k) {
					m.gone[k] = true
				}
			}
		}
		m.prev = meta
	}
	// I7: what the head names is there.
	now := meta(t, m.cfg)
	for k := range named(t, m.cfg, now) {
		if _, _, ok := m.mem.Object(k); !ok {
			t.Fatalf("%s, which the head names, is not in the store (I7)", k)
		}
	}
	m.checkLog(now)
	// I10: each start mark after the oldest snapshot restores.
	oldest := uint64(0)
	for _, f := range now.Files() {
		if f.Level == history.Snapshot && (oldest == 0 || f.Max < oldest) {
			oldest = f.Max
		}
	}
	for _, k := range now.Head.Marks {
		if k.Start != (history.Span{}) && k.TXID >= oldest {
			if _, err := now.Plan(k.TXID); err != nil {
				t.Fatalf("the start mark at TXID %d does not restore (I10): %v", k.TXID, err)
			}
		}
	}
}

// checkLog checks the log of the replica the head names (I2, I7, I14):
// above the floor its objects are there one a sequence number, with none
// after the first one missing, and each goes on from the one before: a
// data object holds the next TXID, applies to the state before it (a full
// one to any), and was staged no earlier, and a fence follows the state
// before it, in an epoch no lower. The objects after the end the head
// names are no more than a writer counts before it writes the head, with
// the fences of the takeovers that take them in.
func (m *model) checkLog(now history.Meta) {
	t := m.t
	t.Helper()
	h := now.Head
	l := history.Layout{Path: m.path, Replica: h.Replica}
	last := h.Floor
	for _, k := range m.mem.Keys() {
		if !strings.HasPrefix(k, l.Logs()) {
			continue
		}
		key, err := l.Parse(k)
		if err != nil {
			t.Fatalf("%s, under the log: %v", k, err)
		}
		last = max(last, key.Seq)
	}
	var (
		known bool
		txid  uint64
		state lsr.State
		at    int64
		epoch uint64
	)
	for seq := h.Floor + 1; seq <= last; seq++ {
		body, _, ok := m.mem.Object(l.Log(seq))
		if !ok {
			t.Fatalf("the log object at %d is missing, and the one at %d is there (I2)", seq, last)
		}
		if f, err := lsr.DecodeFence(body); err == nil {
			if known && (f.TXID != txid || f.State != state || f.Epoch < epoch) {
				t.Fatalf("the fence at %d follows TXID %d %v of epoch %d, after TXID %d %v of epoch %d (I2)", seq, f.TXID, f.State, f.Epoch, txid, state, epoch)
			}
			known, txid, state, epoch = true, f.TXID, f.State, f.Epoch
			continue
		}
		hdr, post, err := lsr.ReadEnds(bytes.NewReader(body), int64(len(body)))
		if err != nil {
			t.Fatalf("the log object at %d: %v", seq, err)
		}
		if known && (hdr.MinTXID != txid+1 || !hdr.Full && hdr.Pre != state || hdr.Time < at) {
			t.Fatalf("the log object at %d holds TXID %d from %v at %d, after TXID %d %v at %d (I2)", seq, hdr.MinTXID, hdr.Pre, hdr.Time, txid, state, at)
		}
		known, txid, state, at = true, hdr.MaxTXID, post, hdr.Time
	}
	if n := last - max(h.End.Seq, h.Floor); n > uint64(tailCap+64) {
		t.Fatalf("%d log objects after the end of the head, at %d (I14)", n, h.End.Seq)
	}
}

// checkDelete checks a delete of key, a process of the model sends it,
// against the versions of the head the store took (I6): a log object is
// deleted once the floor of a version passed it, and any other key once
// a version no longer named it, the grace after that version, and never
// while the head names it. A key no version named, an orphan, is not
// checked. It runs on the goroutines of the replicator: what it finds is
// a bug the next step reports.
func (m *model) checkDelete(key string) {
	grace := defaultSchedule(m.cfg.Retention).grace
	now := m.clock.Now()
	var off time.Time // when the version that took key off was written
	named, live := false, false
	for i, v := range m.mem.Versions(m.path + "/head") {
		h, err := history.DecodeHead(v.Body)
		if err != nil {
			m.bug(fmt.Errorf("version %d of the head: %w", i, err))
			return
		}
		l := history.Layout{Path: m.path, Replica: h.Replica}
		k, err := l.Parse(key)
		if err != nil {
			live = false // of another replica
			continue
		}
		if k.Kind == history.KeyLog {
			live = k.Seq > h.Floor
		} else {
			meta, err := m.metaAt(i, v.Body)
			if err != nil {
				m.bug(err)
				return
			}
			live = slices.Contains(modelNamedFiles(meta), k)
		}
		switch {
		case live:
			named, off = true, time.Time{}
		case (named || k.Kind == history.KeyLog) && off.IsZero():
			named, off = true, v.Time
		}
	}
	switch {
	case live:
		m.bug(fmt.Errorf("%s deleted while the head names it (I6)", key))
	case named && now.Before(off.Add(grace)):
		m.bug(fmt.Errorf("%s deleted at %v, %v after a version took it off the lists, before the grace of %v (I6)", key, now, now.Sub(off), grace))
	}
}

// metaAt is version i of the head, raw, with its manifest, or an error.
func (m *model) metaAt(i int, raw []byte) (history.Meta, error) {
	h, err := history.DecodeHead(raw)
	if err != nil {
		return history.Meta{}, fmt.Errorf("version %d of the head: %w", i, err)
	}
	meta := history.Meta{Head: h}
	if r := h.Manifest; r != nil {
		l := history.Layout{Path: m.path, Replica: h.Replica}
		vs := m.mem.Versions(l.Manifest(r.Epoch, r.N))
		if len(vs) == 0 {
			return meta, fmt.Errorf("version %d of the head names the manifest %s, never written", i, l.Manifest(r.Epoch, r.N))
		}
		if meta.Manifest, err = history.DecodeManifest(vs[0].Body, r.SHA256); err != nil {
			return meta, fmt.Errorf("version %d of the head: %w", i, err)
		}
	}
	return meta, nil
}

// bug notes err, which noteAll reports.
func (m *model) bug(err error) {
	m.mu.Lock()
	m.bugs = append(m.bugs, err)
	m.mu.Unlock()
}

// metaOf is version i of the head, raw, with its manifest.
func (m *model) metaOf(i int, raw []byte) history.Meta {
	meta, err := m.metaAt(i, raw)
	if err != nil {
		m.t.Fatal(err)
	}
	return meta
}

// rules are what CheckNext needs to check next, written at now: the
// times of the schedule, the level 0 files next appends and the state
// after each level 0 file of its epoch, as the store has them, and the
// keys a version took off the lists.
func (m *model) rules(next history.Meta, now time.Time) history.Rules {
	h := next.Head
	l := history.Layout{Path: m.path, Replica: h.Replica}
	// ends reads the data object at seq, which holds TXID t.
	ends := func(seq, t uint64) (lsr.Header, lsr.State, bool) {
		vs := m.mem.Versions(l.Log(seq))
		if len(vs) == 0 {
			return lsr.Header{}, lsr.State{}, false
		}
		hdr, post, err := lsr.ReadEnds(bytes.NewReader(vs[0].Body), int64(len(vs[0].Body)))
		if err != nil || hdr.MinTXID != t {
			m.t.Fatalf("the data object of TXID %d at %d: %+v %v", t, seq, hdr, err)
		}
		return hdr, post, true
	}
	// Each sequence number the version appends holds a fence, or else the
	// data object of the next TXID.
	var appended []history.Appended
	t := m.prev.Head.End.TXID
	for seq := m.prev.Head.End.Seq + 1; seq <= h.End.Seq; seq++ {
		vs := m.mem.Versions(l.Log(seq))
		if len(vs) == 0 {
			m.t.Fatalf("version %d of the head appends sequence number %d, never written (I3)", h.Version, seq)
		}
		if f, err := lsr.DecodeFence(vs[0].Body); err == nil {
			appended = append(appended, history.Appended{Fence: &history.Fence{Replica: f.Replica, Epoch: f.Epoch, TXID: f.TXID, State: f.State}})
			continue
		}
		t++
		hdr, post, ok := ends(seq, t)
		if !ok {
			m.t.Fatalf("version %d of the head appends TXID %d of epoch %d, never written (I3)", h.Version, t, h.Epoch)
		}
		appended = append(appended, history.Appended{Header: hdr, Post: post})
	}
	s := defaultSchedule(m.cfg.Retention)
	r := s.rules(now)
	r.Appended = appended
	r.Dropped = func(k history.Key) bool { return m.gone[k] }
	r.Confirmed = func(t uint64) (lsr.State, bool) {
		// The data objects of this epoch go on one a sequence number from
		// its run, also before the TXIDs the run still names.
		for _, run := range h.Runs {
			if run.Open() || run.Epoch != h.Epoch || t > run.Last() || run.Lo+t <= run.TXID {
				continue
			}
			vs := m.mem.Versions(l.Log(run.Lo + t - run.TXID))
			if len(vs) == 0 {
				return lsr.State{}, false
			}
			hdr, post, err := lsr.ReadEnds(bytes.NewReader(vs[0].Body), int64(len(vs[0].Body)))
			return post, err == nil && hdr.MinTXID == t && hdr.MaxTXID == t
		}
		return lsr.State{}, false
	}
	return r
}

// checkRestores restores the latest state and one at a TXID at random,
// and checks what they give.
func (m *model) checkRestores() {
	t := m.t
	h := head(t, m.cfg)
	if _, ok := m.restoreAt(0); !ok {
		t.Fatal("the latest state does not restore")
	}
	if h.End.TXID > 1 {
		m.restoreAt(1 + m.rng.Uint64N(h.End.TXID))
	}
}

// restoreAt restores the state at txid, the latest for 0, and gives it:
// false when the replica no longer restores to that TXID (a merged file
// holds it, or it is before the oldest snapshot). A state is one a
// machine staged (I8), and the same each time (I1).
func (m *model) restoreAt(txid uint64) (string, bool) {
	t := m.t
	t.Helper()
	m.n++
	out := filepath.Join(m.dir, fmt.Sprintf("r%d.db", m.n))
	var opts []RestoreOption
	if txid > 0 {
		opts = append(opts, AtTXID(txid))
	}
	p, err := RestoreFile(m.ctx, out, m.cfg.store(), opts...)
	if txid > 0 && (errors.Is(err, history.ErrUnreachable) || errors.Is(err, history.ErrBeforeSnapshot)) {
		return "", false
	}
	if err != nil {
		t.Fatalf("restore at TXID %d (I8, I5): %v", txid, err)
	}
	got := dump(t, out)
	os.Remove(out)
	key := stateKey{head(t, m.cfg).Replica.String(), p.TXID}
	if was, ok := m.seen[key]; ok && was != got {
		t.Fatalf("TXID %d restores\n%s\nand restored before\n%s\n(I1)", p.TXID, got, was)
	}
	m.seen[key] = got
	if ds := m.staged[key]; len(ds) > 0 && !ds[got] {
		t.Fatalf("TXID %d restores a state no machine staged there (I8):\n%s", p.TXID, got)
	}
	return got, true
}

// modelNamedFiles is the keys of the manifest and the files m names.
func modelNamedFiles(m history.Meta) []history.Key {
	var out []history.Key
	if r := m.Head.Manifest; r != nil {
		out = append(out, history.Key{Kind: history.KeyManifest, Epoch: r.Epoch, N: r.N})
	}
	for _, f := range m.Files() {
		out = append(out, f.Key())
	}
	return out
}

func cloneDumps(m map[uint64]string) map[uint64]string {
	out := make(map[uint64]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// copyDisk copies the database from, its WAL and its staging folder, to
// the database to, as an image of the disk would hold them: the shared
// memory, which SQLite builds again from the WAL, is left out.
func copyDisk(t *testing.T, from, to string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal"} {
		b, err := os.ReadFile(from + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(to+suffix, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(from + "-replica"); err == nil {
		copyDir(t, to+"-replica", from+"-replica")
	}
}

// dumpDB is dump, of a database open in the test.
func dumpDB(t *testing.T, db *sql.DB) string {
	t.Helper()
	var b strings.Builder
	rows, err := db.Query("SELECT name, sql FROM sqlite_schema WHERE type = 'table' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var n, s string
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, n)
		fmt.Fprintln(&b, s)
	}
	rows.Close()
	for _, tb := range tables {
		var s sql.NullString
		if err := db.QueryRow("SELECT group_concat(hex(x), ',') FROM (SELECT x FROM " + tb + " ORDER BY rowid)").Scan(&s); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&b, tb, s.String)
	}
	return b.String()
}

// modelAPI is the store as one process of the model reaches it: a PUT may
// be held, to land when a step releases it, or land and lose its answer.
// Once the process crashed, nothing it sends reaches the store.
type modelAPI struct {
	m   *model
	mem *s3mem.Store

	mu         sync.Mutex
	dead       bool
	hold, lose float64
}

func noAnswer(op, key string) error { return fmt.Errorf("model: %s %s: %w", op, key, s3.ErrNoAnswer) }

func (a *modelAPI) isDead() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.dead
}

func (a *modelAPI) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	a.mu.Lock()
	dead, hold, lose := a.dead, a.hold, a.lose
	a.mu.Unlock()
	if dead {
		return "", noAnswer("PUT", key)
	}
	a.m.mu.Lock()
	x := a.m.faults.Float64()
	a.m.mu.Unlock()
	switch {
	case x < hold:
		b, err := io.ReadAll(io.NewSectionReader(body, 0, size))
		if err != nil {
			return "", err
		}
		a.m.mu.Lock()
		a.m.held = append(a.m.held, func() {
			a.mem.PutObject(context.Background(), key, bytes.NewReader(b), int64(len(b)), opt)
		})
		a.m.mu.Unlock()
		return "", noAnswer("PUT", key)
	case x < hold+lose:
		if _, err := a.mem.PutObject(ctx, key, body, size, opt); err != nil {
			return "", err
		}
		return "", noAnswer("PUT", key)
	}
	return a.mem.PutObject(ctx, key, body, size, opt)
}

func (a *modelAPI) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	if a.isDead() {
		return nil, "", noAnswer("GET", key)
	}
	return a.mem.GetObject(ctx, key, limit)
}

func (a *modelAPI) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if a.isDead() {
		return nil, noAnswer("GET", key)
	}
	return a.mem.Get(ctx, key, off, n)
}

func (a *modelAPI) Head(ctx context.Context, key string) (s3.Info, error) {
	if a.isDead() {
		return s3.Info{}, noAnswer("HEAD", key)
	}
	return a.mem.Head(ctx, key)
}

func (a *modelAPI) HeadOnce(ctx context.Context, key string) (s3.Info, error) {
	return a.Head(ctx, key)
}

func (a *modelAPI) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	if a.isDead() {
		return func(yield func(s3.Object, error) bool) { yield(s3.Object{}, noAnswer("LIST", prefix)) }
	}
	return a.mem.List(ctx, prefix, startAfter)
}

func (a *modelAPI) Delete(ctx context.Context, key string) error {
	if a.isDead() {
		return noAnswer("DELETE", key)
	}
	a.m.checkDelete(key)
	return a.mem.Delete(ctx, key)
}

func (a *modelAPI) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	if a.isDead() {
		return nil, "", false, noAnswer("GET", key)
	}
	return a.mem.GetObjectIfNoneMatch(ctx, key, etag, limit)
}

// PutBytes may be held or lose its answer as PutObject.
func (a *modelAPI) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	a.mu.Lock()
	dead, hold, lose := a.dead, a.hold, a.lose
	a.mu.Unlock()
	if dead {
		return "", noAnswer("PUT", key)
	}
	a.m.mu.Lock()
	x := a.m.faults.Float64()
	a.m.mu.Unlock()
	switch {
	case x < hold:
		b := slices.Clone(b)
		a.m.mu.Lock()
		a.m.held = append(a.m.held, func() {
			a.mem.PutBytes(context.Background(), key, b, opt)
		})
		a.m.mu.Unlock()
		return "", noAnswer("PUT", key)
	case x < hold+lose:
		if _, err := a.mem.PutBytes(ctx, key, b, opt); err != nil {
			return "", err
		}
		return "", noAnswer("PUT", key)
	}
	return a.mem.PutBytes(ctx, key, b, opt)
}

func (a *modelAPI) CreateMultipartUpload(ctx context.Context, key string, opt s3.PutOptions) (string, error) {
	if a.isDead() {
		return "", noAnswer("CreateMultipartUpload", key)
	}
	return a.mem.CreateMultipartUpload(ctx, key, opt)
}

func (a *modelAPI) UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (string, error) {
	if a.isDead() {
		return "", noAnswer("UploadPart", key)
	}
	return a.mem.UploadPart(ctx, key, uploadID, num, body, sum)
}

func (a *modelAPI) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []s3.Part, ifNoneMatch bool) (string, error) {
	if a.isDead() {
		return "", noAnswer("CompleteMultipartUpload", key)
	}
	return a.mem.CompleteMultipartUpload(ctx, key, uploadID, parts, ifNoneMatch)
}

func (a *modelAPI) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	if a.isDead() {
		return noAnswer("AbortMultipartUpload", key)
	}
	return a.mem.AbortMultipartUpload(ctx, key, uploadID)
}

func (a *modelAPI) GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error) {
	if a.isDead() {
		return s3.Range{}, noAnswer("GET", key)
	}
	return a.mem.GetRange(ctx, key, off, n)
}
