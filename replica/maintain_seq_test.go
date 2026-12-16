// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// The head names what maintenance makes by a delta over the manifest it
// names (Recent and Gone): a manifest goes up when the delta grows past
// 64 entries, or a version names an L2 or takes a snapshot off, not with
// each merge into L1. Every TXID restores as before across each new
// manifest, and a restart reads the delta (TestVerifyReadsDelta holds
// Verify to it).
func TestManifestRebase(t *testing.T) {
	cfg := testConfig(t)
	cfg, cnt := countingStore(t, cfg)
	var manifests atomic.Int64
	put := func(key string) {
		if strings.Contains(key, "/m/") {
			manifests.Add(1)
		}
	}
	cnt.put.Store(&put)
	m := newMaintained(t, cfg)
	// The delta passes 64 entries before the merge into L2.
	m.r.sched.l2 = 2 * time.Hour
	var (
		refs      []history.ManifestRef
		maxDelta  int
		delta     bool
		lastDelta int
	)
	for i := range 150 * 3 {
		m.commit(i, 20*time.Second)
		v := meta(t, cfg)
		prevDelta := lastDelta
		n := len(v.Head.Recent) + len(v.Head.Gone)
		lastDelta = n
		maxDelta = max(maxDelta, n)
		delta = delta || n > 0
		if ref := *v.Head.Manifest; len(refs) == 0 || refs[len(refs)-1] != ref {
			refs = append(refs, ref)
			t.Logf("commit %d: manifest %d, delta before %d, files %v", i, ref.N, prevDelta, levels(meta(t, cfg)))
			// The minutes before the new manifest restore as before.
			if txid := m.r.Status().Uploaded; txid > 20 {
				m.restores(txid - 20)
			}
		}
	}
	t.Logf("manifests: %d put, %d named, the delta at most %d", manifests.Load(), len(refs), maxDelta)
	if !delta {
		t.Fatal("no version named a file by its delta")
	}
	if maxDelta > 64 {
		t.Fatalf("a delta of %d entries", maxDelta)
	}
	// The first manifest, the one after 64 merges into L1 and the one of
	// the L2: a manifest each minute is 150.
	if n := manifests.Load(); n > 4 || len(refs) < 3 {
		t.Fatalf("%d manifests put, %d named, want 3 or 4", n, len(refs))
	}
	if _, err := Verify(context.Background(), m.cfg.store()); err != nil {
		t.Fatal(err)
	}
	end := m.r.Status().Uploaded
	m.restores(end - 1)
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	m.commit(0, time.Second)
	sameAs(t, m.cfg, m.name)
}

// Verify looks for the files the head names in its delta as for those of
// the manifest: one of them gone, which the restore did not read, fails
// it.
func TestVerifyReadsDelta(t *testing.T) {
	ctx := context.Background()
	m := newMaintained(t, testConfig(t))
	m.r.sched.snapshots = 10 * time.Minute
	for i := range 45 {
		m.commit(i, 20*time.Second)
	}
	v := meta(t, m.cfg)
	snaps := v.Snapshots()
	newest := snaps[len(snaps)-1]
	i := slices.IndexFunc(v.Head.Recent, func(f history.File) bool {
		return f.Level == history.L1 && f.Max < newest.Max
	})
	if i < 0 {
		t.Fatalf("no L1 before the snapshot of TXID %d in the delta %v", newest.Max, v.Head.Recent)
	}
	if _, err := Verify(ctx, m.cfg.store()); err != nil {
		t.Fatal(err)
	}
	c, _, err := m.cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	key := m.r.com.Layout().Key(v.Head.Recent[i].Key())
	if err := c.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(ctx, m.cfg.store()); err == nil {
		t.Fatalf("Verify of a replica without %s, which the delta names", key)
	}
}

// settle runs the work of the next minutes, so that the tail is in the
// head and the merges into L1 are named.
func (m *maintained) settle() {
	m.t.Helper()
	for range 3 {
		m.clock.Add(time.Minute)
		m.maintain()
	}
}

// What is due to come off the lists wakes no version of its own: it goes
// with the version the next write brings, that of the next merge into L1.
func TestExpiryRidesL1(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	m.r.sched.snapshots = 1000 * time.Hour
	for i := range 6 {
		m.commit(i, 20*time.Second)
	}
	m.settle()
	before := head(t, m.cfg)
	// Idle past the time the data objects under the L1 files come off.
	m.clock.Add(31 * time.Minute)
	v := meta(t, m.cfg)
	if at, ok := v.TrimAt(m.r.sched.rules(m.clock.Now()), v.Head.End.TXID); !ok || m.clock.Now().Before(at) {
		t.Fatalf("nothing due to come off the lists (%v, %v)", at, ok)
	}
	for range 5 {
		m.maintain()
		m.clock.Add(time.Minute)
	}
	if h := head(t, m.cfg); h.Version != before.Version {
		t.Fatalf("version %d, after %d: written for what came due alone", h.Version, before.Version)
	}
	// A write: the version that takes it in takes the floor on too.
	m.commit(6, time.Minute)
	h := head(t, m.cfg)
	if h.Version != before.Version+1 || h.End.TXID != m.r.Status().Latest.TXID {
		t.Fatalf("version %d at TXID %d, want %d at %d", h.Version, h.End.TXID, before.Version+1, m.r.Status().Latest.TXID)
	}
	if h.Floor <= before.Floor {
		t.Fatalf("the floor at %d, before %d: what came due did not go with the version", h.Floor, before.Floor)
	}
	sameAs(t, m.cfg, m.name)
}

// A write now and then, far fewer than the objects that write the head:
// the merge into L1 that comes due writes the version that takes the tail
// in, and the next one names the merged file. Then an idle database gets
// no version more.
func TestSparseWritesAbsorbed(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	m.r.sched.snapshots = 1000 * time.Hour
	m.r.sched.l2 = 1000 * time.Hour
	m.commit(0, time.Second)
	m.settle()
	before := head(t, m.cfg)
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, m.r)
	latest := m.r.Status().Latest.TXID
	if h := head(t, m.cfg); h.Version != before.Version {
		t.Fatalf("the upload wrote version %d", h.Version)
	}
	m.clock.Add(time.Minute)
	m.maintain()
	if h := head(t, m.cfg); h.Version != before.Version+1 || h.End.TXID != latest {
		t.Fatalf("version %d ends at %d, want %d at %d", h.Version, h.End.TXID, before.Version+1, latest)
	}
	m.clock.Add(time.Minute)
	m.maintain()
	v := meta(t, m.cfg)
	if v.Head.Version != before.Version+2 || v.MergeStart(history.L1) != latest {
		t.Fatalf("version %d merged up to %d, want %d and %d", v.Head.Version, v.MergeStart(history.L1), before.Version+2, latest)
	}
	for range 120 {
		m.clock.Add(time.Minute)
		m.maintain()
	}
	if h := head(t, m.cfg); h.Version != before.Version+2 {
		t.Fatalf("version %d of an idle database, after %d", h.Version, before.Version+2)
	}
	sameAs(t, m.cfg, m.name)
}

// stagedNames is how the staging folder of the database name holds the
// staged file of each TXID from first to last: "staged", "kept", "both"
// or "gone".
func stagedNames(t *testing.T, name string, first, last uint64) []string {
	t.Helper()
	var got []string
	for txid := first; txid <= last; txid++ {
		staged := filepath.Join(capture.StageDir(name), capture.FileName(txid, txid))
		_, err := os.Stat(staged)
		_, kerr := os.Stat(capture.KeptName(staged))
		for _, e := range []error{err, kerr} {
			if e != nil && !errors.Is(e, os.ErrNotExist) {
				t.Fatal(e)
			}
		}
		switch {
		case err == nil && kerr == nil:
			got = append(got, "both")
		case err == nil:
			got = append(got, "staged")
		case kerr == nil:
			got = append(got, "kept")
		default:
			got = append(got, "gone")
		}
	}
	return got
}

// A file that counts keeps its name until a confirmed head names it: a
// restart finds the object of the tail by it, and a rename not synced may
// lose both names. Once named, it takes its kept name while a merge reads
// it. The chain start keeps its name. The first file of the new replica,
// which a head names, goes once the chain moves on from it.
func TestMaintRenamesProven(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	syncNow(t, m.r)
	for i := range 2 {
		run(t, m.r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, m.r)
	}
	if end := head(t, m.cfg).End.TXID; end != 1 {
		t.Fatalf("the head ends at %d: a sync wrote it", end)
	}
	last := m.r.Status().Uploaded
	if got, want := stagedNames(t, m.name, 1, last), []string{"gone", "staged", "staged", "staged"}; !slices.Equal(got, want) {
		t.Fatalf("the staged files of TXID 1 to %d are %v before a head names them, want %v", last, got, want)
	}
	writeHeadNow(t, m.r)
	if end := head(t, m.cfg).End.TXID; end != last {
		t.Fatalf("the head ends at %d, want %d", end, last)
	}
	if got, want := stagedNames(t, m.name, 1, last), []string{"gone", "kept", "kept", "staged"}; !slices.Equal(got, want) {
		t.Fatalf("the staged files of TXID 1 to %d are %v once named, want %v", last, got, want)
	}
}

// The chain start of a restart, the file of the end of the replica, stays
// as it is until the chain moves on from it: then it goes, as the head
// names it and no merge reads it after a restart.
func TestMaintChainTipKept(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 3 {
		m.commit(i, 20*time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	tip := m.r.Status().Uploaded
	if end := head(t, m.cfg).End.TXID; end != tip {
		t.Fatalf("the restart goes on from %d, and the head ends at %d", tip, end)
	}
	m.clock.Add(time.Minute)
	m.maintain()
	if got := stagedNames(t, m.name, tip, tip); got[0] != "staged" {
		t.Fatalf("the chain start of the restart is %s", got[0])
	}
	m.commit(10, 20*time.Second)
	if got := stagedNames(t, m.name, tip, tip+1); !slices.Equal(got, []string{"gone", "staged"}) {
		t.Fatalf("the files of TXID %d and %d are %v once the chain moved on", tip, tip+1, got)
	}
}

// headWatch gives see each head a write of the head sends, before it goes.
type headWatch struct {
	storeAPI
	see func(history.Head)
}

func (s *headWatch) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	if strings.HasSuffix(key, "/head") {
		b, err := io.ReadAll(io.NewSectionReader(body, 0, size))
		if err != nil {
			return "", err
		}
		if h, err := history.DecodeHead(b); err == nil {
			s.see(h)
		}
	}
	return s.storeAPI.PutObject(ctx, key, body, size, opt)
}

// A version of the head whose floor moves goes only once the staging
// folder is synced after the files the maintenance removed: a power loss
// after it brings none of them back, which the next start could compare
// with no object, and would move aside.
func TestFloorAfterUnsyncedDeletes(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("reads each write of the head to the store in memory")
	}
	var (
		mu       sync.Mutex
		stage    string
		unsynced []string // removed since the folder was synced
		floor    uint64
		moves    int
	)
	capture.SetTrace(func(c capture.Change) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case stage == "":
		case c.Kind == capture.ChangeRemove && filepath.Dir(c.Path) == stage:
			unsynced = append(unsynced, filepath.Base(c.Path))
		case c.Kind == capture.ChangeDirSync && c.Path == stage:
			unsynced = nil
		}
	})
	defer capture.SetTrace(nil)
	cfg.api = &headWatch{storeAPI: cfg.api, see: func(h history.Head) {
		mu.Lock()
		defer mu.Unlock()
		if h.Floor > floor {
			moves++
			if len(unsynced) > 0 {
				t.Errorf("the head moves the floor to %d with %v removed and not synced", h.Floor, unsynced)
			}
			floor = h.Floor
		}
	}}
	m := newMaintained(t, cfg)
	mu.Lock()
	// The folder as the capturer names it in its changes: the path of the
	// database resolved, which on darwin is not the one t.TempDir gives.
	stage = m.r.c.Dir()
	mu.Unlock()
	// Busy, then idle: no new staged file syncs the folder between the
	// removals a confirmed head makes and the next version.
	for i := range 90 {
		m.commit(i, 20*time.Second)
	}
	for range 45 {
		m.clock.Add(time.Minute)
		m.maintain()
	}
	mu.Lock()
	defer mu.Unlock()
	if moves == 0 {
		t.Fatal("the floor never moved")
	}
	t.Logf("the floor moved %d times, to %d", moves, floor)
}

// A start puts a mark at the end of the replica, which no merge needs to
// end at: the floor moves past it once the merged files hold it, the
// versions pass their checks, and the work on the replica goes on.
func TestFloorNotAtMark(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 10 {
		m.commit(i, 20*time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	mark := m.r.Status().Uploaded
	if !slices.ContainsFunc(meta(t, m.cfg).Head.Marks, func(k history.Mark) bool { return k.TXID == mark }) {
		t.Fatalf("no mark at TXID %d after the restart: %v", mark, meta(t, m.cfg).Head.Marks)
	}
	for i := range 150 {
		m.commit(i, 20*time.Second)
	}
	var off error
	if err := m.r.held(context.Background(), func() error { off = m.r.maint.off; return nil }); err != nil {
		t.Fatal(err)
	}
	if off != nil {
		t.Fatalf("the work on the replica stopped: %v", off)
	}
	v := meta(t, m.cfg)
	if first := v.Head.Runs[0].First(); first <= mark+1 {
		t.Fatalf("the run starts at %d, the mark at %d", first, mark)
	}
	m.restores(m.r.Status().Uploaded - 10)
}

// A replica left idle with its floor at its end, the log object of the end
// deleted, as a writer leaves it when its chain start was staged after the
// end: another disk takes it over by the merged files alone, and goes on.
func TestTakeOverIdleFloorAtEnd(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	var m *maintained
	cfg.maintHook = func(v *history.Meta) {
		h := &v.Head
		end := h.End
		old := m.clock.Now().Add(-31 * time.Minute).UnixMilli()
		held := slices.ContainsFunc(v.Files(), func(f history.File) bool {
			return f.Level == history.L1 && f.Max == end.TXID && f.Made <= old
		})
		if held && h.Runs[0].First() <= end.TXID {
			h.Runs[0] = h.Runs[0].From(end.TXID+1, end.State)
			h.SetFloor()
		}
	}
	m = newMaintained(t, cfg)
	// An idle replica writes its head again for a snapshot only: one
	// once the merged files are old.
	m.r.sched.snapshots = 40 * time.Minute
	for i := range 5 {
		m.commit(i, 50*time.Second)
	}
	for range 130 {
		m.clock.Add(time.Minute)
		m.maintain()
	}
	h := head(t, m.cfg)
	if h.Floor != h.End.Seq {
		t.Fatalf("the floor is at %d, the end at %d", h.Floor, h.End.Seq)
	}
	if key := m.r.com.Layout().Log(h.End.Seq); slices.Contains(keys(t, m.cfg), key) {
		t.Fatalf("the log object of the end, %s, is still there", key)
	}
	end := m.r.Status().Uploaded
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "app.db")
	p, err := Restore(ctx, other, m.cfg.store(), TakeOver())
	if err != nil || p.TXID != end {
		t.Fatalf("Restore with TakeOver: %+v %v, want TXID %d", p, err, end)
	}
	if got, want := dump(t, other), m.dumps[end]; got != want {
		t.Fatalf("the restore holds\n%s\nwant\n%s", got, want)
	}
	cfg.maintHook = nil
	b := newReplica(t, other, cfg)
	run(t, b.db, "INSERT INTO t VALUES (7)")
	syncNow(t, b)
	sameAs(t, cfg, other)
}

// logGets counts the GETs of log objects the replicator of cfg sends, by
// sequence number.
func logGets(t *testing.T, cfg config) (config, func() map[uint64]int) {
	cfg, cnt := countingStore(t, cfg)
	var mu sync.Mutex
	gets := map[uint64]int{}
	get := func(key string) {
		if _, seq, ok := strings.Cut(key, "/log/"); ok {
			n, err := strconv.ParseUint(seq, 16, 64)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			gets[n]++
			mu.Unlock()
		}
	}
	cnt.get.Store(&get)
	return cfg, func() map[uint64]int {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(gets)
	}
}

// The merges into L1 read the log objects this process counted from its
// staged files, and download none. After a restart the first merges
// download those staged before it, which the start removed, and only
// those.
func TestMergeLocalFirst(t *testing.T) {
	cfg, gets := logGets(t, testConfig(t))
	m := newMaintained(t, cfg)
	for i := range 30 {
		m.commit(i, 20*time.Second)
	}
	if lv := levels(meta(t, m.cfg)); lv[1] < 5 {
		t.Fatalf("files by level %v", lv)
	}
	if g := gets(); len(g) != 0 {
		t.Fatalf("the merges downloaded log objects %v", g)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	before := head(t, m.cfg).End.Seq
	m.r = newReplica(t, m.name, m.cfg)
	// The start reads the tail: 8 keys after the end at once, absent.
	started := gets()
	for i := range 30 {
		m.commit(i, 20*time.Second)
	}
	g := gets()
	for seq, n := range started {
		if g[seq] -= n; g[seq] == 0 {
			delete(g, seq)
		}
	}
	if len(g) == 0 {
		t.Fatal("no merge after the restart downloaded the log objects staged before it")
	}
	for seq, n := range g {
		if seq > before || n != 1 {
			t.Fatalf("log object %d downloaded %d times, the restart at %d: %v", seq, n, before, g)
		}
	}
	t.Logf("downloaded %d log objects after the restart at %d", len(g), before)
	sameAs(t, m.cfg, m.name)
}

// A staged file damaged on the disk after its upload is not what the
// replica holds: the merge downloads its object, that one only, and the
// merged file restores.
func TestMergeLocalDamaged(t *testing.T) {
	cfg, gets := logGets(t, testConfig(t))
	m := newMaintained(t, cfg)
	m.commit(0, 20*time.Second)
	m.commit(1, 20*time.Second)
	// Named, and waiting for the merge of the next minute.
	writeHeadNow(t, m.r)
	txid := m.r.Status().Uploaded - 1
	f := stagedOrKept(t, m.name, txid)
	b, err := os.ReadFile(f)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 1
	if err := os.WriteFile(f, b, 0o600); err != nil {
		t.Fatal(err)
	}
	m.commit(2, 40*time.Second)
	m.commit(3, 40*time.Second)
	g := gets()
	if len(g) != 1 {
		t.Fatalf("downloaded %v, want the object of the damaged file only", g)
	}
	if !slices.ContainsFunc(meta(t, m.cfg).Files(), func(f history.File) bool {
		return f.Level == history.L1 && f.Min <= txid && txid <= f.Max
	}) {
		t.Fatalf("no L1 holds TXID %d", txid)
	}
	m.restores(txid)
	sameAs(t, m.cfg, m.name)
}

// queuedSnapshot takes a snapshot of a TXID staged and not uploaded yet,
// as the hourly one comes due, and gives the maintained database and the
// snapshot, which waits in the queue for a version that holds its TXID:
// the store refuses the uploads of the pass that took it.
func queuedSnapshot(t *testing.T) (*maintained, history.File) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("refuses requests in the store in memory")
	}
	cfg.Retention = time.Hour
	var refuse atomic.Bool
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		if refuse.Load() && q.Op == "PUT" && strings.Contains(q.Key, "/log/") {
			return s3mem.Fault{Action: s3mem.Fail, Status: 503}
		}
		return s3mem.Fault{}
	})
	m := newMaintained(t, cfg)
	for i := range 11 {
		m.commit(i, 5*time.Minute)
	}
	m.clock.Add(4*time.Minute + 30*time.Second)
	m.commit(11, 10*time.Second)
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	if err := m.r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	txid := m.r.c.Durable()
	m.dumps[txid] = dump(t, m.name)
	m.clock.Add(40 * time.Second)
	refuse.Store(true)
	if _, err := m.r.maintain(context.Background()); err == nil {
		t.Fatal("the pass went through with its uploads refused")
	}
	refuse.Store(false)
	var snap history.File
	m.held(func() {
		for _, f := range m.r.maint.queue {
			if f.Level == history.Snapshot {
				snap = f
			}
		}
	})
	if snap.Max != txid {
		t.Fatalf("the snapshot queued is of TXID %d, want %d", snap.Max, txid)
	}
	return m, snap
}

// held runs f under busy.
func (m *maintained) held(f func()) {
	m.t.Helper()
	if err := m.r.held(context.Background(), func() error { f(); return nil }); err != nil {
		m.t.Fatal(err)
	}
}

// named says whether the head of m names the file f.
func (m *maintained) namesFile(f history.File) bool {
	return slices.ContainsFunc(meta(m.t, m.cfg).Files(), func(g history.File) bool { return g.Key() == f.Key() })
}

// A snapshot read before Damaged gave its TXIDs out again is of the
// numbering before: it is never named, whatever it compares with, and the
// next one is.
func TestSnapshotVoidAfterRenumber(t *testing.T) {
	m, snap := queuedSnapshot(t)
	m.held(func() { m.r.maint.numbering[snap.Key()]-- })
	m.commit(12, time.Minute)
	m.commit(13, time.Minute)
	if m.namesFile(snap) {
		t.Fatalf("the snapshot of TXID %d of another numbering is named", snap.Max)
	}
	m.held(func() {
		if slices.Contains(m.r.maint.queue, snap) {
			t.Fatal("the snapshot of another numbering stays queued")
		}
	})
	// The same, of this numbering, is named.
	m, snap = queuedSnapshot(t)
	m.commit(12, time.Minute)
	if !m.namesFile(snap) {
		t.Fatalf("the snapshot of TXID %d is not named", snap.Max)
	}
	m.restores(snap.Max)
}

// A snapshot whose TXID has no time this run knows, nor the end of the
// head or the tail, may not be of the time the history has there: it is
// never named.
func TestSnapshotTimeUnknownVoid(t *testing.T) {
	m, snap := queuedSnapshot(t)
	run(t, m.r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, m.r)
	m.held(func() { delete(m.r.maint.times, snap.Max) })
	m.maintain()
	if end := head(t, m.cfg).End.TXID; end <= snap.Max {
		t.Fatalf("the head ends at %d, the snapshot is of %d", end, snap.Max)
	}
	if m.namesFile(snap) {
		t.Fatalf("the snapshot of TXID %d, whose time is not known, is named", snap.Max)
	}
}

// A start knows the time of the end of the head: a snapshot of that TXID
// taken at once after a restart is named, though a version that ends past
// it was written while it went up.
func TestSnapshotOfStartEnd(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("commits while the store in memory takes a snapshot")
	}
	cfg.Retention = time.Hour
	m := newMaintained(t, cfg)
	for i := range 5 {
		m.commit(i, 20*time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.clock.Add(2 * time.Hour)
	m.r = newReplica(t, m.name, m.cfg)
	end := head(t, m.cfg).End.TXID
	var once sync.Once
	var during uint64
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		k, err := m.r.com.Layout().Parse(q.Key)
		if q.Op != "PUT" || err != nil || k.Kind != history.KeyFile || k.Level != history.Snapshot {
			return s3mem.Fault{}
		}
		return s3mem.Fault{Before: func() {
			once.Do(func() {
				run(t, m.r.db, "INSERT INTO t VALUES (3)")
				syncNow(t, m.r)
				writeHeadNow(t, m.r)
				during = head(t, m.cfg).End.TXID
			})
		}}
	})
	defer cfg.mem.SetFault(nil)
	m.maintain()
	if during <= end {
		t.Fatalf("the head ends at %d while the snapshot goes up, the start at %d", during, end)
	}
	snap := history.File{Level: history.Snapshot}
	for _, f := range meta(t, m.cfg).Snapshots() {
		snap = f
	}
	if snap.Max != end {
		t.Fatalf("the newest snapshot named is of TXID %d, want the end of the start, %d", snap.Max, end)
	}
	m.restores(end)
}

// The snapshot a pass read holds the time of its TXID until it is in the
// queue: a version that ends past it, written after its upload and before
// it is queued, leaves it to be named.
func TestSnapshotTimeHeldUntilQueued(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retention = time.Hour
	m := newMaintained(t, cfg)
	for i := range 5 {
		m.commit(i, 20*time.Second)
	}
	m.clock.Add(time.Hour)
	ctx := context.Background()
	var base history.Meta
	m.held(func() { base = cloneMeta(m.r.com.Base()) })
	files, numbering, err := m.r.make(ctx, base, m.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(files, func(f history.File) bool { return f.Level == history.Snapshot })
	if i < 0 {
		t.Fatalf("the pass made %v, no snapshot", files)
	}
	snap := files[i]
	run(t, m.r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, m.r)
	m.dumps[m.r.Status().Uploaded] = dump(t, m.name)
	writeHeadNow(t, m.r)
	if end := head(t, m.cfg).End.TXID; end <= snap.Max {
		t.Fatalf("the head ends at %d, the snapshot is of %d", end, snap.Max)
	}
	if err := m.r.queueMade(ctx, files, numbering); err != nil {
		t.Fatal(err)
	}
	m.maintain()
	if !m.namesFile(snap) {
		t.Fatalf("the snapshot of TXID %d is not named", snap.Max)
	}
	m.restores(snap.Max)
}

// A queued file that can never be named leaves the queue on a database
// that no longer writes: no version is needed for that, since none named
// it. The work it held back goes on: the next pass takes a snapshot in
// its place, and names it.
func TestVoidLeavesQueueIdle(t *testing.T) {
	m, snap := queuedSnapshot(t)
	run(t, m.r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, m.r)
	m.dumps[m.r.Status().Uploaded] = dump(t, m.name)
	m.held(func() { delete(m.r.maint.times, snap.Max) })
	m.maintain()
	// Idle from here.
	before := head(t, m.cfg).Version
	m.clock.Add(time.Minute)
	m.maintain()
	m.held(func() {
		if slices.Contains(m.r.maint.queue, snap) {
			t.Fatalf("the snapshot of TXID %d, never to be named, stays queued on an idle database", snap.Max)
		}
	})
	for range 3 {
		m.clock.Add(time.Minute)
		m.maintain()
	}
	if m.namesFile(snap) {
		t.Fatalf("the snapshot of TXID %d is named", snap.Max)
	}
	v := meta(t, m.cfg)
	snaps := v.Snapshots()
	if newest := snaps[len(snaps)-1]; newest.Max != v.Head.End.TXID {
		t.Fatalf("the newest snapshot is of TXID %d, the end at %d (versions %d to %d)", newest.Max, v.Head.End.TXID, before, v.Head.Version)
	}
	m.restores(v.Head.End.TXID)
}

// inStore says which of ks the store of cfg holds.
func inStore(t *testing.T, cfg config, ks []string) map[string]bool {
	t.Helper()
	all := map[string]bool{}
	for _, k := range keys(t, cfg) {
		all[k] = true
	}
	out := map[string]bool{}
	for _, k := range ks {
		out[k] = all[k]
	}
	return out
}

// The log objects the floor passes leave the store the grace after the
// version that moved it, not before: a reader of the version before may
// still read them.
func TestFloorDeleteGrace(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	f0, i := head(t, m.cfg).Floor, 0
	for ; head(t, m.cfg).Floor == f0; i++ {
		if i == 200 {
			t.Fatal("the floor never moved")
		}
		m.commit(i, 20*time.Second)
	}
	f1 := head(t, m.cfg).Floor
	layout := m.r.com.Layout()
	var passed []string
	for s := f0 + 1; s <= f1; s++ {
		passed = append(passed, layout.Log(s))
	}
	// The floor moved in the last step of 20 seconds.
	for k, ok := range inStore(t, m.cfg, passed) {
		if !ok {
			t.Fatalf("%s is gone as the floor passes it", k)
		}
	}
	for range 27 {
		m.commit(i, 20*time.Second)
		i++
	}
	for k, ok := range inStore(t, m.cfg, passed) {
		if !ok {
			t.Fatalf("%s is gone 9 minutes after the floor passed it", k)
		}
	}
	for range 6 {
		m.commit(i, 20*time.Second)
		i++
	}
	for k, ok := range inStore(t, m.cfg, passed) {
		if ok {
			t.Fatalf("%s is there 11 minutes after the floor passed it", k)
		}
	}
	sameAs(t, m.cfg, m.name)
}

// fenced is a maintained database whose replica was started again after
// a few commits: the start put the fence of its epoch in the log. It gives
// the sequence number of the fence.
func fenced(t *testing.T) (*maintained, uint64) {
	m := newMaintained(t, testConfig(t))
	for i := range 10 {
		m.commit(i, 20*time.Second)
	}
	if err := m.r.Close(); err != nil {
		t.Fatal(err)
	}
	m.r = newReplica(t, m.name, m.cfg)
	h := head(t, m.cfg)
	last := h.Runs[len(h.Runs)-1]
	if last.Epoch != h.Epoch || last.FLo != last.FHi {
		t.Fatalf("the run of the epoch of the start is %+v", last)
	}
	return m, last.FLo
}

// The floor passes a fence: it needs no merged file to hold it, and stops
// at no fence once the data after it is merged.
func TestFloorPassesFence(t *testing.T) {
	m, fence := fenced(t)
	for i := range 150 {
		m.commit(10+i, 20*time.Second)
	}
	h := head(t, m.cfg)
	if h.Floor <= fence {
		t.Fatalf("the floor is at %d, the fence at %d, the end at %d", h.Floor, fence, h.End.Seq)
	}
	m.restores(h.End.TXID - 5)
	sameAs(t, m.cfg, m.name)
}

// The fence the floor passed leaves the store the grace after, as the
// data objects do.
func TestFenceDeletedWithFloor(t *testing.T) {
	m, fence := fenced(t)
	key := m.r.com.Layout().Log(fence)
	i := 10
	for ; head(t, m.cfg).Floor < fence; i++ {
		if i == 250 {
			t.Fatal("the floor never passed the fence")
		}
		m.commit(i, 20*time.Second)
	}
	if !inStore(t, m.cfg, []string{key})[key] {
		t.Fatalf("the fence %s is gone as the floor passes it", key)
	}
	for range 27 {
		m.commit(i, 20*time.Second)
		i++
	}
	if !inStore(t, m.cfg, []string{key})[key] {
		t.Fatalf("the fence %s is gone 9 minutes after the floor passed it", key)
	}
	for range 6 {
		m.commit(i, 20*time.Second)
		i++
	}
	if inStore(t, m.cfg, []string{key})[key] {
		t.Fatalf("the fence %s is there 11 minutes after the floor passed it", key)
	}
	sameAs(t, m.cfg, m.name)
}
