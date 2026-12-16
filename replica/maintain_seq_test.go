// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
)

// The head names what maintenance makes by a delta over the manifest it
// names (Recent and Gone): a manifest goes up when the delta grows past
// 64 entries, or a version names an L2 or takes a snapshot off, not with
// each merge into L1. Every TXID restores as before across each new
// manifest, Verify reads the delta, and so does a restart.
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
