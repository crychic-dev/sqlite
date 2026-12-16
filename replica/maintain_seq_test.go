// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
