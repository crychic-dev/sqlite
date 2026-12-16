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
