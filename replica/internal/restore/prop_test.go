// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/testreplica"
)

// TestHistories is the guarantee I4 over random histories: writes that
// change, add and drop pages, full files that change the page size,
// merges into L1 and L2, snapshots, new epochs, level 0 files and files
// taken off the lists, retention. Every restore, of every TXID, of the
// latest and of times, either fails or gives the database of the TXID it
// says, in the state it says. Then an object of the replica is damaged,
// and still no restore gives a database that is not the one it says.
//
// RESTORE_SEEDS sets the number of histories (40, 8 with -short).
func TestHistories(t *testing.T) {
	n := 40
	if testing.Short() {
		n = 8
	}
	if s := os.Getenv("RESTORE_SEEDS"); s != "" {
		v, err := strconv.Atoi(s)
		must(t, err)
		n = v
	}
	for seed := range n {
		t.Run(strconv.Itoa(seed), func(t *testing.T) { history1(t, uint64(seed)) })
	}
}

// mutate is d after a random write: pages changed, added or dropped, in
// the same page size.
func mutate(r *rand.Rand, d testreplica.DB, v uint64) testreplica.DB {
	switch r.IntN(6) {
	case 0:
		if d.N() > 1 {
			return cut(d, 1+uint32(r.IntN(int(d.N()-1))))
		}
	case 1:
		return with(d, d.N()+1+uint32(r.IntN(3)), v)
	}
	for range 1 + r.IntN(3) {
		d = with(d, 1+uint32(r.IntN(int(d.N()))), v+uint64(r.IntN(1000)))
	}
	return d
}

func history1(t *testing.T, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 7))
	sizes := []uint32{512, 1024, 2048}
	cur := syn(sizes[r.IntN(3)], 1+r.IntN(5), seed*1000)
	e := newEnv(t, cur).synthetic()
	b := e.b
	v := seed * 1_000_000
	var did []string
	note := func(op string, err error) {
		if err == nil {
			did = append(did, op)
		}
	}
	for op := 0; op < 60; op++ {
		v += 100
		switch k := r.IntN(16); {
		case k < 6:
			var dbs []testreplica.DB
			for range 1 + r.IntN(3) {
				cur = mutate(r, cur, v)
				v += 10
				dbs = append(dbs, cur)
			}
			note("commit", b.Commit(dbs...))
			cur = b.DB(b.End())
		case k == 6:
			cur = syn(sizes[r.IntN(3)], 1+r.IntN(6), v)
			note("full", b.CommitFull(cur))
		case k >= 7 && k <= 9:
			// An L1 of level 0 files the head names.
			m := b.Meta()
			run := m.Head.Runs[r.IntN(len(m.Head.Runs))]
			if run.Empty() {
				continue
			}
			// From a TXID of known state: the start of the run, after a
			// mark or a merged file.
			starts := []uint64{run.First()}
			for _, k := range m.Head.Marks {
				starts = append(starts, k.TXID+1)
			}
			for _, f := range m.Manifest.Files {
				starts = append(starts, f.Max+1)
			}
			starts = slices.DeleteFunc(starts, func(s uint64) bool { return s < run.First() || s > run.Last() })
			lo := starts[r.IntN(len(starts))]
			hi := min(run.Last(), lo+uint64(r.IntN(5)))
			note(fmt.Sprintf("L1 %d-%d", lo, hi), b.Merge(history.L1, lo, hi))
		case k == 10 || k == 11:
			var l1 []history.File
			for _, f := range b.Meta().Manifest.Files {
				if f.Level == history.L1 {
					l1 = append(l1, f)
				}
			}
			if len(l1) == 0 {
				continue
			}
			// L1 files that follow one another.
			a := l1[r.IntN(len(l1))]
			z := a
			for _, f := range l1 {
				if f.Min == z.Max+1 && r.IntN(3) > 0 {
					z = f
				}
			}
			note(fmt.Sprintf("L2 %d-%d", a.Min, z.Max), b.Merge(history.L2, a.Min, z.Max))
		case k == 12:
			note("snapshot", b.Snapshot(b.End()))
		case k == 13:
			note("epoch", b.NewEpoch())
		case k == 14:
			// Level 0 files a merged file holds go, from the start of the
			// first run, as maintenance takes them: the runs stay one after
			// the other.
			m := b.Meta()
			run := m.Head.Runs[0]
			for _, f := range m.Manifest.Files {
				if f.Level != history.Snapshot && run.Has(f.Max) && r.IntN(2) == 0 {
					note(fmt.Sprintf("drop L0 of %d to %d", run.Epoch, f.Max), b.DropL0(run.Epoch, f.Max+1))
					break
				}
			}
		default:
			m := b.Meta()
			var snaps, l1 []history.File
			for _, f := range m.Manifest.Files {
				switch f.Level {
				case history.Snapshot:
					snaps = append(snaps, f)
				case history.L1:
					l1 = append(l1, f)
				}
			}
			if r.IntN(2) == 0 && len(snaps) > 1 {
				s := snaps[1+r.IntN(len(snaps)-1)]
				note(fmt.Sprintf("retain %d", s.Max), b.Retain(s.Max))
			} else if len(l1) > 0 {
				note("drop L1", b.DropFiles(l1[r.IntN(len(l1))].Key()))
			}
		}
		if r.IntN(4) == 0 {
			_, err := b.Sweep()
			must(t, err)
		}
		b.Advance(time.Duration(r.IntN(3)) * time.Second)
	}
	t.Logf("%d TXIDs, epoch %d: %v", b.End(), b.Epoch(), did)

	ctx := context.Background()
	// expected says err is an answer a restore may give for want: no
	// files restore it, or it is past the oldest snapshot.
	expected := func(err error) bool {
		return errors.Is(err, history.ErrUnreachable) || errors.Is(err, history.ErrBeforeSnapshot)
	}
	try := func(target Target, damaged bool) *Result {
		t.Helper()
		res, err := Restore(ctx, e.cfg, target)
		if err != nil {
			if !expected(err) && !(damaged && (errors.Is(err, ErrBadFile) || errors.Is(err, history.ErrCorrupt))) {
				t.Fatalf("restore %v: %v (history %v)", target, err, did)
			}
			e.clean()
			return nil
		}
		e.holds(res, res.Point.TXID)
		must(t, res.Remove())
		e.clean()
		return res
	}
	var restored int
	for txid := uint64(1); txid <= b.End(); txid++ {
		if res := try(AtTXID(txid), false); res != nil {
			restored++
			if res.Point.TXID != txid {
				t.Fatalf("restore of TXID %d gave %d", txid, res.Point.TXID)
			}
		}
	}
	if res := try(Latest(), false); res == nil || !res.Point.At(b.Meta().Head.End) {
		t.Fatalf("the latest state did not restore to the end (history %v)", did)
	}
	first, last := b.Time(1), b.Time(b.End())
	for range 10 {
		at := time.UnixMilli(first - 1000 + r.Int64N(last-first+2000))
		if res := try(At(at), false); res != nil && res.Point.Time > at.UnixMilli() {
			t.Fatalf("restore at %d gave TXID %d staged at %d", at.UnixMilli(), res.Point.TXID, res.Point.Time)
		}
	}
	t.Logf("%d of %d TXIDs restore", restored, b.End())

	// A byte of an object the head names, or of the head, changes.
	keys := append(b.Named(), b.Layout().Head())
	slices.Sort(keys)
	key := keys[r.IntN(len(keys))]
	raw, _, ok := e.store.Object(key)
	if !ok {
		t.Fatalf("%s is named and not there", key)
	}
	raw[r.IntN(len(raw))] ^= byte(1 + r.IntN(255))
	must(t, b.Replace(key, raw))
	t.Logf("damaged %s", key)
	try(Latest(), true)
	for range 10 {
		try(AtTXID(1+r.Uint64N(b.End())), true)
	}
}
