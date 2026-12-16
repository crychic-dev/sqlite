// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
)

// forkOf runs RemoveLocal on a copy of the database of the machine whose
// files the folder dir holds, and gives the fork point it says. The copy
// must be moved aside, holding want.
func forkOf(t *testing.T, cfg config, dir, want string) ForkPoint {
	t.Helper()
	name := filepath.Join(t.TempDir(), "x.db")
	copyDir(t, filepath.Dir(name), dir)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	movedAside(t, name, rm.MovedTo, err, want)
	if rm.Fork == nil {
		t.Fatalf("RemoveLocal: %+v, with no fork point", rm)
	}
	return *rm.Fork
}

// restoresAs checks that the replica of cfg restores TXID txid as the
// writer had it, in dumps.
func restoresAs(t *testing.T, cfg config, txid uint64, dumps map[uint64]string) {
	t.Helper()
	want, ok := dumps[txid]
	if !ok {
		t.Fatalf("the test knows no state at TXID %d", txid)
	}
	out, got := restoreTo(t, cfg, restoreAt{TXID: txid})
	if got != txid || dump(t, out) != want {
		t.Fatalf("the restore of TXID %d gives TXID %d, not as the writer had it", txid, got)
	}
}

// The fork point RemoveLocal gives restores, after the merges of half an
// hour and more, and once retention took it away. A copy of the disk of a
// writer, made as it ran, gives a lower bound, at most the end it had
// then: when merging left it inside a file, RestoreFile refuses it and
// names a TXID before it that restores. A machine taken over gives the TXID the new
// writer started from, which restores as the old one had it. Once that is
// before the oldest snapshot, RemoveLocal says so, and the oldest snapshot
// it names restores.
func TestRemoveLocalForkRestores(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retention = time.Hour
	a := newMaintained(t, cfg)
	cfg = a.cfg

	// Copies of the disk of the writer, made between its commits of the
	// first two minutes.
	images := map[uint64]string{}
	for i := range 6 {
		a.commit(i, 20*time.Second)
		img := t.TempDir()
		copyDir(t, img, filepath.Dir(a.name))
		images[a.r.Status().Uploaded] = img
	}
	for i := 6; i < 120; i++ {
		a.commit(i, 20*time.Second)
	}
	// 40 minutes on, the level 0 files of the first minutes are off the
	// lists: their TXIDs are inside L1 files.
	if lv := levels(meta(t, cfg)); lv[1] < 30 {
		t.Fatalf("files by level %v", lv)
	}
	inside := 0
	for end, img := range images {
		f := forkOf(t, cfg, img, a.dumps[end])
		if !f.LowerBound || f.TXID > end {
			t.Fatalf("the copy of TXID %d: fork point %v, want a lower bound up to it", end, f)
		}
		_, err := restoreOut(ctx, filepath.Join(t.TempDir(), "x.db"), cfg, restoreAt{TXID: f.TXID})
		var un *history.UnreachableError
		switch {
		case err == nil:
			restoresAs(t, cfg, f.TXID, a.dumps)
		case errors.As(err, &un):
			if un.Target != f.TXID || un.Nearest >= f.TXID || !strings.Contains(err.Error(), fmt.Sprintf("the nearest TXID before it that restores is %d", un.Nearest)) {
				t.Fatalf("the restore of the fork point %v: %v", f, err)
			}
			t.Logf("the fork point %v: %v", f, err)
			restoresAs(t, cfg, un.Nearest, a.dumps)
			inside++
		default:
			t.Fatalf("the restore of the fork point %v: %v", f, err)
		}
	}
	// The head is written with the merges into L1, so a copy of the disk
	// mostly has an end where an L1 file ends: a fork point inside one is
	// rare now.
	t.Logf("%d fork points fell inside a merged file", inside)

	// Another machine takes over. The writer commits once more, finds it
	// was taken over, and stops.
	b := &maintained{t: t, cfg: cfg, clock: a.clock, name: filepath.Join(t.TempDir(), "x.db"),
		dumps: map[uint64]string{}, staged: map[uint64]time.Time{}, left: map[string]time.Time{}, names: map[string]bool{}}
	b.r = newReplica(t, b.name, cfg.with(RestoreIfEmpty()))
	run(t, a.r.db, "INSERT INTO t VALUES ('after the fork')")
	var to *TakenOverError
	if err := a.r.Sync(ctx); !errors.As(err, &to) || to.Fork.LowerBound || to.Fork.BeforeOldest {
		t.Fatalf("Sync of the writer taken over: %v, want ErrTakenOver with its fork point", err)
	}
	fork, last := to.Fork.TXID, dump(t, a.name)
	if fork != a.r.Status().Uploaded {
		t.Fatalf("fork point %v, and the writer uploaded up to TXID %d", to.Fork, a.r.Status().Uploaded)
	}
	a.r.Close()
	// The lock of the staging of a writer taken over stays until its
	// process ends: copies of its files stand for what a new process finds.
	old, older := t.TempDir(), t.TempDir()
	copyDir(t, old, filepath.Dir(a.name))
	copyDir(t, older, filepath.Dir(a.name))

	// The new writer, 35 minutes on: the level 0 files of the old one are
	// off the lists.
	for i := range 105 {
		b.commit(i, 20*time.Second)
	}
	for _, r := range meta(t, cfg).Head.Runs {
		if r.Epoch < b.r.Status().Epoch && !r.Empty() {
			t.Fatalf("the level 0 files of epoch %d are still named: %v", r.Epoch, meta(t, cfg).Head.Runs)
		}
	}
	if f := forkOf(t, cfg, old, last); f != (ForkPoint{TXID: fork}) {
		t.Fatalf("RemoveLocal: fork point %v, ErrTakenOver said %v", f, to.Fork)
	}
	restoresAs(t, cfg, fork, a.dumps)

	// Retention takes the fork point away.
	for i := range 9 {
		b.commit(105+i, 20*time.Minute)
	}
	f := forkOf(t, cfg, older, last)
	if !f.BeforeOldest || !f.LowerBound || f.TXID != fork || f.Oldest <= fork || !strings.Contains(f.String(), fmt.Sprintf("TXID %d or later, before the oldest snapshot of the replica, at TXID %d, or after it: which cannot be told", fork, f.Oldest)) {
		t.Fatalf("RemoveLocal after retention: fork point %v, want TXID %d or later, with the oldest snapshot after it", f, fork)
	}
	if _, err := restoreOut(ctx, filepath.Join(t.TempDir(), "x.db"), cfg, restoreAt{TXID: fork}); !errors.Is(err, history.ErrBeforeSnapshot) {
		t.Fatalf("the restore of TXID %d after retention: %v", fork, err)
	}
	restoresAs(t, cfg, f.Oldest, b.dumps)
	sameAs(t, cfg, b.name)
}
