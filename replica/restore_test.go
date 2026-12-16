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
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
)

// A point of the history of a database: what it held at a TXID, and a
// time after that TXID's file and before the next.
type histPoint struct {
	txid uint64
	at   time.Time
	dump string
}

// writeHistory writes rounds to a replicated database, one uploaded file each,
// and returns the points after each. A VACUUM makes the database shrink.
func writeHistory(t *testing.T, cfg config) (string, []histPoint) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	var points []histPoint
	for i, q := range []string{
		"CREATE TABLE t(x)",
		"WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40) INSERT INTO t SELECT randomblob(3000) FROM s",
		"UPDATE t SET x = randomblob(100) WHERE rowid % 3 = 0",
		"DELETE FROM t WHERE rowid > 10",
		"VACUUM",
		"INSERT INTO t VALUES (zeroblob(70000))",
	} {
		run(t, db, q)
		syncNow(t, r)
		time.Sleep(2 * time.Millisecond)
		p := histPoint{txid: r.Status().Uploaded, at: time.Now(), dump: dump(t, name)}
		points = append(points, p)
		if i > 0 && p.txid <= points[i-1].txid {
			t.Fatalf("round %d: TXID %d after %d", i, p.txid, points[i-1].txid)
		}
		time.Sleep(2 * time.Millisecond)
	}
	// The head names it all.
	writeHeadNow(t, r)
	return name, points
}

func TestRestore(t *testing.T) {
	cfg := testConfig(t)
	name, points := writeHistory(t, cfg)
	last := points[len(points)-1]

	out, txid := restoreTo(t, cfg, restoreAt{})
	if txid != last.txid {
		t.Fatalf("restored TXID %d, the replica ends at %d", txid, last.txid)
	}
	// Nothing is left beside it.
	entries, err := os.ReadDir(filepath.Dir(out))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if fmt.Sprint(names) != "[restored.db]" {
		t.Fatalf("beside the restored database: %v", names)
	}
	if got, want := dump(t, out), dump(t, name); got != want {
		t.Fatalf("restored\n%s\nthe database\n%s", got, want)
	}

	for _, p := range points {
		out, txid := restoreTo(t, cfg, restoreAt{TXID: p.txid})
		if txid != p.txid {
			t.Fatalf("restored TXID %d, asked for %d", txid, p.txid)
		}
		if got := dump(t, out); got != p.dump {
			t.Fatalf("restored at TXID %d\n%s\nthen\n%s", p.txid, got, p.dump)
		}
		out, txid = restoreTo(t, cfg, restoreAt{At: p.at})
		if txid != p.txid {
			t.Fatalf("restored TXID %d at %v, want %d", txid, p.at, p.txid)
		}
		if got := dump(t, out); got != p.dump {
			t.Fatalf("restored at %v\n%s\nthen\n%s", p.at, got, p.dump)
		}
	}

	ctx := context.Background()
	for _, opt := range []restoreAt{
		{TXID: last.txid + 1},
		{At: time.Now().Add(-time.Hour)},
		{TXID: 1, At: time.Now()},
	} {
		out := filepath.Join(t.TempDir(), "restored.db")
		if _, err := restoreOut(ctx, out, cfg, opt); err == nil {
			t.Fatalf("Restore %+v: no error", opt)
		}
		if entries, _ := os.ReadDir(filepath.Dir(out)); len(entries) != 0 {
			t.Fatalf("Restore %+v left %v", opt, entries)
		}
	}
}

// Restore never writes over a database, its WAL or its staged files, and
// an empty replica has nothing to restore.
func TestRestoreRefuses(t *testing.T) {
	cfg := testConfig(t)
	ctx := context.Background()
	out := filepath.Join(t.TempDir(), "restored.db")
	if _, err := restoreOut(ctx, out, cfg, restoreAt{}); !errors.Is(err, ErrNoReplica) {
		t.Fatalf("Restore of an empty replica: %v", err)
	}
	writeHistory(t, cfg)
	for _, there := range []string{"restored.db", "restored.db-wal", "restored.db-journal"} {
		dir := t.TempDir()
		keep := filepath.Join(dir, there)
		if err := os.MkdirAll(filepath.Dir(keep), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keep, []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(dir, "restored.db")
		if _, err := restoreOut(ctx, out, cfg, restoreAt{}); err == nil {
			t.Fatalf("Restore with %s there: no error", there)
		}
		if b, err := os.ReadFile(keep); err != nil || string(b) != "keep" {
			t.Fatalf("%s after Restore: %q %v", there, b, err)
		}
		if there != "restored.db" {
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("Restore with %s there wrote the database: %v", there, err)
			}
		}
	}
}

// At gives the last state whose time is not after t, also after the clock
// of the writer went back: the times of the states never go back, they
// hold at the last one until the clock passes it. Before any state, At
// says the time is before the oldest snapshot.
func TestRestoreAtClockBack(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps []time.Duration // the clock at TXID 2 and after, from the snapshot
	}{
		{"back", []time.Duration{1, 3, 2, 4}},
		{"before the snapshot", []time.Duration{-10, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newClock()
			t0 := clock.Now()
			set := func(d time.Duration) { clock.Add(t0.Add(d).Sub(clock.Now())) }
			cfg := testConfig(t)
			cfg.schedule = func(s *schedule) { quiet(s); clock.use(s) }
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			for i, d := range tc.steps {
				set(d * time.Millisecond)
				run(t, r.db, fmt.Sprintf("CREATE TABLE t%d(x)", i))
				syncNow(t, r)
			}
			ctx := context.Background()
			end := r.Status().Uploaded
			times := map[uint64]time.Duration{}
			for txid := uint64(1); txid <= end; txid++ {
				p, err := RestoreFile(ctx, filepath.Join(t.TempDir(), "x.db"), cfg.store(), AtTXID(txid))
				if err != nil {
					t.Fatal(err)
				}
				times[txid] = p.Time.Sub(t0)
			}
			for d := -12 * time.Millisecond; d <= 6*time.Millisecond; d += time.Millisecond {
				var want uint64
				for txid, at := range times {
					if at <= d {
						want = max(want, txid)
					}
				}
				got, err := restoreOut(ctx, filepath.Join(t.TempDir(), "x.db"), cfg, restoreAt{At: t0.Add(d)})
				switch {
				case want == 0 && !errors.Is(err, history.ErrBeforeSnapshot):
					t.Errorf("At %v: TXID %d, %v, want before the oldest snapshot (the times of the TXIDs %v)", d, got, err, times)
				case want > 0 && (err != nil || got != want):
					t.Errorf("At %v: TXID %d, %v, want %d (the times of the TXIDs %v)", d, got, err, want, times)
				}
			}
		})
	}
}

// A WAL or a journal that comes beside the target while the restore runs,
// or as it places the database, fails the restore, and the database it
// placed goes: SQLite would apply that WAL to it.
func TestRestoreTargetWALLate(t *testing.T) {
	cfg := testConfig(t)
	writeHistory(t, cfg)
	for _, when := range []string{"restored", "linked"} {
		for _, suffix := range []string{"-wal", "-journal"} {
			t.Run(when+suffix, func(t *testing.T) {
				out := filepath.Join(t.TempDir(), "restored.db")
				hook := func(o *restoreOptions) {
					o.placing = func(step string) {
						if step == when {
							if err := os.WriteFile(out+suffix, []byte("keep"), 0o644); err != nil {
								t.Error(err)
							}
						}
					}
				}
				_, err := RestoreFile(context.Background(), out, cfg.store(), hook)
				if err == nil {
					t.Fatal("no error")
				}
				t.Log(err)
				entries, _ := os.ReadDir(filepath.Dir(out))
				var names []string
				for _, e := range entries {
					names = append(names, e.Name())
				}
				if fmt.Sprint(names) != "[restored.db"+suffix+"]" {
					t.Fatalf("left %v", names)
				}
			})
		}
	}
}
