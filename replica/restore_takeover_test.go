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

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// moveDBAside moves the database name, its WAL and its shared memory to
// name.aside, as a person does before Restore.
func moveDBAside(t *testing.T, name string) {
	t.Helper()
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Rename(name+s, name+".aside"+s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}

// Restore with TakeOver on a new machine takes the replica over before it
// restores (design 5.6): the machine that wrote it stops at its next
// write, and Start on the new machine goes on from the state Restore put
// in place, with no restore and no full copy of its own. Without
// TakeOver, Restore is refused and writes nothing.
func TestRestoreTakeOver(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	a := newReplica(t, name, cfg)
	run(t, a.db, "INSERT INTO t VALUES (2)")
	syncNow(t, a)
	end := a.Status().Uploaded

	other := filepath.Join(t.TempDir(), "app.db")
	before := keys(t, cfg)
	var ow *OtherWriterError
	if _, err := Restore(ctx, other, cfg.store()); !errors.As(err, &ow) || ow.End.TXID != end {
		t.Fatalf("Restore without TakeOver: %v, want ErrOtherWriter at TXID %d", err, end)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("Restore without TakeOver wrote %v, before %v", got, before)
	}
	if _, err := os.Lstat(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Restore without TakeOver put a database in place: %v", err)
	}
	p, err := Restore(ctx, other, cfg.store(), TakeOver())
	if err != nil || p.TXID != end {
		t.Fatalf("Restore with TakeOver: %+v %v, want TXID %d", p, err, end)
	}
	if h := head(t, cfg); h.End.TXID != end || h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("the head after Restore: end %d, runs %+v, want a closed head of the takeover", h.End.TXID, h.Runs)
	}
	run(t, a.db, "INSERT INTO t VALUES (3)")
	if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync of the machine taken over: %v, want ErrTakenOver", err)
	}
	b := newReplica(t, other, cfg)
	if s := b.Status(); s.Restores != 0 || s.FullCopies != 0 {
		t.Fatalf("Start after Restore: %d restores, %d full copies, want none", s.Restores, s.FullCopies)
	}
	run(t, b.db, "INSERT INTO t VALUES (4)")
	syncNow(t, b)
	sameAs(t, cfg, other)
}

// Every error of Restore with TakeOver is a *StartError. One before the
// takeover says the head was not written. One after it, here the store
// down as Restore downloads the replica, says the head was written: the
// machine that wrote the replica stops, and Restore run again, with no
// TakeOver, puts the database in place.
func TestRestoreTakeOverFenced(t *testing.T) {
	ctx := context.Background()
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	a := newReplica(t, name, cfg)
	run(t, a.db, "INSERT INTO t VALUES (2)")
	syncNow(t, a)
	end := a.Status().Uploaded

	other := filepath.Join(t.TempDir(), "app.db")
	if err := os.WriteFile(other, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	var se *StartError
	if _, err := Restore(ctx, other, cfg.store(), TakeOver()); !errors.As(err, &se) || se.Fenced != HeadNotWritten {
		t.Fatalf("Restore with TakeOver over a database: %v, want a StartError, head not written", err)
	}
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	var heads atomic.Int32
	hook := func(key string) {
		if strings.HasSuffix(key, "/head") && heads.Add(1) == 2 {
			// The head two of the takeover: the store is down after it.
			cnt.down.Store(1)
		}
	}
	cnt.put.Store(&hook)
	_, err := Restore(ctx, other, cfg.store(), TakeOver())
	cnt.put.Store(nil)
	cnt.down.Store(0)
	if !errors.As(err, &se) || se.Fenced != HeadWritten {
		t.Fatalf("Restore with TakeOver, the store down after the takeover: %v, want a StartError, head written", err)
	}
	if _, err := os.Lstat(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a failed Restore put a database in place: %v", err)
	}
	run(t, a.db, "INSERT INTO t VALUES (3)")
	if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync of the machine taken over: %v, want ErrTakenOver", err)
	}
	if p, err := Restore(ctx, other, cfg.store()); err != nil || p.TXID != end {
		t.Fatalf("Restore again: %+v %v, want TXID %d", p, err, end)
	}
}

// Restore puts an earlier state of the replica in place on the disk that
// writes it (a roll back), with no TakeOver: Start uploads it as the newest
// state, after the states of the replica, which stay.
func TestRestoreRollback(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	var points []histPoint
	for i := range 3 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
		points = append(points, histPoint{txid: r.Status().Uploaded, dump: dump(t, name)})
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	last := points[len(points)-1].txid
	back := points[1]
	moveDBAside(t, name)
	p, err := Restore(ctx, name, cfg.store(), AtTXID(back.txid))
	if err != nil || p.TXID != back.txid {
		t.Fatalf("Restore AtTXID %d: %+v %v", back.txid, p, err)
	}
	if dump(t, name) != back.dump {
		t.Fatal("Restore put another state in place")
	}
	r = newReplica(t, name, cfg)
	syncNow(t, r)
	if s := r.Status(); s.FullCopies != 1 || s.Uploaded <= last {
		t.Fatalf("Start after a roll back: %d full copies, uploaded %d, want one full copy after TXID %d", s.FullCopies, s.Uploaded, last)
	}
	sameAs(t, cfg, name)
	// The state before the roll back still restores.
	if out, txid := restoreTo(t, cfg, restoreAt{TXID: last}); txid != last || dump(t, out) != points[len(points)-1].dump {
		t.Fatalf("the state of TXID %d after the roll back", last)
	}
}

// Restore refuses a database, a WAL or a journal at the path, and a
// process that replicates the database, writing nothing.
func TestRestoreRefusesExisting(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	r := newReplica(t, name, cfg)
	syncNow(t, r)
	before := keys(t, cfg)
	if _, err := Restore(ctx, name, cfg.store()); err == nil {
		t.Fatal("Restore while a process replicates the database")
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(ctx, name, cfg.store()); err == nil {
		t.Fatal("Restore over a database")
	}
	if now, _ := os.ReadFile(name); !slices.Equal(now, db) {
		t.Fatal("Restore wrote over the database")
	}
	moveDBAside(t, name)
	if err := os.WriteFile(name+"-journal", []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(ctx, name, cfg.store()); err == nil {
		t.Fatal("Restore beside a journal")
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("a refused Restore wrote %v, before %v", got, before)
	}
}

// Restore with no replica at the URL fails with ErrNoReplica and makes
// none, with TakeOver too.
func TestRestoreNoHead(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	for _, opts := range [][]RestoreOption{nil, {TakeOver()}} {
		if _, err := Restore(context.Background(), name, cfg.store(), opts...); !errors.Is(err, ErrNoReplica) {
			t.Fatalf("Restore %d options with no replica: %v, want ErrNoReplica", len(opts), err)
		}
	}
	if got := keys(t, cfg); len(got) != 0 {
		t.Fatalf("Restore with no replica wrote %v", got)
	}
}

// Restore at a path whose head is gone and that holds the objects of a
// replica fails with ErrHeadMissing, not ErrNoReplica, and writes nothing,
// with TakeOver too.
func TestRestoreHeadGone(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	writeHistory(t, cfg)
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, path+"/head"); err != nil {
		t.Fatal(err)
	}
	before := keys(t, cfg)
	name := filepath.Join(t.TempDir(), "app.db")
	for _, opts := range [][]RestoreOption{nil, {TakeOver()}} {
		_, err := Restore(ctx, name, cfg.store(), opts...)
		if !errors.Is(err, ErrHeadMissing) || errors.Is(err, ErrNoReplica) {
			t.Fatalf("Restore %d options with the head gone: %v, want ErrHeadMissing", len(opts), err)
		}
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("Restore with the head gone wrote %v, before %v", got, before)
	}
}

// What this disk staged and did not upload is moved aside before Restore
// with TakeOver writes the head, and never uploaded: it is of the database
// Restore replaced. A takeover that fails after its head one leaves it
// aside, and Restore run again goes on.
func TestRestoreMovesStageBeforeTakeover(t *testing.T) {
	ctx := context.Background()
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	staged := capture.FileName(end+1, end+1)
	if _, err := os.Stat(stagedName(name, end+1)); err != nil {
		t.Fatalf("the staged file after the end: %v", err)
	}
	cnt.down.Store(0)
	// Another machine takes the replica over, and this one takes it back.
	if _, err := Restore(ctx, filepath.Join(t.TempDir(), "app.db"), cfg.store(), TakeOver()); err != nil {
		t.Fatal(err)
	}
	moveDBAside(t, name)
	var heads atomic.Int32
	hook := func(key string) {
		if strings.HasSuffix(key, "/head") && heads.Add(1) == 1 {
			// The head one of the takeover: the store is down after it.
			cnt.down.Store(1)
		}
	}
	cnt.put.Store(&hook)
	_, err := Restore(ctx, name, cfg.store(), TakeOver())
	cnt.put.Store(nil)
	cnt.down.Store(0)
	var se *StartError
	if !errors.As(err, &se) || se.Fenced != HeadWritten {
		t.Fatalf("Restore with the store down after the head one: %v, want a StartError, head written", err)
	}
	if _, err := os.Stat(stagedName(name, end+1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the staged file after the end is still staged after the head one: %v", err)
	}
	p, err := Restore(ctx, name, cfg.store())
	if err != nil || p.TXID != end {
		t.Fatalf("Restore again: %+v %v, want TXID %d", p, err, end)
	}
	if files := asideFiles(t, name); !slices.Contains(files, staged) {
		t.Fatalf("aside %v, want %s", files, staged)
	}
	if _, err := os.Stat(stagedName(name, end+1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the staged file after the end is still staged: %v", err)
	}
	r = newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	out, _ := restoreTo(t, cfg, restoreAt{})
	if got := dump(t, out); got != dump(t, name) {
		t.Fatalf("the replica holds %s, want the restored database and its write", got)
	}
}

// An empty database on the disk that wrote the replica stops Start with
// ErrNeedsRestore, writing nothing (design 6.9).
// RestoreIfEmpty restores the replica into it.
func TestNeedsRestore(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	r := newReplica(t, name, cfg)
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	want := dump(t, name)
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(name + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	before := keys(t, cfg)
	db := openApp(t, name)
	err := Start(context.Background(), db, cfg.store(), cfg.options()...)
	var se *StartError
	if !errors.Is(err, ErrNeedsRestore) || !errors.As(err, &se) || se.Fenced != HeadNotWritten {
		t.Fatalf("Start on an empty database: %v, want ErrNeedsRestore, head not written", err)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("Start wrote %v, before %v", got, before)
	}
	startOn(t, db, cfg, RestoreIfEmpty())
	if got := dumpDB(t, db); got != want {
		t.Fatalf("RestoreIfEmpty restored %s, want %s", got, want)
	}
}

// RestoreFile, Verify and RemoveLocal never take the replica over: they
// refuse TakeOver.
func TestRestoreFileRefusesTakeOver(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	writeHistory(t, cfg)
	before := keys(t, cfg)
	out := filepath.Join(t.TempDir(), "copy.db")
	if _, err := RestoreFile(ctx, out, cfg.store(), TakeOver()); err == nil {
		t.Fatal("RestoreFile with TakeOver")
	}
	if _, err := os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RestoreFile with TakeOver made a file: %v", err)
	}
	if _, err := Verify(ctx, cfg.store(), TakeOver()); err == nil {
		t.Fatal("Verify with TakeOver")
	}
	if _, err := RemoveLocal(ctx, out, cfg.store(), TakeOver()); err == nil {
		t.Fatal("RemoveLocal with TakeOver")
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("wrote %v, before %v", got, before)
	}
}

// Restore with TakeOver on a new machine while the machine that writes
// the replica uploads (design 5.6, step 4): an object it makes after the
// tail Restore read is adopted at the fence, and Restore goes on, with it
// in the state it restores. A head the writer moves on as the head one is
// sent starts the takeover over from the head. Neither touches the path of
// the database before the head two: it stays empty until Restore puts the
// restored database there.
func TestRestoreTakeOverAdopts(t *testing.T) {
	for _, moves := range []bool{false, true} {
		t.Run(fmt.Sprintf("head moves %v", moves), func(t *testing.T) {
			ctx := context.Background()
			cfg, cnt := countingStore(t, testConfig(t))
			name := filepath.Join(t.TempDir(), "app.db")
			setUp(t, name, "INSERT INTO t VALUES (1)")
			a := newReplica(t, name, cfg)
			run(t, a.db, "INSERT INTO t VALUES (2)")
			syncNow(t, a)

			other := filepath.Join(t.TempDir(), "app.db")
			var heads atomic.Int32
			var touched atomic.Value // a file at other before the head two
			hook := func(key string) {
				if !strings.HasSuffix(key, "/head") {
					return
				}
				n := heads.Add(1)
				if _, err := os.Lstat(other); !errors.Is(err, os.ErrNotExist) {
					touched.Store(fmt.Sprintf("head write %d: %v", n, err))
				}
				switch {
				case moves && n == 1:
					// Before the head one: the writer writes a version of
					// the head (412 to the head one), and uploads after it.
					run(t, a.db, "INSERT INTO t VALUES (3)")
					syncNow(t, a)
					if err := a.held(ctx, func() error { return a.writeHead(ctx) }); err != nil {
						t.Error(err)
					}
					run(t, a.db, "INSERT INTO t VALUES (4)")
					syncNow(t, a)
				case moves && n == 3, !moves && n == 1:
					// The head one of the takeover that lands: the writer
					// uploads once more after the tail Restore read.
					run(t, a.db, "INSERT INTO t VALUES (5)")
					syncNow(t, a)
				}
			}
			cnt.put.Store(&hook)
			p, err := Restore(ctx, other, cfg.store(), TakeOver())
			cnt.put.Store(nil)
			if err != nil {
				t.Fatalf("Restore with TakeOver: %v", err)
			}
			if v := touched.Load(); v != nil {
				t.Fatalf("a file at the path before the head two: %v", v)
			}
			if want := int32(4); moves && heads.Load() != want {
				t.Fatalf("%d writes of the head, want %d: the head one, the writer's, the head one again, the head two", heads.Load(), want)
			}
			last := a.Status().Uploaded
			if p.TXID != last {
				t.Fatalf("Restore restored TXID %d, the writer uploaded to %d", p.TXID, last)
			}
			if got, want := dump(t, other), dump(t, name); got != want {
				t.Fatalf("Restore put\n%s\nthe writer holds\n%s", got, want)
			}
			run(t, a.db, "INSERT INTO t VALUES (6)")
			if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
				t.Fatalf("Sync of the machine taken over: %v, want ErrTakenOver", err)
			}
			b := newReplica(t, other, cfg)
			run(t, b.db, "INSERT INTO t VALUES (7)")
			syncNow(t, b)
			if s := b.Status(); s.FullCopies != 0 || s.Restores != 0 {
				t.Fatalf("Start after Restore: %d full copies, %d restores, want none", s.FullCopies, s.Restores)
			}
			sameAs(t, cfg, other)
		})
	}
}

// Restore with TakeOver on a new machine, killed on its way (design 5.6):
// before the head two, before the database is in place, and once the
// database has its name and the restore its temporary one still. Each
// time the writer before is fenced, and what is run next goes on with no
// person: Restore again with no TakeOver, or Start, which on the empty
// database a program made meanwhile wants RestoreIfEmpty, and on a
// database of two names says to remove the temporary one.
func TestRestoreTakeOverCrashes(t *testing.T) {
	for _, at := range []string{"head two", "in place", "temporary name"} {
		t.Run(at, func(t *testing.T) {
			ctx := context.Background()
			cfg, cnt := countingStore(t, testConfig(t))
			name := filepath.Join(t.TempDir(), "app.db")
			setUp(t, name, "INSERT INTO t VALUES (1)")
			a := newReplica(t, name, cfg)
			run(t, a.db, "INSERT INTO t VALUES (2)")
			syncNow(t, a)
			want := dump(t, name)

			other := filepath.Join(t.TempDir(), "app.db")
			var temp string // the second name a kill leaves
			opts := []RestoreOption{TakeOver()}
			switch at {
			case "head two":
				// The store is down once the fence is in: the head two
				// is not written.
				hook := func(key string) {
					if strings.Contains(key, "/log/") {
						cnt.down.Store(1)
					}
				}
				cnt.put.Store(&hook)
			case "in place":
				// The store is down once the head two is in: the restore
				// that follows fails.
				var heads atomic.Int32
				hook := func(key string) {
					if strings.HasSuffix(key, "/head") && heads.Add(1) == 2 {
						cnt.down.Store(1)
					}
				}
				cnt.put.Store(&hook)
			case "temporary name":
				// Killed once the database has its name: the file of the
				// restore keeps its temporary name too.
				opts = append(opts, func(o *restoreOptions) {
					o.placing = func(step string) {
						if step != "linked" {
							return
						}
						made, err := filepath.Glob(other + ".*.restoring")
						if err != nil || len(made) != 1 {
							t.Fatalf("the file of the restore: %v %v", made, err)
						}
						temp = other + ".0123456789abcdef.restoring"
						if err := os.Link(made[0], temp); err != nil {
							t.Fatal(err)
						}
					}
				})
			}
			_, err := Restore(ctx, other, cfg.store(), opts...)
			cnt.put.Store(nil)
			cnt.down.Store(0)
			var se *StartError
			switch {
			case at == "temporary name":
				if err != nil {
					t.Fatalf("Restore: %v", err)
				}
			case !errors.As(err, &se) || se.Fenced != HeadWritten:
				t.Fatalf("Restore killed before %s: %v, want a StartError, head written", at, err)
			}
			run(t, a.db, "INSERT INTO t VALUES (3)")
			if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
				t.Fatalf("Sync of the machine taken over: %v, want ErrTakenOver", err)
			}

			switch at {
			case "head two":
				if h := head(t, cfg); !h.Runs[len(h.Runs)-1].Open() {
					t.Fatal("the head two was written")
				}
				if _, err := Restore(ctx, other, cfg.store()); err != nil {
					t.Fatalf("Restore again: %v", err)
				}
			case "in place":
				if h := head(t, cfg); h.Runs[len(h.Runs)-1].Open() {
					t.Fatal("the head two was not written")
				}
				db := openApp(t, other)
				if err := Start(ctx, db, cfg.store(), cfg.options()...); !errors.Is(err, ErrNeedsRestore) {
					t.Fatalf("Start on the empty database a program made: %v, want ErrNeedsRestore", err)
				}
				r := startOn(t, db, cfg, RestoreIfEmpty())
				if s := r.Status(); s.Restores != 1 || s.FullCopies != 0 {
					t.Fatalf("Start with RestoreIfEmpty: %d restores, %d full copies, want a fill", s.Restores, s.FullCopies)
				}
				if got := dump(t, other); got != want {
					t.Fatalf("filled\n%s\nwant\n%s", got, want)
				}
				run(t, db, "INSERT INTO t VALUES (4)")
				syncNow(t, &testReplica{r, db})
				sameAs(t, cfg, other)
				return
			case "temporary name":
				db := openApp(t, other)
				err := Start(ctx, db, cfg.store(), cfg.options()...)
				if err == nil || !strings.Contains(err.Error(), filepath.Base(temp)) {
					t.Fatalf("Start of a database of two names: %v, want an error that names %s", err, temp)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(temp); err != nil {
					t.Fatal(err)
				}
			}
			if got := dump(t, other); got != want {
				t.Fatalf("restored\n%s\nwant\n%s", got, want)
			}
			b := newReplica(t, other, cfg)
			run(t, b.db, "INSERT INTO t VALUES (4)")
			syncNow(t, b)
			if s := b.Status(); s.FullCopies != 0 || s.Restores != 0 {
				t.Fatalf("Start after Restore: %d full copies, %d restores, want none", s.FullCopies, s.Restores)
			}
			sameAs(t, cfg, other)
		})
	}
}

// Restore of the latest state on a new disk leaves the object of its end
// in the staging folder: the next Start goes on from it. A migration run
// before that Start, which leaves its commits in the WAL, is then staged
// as the next TXID, not as a full copy.
func TestRestoreWritesChainStart(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	a := newReplica(t, name, cfg)
	run(t, a.db, "INSERT INTO t VALUES (2)")
	syncNow(t, a)
	end := a.Status().Uploaded
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	other := filepath.Join(t.TempDir(), "app.db")
	if p, err := Restore(ctx, other, cfg.store(), TakeOver()); err != nil || p.TXID != end {
		t.Fatalf("Restore: %+v %v, want TXID %d", p, err, end)
	}
	if _, err := os.Stat(filepath.Join(stageDir(other), capture.FileName(end, end))); err != nil {
		t.Fatalf("the staged file of the end after Restore: %v", err)
	}
	// The migration leaves the WAL as it is when it closes.
	raw, err := csqlite.Open(other, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.NoCheckpointOnClose(); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE m(x)", "INSERT INTO t VALUES (3)"} {
		if err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	raw.Close()
	if _, err := os.Stat(other + "-wal"); err != nil {
		t.Fatalf("the WAL of the migration: %v", err)
	}

	var got events
	b := newReplica(t, other, cfg.with(OnEvent(got.add)))
	if s := b.Status(); s.Restores != 0 || s.FullCopies != 0 {
		t.Fatalf("Start after Restore and the migration: %d restores, %d full copies, want none: events %s", s.Restores, s.FullCopies, got.String())
	}
	syncNow(t, b)
	if s := b.Status().Uploaded; s != end+1 {
		t.Fatalf("uploaded to TXID %d, want the migration at %d", s, end+1)
	}
	run(t, b.db, "INSERT INTO t VALUES (4)")
	syncNow(t, b)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, other)
}
