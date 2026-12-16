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
	"sync/atomic"
	"testing"
)

// localCaveat is the words of each fork point that say the database of the
// machine may be before it (design 6.5).
const localCaveat = "the database of this machine may be before it"

// Each fork point says that the local database may be before it, and that
// a diff against the replica may hold changes backward.
func TestForkReportCarriesLocalCaveat(t *testing.T) {
	for _, f := range []ForkPoint{{TXID: 7}, {TXID: 7, LowerBound: true}, {TXID: 2, LowerBound: true, BeforeOldest: true, Oldest: 3}} {
		s := f.String()
		if !strings.Contains(s, localCaveat) || !strings.Contains(s, "backward") {
			t.Errorf("%#v: %q, with no word of the local database", f, s)
		}
	}
	e := &TakenOverError{Path: "app.db", URL: "s3://b/p", Host: "h", PID: 1, Epoch: 2, Fork: ForkPoint{TXID: 7}}
	if s := e.Error(); !strings.Contains(s, localCaveat) {
		t.Errorf("TakenOverError: %q", s)
	}
}

// A power loss under synchronous=NORMAL took the database back before the
// end the replica holds, after another machine took over: the fork point
// is where the replica leaves this machine's history, and the database of
// the machine is before it. The error says it may be.
func TestForkAfterNormalPowerLoss(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	powerLoss := saveDB(t, name)
	r = newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	end, before := r.Status().Uploaded, dump(t, name)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	newReplica(t, filepath.Join(t.TempDir(), "app.db"), cfg.with(RestoreIfEmpty()))
	powerLoss()
	_, err := New(context.Background(), name, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || ow.Fork == nil {
		t.Fatalf("Start after the power loss: %v, want ErrOtherWriter with a fork point", err)
	}
	if f := *ow.Fork; f.TXID != end || f.LowerBound || f.BeforeOldest {
		t.Fatalf("fork point %v, want TXID %d", f, end)
	}
	if out, got := restoreTo(t, cfg, restoreAt{TXID: end}); got != end || dump(t, out) != before {
		t.Fatalf("the fork point does not restore as the machine had it")
	}
	if dump(t, name) == before {
		t.Fatal("the power loss took nothing")
	}
	if !strings.Contains(err.Error(), localCaveat) {
		t.Errorf("the error does not say the database may be before the fork point: %v", err)
	}
}

// A machine's full copy counts, and another takes over. When the machine
// stopped once the head named the full copy (db.Close writes the head),
// the fork point is the full copy, which restores as the database it
// copied. When it crashed before a head named it, its disk keeps the end
// of the last head it wrote, before the full copy: the fork point is a
// lower bound there, which the replica restores.
func TestForkAfterFullCopyCrash(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprintf("crash=%v", crash), func(t *testing.T) {
			cfg := testConfig(t)
			name := filepath.Join(t.TempDir(), "app.db")
			setUp(t, name)
			r := newReplica(t, name, cfg)
			run(t, r.db, "INSERT INTO t VALUES (1)")
			syncNow(t, r)
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			putBack := saveDB(t, name)
			r = newReplica(t, name, cfg)
			run(t, r.db, "INSERT INTO t VALUES (2)")
			syncNow(t, r)
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			putBack()
			r = newReplica(t, name, cfg)
			syncNow(t, r)
			full, want := r.Status().Uploaded, dump(t, name)
			named := head(t, cfg).End.TXID
			img := t.TempDir()
			if crash {
				if named >= full {
					t.Fatalf("the head ends at TXID %d, the full copy is at %d: it names it", named, full)
				}
				// The crash: the disk as it was right then.
				copyDir(t, img, filepath.Dir(name))
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			if !crash {
				copyDir(t, img, filepath.Dir(name))
			}
			newReplica(t, filepath.Join(t.TempDir(), "app.db"), cfg.with(RestoreIfEmpty()))
			_, err := New(context.Background(), filepath.Join(img, "app.db"), cfg)
			var ow *OtherWriterError
			if !errors.As(err, &ow) || ow.Fork == nil {
				t.Fatalf("Start of the disk: %v, want ErrOtherWriter with a fork point", err)
			}
			f := *ow.Fork
			switch {
			case !crash && (f.TXID != full || f.LowerBound || f.BeforeOldest):
				t.Fatalf("fork point %+v, want the full copy at TXID %d", f, full)
			case crash && (f.TXID != named || !f.LowerBound || f.BeforeOldest):
				t.Fatalf("fork point %+v, want a lower bound at TXID %d, the end of the last head written", f, named)
			}
			if crash {
				if _, got := restoreTo(t, cfg, restoreAt{TXID: named}); got != named {
					t.Fatalf("the lower bound restores TXID %d, want %d", got, named)
				}
				return
			}
			if out, got := restoreTo(t, cfg, restoreAt{TXID: full}); got != full || dump(t, out) != want {
				t.Fatal("the fork point does not restore as the full copy")
			}
		})
	}
}

// A machine is taken over while its full copy is staged and not yet in a
// version of the head: the fork point is the end before it, which the
// replica holds, not the full copy.
func TestForkDuringUncountedAccept(t *testing.T) {
	cfg := testConfig(t)
	// Every start of this disk goes through the counter: with a store of
	// S3 it is a proxy, whose endpoint is another URL, which the disk would
	// not take for the replica it wrote.
	cfgA, cnt := countingStore(t, cfg)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfgA)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	putBack := saveDB(t, name)
	r = newReplica(t, name, cfgA)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	putBack()
	release := make(chan struct{})
	var logs atomic.Int32
	cnt.put.Store(new(func(key string) {
		// The full copy is not uploaded until the other machine took over.
		// The first log object is the fence of the start.
		if strings.Contains(key, "/log/") && logs.Add(1) > 1 {
			<-release
		}
	}))
	r = newReplica(t, name, cfgA)
	newReplica(t, filepath.Join(t.TempDir(), "app.db"), cfg.with(RestoreIfEmpty()))
	close(release)
	var to *TakenOverError
	if err := r.Sync(context.Background()); !errors.As(err, &to) {
		t.Fatalf("Sync of the machine taken over: %v, want ErrTakenOver", err)
	}
	if f := to.Fork; f.TXID != end || f.LowerBound || f.BeforeOldest {
		t.Fatalf("fork point %v, want the end before the full copy, TXID %d", f, end)
	}
}
