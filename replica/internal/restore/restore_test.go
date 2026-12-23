// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/chinese"
	ichinese "github.com/liustack/sqlite/internal/chinese"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
	"github.com/liustack/sqlite/replica/internal/testreplica"
)

// insert is a statement that adds row i with a blob of n bytes.
func insert(i, n int) string {
	return fmt.Sprintf("INSERT INTO t VALUES(%d, randomblob(%d))", i, n)
}

// sqlEnv is a replica of a database of SQLite with a table t, whose TXID
// 1 holds row 1.
func sqlEnv(t *testing.T, pageSize int) (*env, *sqlGen) {
	g := newSQL(t, pageSize)
	g.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
	return newEnv(t, g.exec(insert(1, 100))), g
}

// commits commits a row each for the TXIDs up to last.
func (e *env) commits(g *sqlGen, last uint64) {
	e.t.Helper()
	for e.b.End() < last {
		i := int(e.b.End()) + 1
		must(e.t, e.b.Commit(g.exec(insert(i, 300+i*50))))
	}
}

func TestLatest(t *testing.T) {
	e, g := sqlEnv(t, 4096)
	e.restore(Latest(), 1).Remove()
	e.commits(g, 10)
	must(t, e.b.Merge(history.L1, 2, 6))
	res := e.restore(Latest(), 10)
	if !res.Point.At(e.b.Meta().Head.End) {
		t.Errorf("point %+v, the end is %+v", res.Point, e.b.Meta().Head.End)
	}
	// The merged file, not the level 0 files it holds.
	l := e.b.Layout()
	k3, _ := e.b.LogKey(3)
	k7, _ := e.b.LogKey(7)
	if f := e.b.Meta().Manifest.Files[1]; !res.read[l.Key(f.Key())] || res.read[k3] || !res.read[k7] {
		t.Errorf("read %v", res.read)
	}
	if len(e.left()) != 1 {
		t.Errorf("files beside: %v", e.left())
	}
	must(t, res.Remove())
	e.clean()
}

func TestAtTXID(t *testing.T) {
	e, g := sqlEnv(t, 4096)
	ctx := context.Background()
	e.commits(g, 12)
	must(t, e.b.Merge(history.L1, 2, 6))
	must(t, e.b.DropL0(1, 7))
	must(t, e.b.Snapshot(10))
	must(t, e.b.NewEpoch())
	e.commits(g, 15)
	for _, txid := range []uint64{1, 6, 7, 9, 12, 13, 15} {
		e.restore(AtTXID(txid), txid).Remove()
	}
	// Inside the merged file, whose level 0 files are gone.
	_, err := Restore(ctx, e.cfg, AtTXID(4))
	var un *history.UnreachableError
	if !errors.As(err, &un) || un.Target != 4 || un.Nearest != 1 {
		t.Errorf("TXID 4 inside the merged file: %v", err)
	}
	if _, err := Restore(ctx, e.cfg, AtTXID(16)); !errors.Is(err, history.ErrPastEnd) {
		t.Errorf("TXID after the end: %v", err)
	}
	// Retention makes the snapshot of 10 the oldest.
	must(t, e.b.Retain(10))
	_, err = Restore(ctx, e.cfg, AtTXID(9))
	var before *history.BeforeSnapshotError
	if !errors.As(err, &before) || before.Oldest != 10 {
		t.Errorf("TXID 9 before the oldest snapshot: %v", err)
	}
	e.restore(AtTXID(10), 10).Remove()
	e.restore(AtTXID(12), 12).Remove()
	e.restore(Latest(), 15).Remove()
	e.clean()
}

func TestAtTime(t *testing.T) {
	e, g := sqlEnv(t, 4096)
	ctx := context.Background()
	e.commits(g, 13)
	must(t, e.b.Merge(history.L1, 2, 4))
	must(t, e.b.Merge(history.L1, 5, 7))
	must(t, e.b.Merge(history.L2, 2, 7))
	must(t, e.b.Merge(history.L1, 8, 10))
	must(t, e.b.DropL0(1, 11))
	// A tail no version names yet: its times are in the headers the read
	// of the tail gives.
	must(t, e.b.Stage(g.exec(insert(14, 1000)), g.exec(insert(15, 1050)), g.exec(insert(16, 1100))))
	at := func(txid uint64, d time.Duration) Target { return At(time.UnixMilli(e.b.Time(txid)).Add(d)) }
	for _, tc := range []struct {
		name   string
		target Target
		want   uint64
	}{
		{"level 0, at the time", at(12, 0), 12},
		{"level 0, after", at(12, 500*time.Millisecond), 12},
		{"level 0, just before", at(12, -time.Millisecond), 11},
		{"the end of the head", at(13, 0), 13},
		{"the tail, at the time", at(15, 0), 15},
		{"the tail, just before", at(15, -time.Millisecond), 14},
		{"the tail, its first", at(14, 0), 14},
		{"after the end", at(16, time.Hour), 16},
		{"level 1, inside", at(9, 0), 7},
		{"level 1, its end", at(10, 0), 10},
		{"level 1 under level 2", at(5, 0), 4},
		{"the snapshot", at(1, 0), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.t = t
			e.restore(tc.target, tc.want).Remove()
		})
	}
	e.t = t
	// The L1 files the L2 holds go: inside it, a time restores to the
	// file before it.
	f := e.b.Meta().Manifest.Files
	var l1 []history.Key
	for _, x := range f {
		if x.Level == history.L1 && x.Max <= 7 {
			l1 = append(l1, x.Key())
		}
	}
	must(t, e.b.DropFiles(l1...))
	e.restore(at(5, 0), 1).Remove()
	e.restore(at(7, 0), 7).Remove()
	_, err := Restore(ctx, e.cfg, at(1, -time.Millisecond))
	if !errors.Is(err, history.ErrBeforeSnapshot) {
		t.Errorf("before the snapshot: %v", err)
	}
	e.clean()
}

// TestPageSize: a full file in the middle of the history changes the page
// size, and a merged file begins with it.
func TestPageSize(t *testing.T) {
	e, g := sqlEnv(t, 4096)
	e.commits(g, 5)
	must(t, e.b.CommitFull(g.exec("PRAGMA page_size=8192; VACUUM")))
	if e.b.DB(6).PageSize != 8192 {
		t.Fatalf("page size %d", e.b.DB(6).PageSize)
	}
	e.commits(g, 9)
	e.restore(AtTXID(5), 5).Remove()
	e.restore(AtTXID(6), 6).Remove()
	e.restore(Latest(), 9).Remove()
	must(t, e.b.Merge(history.L1, 2, 5))
	must(t, e.b.Merge(history.L1, 6, 8))
	must(t, e.b.DropL0(1, 9))
	res := e.restore(Latest(), 9)
	if f := e.b.Meta().Manifest.Files; !f[len(f)-1].Full {
		t.Error("the merged file is not full")
	}
	res.Remove()
	e.restore(AtTXID(5), 5).Remove()
	e.clean()
}

// TestShrinkGrow: a database that shrinks then grows, applied one file
// after the other and merged across both.
func TestShrinkGrow(t *testing.T) {
	e, g := sqlEnv(t, 1024)
	e.commits(g, 6)
	must(t, e.b.Commit(g.exec("DELETE FROM t WHERE id > 1; VACUUM")))
	if e.b.DB(7).N() >= e.b.DB(6).N() {
		t.Fatalf("the database did not shrink: %d pages after %d", e.b.DB(7).N(), e.b.DB(6).N())
	}
	e.commits(g, 10)
	if e.b.DB(10).N() <= e.b.DB(7).N() {
		t.Fatalf("the database did not grow: %d pages after %d", e.b.DB(10).N(), e.b.DB(7).N())
	}
	for txid := uint64(1); txid <= 10; txid++ {
		e.restore(AtTXID(txid), txid).Remove()
	}
	must(t, e.b.Merge(history.L1, 2, 9))
	must(t, e.b.DropL0(1, 10))
	e.restore(Latest(), 10).Remove()
	e.restore(AtTXID(9), 9).Remove()
	e.clean()
}

// TestShrinkGrowPages: as TestShrinkGrow, with pages the test picks: the
// pages a shrink drops are gone from the state, and come back only as the
// file that grows the database writes them.
func TestShrinkGrowPages(t *testing.T) {
	d := syn(512, 6, 0)
	e := newEnv(t, d).synthetic()
	states := []testreplica.DB{
		with(d, 3, 100),
		cut(with(d, 2, 101), 2),
		with(cut(d, 2), 4, 102), // pages 3 and 4 written again
		cut(with(cut(d, 2), 4, 102), 1),
		with(cut(d, 1), 7, 103),
	}
	must(t, e.b.Commit(states...))
	for txid := uint64(1); txid <= e.b.End(); txid++ {
		e.restore(AtTXID(txid), txid).Remove()
	}
	must(t, e.b.Merge(history.L1, 2, 6))
	must(t, e.b.DropL0(1, 7))
	e.restore(Latest(), 6).Remove()
	e.clean()
}

// rejectEnv is a replica of made up pages: TXIDs 1 to 6, and an L1 of 2
// to 4 beside their level 0 files.
func rejectEnv(t *testing.T) *env {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 2, 10), with(d, 4, 11), with(with(d, 4, 11), 1, 12), cut(d, 2), with(d, 3, 13)))
	must(t, e.b.Merge(history.L1, 2, 4))
	return e
}

func TestRejects(t *testing.T) {
	type damage func(e *env) error
	l0 := func(e *env, txid uint64) string { k, _ := e.b.LogKey(txid); return k }
	l1 := func(e *env) (string, history.File) {
		f := e.b.Meta().Manifest.Files[1]
		return e.b.Layout().Key(f.Key()), f
	}
	// file encodes the level 0 file of TXID txid in the head, changed by
	// change.
	file := func(e *env, txid uint64, change func(h *lsr.Header, pre *testreplica.DB, sum *lsr.Hash)) []byte {
		pre, db := e.b.DB(txid-1), e.b.DB(txid)
		h := lsr.Header{Replica: e.b.Replica(), MinTXID: txid, MaxTXID: txid, Pages: db.N(), PageSize: db.PageSize, Time: e.b.Time(txid)}
		sum := db.State().Sum
		change(&h, &pre, &sum)
		h.Pre = pre.State()
		raw, _, err := testreplica.Encode(h, db, testreplica.Diff(pre, db), sum)
		must(e.t, err)
		return raw
	}
	for _, tc := range []struct {
		name   string
		target Target
		damage damage
	}{
		{"replica", AtTXID(3), func(e *env) error {
			return e.b.Replace(l0(e, 3), file(e, 3, func(h *lsr.Header, _ *testreplica.DB, _ *lsr.Hash) { h.Replica[0] ^= 1 }))
		}},
		{"state before", AtTXID(3), func(e *env) error {
			return e.b.Replace(l0(e, 3), file(e, 3, func(_ *lsr.Header, pre *testreplica.DB, _ *lsr.Hash) { *pre = e.b.DB(1) }))
		}},
		{"state after", AtTXID(3), func(e *env) error {
			return e.b.Replace(l0(e, 3), file(e, 3, func(_ *lsr.Header, _ *testreplica.DB, sum *lsr.Hash) { *sum = sum.Add(lsr.Hash{Lo: 1}) }))
		}},
		{"SHA-256 of a level 0 file", AtTXID(3), func(e *env) error {
			raw := append([]byte(nil), e.b.Object(l0(e, 3))...)
			raw[lsr.HeaderSize+12] ^= 1
			return e.b.Replace(l0(e, 3), raw)
		}},
		{"key of a level 0 file", AtTXID(3), func(e *env) error {
			return e.b.Replace(l0(e, 3), e.b.Object(l0(e, 4)))
		}},
		{"SHA-256 of the manifest entry", Latest(), func(e *env) error {
			// The same header, state before and after, with one page more
			// than it needs: a good file, not the one the manifest names.
			key, f := l1(e)
			h := lsr.Header{Replica: e.b.Replica(), MinTXID: f.Min, MaxTXID: f.Max, Pre: f.Pre, Pages: f.Post.Pages, PageSize: f.Post.PageSize, Time: f.Time}
			raw, _, err := testreplica.Encode(h, e.b.DB(4), testreplica.All(e.b.DB(4)), f.Post.Sum)
			must(e.t, err)
			return e.b.Replace(key, raw)
		}},
		{"TXIDs of the manifest entry", Latest(), func(e *env) error {
			key, f := l1(e)
			h := lsr.Header{Replica: e.b.Replica(), MinTXID: f.Min, MaxTXID: f.Max - 1, Pre: f.Pre, Pages: e.b.DB(3).N(), PageSize: 512, Time: e.b.Time(3)}
			raw, _, err := testreplica.Encode(h, e.b.DB(3), testreplica.Diff(e.b.DB(1), e.b.DB(3)), e.b.DB(3).State().Sum)
			must(e.t, err)
			return e.b.Replace(key, raw)
		}},
		{"the snapshot of another replica", Latest(), func(e *env) error {
			f := e.b.Meta().Manifest.Files[0]
			db := e.b.DB(1)
			h := lsr.Header{Full: true, MinTXID: 1, MaxTXID: 1, Pre: lsr.Empty(512), Pages: db.N(), PageSize: 512, Time: f.Time}
			raw, _, err := testreplica.Encode(h, db, testreplica.All(db), db.State().Sum)
			must(e.t, err)
			return e.b.Replace(e.b.Layout().Key(f.Key()), raw)
		}},
		{"cut short", Latest(), func(e *env) error {
			key, _ := l1(e)
			raw := e.b.Object(key)
			return e.b.Replace(key, raw[:len(raw)-10])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := rejectEnv(t)
			e.restore(tc.target, map[bool]uint64{true: 3, false: 6}[tc.target.txid == 3]).Remove()
			must(t, tc.damage(e))
			_, err := Restore(context.Background(), e.cfg, tc.target)
			if !errors.Is(err, ErrBadFile) {
				t.Fatalf("restore of a damaged replica: %v, want ErrBadFile", err)
			}
			if why := map[string]string{
				"replica": "a file of replica", "state before": "the file applies to", "state after": "the pages make the state",
				"SHA-256 of a level 0 file": "SHA-256", "key of a level 0 file": "holds TXIDs 4 to 4",
				"SHA-256 of the manifest entry": "the manifest says", "TXIDs of the manifest entry": "holds TXIDs 2 to 3",
				"the snapshot of another replica": "a file of replica 0000", "cut short": "unexpected EOF",
			}[tc.name]; !strings.Contains(err.Error(), why) {
				t.Errorf("refused for another reason than %q: %v", why, err)
			}
			e.clean()
		})
	}
}

// TestGone: a file of the plan is gone as the restore reads it, as
// retention deletes it once a merged file holds it. The restore begins
// again from the head, and gets there. A file that stays gone, with the
// head still naming it, fails the restore after a few attempts.
func TestGone(t *testing.T) {
	t.Run("again", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 5, 13), with(d, 4, 14), with(d, 1, 15), with(d, 2, 16)))
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onGet = func(key string) error {
			if !strings.Contains(key, "/log/") {
				return nil
			}
			once.Do(func() {
				hookErr = errors.Join(e.b.Merge(history.L1, 2, 8), e.b.DropL0(1, 9))
				if hookErr == nil {
					_, hookErr = e.b.Sweep()
				}
			})
			return nil
		}
		e.restore(Latest(), 8).Remove()
		must(t, hookErr)
		if e.attempts != 2 {
			t.Errorf("%d attempts, want 2", e.attempts)
		}
		e.clean()
	})
	t.Run("stays gone", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12)))
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		gone, _ := e.b.LogKey(3)
		h.onGet = func(key string) error {
			if key == gone {
				return notFound("GET", key)
			}
			return nil
		}
		_, err := Restore(context.Background(), e.cfg, Latest())
		if !errors.Is(err, s3.ErrNotFound) {
			t.Fatalf("restore with a file gone: %v", err)
		}
		// The head names the file all along.
		if strings.Contains(err.Error(), "no longer named") {
			t.Errorf("the error says the head no longer named a file: %v", err)
		}
		if e.attempts != 1+maxAgain {
			t.Errorf("%d attempts, want %d", e.attempts, 1+maxAgain)
		}
		e.clean()
	})
	t.Run("no head", func(t *testing.T) {
		e := newEnv(t, syn(512, 1, 0)).synthetic()
		e.cfg.Path = "bkt/other"
		if _, err := Restore(context.Background(), e.cfg, Latest()); !errors.Is(err, ErrNoReplica) {
			t.Fatalf("restore of no replica: %v", err)
		}
		e.clean()
	})
}

func TestFill(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12)))
	m := e.b.Meta()
	res, err := Fill(context.Background(), e.cfg, m)
	must(t, err)
	e.holds(res, 4)
	res.Remove()
	// Another writer took over and deleted what this one confirmed.
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	gone, _ := e.b.LogKey(3)
	h.onGet = func(key string) error {
		if key == gone {
			return notFound("GET", key)
		}
		return nil
	}
	e.attempts = 0
	_, err = Fill(context.Background(), e.cfg, m)
	if !errors.Is(err, headcas.ErrTakenOver) || !errors.Is(err, s3.ErrNotFound) {
		t.Fatalf("fill with a file gone: %v", err)
	}
	if e.attempts != 1 {
		t.Errorf("%d attempts", e.attempts)
	}
	e.clean()
}

// TestIntegrity: every file checks out, and the database they make is
// not sound.
func TestIntegrity(t *testing.T) {
	e, g := sqlEnv(t, 1024)
	e.commits(g, 4)
	bad := g.exec(insert(5, 3000)).Clone()
	for i := range bad.Pages[1] {
		bad.Pages[1][i] = 0xff
	}
	must(t, e.b.Commit(bad))
	e.restore(AtTXID(4), 4).Remove()
	if _, err := Restore(context.Background(), e.cfg, Latest()); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("restore of a database that is not sound: %v", err)
	}
	e.clean()
}

// TestCollation: an index on a collation of the program checks only with
// it, and is never passed without it.
func TestCollation(t *testing.T) {
	rev := func(c *csqlite.Conn) error {
		return c.CreateCollation("rev", func(a, b string) int { return strings.Compare(b, a) })
	}
	g := newSQL(t, 4096, rev)
	g.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); CREATE TABLE c(x TEXT); CREATE INDEX ci ON c(x COLLATE rev)")
	e := newEnv(t, g.exec("INSERT INTO c VALUES('a'), ('b'), ('c')"))
	must(t, e.b.Commit(g.exec("INSERT INTO c VALUES('d')")))
	_, err := Restore(context.Background(), e.cfg, Latest())
	if err == nil || !strings.Contains(err.Error(), "rev") {
		t.Fatalf("restore without the collation: %v", err)
	}
	e.clean()
	e.cfg.Schema = rev
	e.restore(Latest(), 2).Remove()
	e.clean()
}

// TestConfig: a config with no Beside is refused.
func TestConfig(t *testing.T) {
	e := newEnv(t, syn(512, 1, 0)).synthetic()
	if _, err := Restore(context.Background(), Config{Store: e.store, Path: testPath}, Latest()); err == nil {
		t.Error("restore with no Beside")
	}
}

// twinFile is a file of TXIDs min to max from the state of TXID min-1 to
// db, the header of the file of the builder there but for the pages: the
// file a twin (a clone of the writer with its memory) made on a branch of
// its own.
func twinFile(e *env, min, max uint64, db testreplica.DB) []byte {
	e.t.Helper()
	pre := e.b.DB(min - 1)
	h := lsr.Header{Replica: e.b.Replica(), MinTXID: min, MaxTXID: max, Pre: pre.State(), Pages: db.N(), PageSize: db.PageSize, Time: e.b.Time(max)}
	raw, _, err := testreplica.Encode(h, db, testreplica.Diff(pre, db), db.State().Sum)
	must(e.t, err)
	return raw
}

// replace deletes the object at key and puts raw there, as a late PUT of
// a twin does once the writer deleted the key.
func (e *env) replace(key string, raw []byte) error {
	ctx := context.Background()
	if err := e.store.Delete(ctx, key); err != nil {
		return err
	}
	_, err := e.store.PutObject(ctx, key, bytes.NewReader(raw), int64(len(raw)), s3.PutOptions{IfNoneMatch: true})
	return err
}

// TestTwinLatePut: a restore reads a version of the head, and before it
// downloads a file of its plan, the writer takes the file off the lists
// and deletes it, and a late PUT of a twin makes the key again with the
// file of another branch. The restore reads the head again once it has
// what it applies: the file is no longer named, so it plans again from
// the new head. It never gives the other branch.
func TestTwinLatePut(t *testing.T) {
	t.Run("level 0 file", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 5, 13), with(d, 4, 14), with(d, 1, 15), with(d, 2, 16)))
		key, _ := e.b.LogKey(4)
		twin := twinFile(e, 4, 4, with(e.b.DB(3), 2, 999))
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onGet = func(k string) error {
			if k == key {
				once.Do(func() {
					hookErr = errors.Join(e.b.Merge(history.L1, 2, 8), e.b.DropL0(1, 9), e.replace(key, twin))
				})
			}
			return nil
		}
		res, err := Restore(context.Background(), e.cfg, AtTXID(4))
		must(t, hookErr)
		if err == nil {
			e.holds(res, 4)
			res.Remove()
			t.Fatal("restored TXID 4 from a level 0 file the head no longer names")
		}
		var un *history.UnreachableError
		if !errors.As(err, &un) || un.Target != 4 || un.Nearest != 1 {
			t.Fatalf("TXID 4, now inside a merged file: %v", err)
		}
		if e.attempts != 2 {
			t.Errorf("%d attempts, want 2", e.attempts)
		}
		e.clean()
	})
	t.Run("merged file", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 5, 13), with(d, 4, 14), with(d, 1, 15), with(d, 2, 16), with(d, 3, 17), with(d, 1, 18)))
		must(t, e.b.Merge(history.L1, 2, 6))
		must(t, e.b.DropL0(1, 7))
		f := e.b.Meta().Manifest.Files[1]
		key := e.b.Layout().Key(f.Key())
		twin := twinFile(e, 2, 6, with(e.b.DB(6), 1, 999))
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onGet = func(k string) error {
			if k == key {
				once.Do(func() {
					hookErr = errors.Join(e.b.Snapshot(10), e.b.Retain(10), e.replace(key, twin))
				})
			}
			return nil
		}
		e.restore(Latest(), 10).Remove()
		must(t, hookErr)
		if e.attempts != 2 {
			t.Errorf("%d attempts, want 2", e.attempts)
		}
		e.clean()
	})
	t.Run("one more read", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12)))
		must(t, e.b.Merge(history.L1, 2, 3))
		var mu sync.Mutex
		reads := map[string]int{}
		e.store.SetFault(func(q s3mem.Request) s3mem.Fault {
			if q.Op == "GET" && !strings.HasSuffix(q.Key, ".lsr") {
				mu.Lock()
				reads[q.Key]++
				mu.Unlock()
			}
			return s3mem.Fault{}
		})
		e.restore(AtTXID(3), 3).Remove()
		r := e.b.Meta().Head.Manifest
		if h, m := reads[e.b.Layout().Head()], reads[e.b.Layout().Manifest(r.Epoch, r.N)]; h != 2 || m != 1 {
			t.Errorf("the head read %d times and the manifest %d, want 2 and 1", h, m)
		}
		e.clean()
	})
}

// TestManifestMoved: the manifest the head names is gone, or other bytes
// than the head says, as a restore reads it: the writer wrote a new
// version and deleted the old manifest, and a late PUT of a twin may have
// made its key again. The restore reads the head again and goes on from
// the new version. With the same head, the error stays.
func TestManifestMoved(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "gone", true: "late PUT"}[late], func(t *testing.T) {
			d := syn(512, 3, 0)
			e := newEnv(t, d).synthetic()
			must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12)))
			must(t, e.b.Merge(history.L1, 2, 3))
			r := e.b.Meta().Head.Manifest
			old := e.b.Layout().Manifest(r.Epoch, r.N)
			h := &hooked{Store: e.store}
			e.cfg.Store = h
			var once sync.Once
			var hookErr error
			h.onObject = func(key string) error {
				if key == old {
					once.Do(func() {
						hookErr = e.moveManifest(old, late, with(d, 1, 20))
					})
				}
				return nil
			}
			e.restore(Latest(), 5).Remove()
			must(t, hookErr)
			if e.attempts != 2 {
				t.Errorf("%d attempts, want 2", e.attempts)
			}
			e.clean()
		})
	}
	t.Run("same head", func(t *testing.T) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
		must(t, e.b.Merge(history.L1, 2, 3))
		r := e.b.Meta().Head.Manifest
		must(t, e.replace(e.b.Layout().Manifest(r.Epoch, r.N), []byte("{}")))
		if _, err := Restore(context.Background(), e.cfg, Latest()); !errors.Is(err, ErrBadFile) {
			t.Fatalf("restore with the manifest damaged: %v", err)
		}
		e.clean()
	})
}

// moveManifest commits db and a snapshot of it, so that the head names a
// new manifest, and deletes old, the manifest of the version before. With
// late, a late PUT of a twin makes old again with other bytes.
func (e *env) moveManifest(old string, late bool, db testreplica.DB) error {
	if err := e.b.Commit(db); err != nil {
		return err
	}
	if err := e.b.Snapshot(e.b.End()); err != nil {
		return err
	}
	if err := e.store.Delete(context.Background(), old); err != nil {
		return err
	}
	if !late {
		return nil
	}
	_, err := e.store.PutObject(context.Background(), old, bytes.NewReader([]byte("{}")), 2, s3.PutOptions{IfNoneMatch: true})
	return err
}

// TestBesideSymlink: the database to restore beside is at a path through
// a symbolic link and "..", which the system resolves after the link,
// not by the letters of the path. The files downloaded go where the
// folder made for them is.
func TestBesideSymlink(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	ab := filepath.Join(e.dir, "a", "b")
	must(t, os.MkdirAll(ab, 0o755))
	if err := os.Symlink(ab, filepath.Join(e.dir, "l")); err != nil {
		t.Skipf("no symbolic link: %v", err)
	}
	e.cfg.Beside = e.dir + string(filepath.Separator) + "l" + string(filepath.Separator) + ".." + string(filepath.Separator) + "app.db"
	must(t, e.restore(Latest(), 3).Remove())
	if entries, err := os.ReadDir(filepath.Join(e.dir, "a")); err != nil || len(entries) != 1 {
		t.Errorf("left in a: %v %v", entries, err)
	}
}

// TestSearchTable: the connection that checks a restored database has the
// tokenizer of the driver, without which the check of a search table fails.
func TestSearchTable(t *testing.T) {
	g := newSQL(t, 4096)
	g.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1')")
	e := newEnv(t, g.exec("INSERT INTO ft VALUES('one two')"))
	must(t, e.b.Commit(g.exec("INSERT INTO ft VALUES('two three')")))
	e.restore(Latest(), 2).Remove()
	e.clean()
}

// A search table of chinese1 made with words of the program restores in a
// program that gives the same words. In one that does not, the check fails
// and says which set of words is missing, and nothing is put in place.
func TestSearchTableOfChinese(t *testing.T) {
	set, err := chinese.Words("restore", []string{"微信"})
	must(t, err)
	g := newSQL(t, 4096)
	g.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='chinese1 " + set + "')")
	e := newEnv(t, g.exec("INSERT INTO ft VALUES('用微信发消息')"))
	must(t, e.b.Commit(g.exec("INSERT INTO ft VALUES('北京大学图书馆')")))
	e.restore(Latest(), 2).Remove()
	e.clean()

	ichinese.AddSet(set, nil)
	defer chinese.Words("restore", []string{"微信"})
	_, err = Restore(context.Background(), e.cfg, Latest())
	if !errors.Is(err, ErrIntegrity) || !strings.Contains(err.Error(), "does not have the set of words "+set) {
		t.Errorf("without the words: %v", err)
	}
	e.clean()
}
