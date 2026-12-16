// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/testreplica"
)

// tailEnv is a replica whose head ends at TXID 3, with the data objects of
// TXIDs 2 and 3 at their log keys, and a tail of TXIDs 4 to 6 no version
// names yet.
func tailEnv(t *testing.T) (*env, testreplica.DB) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13), with(e.b.DB(3), 2, 14)))
	return e, d
}

// logReads counts the reads of the log by range, as the readers of a tail
// read it.
func logReads(e *env) (*hooked, *atomic.Int32) {
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var n atomic.Int32
	h.onRange = func(key string) error {
		if strings.Contains(key, "/log/") {
			n.Add(1)
		}
		return nil
	}
	return h, &n
}

// TestRestoreTail: a restore of the latest state goes on along the tail,
// the data objects after the end of the head that no version names yet,
// and so does a restore of a TXID in it. A TXID the head holds is
// restored without reading the tail.
func TestRestoreTail(t *testing.T) {
	e, _ := tailEnv(t)
	_, reads := logReads(e)
	e.restore(Latest(), 6).Remove()
	if reads.Load() == 0 {
		t.Error("the latest state was restored without reading the tail")
	}
	e.restore(AtTXID(5), 5).Remove()
	reads.Store(0)
	e.restore(AtTXID(3), 3).Remove()
	if n := reads.Load(); n != 0 {
		t.Errorf("a restore of TXID 3, which the head holds, read %d log keys by range", n)
	}
	if _, err := Restore(context.Background(), e.cfg, AtTXID(7)); !errors.Is(err, history.ErrPastEnd) {
		t.Errorf("TXID 7, after the tail: %v", err)
	}
	e.clean()
}

// TestRestoreOpenRun: a start died after its head one and its fence. The
// head ends in the open run, after the tail it took in, and its fence and
// the data of its epoch are the tail now. The latest state is the end of
// that tail.
func TestRestoreOpenRun(t *testing.T) {
	e, _ := tailEnv(t)
	must(t, e.b.StartDies())
	if h := e.b.Meta().Head; !h.Runs[len(h.Runs)-1].Open() || h.End.TXID != 6 {
		t.Fatalf("head %+v", h)
	}
	e.restore(Latest(), 6).Remove()
	must(t, e.b.Stage(with(e.b.DB(6), 2, 40)))
	e.restore(Latest(), 7).Remove()
	e.restore(AtTXID(5), 5).Remove()
	e.clean()
}

// TestRestoreTailFullNotNamed: a full data object in the tail has no full
// mark in any version yet. The reader marks it in what it reads, and
// restores it, of another page size too.
func TestRestoreTailFullNotNamed(t *testing.T) {
	e, _ := tailEnv(t)
	must(t, e.b.StageFull(syn(1024, 2, 50)))
	must(t, e.b.Stage(with(e.b.DB(7), 1, 51)))
	e.restore(Latest(), 8).Remove()
	e.restore(AtTXID(7), 7).Remove()
	e.restore(AtTXID(6), 6).Remove()
	e.clean()
}

// TestRestoreOldHeadRecreatedKey: the restore read a version, and before
// it read a data object that version names, the writer merged it, moved
// the floor past it and deleted it, and a late PUT made its key again
// with other bytes. The read of the head after the log shows the floor
// past the key: the restore begins again from that version.
func TestRestoreOldHeadRecreatedKey(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 1, 13)))
	key, _ := e.b.LogKey(3)
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onGet = func(k string) error {
		if k != key {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Merge(history.L1, 2, 5), e.b.DropL0(1, 6))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
			if hookErr == nil {
				junk := []byte("the bytes of a late PUT")
				_, hookErr = e.store.PutObject(context.Background(), key, bytes.NewReader(junk), int64(len(junk)), s3.PutOptions{})
			}
		})
		return nil
	}
	e.restore(Latest(), 5).Remove()
	must(t, hookErr)
	if e.attempts != 2 {
		t.Errorf("%d attempts, want 2", e.attempts)
	}
	e.clean()
}

// TestRestoreTailCutByGC: as the restore reads the tail, the writer names
// it, merges it, moves the floor past it and deletes it: the first key of
// the tail is a 404. The read of the head after the log shows the floor
// at or past that 404: it was not the end of the tail, and the restore
// begins again, to the latest state. Nothing else the restore read is
// gone, so only that read of the head tells.
func TestRestoreTailCutByGC(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	must(t, e.b.Merge(history.L1, 2, 3))
	must(t, e.b.DropL0(1, 4))
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13)))
	first := e.b.Layout().Log(e.b.Meta().Head.End.Seq + 1)
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onRange = func(k string) error {
		if k != first {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Commit(), e.b.Merge(history.L1, 4, 5), e.b.DropL0(1, 6))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
		})
		return nil
	}
	e.restore(Latest(), 5).Remove()
	must(t, hookErr)
	if e.attempts != 2 {
		t.Errorf("%d attempts, want 2", e.attempts)
	}
	e.clean()
}

// TestRestoreTailCutByGCAtTXID: the tail cut as in TestRestoreTailCutByGC,
// with a TXID of the tail as the target. The 404 ends the tail before the
// TXID, and the plan has no state to give: the head read again has its
// floor at or past the 404, so the restore begins again from it, and
// gives the TXID the replica holds.
func TestRestoreTailCutByGCAtTXID(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	must(t, e.b.Merge(history.L1, 2, 3))
	must(t, e.b.DropL0(1, 4))
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13)))
	first := e.b.Layout().Log(e.b.Meta().Head.End.Seq + 1)
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onRange = func(k string) error {
		if k != first {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Commit(), e.b.Merge(history.L1, 4, 5), e.b.DropL0(1, 6))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
		})
		return nil
	}
	e.restore(AtTXID(5), 5).Remove()
	must(t, hookErr)
	if e.attempts != 2 {
		t.Errorf("%d attempts, want 2", e.attempts)
	}
	e.clean()
}

// TestRestoreTimeHeaderRecreated: a restore by time reads the header of a
// data object of the head, and as it does the writer merges it, moves the
// floor past it, deletes it, and a late PUT makes the key again with other
// bytes. The header is bad, but the head read again has its floor at or
// past the key: the restore begins again from it.
func TestRestoreTimeHeaderRecreated(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 1, 13)))
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onGet = func(k string) error {
		if !strings.Contains(k, "/log/") {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Merge(history.L1, 2, 5), e.b.DropL0(1, 6))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
			if hookErr == nil {
				junk := []byte("the bytes of a late PUT, longer than the header of a file")
				_, hookErr = e.store.PutObject(context.Background(), k, bytes.NewReader(junk), int64(len(junk)), s3.PutOptions{})
			}
		})
		return nil
	}
	// Inside the L1 file the merge makes: the snapshot before it.
	e.restore(At(time.UnixMilli(e.b.Time(3))), 1).Remove()
	must(t, hookErr)
	if e.attempts != 2 {
		t.Errorf("%d attempts, want 2", e.attempts)
	}
	e.clean()
}

// TestRestoreRecreatedKeyHeadReadFails: as in
// TestRestoreOldHeadRecreatedKey, a data object the restore downloads is
// merged, deleted and made again by a late PUT, and the read of the head
// after the log fails. The head read again then has its floor at or past
// the key: the bad bytes are not an error of the replica, and the restore
// begins again from that head.
func TestRestoreRecreatedKeyHeadReadFails(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 1, 13)))
	key, _ := e.b.LogKey(3)
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	var failHead atomic.Bool
	h.onGet = func(k string) error {
		if k != key {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Merge(history.L1, 2, 5), e.b.DropL0(1, 6))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
			if hookErr == nil {
				junk := []byte("the bytes of a late PUT")
				_, hookErr = e.store.PutObject(context.Background(), key, bytes.NewReader(junk), int64(len(junk)), s3.PutOptions{})
			}
			failHead.Store(true)
		})
		return nil
	}
	h.onObject = func(k string) error {
		if strings.HasSuffix(k, "/head") && failHead.CompareAndSwap(true, false) {
			return &s3.Error{Op: "GET", Key: k, StatusCode: 503, Code: "SlowDown"}
		}
		return nil
	}
	e.restore(Latest(), 5).Remove()
	must(t, hookErr)
	if e.attempts != 2 {
		t.Errorf("%d attempts, want 2", e.attempts)
	}
	e.clean()
}

// TestRestoreLongWithWrite: the writer goes on, merges and moves the floor
// past the data objects a restore read, while the restore reads the
// snapshot, after the log. The log was proven when it was read: the
// restore does not begin again, and gives the state it planned.
func TestRestoreLongWithWrite(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 1, 13)))
	snap := e.b.Layout().Key(e.b.Meta().Manifest.Files[0].Key())
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onGet = func(k string) error {
		if k != snap {
			return nil
		}
		once.Do(func() {
			hookErr = errors.Join(e.b.Commit(with(e.b.DB(5), 2, 14), with(e.b.DB(5), 3, 15)), e.b.Merge(history.L1, 2, 7), e.b.DropL0(1, 8))
			if hookErr == nil {
				_, hookErr = e.b.Sweep()
			}
		})
		return nil
	}
	e.restore(Latest(), 5).Remove()
	must(t, hookErr)
	if e.attempts != 1 {
		t.Errorf("%d attempts, want 1", e.attempts)
	}
	e.clean()
}

// TestRestoreNewerFence: the tail holds a fence of an epoch after the one
// of the head. With the head as it was, the replica is broken, and a TXID
// up to the end of the head still restores: it reads no tail. When a
// start wrote its head one meanwhile, the restore begins again from it.
func TestRestoreNewerFence(t *testing.T) {
	t.Run("head unchanged", func(t *testing.T) {
		e, _ := tailEnv(t)
		must(t, e.b.PutFence(e.b.Epoch()+1))
		_, err := Restore(context.Background(), e.cfg, Latest())
		if !errors.Is(err, headcas.ErrBroken) || !errors.Is(err, history.ErrTail) {
			t.Fatalf("restore over a fence of a later epoch: %v, want ErrBroken", err)
		}
		e.restore(AtTXID(3), 3).Remove()
		e.clean()
	})
	t.Run("a start meanwhile", func(t *testing.T) {
		e, _ := tailEnv(t)
		// The start writes once the restore read the head, as it reads the
		// manifest the head names (which the start leaves as it is).
		ref := e.b.Meta().Head.Manifest
		man := e.b.Layout().Manifest(ref.Epoch, ref.N)
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onObject = func(k string) error {
			if k == man {
				once.Do(func() { hookErr = e.b.StartDies() })
			}
			return nil
		}
		e.restore(Latest(), 6).Remove()
		must(t, hookErr)
		if e.attempts != 2 {
			t.Errorf("%d attempts, want 2", e.attempts)
		}
		e.clean()
	})
}

// TestRestoreParallelGap: the keys of the tail are read at once, and one
// is not there yet while the one after it is: the tail ends at the first
// 404, and what was read after it is not used.
func TestRestoreParallelGap(t *testing.T) {
	e, _ := tailEnv(t)
	gap := e.b.Layout().Log(e.b.Meta().Head.End.Seq + 2) // TXID 5
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once atomic.Bool
	h.onRange = func(k string) error {
		if k == gap && once.CompareAndSwap(false, true) {
			return notFound("GET", k)
		}
		return nil
	}
	e.restore(Latest(), 4).Remove()
	e.restore(Latest(), 6).Remove()
	e.clean()
}

// TestRestoreScanBudget: a tail with no 404 in the most keys a reader
// reads is broken while the head stays as it was, and is read again from
// the head when the head moved on.
func TestRestoreScanBudget(t *testing.T) {
	long := func(t *testing.T) *env {
		d := syn(512, 1, 0)
		e := newEnv(t, d).synthetic()
		dbs := make([]testreplica.DB, headcas.TailBudget+1)
		for i := range dbs {
			dbs[i] = with(d, 1, uint64(i+1))
		}
		must(t, e.b.Stage(dbs...))
		return e
	}
	t.Run("head unchanged", func(t *testing.T) {
		e := long(t)
		_, err := Restore(context.Background(), e.cfg, Latest())
		if !errors.Is(err, headcas.ErrBroken) {
			t.Fatalf("restore over a tail with no 404: %v, want ErrBroken", err)
		}
		e.clean()
	})
	t.Run("head moved", func(t *testing.T) {
		e := long(t)
		last := e.b.Layout().Log(e.b.Meta().Head.End.Seq + headcas.TailBudget)
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onRange = func(k string) error {
			if k == last {
				once.Do(func() { hookErr = e.b.Commit() })
			}
			return nil
		}
		want := e.b.LastTXID()
		e.restore(Latest(), want).Remove()
		must(t, hookErr)
		if e.attempts != 2 {
			t.Errorf("%d attempts, want 2", e.attempts)
		}
		e.clean()
	})
}

// TestFillFixedTarget: the fill of a start restores the end of the version
// it confirmed, exactly, and reads no tail after it.
func TestFillFixedTarget(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	m := e.b.Meta()
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13)))
	_, reads := logReads(e)
	res, err := Fill(context.Background(), e.cfg, m)
	must(t, err)
	e.holds(res, 3)
	if !res.Point.At(m.Head.End) {
		t.Errorf("filled %+v, the version ends at %+v", res.Point, m.Head.End)
	}
	if n := reads.Load(); n != 0 {
		t.Errorf("the fill read %d log keys by range", n)
	}
	res.Remove()
	e.clean()
}

// TestVerifyTail: Verify restores the latest state, the end of the tail,
// and asks for the named objects it did not read: the fences.
func TestVerifyTail(t *testing.T) {
	ctx := context.Background()
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10)))
	must(t, e.b.NewEpoch())
	must(t, e.b.Commit(with(e.b.DB(2), 2, 11)))
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13)))
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var heads []string
	var mu sync.Mutex
	h.onHead = func(k string) error {
		mu.Lock()
		heads = append(heads, k)
		mu.Unlock()
		return nil
	}
	v, err := Verify(ctx, e.cfg)
	must(t, err)
	if v.Point.TXID != 5 || v.Point.State != e.b.DB(5).State() {
		t.Errorf("verified %+v, the tail ends at TXID 5", v)
	}
	fence := e.b.Layout().Log(e.b.Meta().Head.Runs[1].FLo)
	if len(heads) != 1 || heads[0] != fence || v.Checked != 1 {
		t.Errorf("HEADs %v, checked %d: want the fence %s alone", heads, v.Checked, fence)
	}
	e.clean()
}

// TestVerifyHead404Rereads: a named log object Verify did not read is
// gone. Verify reads the head again: when it still names the object, the
// replica misses it, and when it no longer does, it is skipped.
func TestVerifyHead404Rereads(t *testing.T) {
	ctx := context.Background()
	build := func(t *testing.T) (*env, string) {
		d := syn(512, 3, 0)
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10)))
		must(t, e.b.NewEpoch())
		must(t, e.b.Commit(with(e.b.DB(2), 2, 11), with(e.b.DB(2), 3, 12)))
		return e, e.b.Layout().Log(e.b.Meta().Head.Runs[1].FLo)
	}
	t.Run("still named", func(t *testing.T) {
		e, fence := build(t)
		must(t, e.store.Delete(ctx, fence))
		if _, err := Verify(ctx, e.cfg); !errors.Is(err, ErrMissing) {
			t.Fatalf("Verify with the fence gone: %v, want ErrMissing", err)
		}
		e.clean()
	})
	t.Run("no longer named", func(t *testing.T) {
		e, fence := build(t)
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onHead = func(k string) error {
			if k != fence {
				return nil
			}
			once.Do(func() {
				hookErr = errors.Join(e.b.Snapshot(3), e.b.Retain(3))
				if hookErr == nil {
					hookErr = e.store.Delete(ctx, fence)
				}
			})
			return nil
		}
		v, err := Verify(ctx, e.cfg)
		must(t, err)
		must(t, hookErr)
		if v.Skipped != 1 {
			t.Errorf("verified %+v, want the fence skipped", v)
		}
		e.clean()
	})
}

// storeNamed gives the SHA-256 the store holds for the data object of
// each TXID of txids that the history of m names, as RemoveLocal asks
// the store for it.
func storeNamed(e *env) func(context.Context, history.Meta, []uint64) ([]Named, error) {
	return func(ctx context.Context, m history.Meta, txids []uint64) ([]Named, error) {
		out := make([]Named, len(txids))
		l := history.Layout{Path: testPath, Replica: m.Head.Replica}
		for i, t := range txids {
			for _, r := range m.Head.Runs {
				if !r.Has(t) {
					continue
				}
				info, err := e.store.Head(ctx, l.Log(r.Lo+t-r.TXID))
				if err != nil {
					out[i].Err = err
					break
				}
				var d history.Digest
				out[i].OK = d.UnmarshalText([]byte(info.Metadata["sha256"])) == nil
				out[i].Sum = d
			}
		}
		return out, nil
	}
}

// stagedAs is the staged file of the bytes raw.
func stagedAs(t *testing.T, raw []byte) Staged {
	t.Helper()
	h, err := lsr.ReadHeader(bytes.NewReader(raw))
	must(t, err)
	return Staged{Name: fmt.Sprintf("%d-%d.lsr", h.MinTXID, h.MaxTXID), Header: h, SHA256: sha256.Sum256(raw)}
}

// stagedTail is the staged files of the data objects of TXIDs from to to,
// as the builder put them.
func stagedTail(t *testing.T, e *env, from, to uint64) []Staged {
	t.Helper()
	var out []Staged
	for x := from; x <= to; x++ {
		raw := e.b.Object(e.b.Layout().Log(e.b.TailEnd() - (e.b.LastTXID() - x)))
		if raw == nil {
			t.Fatalf("no data object of TXID %d", x)
		}
		out = append(out, stagedAs(t, raw))
	}
	return out
}

// TestCheckLocalTail: the latest state RemoveLocal compares the database
// with is the end of the tail, and the staged files of the tail are
// compared with its objects.
func TestCheckLocalTail(t *testing.T) {
	e, _ := tailEnv(t)
	l := Local{DB: dbPages{e.b.DB(6)}, PageSize: 512, Staged: stagedTail(t, e, 4, 6), Named: storeNamed(e)}
	r, err := CheckLocal(context.Background(), e.cfg, l)
	must(t, err)
	if !r.Same || !r.Remove || r.End.TXID != 6 || r.Unsent.To != 0 || len(r.Unproven) > 0 {
		t.Errorf("%+v", r)
	}
	e.clean()
}

// TestAccountAcrossFullAfterCut: the tail holds a full copy after the
// data objects before it, as a writer stages one after a cut of the WAL.
// The staged files that are those objects are the replica's, the full copy
// too. A staged file of the TXID of the full copy that is not it, a
// commit of the branch the cut lost, is not.
func TestAccountAcrossFullAfterCut(t *testing.T) {
	build := func(t *testing.T) *env {
		e, _ := tailEnv(t)
		must(t, e.b.StageFull(with(e.b.DB(6), 2, 70)))
		return e
	}
	t.Run("the full copy", func(t *testing.T) {
		e := build(t)
		l := Local{DB: dbPages{e.b.DB(7)}, PageSize: 512, Staged: stagedTail(t, e, 4, 7), Named: storeNamed(e)}
		r, err := CheckLocal(context.Background(), e.cfg, l)
		must(t, err)
		if !r.Same || !r.Remove || r.End.TXID != 7 || len(r.Unproven) > 0 {
			t.Errorf("%+v", r)
		}
		e.clean()
	})
	t.Run("the commit the cut lost", func(t *testing.T) {
		e := build(t)
		staged := stagedTail(t, e, 4, 6)
		lost := with(e.b.DB(6), 3, 71)
		raw, _, err := testreplica.Encode(lsr.Header{Replica: e.b.Replica(), MinTXID: 7, MaxTXID: 7, Pre: e.b.DB(6).State(),
			Pages: lost.N(), PageSize: 512, Time: e.b.Time(7)}, lost, testreplica.Diff(e.b.DB(6), lost), lost.State().Sum)
		must(t, err)
		staged = append(staged, stagedAs(t, raw))
		l := Local{DB: dbPages{e.b.DB(7)}, PageSize: 512, Staged: staged, Named: storeNamed(e)}
		r, err := CheckLocal(context.Background(), e.cfg, l)
		must(t, err)
		if !r.Same || r.Remove || len(r.Unproven) != 1 || !strings.Contains(r.Unproven[0], "TXID 7") {
			t.Errorf("%+v", r)
		}
		e.clean()
	})
}

// TestAccountReconvergedBranches: a staged file of a TXID of the tail ends
// in the state the replica has there, and is not its object: another
// branch that came back to the same state (here, staged at another time).
// Only its bytes tell, and RemoveLocal keeps it.
func TestAccountReconvergedBranches(t *testing.T) {
	e, _ := tailEnv(t)
	staged := stagedTail(t, e, 4, 6)
	other := e.b.DB(5)
	raw, _, err := testreplica.Encode(lsr.Header{Replica: e.b.Replica(), MinTXID: 5, MaxTXID: 5, Pre: e.b.DB(4).State(),
		Pages: other.N(), PageSize: 512, Time: e.b.Time(5) + 1}, other, testreplica.All(other), other.State().Sum)
	must(t, err)
	staged[1] = stagedAs(t, raw)
	l := Local{DB: dbPages{e.b.DB(6)}, PageSize: 512, Staged: staged, Named: storeNamed(e)}
	r, err := CheckLocal(context.Background(), e.cfg, l)
	must(t, err)
	if !r.Same || r.Remove || len(r.Unproven) != 1 || !strings.Contains(r.Unproven[0], "TXID 5") {
		t.Errorf("%+v", r)
	}
	e.clean()
}

// TestRemoveLocalHeadBeforeFloorRead: the tail RemoveLocal reads is cut
// as it reads it, the writer having named, merged and deleted it. The
// read of the head after the log shows it, and RemoveLocal compares the
// database with the latest state, not with the end of the version it
// read first.
func TestRemoveLocalHeadBeforeFloorRead(t *testing.T) {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11)))
	must(t, e.b.Merge(history.L1, 2, 3))
	must(t, e.b.DropL0(1, 4))
	must(t, e.b.Stage(with(e.b.DB(3), 3, 12), with(e.b.DB(3), 1, 13)))
	first := e.b.Layout().Log(e.b.Meta().Head.End.Seq + 1)
	h := &hooked{Store: e.store}
	e.cfg.Store = h
	var once sync.Once
	var hookErr error
	h.onRange = func(k string) error {
		if k == first {
			once.Do(func() {
				hookErr = errors.Join(e.b.Commit(), e.b.Merge(history.L1, 4, 5), e.b.DropL0(1, 6))
				if hookErr == nil {
					_, hookErr = e.b.Sweep()
				}
			})
		}
		return nil
	}
	r, err := CheckLocal(context.Background(), e.cfg, Local{DB: dbPages{e.b.DB(5)}, PageSize: 512, Named: storeNamed(e)})
	must(t, err)
	must(t, hookErr)
	if !r.Same || !r.Remove || r.End.TXID != 5 {
		t.Errorf("%+v", r)
	}
	e.clean()
}
