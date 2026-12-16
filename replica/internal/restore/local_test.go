// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/testreplica"
)

// dbPages is a database in memory read as a connection reads it.
type dbPages struct{ testreplica.DB }

func (d dbPages) PageCount() (uint32, error) { return d.N(), nil }

func (d dbPages) ReadPage(pgno uint32, buf []byte) error {
	if pgno < 1 || pgno > d.N() || len(buf) != int(d.PageSize) {
		return fmt.Errorf("page %d of %d bytes", pgno, len(buf))
	}
	copy(buf, d.Pages[pgno-1])
	return nil
}

func local(d testreplica.DB, st *headcas.State, staged ...lsr.Header) Local {
	return Local{DB: dbPages{d}, PageSize: d.PageSize, State: st, Staged: stagedOf(staged...), Named: namedAll(Named{OK: true})}
}

// namedAll gives n for every TXID, as a store whose objects are those of
// the staged files (whose SHA-256 the tests leave zero) for OK.
func namedAll(n Named) func(context.Context, history.Meta, []uint64) ([]Named, error) {
	return func(_ context.Context, _ history.Meta, txids []uint64) ([]Named, error) {
		out := make([]Named, len(txids))
		for i := range out {
			out[i] = n
		}
		return out, nil
	}
}

func stagedOf(hs ...lsr.Header) []Staged {
	var out []Staged
	for _, h := range hs {
		out = append(out, Staged{Name: fmt.Sprintf("%d-%d.lsr", h.MinTXID, h.MaxTXID), Header: h})
	}
	return out
}

func TestCheckLocal(t *testing.T) {
	ctx := context.Background()
	d := syn(512, 3, 0)
	// The replica of this disk: epoch 1 to TXID 5.
	build := func(t *testing.T) *env {
		e := newEnv(t, d).synthetic()
		must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 4, 12), cut(d, 2)))
		return e
	}
	mine := func(e *env) *headcas.State {
		return &headcas.State{Replica: e.b.Replica(), Epoch: 1, End: 5}
	}
	check := func(e *env, l Local) *Removal {
		t.Helper()
		r, err := CheckLocal(ctx, e.cfg, l)
		must(t, err)
		e.clean()
		return r
	}
	t.Run("same", func(t *testing.T) {
		e := build(t)
		r := check(e, local(e.b.DB(5), mine(e)))
		if !r.Remove || !r.Same || r.Fork != nil || r.End != e.b.Meta().Head.End {
			t.Errorf("%+v", r)
		}
	})
	t.Run("another page", func(t *testing.T) {
		e := build(t)
		r := check(e, local(with(e.b.DB(5), 2, 99), mine(e)))
		if r.Remove || r.Same || r.Fork == nil || *r.Fork != (headcas.Fork{TXID: 5, LowerBound: true}) {
			t.Errorf("%+v", r)
		}
	})
	t.Run("more pages", func(t *testing.T) {
		e := build(t)
		r := check(e, local(with(e.b.DB(5), 3, 99), mine(e)))
		if r.Remove || r.Same {
			t.Errorf("%+v", r)
		}
	})
	t.Run("another page size", func(t *testing.T) {
		e := build(t)
		r := check(e, local(syn(1024, 1, 0), mine(e)))
		if r.Remove || r.Same {
			t.Errorf("%+v", r)
		}
	})
	t.Run("taken over", func(t *testing.T) {
		e := build(t)
		must(t, e.b.NewEpoch())
		must(t, e.b.Commit(with(e.b.DB(5), 1, 50)))
		// This disk wrote 2 more after the fork.
		r := check(e, local(with(e.b.DB(5), 2, 77), mine(e)))
		if r.Remove || r.Fork == nil || *r.Fork != (headcas.Fork{TXID: 5}) {
			t.Errorf("%+v", r)
		}
	})
	t.Run("staged after the end", func(t *testing.T) {
		e := build(t)
		after := lsr.Header{Replica: e.b.Replica(), MinTXID: 6, MaxTXID: 7}
		r := check(e, local(e.b.DB(5), mine(e), lsr.Header{Replica: e.b.Replica(), MinTXID: 5, MaxTXID: 5}, after))
		if r.Remove || !r.Same || r.Unsent.From != 6 || r.Unsent.To != 7 || r.Fork == nil {
			t.Errorf("%+v", r)
		}
	})
	// A staged file of another replica, or one that does not check, is not
	// for this replica to judge: the database does not go, whatever its
	// TXIDs (design 6.3).
	t.Run("staged of another replica", func(t *testing.T) {
		e := build(t)
		other := lsr.Header{Replica: e.b.Replica(), MinTXID: 3, MaxTXID: 3}
		other.Replica[0] ^= 1
		r := check(e, local(e.b.DB(5), mine(e), other))
		if r.Remove || !r.Same || len(r.Foreign) != 1 || r.Fork == nil {
			t.Errorf("%+v", r)
		}
	})
	t.Run("staged that does not check", func(t *testing.T) {
		e := build(t)
		l := local(e.b.DB(5), mine(e))
		l.Staged = []Staged{{Name: "x.lsr", Err: errors.New("bad")}}
		r := check(e, l)
		if r.Remove || !r.Same || len(r.Unreadable) != 1 {
			t.Errorf("%+v", r)
		}
	})
	t.Run("staged up to the end", func(t *testing.T) {
		e := build(t)
		r := check(e, local(e.b.DB(5), mine(e), lsr.Header{Replica: e.b.Replica(), MinTXID: 4, MaxTXID: 4}, lsr.Header{Replica: e.b.Replica(), MinTXID: 5, MaxTXID: 5}))
		if !r.Remove || r.Fork != nil || len(r.Unproven) != 0 {
			t.Errorf("%+v", r)
		}
	})
	// A staged file up to the end goes only when the replica holds its
	// bytes, as at a start.
	for _, c := range []struct {
		name  string
		named Named
		h     lsr.Header
	}{
		{"staged up to the end of another branch", Named{OK: true, Sum: history.Digest{1}}, lsr.Header{MinTXID: 5, MaxTXID: 5}},
		{"staged up to the end the replica names nothing for", Named{}, lsr.Header{MinTXID: 5, MaxTXID: 5}},
		{"staged up to the end, the store not telling", Named{Err: errors.New("503")}, lsr.Header{MinTXID: 5, MaxTXID: 5}},
		{"staged up to the end, of two TXIDs", Named{OK: true}, lsr.Header{MinTXID: 4, MaxTXID: 5}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := build(t)
			c.h.Replica = e.b.Replica()
			l := local(e.b.DB(5), mine(e), c.h)
			l.Named = namedAll(c.named)
			r := check(e, l)
			if r.Remove || !r.Same || len(r.Unproven) != 1 || r.Fork == nil {
				t.Errorf("%+v", r)
			}
		})
	}
	t.Run("no database", func(t *testing.T) {
		e := build(t)
		r := check(e, Local{State: mine(e), Staged: stagedOf(lsr.Header{Replica: e.b.Replica(), MinTXID: 6, MaxTXID: 6})})
		if r.Remove || r.Same {
			t.Errorf("%+v", r)
		}
	})
	t.Run("replica damaged", func(t *testing.T) {
		e := build(t)
		key, _ := e.b.LogKey(4)
		raw := append([]byte(nil), e.b.Object(key)...)
		raw[len(raw)-1] ^= 1
		must(t, e.b.Replace(key, raw))
		r := check(e, local(e.b.DB(5), mine(e)))
		if r.Remove || r.RestoreErr == nil || r.Fork == nil {
			t.Errorf("%+v", r)
		}
	})
	t.Run("manifest damaged", func(t *testing.T) {
		// The head decodes: its end and the fork it gives hold.
		e := build(t)
		m := e.b.Meta().Head.Manifest
		must(t, e.replace(e.b.Layout().Manifest(m.Epoch, m.N), []byte("{}")))
		r := check(e, local(e.b.DB(5), mine(e)))
		if r.Remove || r.Same || !errors.Is(r.RestoreErr, ErrBadFile) || r.End != e.b.Meta().Head.End ||
			r.Fork == nil || *r.Fork != (headcas.Fork{TXID: 5, LowerBound: true}) {
			t.Errorf("%+v", r)
		}
	})
	t.Run("another disk", func(t *testing.T) {
		e := build(t)
		r := check(e, local(cut(e.b.DB(5), 1), &headcas.State{Replica: e.b.Replica()}))
		if r.Remove || r.Fork != nil {
			t.Errorf("%+v", r)
		}
	})
	t.Run("no head", func(t *testing.T) {
		e := build(t)
		e.cfg.Path = "bkt/none"
		if _, err := CheckLocal(ctx, e.cfg, local(e.b.DB(5), mine(e))); err == nil {
			t.Error("no head and no error")
		}
	})
}
