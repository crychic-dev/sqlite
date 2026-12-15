// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"testing"

	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// headReads records the reads of the head and the ETag each sent with
// If-None-Match.
func headReads(e *env) *[]string {
	var etags []string
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && r.Key == testPath+"/head" {
			etags = append(etags, r.ETag)
		}
		return s3mem.Fault{}
	})
	return &etags
}

// The head is still the base: Check reads it with If-None-Match of the
// ETag of the base, and nothing changes.
func TestCheckUnchanged(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	base := c.Base()
	reads := headReads(e)
	got, err := c.Check(context.Background())
	if err != nil || got != nil {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	if len(*reads) != 1 || (*reads)[0] != c.baseETag {
		t.Fatalf("reads of the head %q, want one with the ETag %s", *reads, c.baseETag)
	}
	if c.Base().Head.Version != base.Head.Version {
		t.Fatalf("the base moved to version %d", c.Base().Head.Version)
	}
	e.mustWrite(c, 2)
	e.check()
}

// After a write of its own is confirmed, the check is against the version
// that write made.
func TestCheckOwnLaterVersion(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 2)
	e.mustWrite(c, 3)
	reads := headReads(e)
	if got, err := c.Check(context.Background()); err != nil || got != nil {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	if len(*reads) != 1 || (*reads)[0] != c.baseETag {
		t.Fatalf("reads of the head %q, want one with the ETag %s", *reads, c.baseETag)
	}
	e.check()
}

// A write of this process whose outcome was not known landed: the check
// finds its bytes, confirms it as R5 does, and gives it.
func TestCheckOwnAttemptLanded(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	got, err := c.Check(context.Background())
	if err != nil || got == nil || got.Intent != uint64(2) || got.Meta.Head.End.TXID != 2 {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	e.noteConfirmed(c.baseRaw)
	if c.Base().Head.End.TXID != 2 || len(c.pending) != 0 {
		t.Fatalf("base end %d, %d pending", c.Base().Head.End.TXID, len(c.pending))
	}
	if got, err := c.Check(context.Background()); err != nil || got != nil {
		t.Fatalf("Check again: %+v, %v", got, err)
	}
	e.mustWrite(c, 3)
	e.check()
}

// Another writer wrote the head: the writer stops with ErrTakenOver.
func TestCheckOtherHead(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	var ow *OtherWriterError
	if _, err := e.start("b", local(1), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	e.mustStart("b", local(1), Options{TakeOver: ow.Token})
	var to *TakenOverError
	if _, err := a.Check(context.Background()); !errors.As(err, &to) || !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Check: %v", err)
	}
	if _, err := e.write(a, 2); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Write after: %v", err)
	}
	if _, err := a.Check(context.Background()); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Check after: %v", err)
	}
	e.check()
}

// The head is gone: the writer stops with ErrHeadMissing.
func TestCheckHeadMissing(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.Delete(context.Background(), testPath+"/head")
	if _, err := c.Check(context.Background()); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Check: %v", err)
	}
	if _, err := e.write(c, 2); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Write after: %v", err)
	}
}

// A read that fails says nothing: ErrNotConfirmed, the writer goes on,
// and a check after it passes.
func TestCheckReadFails(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	for _, f := range []s3mem.Fault{{Action: s3mem.Fail, Status: 503}, {Action: s3mem.Drop}} {
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "GET" && r.Key == testPath+"/head" {
				return f
			}
			return s3mem.Fault{}
		})
		if _, err := c.Check(context.Background()); !errors.Is(err, ErrNotConfirmed) || c.Err() != nil {
			t.Fatalf("Check with %+v: %v, writer %v", f, err, c.Err())
		}
	}
	e.store.SetFault(nil)
	if got, err := c.Check(context.Background()); err != nil || got != nil {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	e.mustWrite(c, 2)
	e.check()
}

// unconditional answers every GET with If-None-Match with the object, as
// a store that ignores the header.
type unconditional struct{ *s3mem.Store }

func (s unconditional) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	b, now, err := s.Store.GetObject(ctx, key, limit)
	return b, now, err == nil, err
}

// A 200 of the version with the ETag of the base is the base.
func TestCheckSameETag(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	c.cfg.Store = unconditional{e.store}
	if got, err := c.Check(context.Background()); err != nil || got != nil {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	e.mustWrite(c, 2)
	if got, err := c.Check(context.Background()); err != nil || got != nil {
		t.Fatalf("Check after a write: %+v, %v", got, err)
	}
	e.check()
}

// A 200 with no ETag cannot be confirmed nor told from the base:
// ErrNotConfirmed, and the writer goes on.
func TestCheckNoETag(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	c.cfg.Store = &noETag{Store: e.store, get: true}
	if _, err := c.Check(context.Background()); !errors.Is(err, ErrNotConfirmed) || !errors.Is(err, errNoETag) || c.Err() != nil {
		t.Fatalf("Check: %v, writer %v", err, c.Err())
	}
	c.cfg.Store = e.store
	if got, err := c.Check(context.Background()); err != nil || got == nil || got.Intent != uint64(2) {
		t.Fatalf("Check: %+v, %v", got, err)
	}
	e.noteConfirmed(c.baseRaw)
	e.check()
}
