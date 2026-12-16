// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
	"github.com/liustack/sqlite/replica/internal/testreplica"
)

const testPath = "bkt/db"

var t0 = time.UnixMilli(1_800_000_000_000)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// env is a store, a replica builder, and the config of a restore beside
// app.db in a folder of its own.
type env struct {
	t     *testing.T
	store *s3mem.Store
	b     *testreplica.Builder
	cfg   Config
	dir   string
	// attempts counts the attempts of the restores.
	attempts int
}

func newEnv(t *testing.T, first testreplica.DB) *env {
	e := &env{t: t, store: s3mem.New(), dir: t.TempDir()}
	b, err := testreplica.New(e.store, testPath, first, t0)
	must(t, err)
	e.b = b
	e.cfg = Config{Store: e.store, Path: testPath, Beside: filepath.Join(e.dir, "app.db")}
	e.cfg.onAttempt = func(int) { e.attempts++ }
	return e
}

// synthetic makes the restores of e leave integrity_check out: its pages
// are not a database of SQLite.
func (e *env) synthetic() *env {
	e.cfg.noCheck = true
	return e
}

// restore restores target, and fails the test unless it gives the state
// of TXID want.
func (e *env) restore(target Target, want uint64) *Result {
	e.t.Helper()
	res, err := Restore(context.Background(), e.cfg, target)
	if err != nil {
		e.t.Fatalf("restore %v: %v", target, err)
	}
	e.holds(res, want)
	return res
}

// holds fails the test unless res is the state of TXID want.
func (e *env) holds(res *Result, want uint64) {
	e.t.Helper()
	if res.Point.TXID != want {
		e.t.Fatalf("restored TXID %d, want %d", res.Point.TXID, want)
	}
	db := e.b.DB(want)
	if res.Point.State != db.State() {
		e.t.Fatalf("restored TXID %d says state %v, the state is %v", want, res.Point.State, db.State())
	}
	if res.Point.Time != e.b.Time(want) {
		e.t.Errorf("restored TXID %d at time %d, staged at %d", want, res.Point.Time, e.b.Time(want))
	}
	got, err := os.ReadFile(res.Name)
	must(e.t, err)
	if !bytes.Equal(got, db.Bytes()) {
		e.t.Fatalf("the file restored for TXID %d is not its database: %d bytes, want %d", want, len(got), len(db.Bytes()))
	}
}

// left is the files beside app.db.
func (e *env) left() []string {
	e.t.Helper()
	entries, err := os.ReadDir(e.dir)
	must(e.t, err)
	var out []string
	for _, x := range entries {
		out = append(out, x.Name())
	}
	return out
}

// clean fails the test when a file is left beside app.db.
func (e *env) clean() {
	e.t.Helper()
	if l := e.left(); len(l) > 0 {
		e.t.Errorf("files left: %v", l)
	}
}

// page is a page of size bytes, mostly 0 so that LZ4 stores it smaller,
// marked with v.
func page(size uint32, v uint64) []byte {
	p := make([]byte, size)
	copy(p, fmt.Sprintf("page %d", v))
	p[size-1] = byte(v)
	return p
}

// syn is a database of n pages of size bytes, page p marked with v+p.
func syn(size uint32, n int, v uint64) testreplica.DB {
	d := testreplica.DB{PageSize: size}
	for p := range n {
		d.Pages = append(d.Pages, page(size, v+uint64(p)))
	}
	return d
}

// with is d with page pgno marked with v, the database grown with marked
// pages up to it when shorter.
func with(d testreplica.DB, pgno uint32, v uint64) testreplica.DB {
	d = d.Clone()
	for d.N() < pgno {
		d.Pages = append(d.Pages, page(d.PageSize, v+uint64(d.N())))
	}
	d.Pages[pgno-1] = page(d.PageSize, v)
	return d
}

// cut is d with its first n pages.
func cut(d testreplica.DB, n uint32) testreplica.DB {
	d = d.Clone()
	d.Pages = d.Pages[:n]
	return d
}

// sqlGen makes states of a database of SQLite: a database in rollback
// journal mode, read whole after each statement.
type sqlGen struct {
	t    *testing.T
	name string
	c    *csqlite.Conn
}

func newSQL(t *testing.T, pageSize int, setup ...func(*csqlite.Conn) error) *sqlGen {
	name := filepath.Join(t.TempDir(), "gen.db")
	c, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	must(t, err)
	t.Cleanup(func() { c.Close() })
	for _, f := range setup {
		must(t, f(c))
	}
	g := &sqlGen{t: t, name: name, c: c}
	must(t, c.Exec(fmt.Sprintf("PRAGMA page_size=%d; PRAGMA journal_mode=DELETE", pageSize)))
	return g
}

// exec runs sql and gives the database after it.
func (g *sqlGen) exec(sql string) testreplica.DB {
	g.t.Helper()
	must(g.t, g.c.Exec(sql))
	db, err := testreplica.ReadFile(g.name)
	must(g.t, err)
	return db
}

// hooked is a store whose Get and Head call a hook first, which may
// answer in the store's place.
type hooked struct {
	*s3mem.Store
	mu     sync.Mutex
	onGet  func(key string) error
	onHead func(key string) error
	// onRange is called by GetRange, which reads the tail.
	onRange func(key string) error
	// onObject is called by GetObject, which reads the head and the
	// manifests.
	onObject func(key string) error
	// onList is called by List, before the store lists.
	onList func(prefix string) error
	// stale is what List gives after what the store holds, as a listing
	// that still shows keys deleted.
	stale []s3.Object
}

func (h *hooked) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	h.mu.Lock()
	f := h.onList
	h.mu.Unlock()
	if f != nil {
		if err := f(prefix); err != nil {
			return func(yield func(s3.Object, error) bool) { yield(s3.Object{}, err) }
		}
	}
	h.mu.Lock()
	stale := h.stale
	h.mu.Unlock()
	return func(yield func(s3.Object, error) bool) {
		for o, err := range h.Store.List(ctx, prefix, startAfter) {
			if !yield(o, err) || err != nil {
				return
			}
		}
		for _, o := range stale {
			if !yield(o, nil) {
				return
			}
		}
	}
}

func (h *hooked) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	h.mu.Lock()
	f := h.onGet
	h.mu.Unlock()
	if f != nil {
		if err := f(key); err != nil {
			return nil, err
		}
	}
	return h.Store.Get(ctx, key, off, n)
}

func (h *hooked) Head(ctx context.Context, key string) (s3.Info, error) {
	h.mu.Lock()
	f := h.onHead
	h.mu.Unlock()
	if f != nil {
		if err := f(key); err != nil {
			return s3.Info{}, err
		}
	}
	return h.Store.Head(ctx, key)
}

// notFound is the 404 of the store for key.
func notFound(op, key string) error {
	return &s3.Error{Op: op, Key: key, StatusCode: 404, Code: "NoSuchKey"}
}

func (h *hooked) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	h.mu.Lock()
	f := h.onObject
	h.mu.Unlock()
	if f != nil {
		if err := f(key); err != nil {
			return nil, "", err
		}
	}
	return h.Store.GetObject(ctx, key, limit)
}

func (h *hooked) GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error) {
	h.mu.Lock()
	f := h.onRange
	h.mu.Unlock()
	if f != nil {
		if err := f(key); err != nil {
			return s3.Range{}, err
		}
	}
	return h.Store.GetRange(ctx, key, off, n)
}
