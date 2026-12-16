// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// recStore records the requests a replicator sends to the store in memory,
// as "<op> <what>": what is head, log, or the key past the path of the
// replica. getHead, when set, gives the error of each read of the head
// with If-None-Match (a check read), nil to send it. putHead, when set,
// gives the error of each write of the head, nil to send it.
type recStore struct {
	storeAPI
	mu      sync.Mutex
	reqs    []string
	getHead func() error
	putHead func() error
}

func (s *recStore) note(op, key string) {
	what := key
	switch {
	case strings.HasSuffix(key, "/head"):
		what = "head"
	case strings.Contains(key, "/log/"):
		what = "log"
	}
	s.mu.Lock()
	s.reqs = append(s.reqs, op+" "+what)
	s.mu.Unlock()
}

// take gives the requests recorded since the last take.
func (s *recStore) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.reqs
	s.reqs = nil
	return out
}

func (s *recStore) hooks() (get, put func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getHead, s.putHead
}

func (s *recStore) set(get, put func() error) {
	s.mu.Lock()
	s.getHead, s.putHead = get, put
	s.mu.Unlock()
}

func (s *recStore) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	s.note("PUT", key)
	if _, put := s.hooks(); put != nil && strings.HasSuffix(key, "/head") {
		if err := put(); err != nil {
			return "", err
		}
	}
	return s.storeAPI.PutObject(ctx, key, body, size, opt)
}

func (s *recStore) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	s.note("PUT", key)
	return s.storeAPI.PutBytes(ctx, key, b, opt)
}

func (s *recStore) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	s.note("GET", key)
	return s.storeAPI.GetObject(ctx, key, limit)
}

func (s *recStore) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	s.note("GET-IF-NONE-MATCH", key)
	if get, _ := s.hooks(); get != nil {
		if err := get(); err != nil {
			return nil, "", false, err
		}
	}
	return s.storeAPI.GetObjectIfNoneMatch(ctx, key, etag, limit)
}

func (s *recStore) Head(ctx context.Context, key string) (s3.Info, error) {
	s.note("HEAD", key)
	return s.storeAPI.Head(ctx, key)
}

func (s *recStore) GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error) {
	s.note("GET", key)
	return s.storeAPI.GetRange(ctx, key, off, n)
}

func (s *recStore) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	s.note("GET", key)
	return s.storeAPI.Get(ctx, key, off, n)
}

func (s *recStore) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	s.note("LIST", prefix)
	return s.storeAPI.List(ctx, prefix, startAfter)
}

func (s *recStore) Delete(ctx context.Context, key string) error {
	s.note("DELETE", key)
	return s.storeAPI.Delete(ctx, key)
}

func recordingStore(t *testing.T, cfg config) (config, *recStore) {
	t.Helper()
	if cfg.mem == nil {
		t.Skip("records the requests to the store in memory")
	}
	s := &recStore{storeAPI: cfg.api}
	cfg.api = s
	return cfg, s
}

// down503 is the answer of a store that is down.
func down503(op string) error {
	return &s3.Error{Op: op, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}
}

// A round of the commit path sends one PUT of the staged file to its log
// key and one read of the head with If-None-Match after it, and nothing
// more: no write of the head, as each second of writes is counted
// (one log PUT and one check read an object).
func TestRoundRequests(t *testing.T) {
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true // only Sync uploads
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	s.take()
	for i := range 5 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
		if got, want := s.take(), []string{"PUT log", "GET-IF-NONE-MATCH head"}; !slices.Equal(got, want) {
			t.Fatalf("round %d sent %q, want %q", i, got, want)
		}
	}
	sameAs(t, cfg, name)
}

// Sync returns once its commits count, with no write of the head: the
// head the start wrote is still the head, and a restore reads the commits
// from its tail.
func TestSyncNoHeadWrites(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	before := head(t, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	for i := range 10 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	after := head(t, cfg)
	if after.Version != before.Version {
		t.Fatalf("the head went from version %d to %d over Syncs", before.Version, after.Version)
	}
	if got, want := sameAs(t, cfg, name), r.Status().Staged; got != want {
		t.Fatalf("the replica restores TXID %d, staged %d", got, want)
	}
	if got := r.Status().Uploaded; got != r.Status().Staged {
		t.Fatalf("Latest is TXID %d, staged %d", got, r.Status().Staged)
	}
}

// Only a read of the head sent after the PUT of an object counts it: with
// every check read failing, a Sync never returns nil, Latest does not
// move, and a head the commit path could write never stands in for the
// check.
func TestHeadWriteDoesNotCount(t *testing.T) {
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	latest := r.Status().Uploaded
	s.set(func() error { return down503("GET") }, nil)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	for range 3 {
		if err := r.Sync(context.Background()); err == nil {
			t.Fatal("Sync returned nil with every check read failing")
		}
	}
	if got := r.Status().Uploaded; got != latest {
		t.Fatalf("Latest moved from TXID %d to %d with no check read", latest, got)
	}
	s.set(nil, nil)
	syncNow(t, r)
	sameAs(t, cfg, name)
}

// An object made whose check read failed is checked again, not put again:
// each try of a Sync after the first, and the next Sync, read the head
// only.
func TestUncheckedOnlyRechecks(t *testing.T) {
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	var fails atomic.Int64
	s.set(func() error {
		if fails.Add(1) <= notConfirmedTries {
			return down503("GET")
		}
		return nil
	}, nil)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	s.take()
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync returned nil with the check read failing")
	}
	want := []string{"PUT log"}
	for range notConfirmedTries {
		want = append(want, "GET-IF-NONE-MATCH head")
	}
	if got := s.take(); !slices.Equal(got, want) {
		t.Fatalf("the failed Sync sent %q, want %q", got, want)
	}
	syncNow(t, r)
	if got, want := s.take(), []string{"GET-IF-NONE-MATCH head"}; !slices.Equal(got, want) {
		t.Fatalf("the round after sent %q, want %q", got, want)
	}
	sameAs(t, cfg, name)
}

// Writes of the head that fail do not hold the commits back: each object
// counts by its check read, the tail grows past the length at which the
// head is written, and a restore reads it all. db.Close writes the head
// once the store takes it.
func TestHeadFailsTailGrows(t *testing.T) {
	defer setTail(t, 4, 1<<20)()
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r, err := New(context.Background(), name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	before := head(t, cfg)
	var refused atomic.Int64
	s.set(nil, func() error {
		refused.Add(1)
		return down503("PUT")
	})
	run(t, r.db, "CREATE TABLE t(x)")
	for i := range 10 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	if refused.Load() == 0 {
		t.Fatal("no write of the head was tried with 11 objects past the head")
	}
	if h := head(t, cfg); h.Version != before.Version {
		t.Fatalf("the head moved to version %d with every write refused", h.Version)
	}
	staged := r.Status().Staged
	if got := sameAs(t, cfg, name); got != staged {
		t.Fatalf("the replica restores TXID %d, staged %d", got, staged)
	}
	s.set(nil, nil)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if h := head(t, cfg); h.End.TXID != staged {
		t.Fatalf("the head ends at TXID %d after db.Close, the last counted is %d", h.End.TXID, staged)
	}
}

// A writer with a backlog when another machine took over makes no object
// of it after the fence: its next PUT meets the fence, it stops, and
// counts nothing more.
func TestTakenOverMidBacklog(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	run(t, a.db, "CREATE TABLE t(x)")
	syncNow(t, a)
	latest := a.Status().Uploaded
	cnt.down.Store(1)
	for i := range 3 {
		run(t, a.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		if err := a.Sync(context.Background()); err == nil {
			t.Fatal("Sync returned nil with the store down")
		}
	}
	cnt.down.Store(0)
	other := filepath.Join(t.TempDir(), "other.db")
	if _, err := Restore(context.Background(), other, cfg.store(), TakeOver()); err != nil {
		t.Fatal(err)
	}
	taken := head(t, cfg)
	err := a.Sync(context.Background())
	if !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync after a takeover: %v, want ErrTakenOver", err)
	}
	if got := a.Status().Uploaded; got != latest {
		t.Fatalf("Latest moved from TXID %d to %d after the takeover", latest, got)
	}
	if h := head(t, cfg); h.Version != taken.Version {
		t.Fatalf("the head moved from version %d to %d", taken.Version, h.Version)
	}
	if got := sameAs(t, cfg, other); got != taken.End.TXID {
		t.Fatalf("the replica restores TXID %d, the taker's head ends at %d", got, taken.End.TXID)
	}
}

// A staged file that does not go on from the last object counted (its
// state before, or a time before the last one) is a bug: the writer stops
// and puts nothing at the log key.
func TestChainCheckBeforePut(t *testing.T) {
	for name, change := range map[string]func(*lsr.Header){
		"the state before": func(h *lsr.Header) { h.Pre.Sum.Lo ^= 1 },
		"time goes back":   func(h *lsr.Header) { h.Time = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg, s := recordingStore(t, testConfig(t))
			cfg.manual = true
			db := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, db, cfg)
			run(t, r.db, "CREATE TABLE t(x)")
			syncNow(t, r)
			run(t, r.db, "INSERT INTO t VALUES (1)")
			if err := r.c.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			txid := r.Status().Staged
			staged := filepath.Join(capture.StageDir(db), capture.FileName(txid, txid))
			reencode(t, staged, staged, change)
			s.take()
			err := r.Sync(context.Background())
			if err == nil {
				t.Fatal("Sync returned nil over a staged file that does not go on")
			}
			if slices.Contains(s.take(), "PUT log") {
				t.Fatal("the file that does not go on was put")
			}
			if st := r.Status(); st.Phase != PhaseStopped {
				t.Fatalf("phase %v after a staged file that does not go on, want stopped: %v", st.Phase, err)
			}
		})
	}
}

// A damaged staged file is staged again from the last object counted, not
// from the end of the head: the full copy in its place goes at the next
// log key and counts, and the replica restores the database.
func TestDamagedResumesAtCounted(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	before := head(t, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	for i := range 3 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	counted := r.Status().Uploaded
	if h := head(t, cfg); h.End.TXID >= counted {
		t.Fatalf("the head ends at TXID %d, counted %d: no object counted past it", h.End.TXID, counted)
	}
	run(t, r.db, "INSERT INTO t VALUES (99)")
	if err := r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(capture.StageDir(name), capture.FileName(counted+1, counted+1))
	b, err := os.ReadFile(staged)
	if err != nil {
		t.Fatal(err)
	}
	b[lsr.HeaderSize+1] ^= 0xff
	if err := os.WriteFile(staged, b, 0o644); err != nil {
		t.Fatal(err)
	}
	syncNow(t, r)
	if got := r.Status().Uploaded; got != counted+1 {
		t.Fatalf("Latest is TXID %d, want the full copy at %d", got, counted+1)
	}
	if h := head(t, cfg); h.Version != before.Version {
		t.Fatalf("the head moved from version %d to %d", before.Version, h.Version)
	}
	sameAs(t, cfg, name)
}

// setTail sets the lengths of the tail at which the commit path writes the
// head and at which it stops uploading, and gives what puts them back.
func setTail(t *testing.T, write, limit int) func() {
	t.Helper()
	w, l := tailWrite, tailCap
	tailWrite, tailCap = write, limit
	return func() { tailWrite, tailCap = w, l }
}

// writeHeadNow has r write the head, which takes in the objects counted.
func writeHeadNow(t *testing.T, r *testReplica) {
	t.Helper()
	ctx := context.Background()
	if err := r.held(ctx, func() error { return r.writeHead(ctx) }); err != nil {
		t.Fatal(err)
	}
}

// At tailCap objects the head does not name, nothing more goes up: the
// commit path writes the head again and again, and only once a write lands
// does the next object go.
func TestTailCap(t *testing.T) {
	defer setTail(t, 2, 4)()
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	s.set(nil, func() error { return down503("PUT") })
	run(t, r.db, "CREATE TABLE t(x)")
	for i := range 4 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	if n := len(r.tail); n != 4 {
		t.Fatalf("the tail holds %d objects, want 4", n)
	}
	capped := r.Status().Uploaded
	run(t, r.db, "INSERT INTO t VALUES (99)")
	s.take()
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync returned nil past the cap with every write of the head refused")
	}
	reqs := s.take()
	if slices.Contains(reqs, "PUT log") {
		t.Fatalf("an object went up past the cap: %q", reqs)
	}
	if !slices.Contains(reqs, "PUT head") {
		t.Fatalf("no write of the head at the cap: %q", reqs)
	}
	if got := r.Status().Uploaded; got != capped {
		t.Fatalf("Latest moved from TXID %d to %d past the cap", capped, got)
	}
	s.set(nil, nil)
	syncNow(t, r)
	if h := head(t, cfg); h.End.TXID < capped {
		t.Fatalf("the head ends at TXID %d, the cap was reached at %d", h.End.TXID, capped)
	}
	sameAs(t, cfg, name)
}
