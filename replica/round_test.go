// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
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

// putsLog says whether reqs hold a PUT to a log key, from memory or not.
func putsLog(reqs []string) bool {
	return slices.Contains(reqs, "PUT log") || slices.Contains(reqs, "PUT-BYTES log")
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
	s.note("PUT-BYTES", key)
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

func (s *recStore) HeadOnce(ctx context.Context, key string) (s3.Info, error) {
	s.note("HEAD", key)
	return s.storeAPI.HeadOnce(ctx, key)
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
		if got, want := s.take(), []string{"PUT-BYTES log", "GET-IF-NONE-MATCH head"}; !slices.Equal(got, want) {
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
// every check read failing, a Sync never returns nil and Latest does not
// move. A write of the head is due after each object, and none is sent
// for it: the write the commit path would make never stands in for the
// check. Once a check read goes through, the object counts, and the write
// of the head follows a check read.
func TestHeadWriteDoesNotCount(t *testing.T) {
	defer setTail(t, 1, 1<<20)()
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	latest, before := r.Status().Uploaded, head(t, cfg)
	if before.End.TXID != latest {
		t.Fatalf("the head ends at TXID %d, the last counted is %d: no write after each object", before.End.TXID, latest)
	}
	s.set(func() error { return down503("GET") }, nil)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	s.take()
	for range 3 {
		if err := r.Sync(context.Background()); err == nil {
			t.Fatal("Sync returned nil with every check read failing")
		}
	}
	if reqs := s.take(); slices.Contains(reqs, "PUT head") {
		t.Fatalf("a write of the head went with the check read failing: %q", reqs)
	}
	if got := r.Status().Uploaded; got != latest {
		t.Fatalf("Latest moved from TXID %d to %d with no check read", latest, got)
	}
	if h := head(t, cfg); h.Version != before.Version {
		t.Fatalf("the head moved from version %d to %d with no check read", before.Version, h.Version)
	}
	s.set(nil, nil)
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	reqs := s.take()
	if c, w := slices.Index(reqs, "GET-IF-NONE-MATCH head"), slices.Index(reqs, "PUT head"); c < 0 || w < c {
		t.Fatalf("the Syncs after sent %q, want a check read, then the write of the head", reqs)
	}
	if h := head(t, cfg); h.End.TXID != r.Status().Uploaded {
		t.Fatalf("the head ends at TXID %d, the last counted is %d", h.End.TXID, r.Status().Uploaded)
	}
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
	want := []string{"PUT-BYTES log"}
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

// A store that fails every check read gets them backed off. A Sync reads
// the head notConfirmedTries times, 100ms, 200ms and 400ms apart: Syncs
// one after the other for a second are two at most, the first taking
// 0.7s, so they send 2*notConfirmedTries reads at most.
func TestCheckReadBacksOff(t *testing.T) {
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	s.set(func() error { return down503("GET") }, nil)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	s.take()
	syncs := 0
	for start := time.Now(); time.Since(start) < time.Second; syncs++ {
		if err := r.Sync(context.Background()); err == nil {
			t.Fatal("Sync returned nil with every check read failing")
		}
	}
	reads := 0
	for _, req := range s.take() {
		if req == "GET-IF-NONE-MATCH head" {
			reads++
		}
	}
	if reads > 2*notConfirmedTries {
		t.Fatalf("%d check reads in %d Syncs over a second, want %d at most", reads, syncs, 2*notConfirmedTries)
	}
	s.set(nil, nil)
	syncNow(t, r)
	sameAs(t, cfg, name)
}

// A store that takes the objects and refuses every write of the head: the
// objects count (TestHeadFailsTailGrows), and Status.Err says the head is
// not written, after EventUploadFailed, until a write of the head lands.
// Then Status.Err is nil again, and EventUploadsResumed follows.
func TestHeadRefusedInStatus(t *testing.T) {
	defer setTail(t, 2, 1<<20)()
	var got events
	cfg, s := recordingStore(t, testConfig(t))
	cfg = cfg.with(OnEvent(got.add))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	before := head(t, cfg)
	s.set(nil, func() error { return down503("PUT") })
	run(t, r.db, "CREATE TABLE t(x)")
	for i := range 4 {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	st := r.Status()
	if st.Uploaded != st.Staged {
		t.Fatalf("Latest is TXID %d, staged %d", st.Uploaded, st.Staged)
	}
	if st.Err == nil {
		t.Fatalf("Status.Err is nil with every write of the head refused, %d objects past it", len(r.tail))
	}
	// OnEvent runs on a goroutine of its own: the event comes after the
	// Sync that sent it, as it may in a program.
	got.wait(t, EventUploadFailed)
	if slices.Contains(got.kinds(), EventUploadsResumed) {
		t.Fatalf("events %v with every write of the head refused, want EventUploadFailed and no EventUploadsResumed", got.String())
	}
	s.set(nil, nil)
	for i := 0; head(t, cfg).Version == before.Version; i++ {
		if i == 2 {
			t.Fatal("no write of the head landed in 2 Syncs")
		}
		run(t, r.db, "INSERT INTO t VALUES (99)")
		syncNow(t, r)
	}
	if st := r.Status(); st.Err != nil {
		t.Fatalf("Status.Err once the head is written: %v", st.Err)
	}
	got.wait(t, EventUploadsResumed)
	if kinds := got.kinds(); kinds[len(kinds)-1] != EventUploadsResumed {
		t.Fatalf("events %v once the head is written, want EventUploadsResumed last", got.String())
	}
}

// Writes of the head that fail do not hold the commits back: each object
// counts by its check read, the tail grows past the length at which the
// head is written, and a restore reads it all. A failed write does not end
// the round: a backlog with a write of the head after each object, each
// refused, goes up in one Sync. db.Close writes the head once the store
// takes it.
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
	tailWrite = 1
	for i := range 2 * notConfirmedTries {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", 100+i))
		if err := r.c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	tried := refused.Load()
	syncNow(t, r)
	if n := refused.Load() - tried; n < 2*notConfirmedTries {
		t.Fatalf("%d writes of the head tried for a backlog of %d objects, one after each", n, 2*notConfirmedTries)
	}
	if h := head(t, cfg); h.Version != before.Version {
		t.Fatalf("the head moved to version %d with every write refused", h.Version)
	}
	staged := r.Status().Staged
	if got := r.Status().Uploaded; got != staged {
		t.Fatalf("Latest is TXID %d after the backlog, staged %d", got, staged)
	}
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
			if putsLog(s.take()) {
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
	if putsLog(reqs) {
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

// A PUT of a data object that gets no answer is told by a HEAD of its key:
// its own bytes there are made, nothing there gets the same bytes at the
// same key again. One Sync goes through either way, and no key after it
// is written.
func TestPutLostAnswerSameSeq(t *testing.T) {
	for _, landed := range []bool{true, false} {
		t.Run(fmt.Sprintf("landed=%v", landed), func(t *testing.T) {
			cfg, cnt := countingStore(t, testConfig(t))
			cfg.manual = true
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			run(t, r.db, "CREATE TABLE t(x)")
			syncNow(t, r)
			before := r.Status().Uploaded
			var puts atomic.Int64
			hook := func(key string) {
				if strings.Contains(key, "/log/") {
					puts.Add(1)
				}
			}
			cnt.put.Store(&hook)
			if landed {
				cnt.lose.Store(1)
			} else {
				cnt.fail.Store(1)
			}
			run(t, r.db, "INSERT INTO t VALUES (1)")
			if err := r.Sync(context.Background()); err != nil {
				t.Fatalf("Sync with the answer of its PUT lost: %v", err)
			}
			cnt.put.Store(nil)
			if got := r.Status().Uploaded; got != before+1 {
				t.Fatalf("Latest is TXID %d, want %d", got, before+1)
			}
			// The PUT whose answer is lost, and the one that fails, are not
			// counted. Each goes once to the store, and the HEAD after it
			// tells: one that landed is not sent again, and one that failed
			// goes once more.
			want := map[bool]int64{true: 0, false: 1}[landed]
			if puts.Load() != want {
				t.Fatalf("%d more PUTs of the log, want %d", puts.Load(), want)
			}
			c, _, err := cfg.store().open()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Head(context.Background(), logKey(t, cfg, before+2)); !errors.Is(err, s3.ErrNotFound) {
				t.Fatalf("the key after the object: %v, want nothing there", err)
			}
			sameAs(t, cfg, name)
		})
	}
}

// A staged file damaged on the local disk while its PUT has an outcome not
// known is not staged again: the PUT goes again at the same key with the
// bytes it sent, or the HEAD finds them there, it counts, and the replica
// holds the commit as it was. That is so whether the PUT that landed got no
// answer and the HEAD after it failed, or got a 408 (a proxy that gave up
// waiting), and for a file that goes in parts, read again at each send,
// too.
func TestDamagedSkipsPendingSeq(t *testing.T) {
	for _, big := range []bool{false, true} {
		for _, answer := range []string{"none", "408"} {
			t.Run(fmt.Sprintf("big=%v/answer=%s", big, answer), func(t *testing.T) {
				cfg, cnt := countingStore(t, testConfig(t))
				cfg.manual = true
				name := filepath.Join(t.TempDir(), "x.db")
				r := newReplica(t, name, cfg)
				run(t, r.db, "CREATE TABLE t(x)")
				syncNow(t, r)
				if answer == "none" {
					// The PUT lands and its answer is lost, and the HEAD that
					// would tell it fails.
					headDown := func(key string) bool { return strings.Contains(key, "/log/") }
					cnt.head.Store(&headDown)
					cnt.lose.Store(1)
				} else {
					cnt.timeout.Store(1)
				}
				row := "1"
				if big {
					row = "randomblob(70 << 20)"
				}
				run(t, r.db, "INSERT INTO t VALUES ("+row+")")
				want := dump(t, name)
				if err := r.Sync(context.Background()); err == nil {
					t.Fatal("Sync returned nil with the outcome of its PUT not known")
				}
				cnt.head.Store(nil)
				txid := r.Status().Staged
				staged := filepath.Join(capture.StageDir(name), capture.FileName(txid, txid))
				f, err := capture.ReadStaged(name, txid)
				if err != nil {
					t.Fatal(err)
				}
				if parts := f.Size > s3.PartSize(f.Size); parts != big {
					t.Fatalf("the staged file of %d bytes goes in parts: %v", f.Size, parts)
				}
				damage(t, staged)
				syncNow(t, r)
				if got := r.Status(); got.Uploaded != txid || got.FullCopies != 0 {
					t.Fatalf("Latest TXID %d, %d full copies: want TXID %d as it went up", got.Uploaded, got.FullCopies, txid)
				}
				out, got := rebuild(t, cfg)
				if got != txid || dump(t, out) != want {
					t.Fatalf("the replica restores TXID %d, not the commit as it went up", got)
				}
			})
		}
	}
}

// damage flips a byte of the staged file name, past its header.
func damage(t *testing.T, name string) {
	t.Helper()
	f, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, lsr.HeaderSize+1); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, lsr.HeaderSize+1); err != nil {
		t.Fatal(err)
	}
}

// A file that goes in parts is read again at each send. Cut short before
// anything went at its key, it is damaged: a full copy takes its place and
// counts. Cut short or gone after a send whose PUT landed with its answer
// lost and the HEAD after it failed, the HEAD of the next send finds the
// object, which counts as it went up. Gone after a completion that failed
// with nothing at its key, whose outcome the HEAD after it could not tell,
// it cannot be sent again: replication stops, and not as taken over.
func TestBigStagedFileChanged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before string // what the first send does: cut, landed, or failed in its completion
		change string // what happens to the file after it: cut or gone
	}{
		{"cut before any send", "cut", ""},
		{"cut after a send that landed", "landed", "cut"},
		{"gone after a send that landed", "landed", "gone"},
		{"gone after a completion that failed", "failed", "gone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, cnt := countingStore(t, testConfig(t))
			cfg.manual = true
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			run(t, r.db, "CREATE TABLE t(x)")
			syncNow(t, r)
			run(t, r.db, "INSERT INTO t VALUES (randomblob(70 << 20))")
			if err := r.c.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			want := dump(t, name)
			txid := r.Status().Staged
			staged := filepath.Join(capture.StageDir(name), capture.FileName(txid, txid))
			change := func(how string) {
				t.Helper()
				var err error
				if how == "cut" {
					err = os.Truncate(staged, 70<<20)
				} else {
					err = os.Remove(staged)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			headDown := func(key string) bool { return strings.Contains(key, "/log/") }
			switch tc.before {
			case "cut":
				// As the parts are read for the first send.
				var once sync.Once
				cut := func(key string) {
					if strings.Contains(key, "/log/") {
						once.Do(func() { change("cut") })
					}
				}
				cnt.put.Store(&cut)
			case "landed":
				cnt.head.Store(&headDown)
				cnt.lose.Store(1)
			case "failed":
				cnt.head.Store(&headDown)
				cnt.failWrite.Store(1)
			}
			if tc.before != "cut" {
				if err := r.Sync(context.Background()); err == nil {
					t.Fatal("Sync returned nil with the outcome of its PUT not known")
				}
				cnt.head.Store(nil)
				change(tc.change)
			}
			err := r.Sync(context.Background())
			cnt.put.Store(nil)
			st := r.Status()
			switch tc.before {
			case "cut":
				if err != nil {
					t.Fatal(err)
				}
				if st.Uploaded != txid || st.FullCopies != 1 {
					t.Fatalf("Latest TXID %d, %d full copies: want the full copy at TXID %d", st.Uploaded, st.FullCopies, txid)
				}
				sameAs(t, cfg, name)
			case "landed":
				if err != nil {
					t.Fatal(err)
				}
				if st.Uploaded != txid || st.FullCopies != 0 {
					t.Fatalf("Latest TXID %d, %d full copies: want TXID %d as it went up", st.Uploaded, st.FullCopies, txid)
				}
				if out, got := rebuild(t, cfg); got != txid || dump(t, out) != want {
					t.Fatalf("the replica restores TXID %d, not the commit as it went up", got)
				}
			case "failed":
				if !errors.Is(err, ErrStopped) || errors.Is(err, ErrTakenOver) || st.Phase != PhaseStopped {
					t.Fatalf("Sync with the file gone and nothing at its key: %v (phase %v), want a stop that is not a takeover", err, st.Phase)
				}
				if st.Uploaded != txid-1 {
					t.Fatalf("Latest is TXID %d, want %d", st.Uploaded, txid-1)
				}
			}
		})
	}
}

// A part of a file that goes in parts fails once with a 503: the client of
// S3 sends that part again by itself, the upload completes, and nothing
// else goes again: one start, one more part, one completion. Only the
// completion, which writes the object, is sent once, and the replicator
// sends it again itself.
func TestBigPartFailsAlone(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	if cfg.mem != nil {
		t.Skip("the client of S3 sends a part again, and the store in memory has no client")
	}
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (randomblob(70 << 20))")
	if err := r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	f, err := capture.ReadStaged(name, r.Status().Staged)
	if err != nil {
		t.Fatal(err)
	}
	parts := (f.Size + s3.PartSize(f.Size) - 1) / s3.PartSize(f.Size)
	var mu sync.Mutex
	steps := map[string]int64{}
	count := func(step string) {
		mu.Lock()
		steps[step]++
		mu.Unlock()
	}
	cnt.step.Store(&count)
	cnt.failPart.Store(1)
	syncNow(t, r)
	cnt.step.Store(nil)
	mu.Lock()
	defer mu.Unlock()
	if steps["create"] != 1 || steps["part"] != parts+1 || steps["complete"] != 1 || steps["abort"] != 0 {
		t.Fatalf("the upload of %d parts sent %v, want one start, %d parts and one completion", parts, steps, parts+1)
	}
	if got := r.Status(); got.Uploaded != f.Header.MaxTXID || got.FullCopies != 0 {
		t.Fatalf("Latest TXID %d, %d full copies: want TXID %d", got.Uploaded, got.FullCopies, f.Header.MaxTXID)
	}
	sameAs(t, cfg, name)
}

// The parts of a file that goes in parts fail, each sent by the client as
// often as it sends a request: no completion went, so nothing can be at
// the key. The file then is damaged on the local disk: it is staged
// again, a full copy that counts, and replication goes on.
func TestBigPartFailsThenDamaged(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (randomblob(70 << 20))")
	cnt.failPart.Store(1 << 20)
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync returned nil with every part failing")
	}
	cnt.failPart.Store(0)
	txid := r.Status().Staged
	damage(t, filepath.Join(capture.StageDir(name), capture.FileName(txid, txid)))
	syncNow(t, r)
	if got := r.Status(); got.Uploaded != txid || got.FullCopies != 1 || got.Phase == PhaseStopped {
		t.Fatalf("Latest TXID %d, %d full copies, phase %v: want the full copy of TXID %d", got.Uploaded, got.FullCopies, got.Phase, txid)
	}
	sameAs(t, cfg, name)
}

// A staged file larger than a part goes up in parts, read again as it is
// sent, the whole checked against the SHA-256 of its first read before
// the upload completes: an incremental file too, not only a full copy.
// One that fits a PUT goes from memory, as checked.
func TestBigIncrementalUpload(t *testing.T) {
	cfg, s := recordingStore(t, testConfig(t))
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	s.take()
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if got := s.take(); !slices.Equal(got, []string{"PUT-BYTES log", "GET-IF-NONE-MATCH head"}) {
		t.Fatalf("a small file went up with %q", got)
	}
	run(t, r.db, "INSERT INTO t VALUES (randomblob(70 << 20))")
	syncNow(t, r)
	txid := r.Status().Uploaded
	f, err := capture.ReadStaged(name, txid)
	if err != nil {
		t.Fatal(err)
	}
	if f.Header.Full || f.Size <= s3.PartSize(f.Size) {
		t.Fatalf("the staged file of TXID %d: full %v, %d bytes", txid, f.Header.Full, f.Size)
	}
	if got := s.take(); !slices.Equal(got, []string{"PUT log", "GET-IF-NONE-MATCH head"}) {
		t.Fatalf("a file of %d bytes went up with %q", f.Size, got)
	}
	sameAs(t, cfg, name)
}

// A writer frozen with a backlog across a takeover and a sweep that took
// the fence at its next log key away: its PUT there lands, the check read
// after it finds the head of the other machine, and it stops. It counts
// nothing, and puts nothing after that key. The fork point it gives is its
// last object counted, which the head it wrote does not name, exactly: the
// other machine's start is there.
func TestBacklogFrozenAcrossGC(t *testing.T) {
	ctx := context.Background()
	plain := testConfig(t)
	cfg, cnt := countingStore(t, plain)
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	run(t, a.db, "CREATE TABLE t(x)")
	syncNow(t, a)
	latest, next := a.Status().Uploaded, a.last.Seq+1
	if h := head(t, cfg); h.End.TXID >= latest {
		t.Fatalf("the head ends at TXID %d, the last counted is %d", h.End.TXID, latest)
	}
	cnt.down.Store(1)
	for i := range 3 {
		run(t, a.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		if err := a.Sync(ctx); err == nil {
			t.Fatal("Sync returned nil with the store down")
		}
	}
	cnt.down.Store(0)
	other := filepath.Join(t.TempDir(), "other.db")
	if _, err := Restore(ctx, other, cfg.store(), TakeOver()); err != nil {
		t.Fatal(err)
	}
	c, _, err := plain.store().open()
	if err != nil {
		t.Fatal(err)
	}
	fence := a.com.Layout().Log(next)
	if _, err := c.Head(ctx, fence); err != nil {
		t.Fatalf("the fence at %s: %v", fence, err)
	}
	if err := c.Delete(ctx, fence); err != nil {
		t.Fatal(err)
	}
	taken := head(t, cfg)
	var puts atomic.Int64
	hook := func(key string) {
		if strings.Contains(key, "/log/") {
			puts.Add(1)
		}
	}
	cnt.put.Store(&hook)
	err = a.Sync(ctx)
	cnt.put.Store(nil)
	var to *TakenOverError
	if !errors.As(err, &to) {
		t.Fatalf("Sync after a takeover and a sweep: %v, want a TakenOverError", err)
	}
	if f := to.Fork; f.TXID != latest || f.LowerBound {
		t.Fatalf("the fork point is %+v, want TXID %d exactly", f, latest)
	}
	if n := puts.Load(); n != 1 {
		t.Fatalf("%d PUTs of the log after the takeover, want 1", n)
	}
	if got := a.Status().Uploaded; got != latest {
		t.Fatalf("Latest moved from TXID %d to %d after the takeover", latest, got)
	}
	if h := head(t, cfg); h.Version != taken.Version {
		t.Fatalf("the head moved from version %d to %d", taken.Version, h.Version)
	}
	if _, err := c.Head(ctx, a.com.Layout().Log(next+1)); !errors.Is(err, s3.ErrNotFound) {
		t.Fatalf("the key after: %v, want nothing there", err)
	}
}

// A twin of a writer, a clone of its machine with its memory, writes under
// the same epoch. Where the twin put the same staged file at the log key,
// it is one history, and the writer counts it. Where the twin put another,
// the writer stops at the 412. Where the twin's object went in a sweep
// after the twin moved the head on, the writer's PUT lands, its check read
// finds a head it did not write, and it stops. The writer has a backlog
// after the key: one that stops counts nothing, and puts nothing after the
// key, and one that counts the twin's object goes on with the backlog.
func TestTwinBacklogAcrossGC(t *testing.T) {
	for _, twin := range []string{"same file", "other file", "other file swept"} {
		t.Run(twin, func(t *testing.T) {
			ctx := context.Background()
			plain := testConfig(t)
			cfg, cnt := countingStore(t, plain)
			cfg.manual = true
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			run(t, r.db, "CREATE TABLE t(x)")
			syncNow(t, r)
			writeHeadNow(t, r)
			latest, seq := r.Status().Uploaded, r.last.Seq+1
			for i := range 3 {
				run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
				if err := r.c.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}
			txid, last := latest+1, r.Status().Staged
			if last != txid+2 {
				t.Fatalf("staged TXIDs %d to %d, want 3", txid, last)
			}
			c, _, err := plain.store().open()
			if err != nil {
				t.Fatal(err)
			}
			key := r.com.Layout().Log(seq)
			body := []byte("a commit of the twin")
			if twin == "same file" {
				if body, err = os.ReadFile(filepath.Join(capture.StageDir(name), capture.FileName(txid, txid))); err != nil {
					t.Fatal(err)
				}
			}
			sum := sha256.Sum256(body)
			opt := s3.PutOptions{IfNoneMatch: true, Metadata: map[string]string{metaSHA256: hex.EncodeToString(sum[:])}}
			if _, err := c.PutObject(ctx, key, bytes.NewReader(body), int64(len(body)), opt); err != nil {
				t.Fatal(err)
			}
			if twin == "other file swept" {
				writeTwinHead(t, c, r.com.Layout().Head())
				if err := c.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			var puts atomic.Int64
			hook := func(key string) {
				if strings.Contains(key, "/log/") {
					puts.Add(1)
				}
			}
			cnt.put.Store(&hook)
			err = r.Sync(ctx)
			cnt.put.Store(nil)
			if twin == "same file" {
				if err != nil {
					t.Fatalf("Sync over the same file put by the twin: %v", err)
				}
				if n := puts.Load(); n != 3 {
					t.Fatalf("%d PUTs of the log, want 3", n)
				}
				if got := r.Status().Uploaded; got != last {
					t.Fatalf("Latest is TXID %d, want %d", got, last)
				}
				sameAs(t, cfg, name)
				return
			}
			if n := puts.Load(); n != 1 {
				t.Fatalf("%d PUTs of the log, want 1", n)
			}
			if !errors.Is(err, ErrTakenOver) {
				t.Fatalf("Sync over the twin: %v, want ErrTakenOver", err)
			}
			if got := r.Status().Uploaded; got != latest {
				t.Fatalf("Latest moved from TXID %d to %d", latest, got)
			}
			if _, err := c.Head(ctx, r.com.Layout().Log(seq+1)); !errors.Is(err, s3.ErrNotFound) {
				t.Fatalf("the key after: %v, want nothing there", err)
			}
		})
	}
}

// writeTwinHead writes the next version of the head at key over the one
// there, with If-Match on its ETag, as a twin of the writer would.
func writeTwinHead(t *testing.T, c storeAPI, key string) {
	t.Helper()
	ctx := context.Background()
	raw, etag, err := c.GetObject(ctx, key, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		t.Fatal(err)
	}
	next := h
	next.Version++
	next.Prev = sha256.Sum256(raw)
	next.Writer.Attempt = history.ID{7}
	b, err := history.EncodeHead(next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutObject(ctx, key, bytes.NewReader(b), int64(len(b)), s3.PutOptions{IfMatch: &etag}); err != nil {
		t.Fatal(err)
	}
}

// The check read trusts the ETag of the head. On a store that gives a
// version of a key the ETag of an earlier one, another writer's two writes
// of the head bring back the ETag the writer read: the writer counts an
// object it made after them, as if the head were still its. This is why
// the store must never reuse an ETag of a key, which no probe can tell. On
// a store that does not, the writer stops.
func TestEtagReuseIsUnsafe(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reuse=%v", reuse), func(t *testing.T) {
			ctx := context.Background()
			cfg := testConfig(t)
			if cfg.mem == nil {
				t.Skip("the store in memory reuses ETags on demand")
			}
			cfg.mem.SetModes(s3mem.Modes{ReuseETags: reuse})
			cfg.manual = true
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			run(t, r.db, "CREATE TABLE t(x)")
			syncNow(t, r)
			latest := r.Status().Uploaded
			key := r.com.Layout().Head()
			_, before, ok := cfg.mem.Object(key)
			if !ok {
				t.Fatal("no head")
			}
			writeTwinHead(t, cfg.mem, key)
			writeTwinHead(t, cfg.mem, key)
			if _, now, _ := cfg.mem.Object(key); (now == before) != reuse {
				t.Fatalf("the head has the ETag %s, it had %s", now, before)
			}
			run(t, r.db, "INSERT INTO t VALUES (1)")
			err := r.Sync(ctx)
			if !reuse {
				if !errors.Is(err, ErrTakenOver) {
					t.Fatalf("Sync after two writes of the head by another: %v, want ErrTakenOver", err)
				}
				if got := r.Status().Uploaded; got != latest {
					t.Fatalf("Latest moved from TXID %d to %d", latest, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Sync with the ETag back: %v", err)
			}
			if got := r.Status().Uploaded; got != latest+1 {
				t.Fatalf("Latest is TXID %d: the check read was not fooled", got)
			}
		})
	}
}

// A full copy counts as any staged file: once it does, a takeover gives
// the fork point at it.
func TestCountFullMovesFork(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.manual = true
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	run(t, a.db, "CREATE TABLE t(x)")
	syncNow(t, a)
	run(t, a.db, "INSERT INTO t VALUES (1)")
	if err := a.c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	txid := a.Status().Staged
	staged := filepath.Join(capture.StageDir(name), capture.FileName(txid, txid))
	b, err := os.ReadFile(staged)
	if err != nil {
		t.Fatal(err)
	}
	b[lsr.HeaderSize+1] ^= 0xff
	if err := os.WriteFile(staged, b, 0o644); err != nil {
		t.Fatal(err)
	}
	syncNow(t, a)
	full := a.Status().Uploaded
	if got := a.Status().FullCopies; got != 1 || full != txid {
		t.Fatalf("%d full copies, Latest TXID %d: want the full copy of TXID %d", got, full, txid)
	}
	other := filepath.Join(t.TempDir(), "other.db")
	if _, err := Restore(ctx, other, cfg.store(), TakeOver()); err != nil {
		t.Fatal(err)
	}
	run(t, a.db, "INSERT INTO t VALUES (2)")
	err = a.Sync(ctx)
	var to *TakenOverError
	if !errors.As(err, &to) {
		t.Fatalf("Sync after a takeover: %v, want a TakenOverError", err)
	}
	if to.Fork.TXID != full {
		t.Fatalf("the fork point is %v, want the full copy at TXID %d", to.Fork, full)
	}
}
