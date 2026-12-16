// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

const (
	testPath = "bkt/db"
	testURL  = "s3://bkt/db"
)

// st is a made up state of TXID t.
func st(t uint64) lsr.State {
	return lsr.State{Sum: lsr.Hash{Hi: 7, Lo: t}, Pages: uint32(t%50) + 1, PageSize: 4096}
}

// env is a store, a clock, and the disks of machines.
type env struct {
	t     *testing.T
	store *s3mem.Store
	dir   string

	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
	// confirmed is every version a writer said it confirmed.
	confirmed [][]byte
}

func newEnv(t *testing.T) *env {
	e := &env{t: t, store: s3mem.New(), dir: t.TempDir(), now: time.UnixMilli(1_800_000_000_000)}
	e.store.SetNow(e.clock)
	return e
}

func (e *env) clock() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.now
}

// sleep moves the clock on at once.
func (e *env) sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.now = e.now.Add(d)
	e.sleeps = append(e.sleeps, d)
	return nil
}

func (e *env) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.now = e.now.Add(d)
}

// stateFile is the state file of the machine name.
func (e *env) stateFile(name string) string {
	d := filepath.Join(e.dir, name)
	if err := os.MkdirAll(d, 0o700); err != nil {
		e.t.Fatal(err)
	}
	return filepath.Join(d, "writer")
}

func (e *env) config(name string) Config {
	return Config{
		Store: e.store, Path: testPath, URL: testURL, StateFile: e.stateFile(name),
		Process: newID(), Host: name, PID: 100, Started: e.clock().UnixMilli(),
		Limits: Limits{Retention: 24 * time.Hour}, Wall: e.clock,
		Now: e.clock, Sleep: e.sleep,
	}
}

func (e *env) put(key string, b []byte) {
	if _, err := e.store.PutObject(context.Background(), key, bytes.NewReader(b), int64(len(b)), s3.PutOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

// create uploads a snapshot of TXID 1 and the manifest that names it, and
// gives the first version.
func (e *env) create(ctx context.Context, l history.Layout) (history.Meta, error) {
	snap := []byte("snapshot of " + l.Replica.String())
	f := history.File{Epoch: 1, Level: history.Snapshot, Min: 1, Max: 1, N: 0, Full: true,
		Pre: lsr.Empty(4096), Post: st(1), Time: 1000, Made: 1500, Size: int64(len(snap)), SHA256: sha256.Sum256(snap)}
	if _, err := e.store.PutObject(ctx, l.Key(f.Key()), bytes.NewReader(snap), int64(len(snap)), s3.PutOptions{IfNoneMatch: true}); err != nil {
		return history.Meta{}, err
	}
	m := history.Manifest{Format: history.Format, Replica: l.Replica, Files: []history.File{f}}
	b, sum, err := history.EncodeManifest(m)
	if err != nil {
		return history.Meta{}, err
	}
	if _, err := e.store.PutObject(ctx, l.Manifest(1, 1), bytes.NewReader(b), int64(len(b)), s3.PutOptions{IfNoneMatch: true}); err != nil {
		return history.Meta{}, err
	}
	return history.Meta{
		Head: history.Head{
			Runs:     []history.Run{history.NewRun(1, history.Point{TXID: 1, State: st(1)})},
			Marks:    []history.Mark{{TXID: 1, State: st(1), Snapshot: true}},
			End:      history.Point{TXID: 1, State: st(1), Time: 1000},
			Manifest: &history.ManifestRef{Epoch: 1, N: 1, SHA256: sum},
		},
		Manifest: m,
	}, nil
}

// local is a database whose history is TXID 1 to end in the states st,
// from the TXIDs of the replica, or empty.
func local(end uint64) Local {
	if end == 0 {
		return Local{Empty: true, Decide: func(context.Context, history.Meta, bool) (Mode, error) { return Fill, nil }}
	}
	return Local{Decide: func(_ context.Context, m history.Meta, _ bool) (Mode, error) {
		if p := m.Head.End; p.TXID <= end && p.State == st(p.TXID) {
			return Resume, nil
		}
		return FullCopy, nil
	}}
}

// diverged is a database that went its own way after TXID at.
func diverged(at, end uint64) Local {
	return Local{Decide: func(_ context.Context, m history.Meta, _ bool) (Mode, error) {
		if p := m.Head.End; p.TXID <= at && p.State == st(p.TXID) {
			return Resume, nil
		}
		return FullCopy, nil
	}}
}

// start runs Start for the machine name and notes what it confirmed.
func (e *env) start(name string, l Local, opt Options) (*Started, error) {
	return e.startWith(e.config(name), l, opt)
}

func (e *env) startWith(cfg Config, l Local, opt Options) (*Started, error) {
	s, err := Start(context.Background(), cfg, l, opt, e.create)
	if err == nil && s.Committer != nil {
		e.noteConfirmed(s.Committer.baseRaw)
		// As the replicator: the database went on from the end of the
		// head, or a fill copied it in.
		if s.Mode == Resume || s.Mode == Fill {
			s.Committer.HeldAt(s.Committer.Base().Head.End.TXID)
		}
	}
	return s, err
}

func (e *env) mustStart(name string, l Local, opt Options) *Committer {
	e.t.Helper()
	s, err := e.start(name, l, opt)
	if err != nil {
		e.t.Fatalf("Start %s: %v", name, err)
	}
	return s.Committer
}

func (e *env) noteConfirmed(b []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.confirmed = append(e.confirmed, slices.Clone(b))
}

// clone copies a meta deep enough that changing the copy leaves m.
func clone(m history.Meta) history.Meta {
	m.Head.Runs = slices.Clone(m.Head.Runs)
	m.Head.Marks = slices.Clone(m.Head.Marks)
	if r := m.Head.Manifest; r != nil {
		c := *r
		m.Head.Manifest = &c
	}
	m.Manifest.Files = slices.Clone(m.Manifest.Files)
	return m
}

// appended is the change after the base of c that appends level 0 files
// up to end, with the files, in the made up states of st.
func appended(c *Committer, end uint64) Change {
	m := clone(c.Base())
	from := m.Head.End.TXID
	r := &m.Head.Runs[len(m.Head.Runs)-1]
	*r = r.To(end, st(end))
	m.Head.End = history.Point{Seq: r.Hi, TXID: end, State: st(end), Time: int64(end) * 1000}
	return Change{Next: m, Appended: l0s(m.Head.Replica, from, end), Confirmed: stConfirmed(end), Intent: end}
}

// l0s are the level 0 files after from up to end in the made up states.
func l0s(replica history.ID, from, end uint64) []history.Appended {
	out := []history.Appended{}
	for t := from + 1; t <= end; t++ {
		h := lsr.Header{Replica: replica, MinTXID: t, MaxTXID: t, Pre: st(t - 1), Pages: st(t).Pages, PageSize: 4096, Time: int64(t) * 1000}
		out = append(out, history.Appended{Header: h, Post: st(t)})
	}
	return out
}

// stConfirmed knows the made up state of each TXID up to end.
func stConfirmed(end uint64) func(uint64) (lsr.State, bool) {
	return func(t uint64) (lsr.State, bool) { return st(t), t >= 1 && t <= end }
}

// write writes the version that appends up to end, and notes it when
// confirmed.
func (e *env) write(c *Committer, end uint64) (Confirmed, error) {
	// As the replicator: the objects a version appends counted before it.
	c.HeldAt(end)
	return e.writeUncounted(c, end)
}

// writeUncounted is write for a twin whose objects are not counted: the
// keys of their sequence numbers hold the objects of the other twin.
func (e *env) writeUncounted(c *Committer, end uint64) (Confirmed, error) {
	got, err := c.Write(context.Background(), appended(c, end))
	if err == nil {
		e.noteConfirmed(c.baseRaw)
	}
	return got, err
}

func (e *env) mustWrite(c *Committer, end uint64) {
	e.t.Helper()
	got, err := e.write(c, end)
	if err != nil {
		e.t.Fatalf("Write to %d: %v", end, err)
	}
	if got.Intent != end {
		e.t.Fatalf("Write to %d confirmed the attempt to %v", end, got.Intent)
	}
}

// check holds the guarantees over every version of the head the store
// ever took: each history starts with a version that CheckFirst takes,
// written with If-None-Match, and each version after it is written over
// the ETag of the one before (one line of versions, R1) and passes
// CheckNext against it (I1). Every version a writer confirmed is one of
// them (I2: what Sync returns nil for is in the history).
func (e *env) check() {
	e.t.Helper()
	versions := e.store.Versions(testPath + "/head")
	var prev history.Meta
	// gone is every key of a file or a manifest a version took off the
	// lists: none is named again (Rules.Dropped, kept here over every
	// writer, not by any one of them).
	gone := map[history.Key]bool{}
	for i, v := range versions {
		h, err := history.DecodeHead(v.Body)
		if err != nil {
			e.t.Fatalf("version %d of the head: %v", i, err)
		}
		m := history.Meta{Head: h}
		if r := h.Manifest; r != nil {
			l := history.Layout{Path: testPath, Replica: h.Replica}
			vs := e.store.Versions(l.Manifest(r.Epoch, r.N))
			if len(vs) != 1 {
				e.t.Fatalf("version %d of the head names a manifest written %d times", i, len(vs))
			}
			if m.Manifest, err = history.DecodeManifest(vs[0].Body, r.SHA256); err != nil {
				e.t.Fatalf("version %d of the head: %v", i, err)
			}
		}
		if v.IfNoneMatch {
			gone = map[history.Key]bool{}
			if err := history.CheckFirst(m); err != nil {
				e.t.Fatalf("version %d of the head, a first version: %v", i, err)
			}
		} else {
			if i == 0 || v.IfMatch != versions[i-1].ETag {
				e.t.Fatalf("version %d of the head written over %s, not over the version before", i, v.IfMatch)
			}
			rules := history.Rules{Now: e.clock(), L0Keep: 30 * time.Minute, L1Keep: 24 * time.Hour, Retention: 24 * time.Hour,
				Confirmed: func(uint64) (lsr.State, bool) { return lsr.State{}, false },
				Dropped:   func(k history.Key) bool { return gone[k] },
				Appended:  l0s(h.Replica, prev.Head.End.TXID, h.End.TXID)}
			if h.Epoch != prev.Head.Epoch || prev.Head.Runs[len(prev.Head.Runs)-1].Open() {
				// A head one or a head two takes in the log objects after
				// the end.
				rules.Appended = e.logObjects(h.Replica, prev.Head.End.Seq, h.End.Seq)
			}
			if err := history.CheckNext(prev, m, rules); err != nil {
				e.t.Fatalf("version %d of the head after the one before: %v", i, err)
			}
			for _, k := range namedFiles(prev) {
				if !slices.Contains(namedFiles(m), k) {
					gone[k] = true
				}
			}
		}
		prev = m
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, c := range e.confirmed {
		if !slices.ContainsFunc(versions, func(v s3mem.Version) bool { return bytes.Equal(v.Body, c) }) {
			e.t.Fatalf("a writer confirmed a version the store never took: %s", c)
		}
	}
}

// headVersion is the version number of the head now.
func (e *env) head() history.Head {
	e.t.Helper()
	b, _, ok := e.store.Object(testPath + "/head")
	if !ok {
		e.t.Fatal("no head")
	}
	h, err := history.DecodeHead(b)
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

// keysUnder is the keys of the store under prefix.
func (e *env) keysUnder(prefix string) []string {
	var out []string
	for _, k := range e.store.Keys() {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

// headWrites is a fault that applies f to the writes of the head only.
func headWrites(f func(r s3mem.Request) s3mem.Fault) func(s3mem.Request) s3mem.Fault {
	return func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" && r.Key == testPath+"/head" {
			return f(r)
		}
		return s3mem.Fault{}
	}
}

// once is a hook that runs f the first time only.
func once(f func() error) func([]byte) error {
	var done bool
	return func([]byte) error {
		if done {
			return nil
		}
		done = true
		return f()
	}
}

// namedFiles is the keys of the manifest and the files m names.
func namedFiles(m history.Meta) []history.Key {
	var out []history.Key
	if r := m.Head.Manifest; r != nil {
		out = append(out, history.Key{Kind: history.KeyManifest, Epoch: r.Epoch, N: r.N})
	}
	for _, f := range m.Manifest.Files {
		out = append(out, f.Key())
	}
	return out
}

// logObjects are the log objects of the replica after the sequence number
// from up to to, as a version takes them in.
func (e *env) logObjects(replica history.ID, from, to uint64) []history.Appended {
	e.t.Helper()
	l := history.Layout{Path: testPath, Replica: replica}
	out := []history.Appended{}
	for seq := from + 1; seq <= to; seq++ {
		b, _, ok := e.store.Object(l.Log(seq))
		if !ok {
			e.t.Fatalf("no log object at %d", seq)
		}
		if f, err := lsr.DecodeFence(b); err == nil {
			out = append(out, history.Appended{Fence: &history.Fence{Replica: f.Replica, Epoch: f.Epoch, TXID: f.TXID, State: f.State}})
			continue
		}
		h, post, err := lsr.ReadEnds(bytes.NewReader(b), int64(len(b)))
		if err != nil {
			e.t.Fatalf("the log object at %d: %v", seq, err)
		}
		out = append(out, history.Appended{Header: h, Post: post})
	}
	return out
}
