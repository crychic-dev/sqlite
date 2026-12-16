// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package testreplica

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Store is what the builder needs of the store.
type Store interface {
	PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error)
	Delete(ctx context.Context, key string) error
}

// Builder writes a replica one version of the head at a time, as one
// writer would: each version passes history.CheckNext against the one
// before, with what the builder knows of its epoch, before it is put in
// the store. The times of the checks are all 0: a merged file may take
// its level 0 files away, an L2 its L1 files and a snapshot the older
// ones as soon as they are made.
//
// An operation that fails changes nothing the builder or its head says,
// though objects it put before it failed may be left in the store,
// named by no version, as a writer that stopped leaves them.
type Builder struct {
	store  Store
	layout history.Layout
	meta   history.Meta
	epoch  uint64
	n      uint64 // the last object counted
	now    time.Time
	// Step is how far the clock goes before each commit.
	Step time.Duration

	dbs     []DB    // the state of each TXID, from 1
	times   []int64 // the time of each TXID, from 1
	objects map[string][]byte
	// What the epoch knows: the state after each level 0 file it
	// uploaded, and the keys of files and manifests it took off the lists.
	confirmed map[uint64]lsr.State
	dropped   map[history.Key]bool
	lineage   history.ID
	process   history.ID
	// tail is the log objects put after the end of the head that no
	// version names yet, as a writer's uploads before its next head write.
	tail []history.Appended
}

func newID() history.ID {
	var id history.ID
	rand.Read(id[:])
	return id
}

// New makes a replica at path whose TXID 1 is first, as its snapshot, at
// the time now.
func New(store Store, path string, first DB, now time.Time) (*Builder, error) {
	b := &Builder{
		store: store, layout: history.Layout{Path: path, Replica: newID()}, epoch: 1, now: now, Step: time.Second,
		objects: map[string][]byte{}, confirmed: map[uint64]lsr.State{}, dropped: map[history.Key]bool{},
		lineage: newID(), process: newID(),
	}
	b.dbs = []DB{{}, first.Clone()}
	b.times = []int64{0, now.UnixMilli()}
	f, err := b.snapshot(1)
	if err != nil {
		return nil, err
	}
	s := first.State()
	b.n++
	man := history.Manifest{Format: history.Format, Replica: b.layout.Replica, Files: []history.File{f}}
	raw, sum, err := history.EncodeManifest(man)
	if err != nil {
		return nil, err
	}
	m := history.Meta{
		Head: history.Head{
			Format: history.Format, Replica: b.layout.Replica, Version: 1, Epoch: 1, Writer: b.writer(),
			Runs:     []history.Run{history.NewRun(1, history.Point{TXID: 1, State: s})},
			Marks:    []history.Mark{{TXID: 1, State: s, Snapshot: true}},
			End:      history.Point{TXID: 1, State: s, Time: b.times[1]},
			Manifest: &history.ManifestRef{Epoch: 1, N: b.n, SHA256: sum},
		},
		Manifest: man,
	}
	if err := history.CheckFirst(m); err != nil {
		return nil, err
	}
	if err := b.put(b.layout.Manifest(1, b.n), raw); err != nil {
		return nil, err
	}
	if err := b.putHead(m.Head); err != nil {
		return nil, err
	}
	b.meta = m
	return b, nil
}

func (b *Builder) writer() history.Writer {
	return history.Writer{Lineage: b.lineage, Process: b.process, Attempt: newID(), Host: "builder", PID: 1, Started: 1}
}

func (b *Builder) put(key string, raw []byte) error {
	if _, err := b.store.PutObject(context.Background(), key, bytes.NewReader(raw), int64(len(raw)), s3.PutOptions{}); err != nil {
		return err
	}
	b.objects[key] = raw
	return nil
}

func (b *Builder) putHead(h history.Head) error {
	raw, err := history.EncodeHead(h)
	if err != nil {
		return err
	}
	return b.put(b.layout.Head(), raw)
}

// Meta is the version of the head the store holds, with its manifest.
func (b *Builder) Meta() history.Meta { return b.meta }

// Layout gives the keys of the replica.
func (b *Builder) Layout() history.Layout { return b.layout }

// Replica is the ID of the replica.
func (b *Builder) Replica() history.ID { return b.layout.Replica }

// Epoch is the epoch of the builder.
func (b *Builder) Epoch() uint64 { return b.epoch }

// End is the TXID the head ends at.
func (b *Builder) End() uint64 { return b.meta.Head.End.TXID }

// DB is the state of TXID t.
func (b *Builder) DB(t uint64) DB { return b.dbs[t] }

// Time is the time of TXID t, Unix milliseconds: when its level 0 file
// was staged.
func (b *Builder) Time(t uint64) int64 { return b.times[t] }

// Now is the clock of the builder.
func (b *Builder) Now() time.Time { return b.now }

// Advance moves the clock on by d.
func (b *Builder) Advance(d time.Duration) { b.now = b.now.Add(d) }

// Object is the bytes of an object the builder put at key.
func (b *Builder) Object(key string) []byte { return b.objects[key] }

// LogKey is the log key of the data object of TXID t the head names, and
// false when it names none.
func (b *Builder) LogKey(t uint64) (string, bool) {
	for _, r := range b.meta.Head.Runs {
		if r.Has(t) {
			return b.layout.Log(r.Lo + t - r.TXID), true
		}
	}
	return "", false
}

// Named is every key the head names but the head's own: the manifest, its
// files, and the fences and data objects of the runs.
func (b *Builder) Named() []string {
	m := b.meta
	var out []string
	if r := m.Head.Manifest; r != nil {
		out = append(out, b.layout.Manifest(r.Epoch, r.N))
	}
	for _, f := range m.Manifest.Files {
		out = append(out, b.layout.Key(f.Key()))
	}
	for _, r := range m.Head.Runs {
		for s := r.FLo; s <= r.Hi && !r.Open(); s++ {
			out = append(out, b.layout.Log(s))
		}
	}
	return out
}

// Sweep deletes every object the builder put that the head does not name,
// as the writer does once the grace time is over, and gives their keys.
func (b *Builder) Sweep() ([]string, error) {
	named := map[string]bool{b.layout.Head(): true}
	for _, k := range b.Named() {
		named[k] = true
	}
	var gone []string
	for k := range b.objects {
		if named[k] {
			continue
		}
		if err := b.store.Delete(context.Background(), k); err != nil {
			return gone, err
		}
		delete(b.objects, k)
		gone = append(gone, k)
	}
	slices.Sort(gone)
	return gone, nil
}

// clone is a copy of m that shares no slice with it.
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

// publish writes next, a version after the head whose head fields of the
// writer the builder sets, with a new manifest when files says so, once it
// passes the checks against the head.
func (b *Builder) publish(next history.Meta, files bool, appended []history.Appended) error {
	prev := b.meta
	h := &next.Head
	h.Version = prev.Head.Version + 1
	h.Epoch = b.epoch
	h.Writer = b.writer()
	d, err := history.HeadDigest(prev.Head)
	if err != nil {
		return err
	}
	h.Prev = d
	var raw []byte
	var key string
	n := b.n
	if files {
		n++
		var sum history.Digest
		raw, sum, err = history.EncodeManifest(next.Manifest)
		if err != nil {
			return err
		}
		if next.Manifest, err = history.DecodeManifest(raw, sum); err != nil {
			return err
		}
		h.Manifest = &history.ManifestRef{Epoch: b.epoch, N: n, SHA256: sum}
		key = b.layout.Manifest(b.epoch, n)
	}
	rules := history.Rules{
		Now: b.now,
		Confirmed: func(t uint64) (lsr.State, bool) {
			s, ok := b.confirmed[t]
			return s, ok
		},
		Dropped:  func(k history.Key) bool { return b.dropped[k] },
		Appended: appended,
	}
	if err := history.CheckNext(prev, next, rules); err != nil {
		return err
	}
	if files {
		if err := b.put(key, raw); err != nil {
			return err
		}
	}
	if err := b.putHead(next.Head); err != nil {
		return err
	}
	b.n = n
	// The keys of this epoch the version takes off the lists.
	kept := map[history.Key]bool{}
	for _, f := range next.Manifest.Files {
		kept[f.Key()] = true
	}
	for _, f := range prev.Manifest.Files {
		if f.Epoch == b.epoch && !kept[f.Key()] {
			b.dropped[f.Key()] = true
		}
	}
	if r := prev.Head.Manifest; r != nil && r.Epoch == b.epoch && (next.Head.Manifest == nil || *next.Head.Manifest != *r) {
		b.dropped[history.Key{Kind: history.KeyManifest, Epoch: r.Epoch, N: r.N}] = true
	}
	b.meta = next
	return nil
}

// Commit appends a level 0 file for each of dbs, one TXID each, in one
// version. A database of another page size than the one before goes in
// with CommitFull.
func (b *Builder) Commit(dbs ...DB) error {
	return b.commit(false, dbs)
}

// CommitFull appends db as a full file after a full mark, as the writer
// does when it lost frames of the WAL or a person accepted a local
// database.
func (b *Builder) CommitFull(db DB) error {
	return b.commit(true, []DB{db})
}

func (b *Builder) commit(full bool, dbs []DB) error {
	next := clone(b.meta)
	h := &next.Head
	// The version takes the tail in first, as the head write of a writer
	// names the objects it uploaded before.
	for _, a := range b.tail {
		if a.Fence != nil {
			return errors.New("testreplica: a commit over a tail that holds a fence")
		}
		if a.Header.Full {
			marks, err := history.AddMark(h.Marks, history.Mark{TXID: h.End.TXID, State: h.End.State, Full: true})
			if err != nil {
				return err
			}
			h.Marks = marks
		}
		h.Append(a.Post, a.Header.Time)
	}
	end := h.End.TXID
	prev := b.dbs[end]
	now := b.now
	app := slices.Clone(b.tail)
	var times []int64
	for _, db := range dbs {
		t := end + 1
		if !full && db.PageSize != prev.PageSize {
			return fmt.Errorf("testreplica: TXID %d of page size %d after %d: commit it full", t, db.PageSize, prev.PageSize)
		}
		now = now.Add(b.Step)
		fh := lsr.Header{
			Full: full, Replica: b.layout.Replica, MinTXID: t, MaxTXID: t, Pre: prev.State(),
			Pages: db.N(), PageSize: db.PageSize, Time: now.UnixMilli(),
		}
		pages := Diff(prev, db)
		if full {
			pages = All(db)
			marks, err := history.AddMark(h.Marks, history.Mark{TXID: end, State: prev.State(), Full: true})
			if err != nil {
				return err
			}
			h.Marks = marks
		}
		raw, s, err := Encode(fh, db, pages, db.State().Sum)
		if err != nil {
			return err
		}
		if err := b.putLog(h.End.Seq+1, raw); err != nil {
			return err
		}
		app = append(app, history.Appended{Header: fh, Post: s.Post})
		times = append(times, fh.Time)
		h.Append(s.Post, fh.Time)
		end, prev = t, db
	}
	if err := b.publish(next, false, app); err != nil {
		return err
	}
	b.now = now
	for _, a := range b.tail {
		b.confirmed[a.Header.MaxTXID] = a.Post
	}
	tail := len(b.tail)
	b.tail = nil
	for i, db := range dbs {
		b.dbs = append(b.dbs, db.Clone())
		b.times = append(b.times, times[i])
		b.confirmed[app[tail+i].Header.MaxTXID] = app[tail+i].Post
	}
	return nil
}

// Stage puts a data object for each of dbs, one TXID each, at the log
// keys after the tail, and writes no version: a tail, as the uploads of a
// writer before its next head write leave it. The next Commit takes it
// in.
func (b *Builder) Stage(dbs ...DB) error {
	for _, db := range dbs {
		if err := b.stage(false, db); err != nil {
			return err
		}
	}
	return nil
}

// StageFull is Stage of db as a full file, as a writer stages a full copy.
func (b *Builder) StageFull(db DB) error { return b.stage(true, db) }

// TailEnd is the sequence number of the last object of the log: of the
// tail, or the end of the head.
func (b *Builder) TailEnd() uint64 { return b.meta.Head.End.Seq + uint64(len(b.tail)) }

// LastTXID is the TXID of the last state of the builder: of the tail, or
// the end of the head.
func (b *Builder) LastTXID() uint64 { return uint64(len(b.dbs) - 1) }

func (b *Builder) stage(full bool, db DB) error {
	t := b.LastTXID() + 1
	prev := b.dbs[t-1]
	if !full && db.PageSize != prev.PageSize {
		return fmt.Errorf("testreplica: TXID %d of page size %d after %d: stage it full", t, db.PageSize, prev.PageSize)
	}
	now := b.now.Add(b.Step)
	fh := lsr.Header{
		Full: full, Replica: b.layout.Replica, MinTXID: t, MaxTXID: t, Pre: prev.State(),
		Pages: db.N(), PageSize: db.PageSize, Time: now.UnixMilli(),
	}
	pages := Diff(prev, db)
	if full {
		pages = All(db)
	}
	raw, s, err := Encode(fh, db, pages, db.State().Sum)
	if err != nil {
		return err
	}
	if err := b.putLog(b.TailEnd()+1, raw); err != nil {
		return err
	}
	b.now = now
	b.tail = append(b.tail, history.Appended{Header: fh, Post: s.Post})
	b.dbs = append(b.dbs, db.Clone())
	b.times = append(b.times, fh.Time)
	return nil
}

// StartDies is a start of the next epoch that stops after its fence: the
// head one, which takes the tail in and opens the run of the epoch, and
// the fence at the log key after it, and no head two. The fence is then
// the tail. The builder writes nothing more after it.
func (b *Builder) StartDies() error {
	e := b.epoch + 1
	one, err := b.meta.HeadOne(e, b.tail)
	if err != nil {
		return err
	}
	b.epoch, b.process = e, newID()
	b.confirmed, b.dropped = map[uint64]lsr.State{}, map[history.Key]bool{}
	if err := b.publish(one, false, b.tail); err != nil {
		return err
	}
	b.tail = nil
	return b.PutFence(e)
}

// PutFence puts a fence of epoch at the log key after the tail, after
// the state the tail ends in, and writes no version.
func (b *Builder) PutFence(epoch uint64) error {
	t := b.LastTXID()
	f := lsr.Fence{Replica: b.layout.Replica, Epoch: epoch, TXID: t, State: b.dbs[t].State(),
		Lineage: b.lineage, Process: b.process, Nonce: newID()}
	raw, err := lsr.EncodeFence(f)
	if err != nil {
		return err
	}
	if err := b.putLog(b.TailEnd()+1, raw); err != nil {
		return err
	}
	b.tail = append(b.tail, history.Appended{Fence: &history.Fence{Replica: f.Replica, Epoch: epoch, TXID: t, State: f.State}})
	return nil
}

// input is the object at key as an input of a merge.
func (b *Builder) input(key string) (lsr.Input, error) {
	raw, ok := b.objects[key]
	if !ok {
		return lsr.Input{}, fmt.Errorf("testreplica: no object %s", key)
	}
	return lsr.Input{
		Open:   func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil },
		SHA256: sha256.Sum256(raw),
	}, nil
}

// Merge merges the files from TXID min to max into a file of level 1 (the
// level 0 files the head names) or 2 (the L1 files of the manifest that
// follow one another from min to max), and names it.
func (b *Builder) Merge(level int, min, max uint64) error {
	var in []lsr.Input
	switch level {
	case history.L1:
		for t := min; t <= max; t++ {
			key, ok := b.LogKey(t)
			if !ok {
				return fmt.Errorf("testreplica: the head names no level 0 file of TXID %d", t)
			}
			x, err := b.input(key)
			if err != nil {
				return err
			}
			in = append(in, x)
		}
	case history.L2:
		next := min
		for _, f := range b.meta.Manifest.Files {
			if f.Level == history.L1 && f.Min == next && f.Max <= max {
				x, err := b.input(b.layout.Key(f.Key()))
				if err != nil {
					return err
				}
				in = append(in, x)
				next = f.Max + 1
			}
		}
		if next != max+1 {
			return fmt.Errorf("testreplica: no L1 files from %d to %d", min, max)
		}
	default:
		return fmt.Errorf("testreplica: merge into level %d", level)
	}
	var marks []uint64
	for _, k := range b.meta.Head.Marks {
		marks = append(marks, k.TXID)
	}
	var buf bytes.Buffer
	h, s, err := lsr.Merge(&buf, in, marks)
	if err != nil {
		return err
	}
	f := history.File{
		Epoch: b.epoch, Level: level, Min: h.MinTXID, Max: h.MaxTXID, N: b.n + 1, Full: h.Full,
		Pre: h.Pre, Post: s.Post, Time: h.Time, Made: b.now.UnixMilli(), Size: s.Size, SHA256: s.SHA256,
	}
	// The object takes a count of its own, the manifest the next.
	b.n++
	if err := b.put(b.layout.Key(f.Key()), buf.Bytes()); err != nil {
		return err
	}
	next := clone(b.meta)
	next.Manifest.Files = append(next.Manifest.Files, f)
	return b.publish(next, true, nil)
}

// snapshot puts the snapshot of TXID s and gives its entry, of the next
// count.
func (b *Builder) snapshot(s uint64) (history.File, error) {
	db := b.dbs[s]
	fh := lsr.Header{
		Full: true, Replica: b.layout.Replica, MinTXID: 1, MaxTXID: s, Pre: lsr.Empty(db.PageSize),
		Pages: db.N(), PageSize: db.PageSize, Time: b.times[s],
	}
	raw, sum, err := Encode(fh, db, All(db), db.State().Sum)
	if err != nil {
		return history.File{}, err
	}
	b.n++
	f := history.File{
		Epoch: b.epoch, Level: history.Snapshot, Min: 1, Max: s, N: b.n, Full: true, Pre: fh.Pre, Post: sum.Post,
		Time: fh.Time, Made: b.now.UnixMilli(), Size: sum.Size, SHA256: sum.SHA256,
	}
	if err := b.put(b.layout.Key(f.Key()), raw); err != nil {
		return history.File{}, err
	}
	return f, nil
}

// Snapshot names a snapshot of TXID s.
func (b *Builder) Snapshot(s uint64) error {
	if s < 1 || s > b.End() {
		return fmt.Errorf("testreplica: snapshot of TXID %d, the end is %d", s, b.End())
	}
	f, err := b.snapshot(s)
	if err != nil {
		return err
	}
	next := clone(b.meta)
	next.Manifest.Files = append(next.Manifest.Files, f)
	marks, err := history.AddMark(next.Head.Marks, history.Mark{TXID: s, State: f.Post, Snapshot: true})
	if err != nil {
		return err
	}
	next.Head.Marks = marks
	return b.publish(next, true, nil)
}

// DropL0 takes the level 0 files of epoch before TXID lo off the lists:
// the run of the epoch then starts at lo. The run of a past epoch pushed
// empty goes.
func (b *Builder) DropL0(epoch, lo uint64) error {
	next := clone(b.meta)
	h := &next.Head
	i := slices.IndexFunc(h.Runs, func(r history.Run) bool { return r.Epoch == epoch })
	if i < 0 {
		return fmt.Errorf("testreplica: no run of epoch %d", epoch)
	}
	h.Runs[i] = h.Runs[i].From(lo, b.dbs[lo-1].State())
	if h.Runs[i].Empty() && epoch != b.epoch {
		h.Runs = slices.Delete(h.Runs, i, i+1)
	}
	h.SetFloor()
	return b.publish(next, false, nil)
}

// DropFiles takes the files of keys off the manifest, and the snapshot
// kind of their marks for snapshots, the mark with it when it has no other
// kind.
func (b *Builder) DropFiles(keys ...history.Key) error {
	next := clone(b.meta)
	for _, k := range keys {
		i := slices.IndexFunc(next.Manifest.Files, func(f history.File) bool { return f.Key() == k })
		if i < 0 {
			return fmt.Errorf("testreplica: no file %v", k)
		}
		next.Manifest.Files = slices.Delete(next.Manifest.Files, i, i+1)
		if k.Level == history.Snapshot {
			b.dropSnapshotMark(&next.Head, k.Max)
		}
	}
	return b.publish(next, true, nil)
}

func (b *Builder) dropSnapshotMark(h *history.Head, s uint64) {
	i := slices.IndexFunc(h.Marks, func(m history.Mark) bool { return m.TXID == s })
	if i < 0 {
		return
	}
	m := &h.Marks[i]
	m.Snapshot = false
	if !m.Full && m.Start == (history.Span{}) {
		h.Marks = slices.Delete(h.Marks, i, i+1)
	}
}

// Retain makes the snapshot of TXID s the oldest, as retention does: the
// older snapshots go, with the files that end at or before s, the marks
// before s, and the level 0 files up to s.
func (b *Builder) Retain(s uint64) error {
	next := clone(b.meta)
	h := &next.Head
	if !slices.ContainsFunc(next.Manifest.Files, func(f history.File) bool { return f.Level == history.Snapshot && f.Max == s }) {
		return fmt.Errorf("testreplica: no snapshot of TXID %d", s)
	}
	next.Manifest.Files = slices.DeleteFunc(next.Manifest.Files, func(f history.File) bool {
		return f.Max < s || f.Max == s && f.Level != history.Snapshot
	})
	h.Marks = slices.DeleteFunc(h.Marks, func(m history.Mark) bool { return m.TXID < s })
	var runs []history.Run
	for _, r := range h.Runs {
		if r.First() <= s {
			r = r.From(s+1, b.dbs[s].State())
		}
		if r.Empty() && r.Epoch != b.epoch {
			continue
		}
		runs = append(runs, r)
	}
	h.Runs = runs
	h.SetFloor()
	return b.publish(next, true, nil)
}

// NewEpoch begins the next epoch, as a writer that starts does: the head
// one, which opens the run of the epoch, the fence of the epoch at the log
// key after the end, and the head two, which takes the fence in and adds
// a start mark at the end.
func (b *Builder) NewEpoch() error {
	e := b.epoch + 1
	one, err := b.meta.HeadOne(e, nil)
	if err != nil {
		return err
	}
	old := *b
	undo := func() {
		b.epoch, b.process, b.confirmed, b.dropped = old.epoch, old.process, old.confirmed, old.dropped
	}
	b.epoch, b.process = e, newID()
	b.confirmed, b.dropped = map[uint64]lsr.State{}, map[history.Key]bool{}
	if err := b.publish(one, false, []history.Appended{}); err != nil {
		undo()
		return err
	}
	// From here on, a failure leaves the head one, as a start that stopped
	// after it does.
	end := one.Head.End
	f := lsr.Fence{Replica: b.layout.Replica, Epoch: e, TXID: end.TXID, State: end.State,
		Lineage: b.lineage, Process: b.process, Nonce: newID()}
	raw, err := lsr.EncodeFence(f)
	if err != nil {
		return err
	}
	if err := b.putLog(end.Seq+1, raw); err != nil {
		return err
	}
	objs := []history.Appended{{Fence: &history.Fence{Replica: f.Replica, Epoch: e, TXID: end.TXID, State: end.State}}}
	two, err := b.meta.HeadTwo(objs)
	if err != nil {
		return err
	}
	return b.publish(two, false, objs)
}

// putLog puts raw at the log key seq, with the SHA-256 of raw in its
// metadata, as a writer puts a log object.
func (b *Builder) putLog(seq uint64, raw []byte) error {
	key := b.layout.Log(seq)
	sum := sha256.Sum256(raw)
	opt := s3.PutOptions{IfNoneMatch: true, Metadata: map[string]string{"sha256": hex.EncodeToString(sum[:])}}
	if _, err := b.store.PutObject(context.Background(), key, bytes.NewReader(raw), int64(len(raw)), opt); err != nil {
		return err
	}
	b.objects[key] = raw
	return nil
}

// ErrNoFile is the error of a key the builder did not put.
var ErrNoFile = errors.New("testreplica: no such object")

// Replace puts raw at key in place of the object the builder put there,
// for a test that damages a replica.
func (b *Builder) Replace(key string, raw []byte) error {
	if _, ok := b.objects[key]; !ok {
		return fmt.Errorf("%w: %s", ErrNoFile, key)
	}
	return b.put(key, raw)
}
