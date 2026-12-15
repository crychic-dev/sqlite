// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/restore"
)

// processID is the random ID of this process in the heads it writes, and
// processStarted when it started.
var (
	processID      = randomID()
	processStarted = time.Now().UnixMilli()
)

func randomID() history.ID {
	var id history.ID
	rand.Read(id[:])
	return id
}

// headSleep is the wait of the head between writes, nil for the
// machine's. Only tests set it: the gap R2 needs between two writes of one
// key slows every start of a test on a store that needs none.
var headSleep func(ctx context.Context, d time.Duration) error

// headConfig is how this process writes the head of the replica of r.
func (r *replicator) headConfig() headcas.Config {
	host, _ := os.Hostname()
	return headcas.Config{
		Store: r.client, Path: r.path, URL: r.store.URL, StateFile: headState(r.name),
		Process: processID, Host: host, PID: int64(os.Getpid()), Started: processStarted,
		Limits: headcas.Limits{L0Keep: r.sched.l0Keep, L1Keep: r.sched.l1Keep, Retention: r.sched.retention},
		// The wall clock of the version being built: its checks judge by
		// the time maintChange took off the lists at.
		Wall:  func() time.Time { return r.wall },
		Sleep: headSleep,
	}
}

// restoreConfig is how a restore beside the database name reads the
// replica.
func (r *replicator) restoreConfig() restore.Config {
	return restore.Config{Store: r.client, Path: r.path, Beside: r.name, Schema: r.schema}
}

// plan decides how capture goes on (design 6.4), once it attached the
// database and pinned it, from what it found (l) and the head of the
// replica: headcas.Start reads the head, decides whether this machine
// writes it and whether the database reaches its end, and writes a version
// of a new epoch, or makes a new replica. plan uploads the staged files an
// empty database left after the end, and restores the replica to copy into
// it.
func (r *replicator) plan(ctx context.Context, l capture.Local) (capture.Plan, error) {
	if r.opt.planHook != nil {
		r.opt.planHook()
	}
	if err := dropLeftovers(r.name); err != nil {
		return capture.Plan{}, err
	}
	// The bytes this disk holds, for E (design 2): of each file of the
	// staging folder that checks, staged or kept.
	var held map[history.Digest][16]byte
	hold := func() {
		held = map[history.Digest][16]byte{}
		for _, e := range l.Entries {
			if e.Err == nil {
				held[history.Digest(e.SHA256)] = e.File.Header.Replica
			}
		}
	}
	hold()
	local := headcas.Local{
		Empty: l.Empty,
		Held: func(replica history.ID, sum history.Digest) bool {
			r, ok := held[sum]
			return ok && r == [16]byte(replica)
		},
		Decide: func(ctx context.Context, m history.Meta, takeOver bool) (headcas.Mode, error) {
			// Today an empty database is filled from any replica this disk
			// may write: the option of the design is not there yet.
			v, err := decideStart(ctx, l, m, r.namedSum, true, takeOver)
			if err != nil {
				return 0, err
			}
			// A takeover by Start is for a database the replica restores
			// into, or one that goes on from its end. A database that
			// would follow the replica as a full copy, on a takeover, is
			// outside what Start decides alone: the design takes the
			// replica over only by a restore, which replaces the database.
			// It stops, and the token of the error puts the database after
			// the replica.
			if takeOver && v.next == history.NextFullCopy && r.opt.acceptLocal != headcas.AcceptToken(m.Head, l.State) {
				e := &headcas.DivergedError{Token: headcas.AcceptToken(m.Head, l.State), LocalState: l.State, End: m.Head.End}
				if n := len(l.Staged); n > 0 {
					e.Local, e.LocalTime = l.Staged[n-1].TXID(), l.Staged[n-1].Header.Time
				}
				return 0, e
			}
			r.verdict = v
			switch v.next {
			case history.NextIncremental:
				return headcas.Resume, nil
			case history.NextFill:
				return headcas.Fill, nil
			case history.NextFullCopy:
				return headcas.FullCopy, nil
			case history.NextStopPageSize:
				return 0, pageSizeError(r.name, int(m.Head.End.State.PageSize), l.PageSize)
			}
			return 0, fmt.Errorf("replica: the start of %s found %v", r.name, v.next)
		},
		// A takeover moves the staged files the verdict sends aside before
		// its head one, or before its head two when it became one at S7:
		// wherever it is killed after, the next start does
		// not find them, and they are not moved back when it stops. A
		// Decide after it (a takeover that starts over) sees the files
		// left.
		TakeOver: func(context.Context) error {
			if len(r.verdict.aside) == 0 {
				return nil
			}
			m, err := l.MoveAside(r.verdict.aside)
			if len(m.Files) > 0 {
				r.asideAtStart = m.Dir
				l = withoutMoved(l, m)
				hold()
				r.verdict.aside = slices.DeleteFunc(r.verdict.aside, func(a capture.Aside) bool { return movedOut(m, a.Name) })
			}
			return err
		},
	}
	opt := headcas.Options{TakeOver: r.opt.takeOver, AcceptLocal: r.opt.acceptLocal, AlwaysTakeOver: r.opt.alwaysTakeOver, Outcome: r.outcome}
	r.wall = r.sched.now()
	started, err := headcas.Start(ctx, r.headConfig(), local, opt, func(ctx context.Context, layout history.Layout) (history.Meta, error) {
		return r.create(ctx, l, layout)
	})
	if err != nil {
		return capture.Plan{}, publicErr(err, r.name, r.store.URL)
	}
	r.com, r.newReplica = started.Committer, started.NewReplica
	base := r.com.Base()
	r.setLatest(base)
	end := base.Head.End
	replica := [16]byte(base.Head.Replica)
	at := capture.Point{TXID: end.TXID, State: end.State, Time: end.Time}
	// A mark of a copy into the database, left by one that stopped, is
	// done with once the start goes on from anything.
	r.dropFill = true
	v := r.verdict
	switch started.Mode {
	case headcas.Created:
		// The snapshot create staged and uploaded is TXID 1.
		return capture.Plan{How: capture.FromSnapshot, Replica: replica, Uploaded: 1}, nil
	case headcas.FullCopy:
		return capture.Plan{How: capture.Full, Replica: replica, At: at, Uploaded: end.TXID, Since: end.Time,
			Why: v.why, Aside: v.aside, Drop: v.drop, Unproven: v.unproven}, nil
	case headcas.Resume:
		p := capture.Plan{How: capture.At, Replica: replica, At: at, Uploaded: end.TXID, Since: end.Time,
			Aside: v.aside, Drop: v.drop, Unproven: v.unproven}
		if v.k == history.KGoOn {
			p.How, p.At, p.From = capture.GoOn, capture.Point{}, v.from.Name
		}
		return p, nil
	case headcas.Fill:
		return r.fill(ctx, v)
	}
	return capture.Plan{}, fmt.Errorf("replica: the start of %s found the mode %v", r.name, started.Mode)
}

// create stages the database l found as TXID 1 of the new replica of
// layout, uploads it as the snapshot of epoch 1 and the manifest that
// names it, and gives the first version (headcas.Create).
func (r *replicator) create(ctx context.Context, l capture.Local, layout history.Layout) (history.Meta, error) {
	f, err := l.Snapshot([16]byte(layout.Replica))
	if err != nil {
		return history.Meta{}, err
	}
	file := history.File{Epoch: 1, Level: history.Snapshot, Min: 1, Max: 1, N: r.n.Add(1), Full: true,
		Pre: f.Header.Pre, Post: f.Post, Time: f.Header.Time, Made: r.sched.now().UnixMilli(), Size: f.Size}
	if file.SHA256, err = r.putFile(ctx, layout.Key(file.Key()), f); err != nil {
		return history.Meta{}, err
	}
	man := history.Manifest{Format: history.Format, Replica: layout.Replica, Files: []history.File{file}}
	raw, sum, err := history.EncodeManifest(man)
	if err != nil {
		return history.Meta{}, err
	}
	n := r.n.Add(1)
	if err := r.putOnce(ctx, layout.Manifest(1, n), raw); err != nil {
		return history.Meta{}, err
	}
	s := f.Post
	return history.Meta{
		Head: history.Head{
			Runs:     []history.Run{history.NewRun(1, history.Point{TXID: 1, State: s})},
			Marks:    []history.Mark{{TXID: 1, State: s, Snapshot: true}},
			End:      history.Point{TXID: 1, State: s, Time: f.Header.Time},
			Manifest: &history.ManifestRef{Epoch: 1, N: n, SHA256: sum},
		},
		Manifest: man,
	}, nil
}

// putOnce puts raw at key with If-None-Match (R3). A key that holds the
// same bytes is a write of this process sent again, the first having lost
// its answer. Another object there means another writer took the key: it
// fails with ErrTakenOver.
func (r *replicator) putOnce(ctx context.Context, key string, raw []byte) error {
	sum := sha256.Sum256(raw)
	return r.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), history.Digest(sum))
}

// fill restores the end of the replica beside the database, for capture to
// copy into it (design 6.4 step 7). It uploads nothing staged: the
// database is empty, and the staged files are not of it (v says where they
// go).
func (r *replicator) fill(ctx context.Context, v startVerdict) (capture.Plan, error) {
	base := r.com.Base()
	end := base.Head.End
	res, err := restore.Fill(ctx, r.restoreConfig(), base)
	if errors.Is(err, headcas.ErrTakenOver) {
		// As when found while replicating: writes to the database stop.
		return capture.Plan{}, r.halt(err)
	} else if err != nil {
		return capture.Plan{}, publicErr(err, r.name, r.store.URL)
	}
	r.restored = res
	page1, err := readPage1(res.Name, int(end.State.PageSize))
	if err != nil {
		return capture.Plan{}, err
	}
	if r.opt.restoredHook != nil {
		r.opt.restoredHook()
	}
	if err := rollbackMode(res.Name); err != nil {
		return capture.Plan{}, err
	}
	// The copy writes its mark (capture.WriteFill): done with once the
	// start succeeds.
	r.dropFill = true
	return capture.Plan{How: capture.Fill, Replica: [16]byte(base.Head.Replica), Fill: res.Name,
		At: capture.Point{TXID: end.TXID, State: end.State, Time: end.Time}, Page1: page1, Uploaded: end.TXID, Since: end.Time,
		Aside: v.aside, Drop: v.drop, Unproven: v.unproven}, nil
}

// readPage1 is page 1 of the database file name, of pages of size bytes.
func readPage1(name string, size int) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	page := make([]byte, size)
	if _, err := f.ReadAt(page, 0); err != nil {
		return nil, err
	}
	return page, nil
}

// rollbackMode puts the database in the file name in rollback journal mode
// in its header: SQLite's backup copies it into the database from there
// with no WAL or shared memory file beside it.
func rollbackMode(name string) error {
	f, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{1, 1}, 18); err != nil {
		return err
	}
	return f.Sync()
}

// dropLeftovers removes what a restore beside the database name killed on
// the way left: name.<16 hex digits>.restoring and the folder
// name.<16 hex digits>.files (package restore). Nothing else writes those
// names: Start holds the staging folder of name, and RestoreFile restores
// beside a name no file has.
func dropLeftovers(name string) error {
	dir, base := filepath.Split(name)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		rest, ok := strings.CutPrefix(e.Name(), base+".")
		if !ok {
			continue
		}
		id, tail, _ := strings.Cut(rest, ".")
		if len(id) != 16 || strings.Trim(id, "0123456789abcdef") != "" || tail != "restoring" && tail != "files" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// movedOut says the file of the staging folder of base name name is among
// the files m moved aside.
func movedOut(m capture.Moved, name string) bool {
	return slices.ContainsFunc(m.Files, func(a capture.Aside) bool { return a.Name == name })
}

// withoutMoved is l without the files m moved aside.
func withoutMoved(l capture.Local, m capture.Moved) capture.Local {
	l.Entries = slices.DeleteFunc(slices.Clone(l.Entries), func(e capture.Entry) bool { return movedOut(m, e.Name) })
	// A staged file is named by its path, an entry and a file moved by base
	// name.
	l.Staged = slices.DeleteFunc(slices.Clone(l.Staged), func(f capture.StagedFile) bool { return movedOut(m, filepath.Base(f.Name)) })
	return l
}
