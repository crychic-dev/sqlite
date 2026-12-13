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
	local := headcas.Local{
		Empty: l.Empty,
		State: l.State,
		Reaches: func(replica history.ID, end history.Point) bool {
			_, ok := reaches(l, replica, end)
			return ok
		},
		Check: func(h history.Head) error {
			if l.Empty && h.End.State.PageSize != uint32(l.PageSize) {
				return pageSizeError(r.name, int(h.End.State.PageSize), l.PageSize)
			}
			return nil
		},
	}
	if n := len(l.Staged); n > 0 {
		last := l.Staged[n-1]
		local.TXID, local.Time = last.TXID(), last.Header.Time
	}
	opt := headcas.Options{TakeOver: r.opt.takeOver, AcceptLocal: r.opt.acceptLocal, AlwaysTakeOver: r.opt.alwaysTakeOver}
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
	// A mark of a copy into the database is done with once the start
	// goes on from anything.
	r.dropFill = l.Fill != nil
	switch started.Mode {
	case headcas.Created:
		// The snapshot create staged and uploaded is TXID 1.
		return capture.Plan{How: capture.FromSnapshot, Replica: replica, Uploaded: 1}, nil
	case headcas.Accept:
		// A person accepted the database as it is: a full file after the
		// end, and the TXIDs go on from there.
		return capture.Plan{How: capture.Full, Replica: replica, At: at, Uploaded: end.TXID, Since: end.Time,
			Why: errors.New("the database was put after the replica as it is (AcceptLocal)")}, nil
	case headcas.Resume:
		how, ok := reaches(l, base.Head.Replica, end)
		if !ok {
			return capture.Plan{}, fmt.Errorf("replica: the database of %s no longer reaches TXID %d of the replica it reached a moment before", r.name, end.TXID)
		}
		p := capture.Plan{How: capture.At, Replica: replica, At: at, Uploaded: end.TXID, Since: end.Time}
		switch how {
		case goOn:
			p.How, p.At = capture.GoOn, capture.Point{}
		case filledAt:
			p.Page1 = l.Fill.Page1
		}
		return p, nil
	case headcas.Fill:
		return r.fill(ctx, l)
	}
	return capture.Plan{}, fmt.Errorf("replica: the start of %s found the mode %v", r.name, started.Mode)
}

// How the database reaches the end of the replica.
type reach int

const (
	goOn     reach = iota + 1 // the staged files lead to it, and the database goes on from the last
	atEnd                     // the database is the end
	filledAt                  // a copy into the database got the end, but for page 1 (capture.FillMark)
	empty                     // an empty database, whose staged files go on from the end, if any
)

// reaches says how the database l found reaches end of replica (design
// 6.4 step 5), ok false when it does not. Only the staged files of
// replica count: those of another go.
//
// An empty database reaches it when its staged files after end go on from
// it, one after the other, or there are none. A database that holds data
// reaches it when the staged files of replica, from one that holds end or
// starts after it, lead to the last staged file and the database goes on
// from that one (or a full copy does, the WAL lost), when the database is
// end, or when a copy of end into it stopped before it staged page 1.
func reaches(l capture.Local, replica history.ID, end history.Point) (reach, bool) {
	var own []capture.StagedFile
	for _, f := range l.Staged {
		if history.ID(f.Header.Replica) == replica {
			own = append(own, f)
		}
	}
	if l.Empty {
		next, pre := end.TXID+1, end.State
		for _, f := range own {
			if f.TXID() <= end.TXID {
				continue
			}
			if f.Min() != next || f.Header.Pre != pre {
				return 0, false
			}
			next, pre = f.TXID()+1, f.Post
		}
		return empty, true
	}
	if n := len(l.Staged); n > 0 && len(own) > 0 && (l.GoesOn || l.Lost) && l.Staged[n-1].Name == own[len(own)-1].Name {
		// The chain of the staged files, back from the last, to one that
		// holds end or starts right after it.
		for i := len(own) - 1; i >= 0; i-- {
			f := own[i]
			if f.TXID() == end.TXID && f.Post == end.State || f.Min() == end.TXID+1 && f.Header.Pre == end.State {
				return goOn, true
			}
			if i == 0 || own[i-1].TXID()+1 != f.Min() || own[i-1].Post != f.Header.Pre || f.TXID() <= end.TXID {
				break
			}
		}
	}
	if l.State == end.State {
		return atEnd, true
	}
	if m := l.Fill; m != nil && l.FillReached && history.ID(m.Replica) == replica && m.TXID == end.TXID && m.State == end.State {
		return filledAt, true
	}
	return 0, false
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
			Runs:     []history.Run{{Epoch: 1, Lo: 2, Hi: 1, Pre: s, Post: s}},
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

// fill uploads the staged files an empty database left after the end of
// the replica, in a version of the head, then restores the end of that
// version beside the database, for capture to copy into it (design 6.4
// step 7).
func (r *replicator) fill(ctx context.Context, l capture.Local) (capture.Plan, error) {
	base := r.com.Base()
	var after []capture.StagedFile
	for _, f := range l.Staged {
		if history.ID(f.Header.Replica) == base.Head.Replica && f.TXID() > base.Head.End.TXID {
			after = append(after, f)
		}
	}
	// The database was moved away or deleted, and what was staged of it
	// is not in the replica yet: it goes first.
	for len(after) > 0 {
		n, err := r.commitFiles(ctx, after)
		if err != nil {
			return capture.Plan{}, err
		}
		after = after[n:]
	}
	base = r.com.Base()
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
		At: capture.Point{TXID: end.TXID, State: end.State, Time: end.Time}, Page1: page1, Uploaded: end.TXID, Since: end.Time}, nil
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
