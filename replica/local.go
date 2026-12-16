// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/restore"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// fateHook, when set by a test, gets the verdict of table 6.2 on each file
// of the staging folder at a start, by its name, before it is carried out.
var fateHook func(name string, f history.Fate)

// The local side of a start (design 6.1, 6.2): the database on the disk
// is the truth. When the start can prove that it goes on from the end T of
// the replica, it goes on from there. When it cannot, whatever the cause
// (a database put back or copied in, a lost or damaged staging folder, a
// power loss under synchronous=NORMAL), the database goes after T as a full
// copy. The proof is the content: the staged files that lead from T, each
// read whole and checked, and the database rebuilt where the last of them
// ends. Each staged file is uploaded only when it is on that chain, removed
// only when the replica holds its bytes, and moved aside otherwise. Every
// verdict is history.Decide's.

// startVerdict is what a start does with the database and its staging
// folder, for the version m of the head.
type startVerdict struct {
	k    history.K
	next history.Next
	// from is the end of the chain the database goes on from (KGoOn).
	from capture.StagedFile
	// aside and drop are the files of the staging folder that go aside or
	// are removed, by base name.
	aside []capture.Aside
	drop  []string
	// counted is the chain start, when it is the file of the end of the
	// replica: the staged files this run counts from the start.
	counted []capture.Counted
	// why is the reason of a full copy.
	why error
	// newFate is what becomes of the first file of a new replica a start
	// left in capture.NewDir (capture.Local.New), newWhy why it goes aside.
	newFate capture.NewFate
	newWhy  string
}

// namedSum gives the SHA-256 of the object the history of m names for
// txid, ok false when it names none it can tell: TXID 1 is the first
// snapshot, a TXID of a run its level 0 object.
type namedSum func(ctx context.Context, m history.Meta, txid uint64) (history.Digest, bool, error)

// decideStart decides what a start does with the database l found and its
// staging folder, after the version m of the head (the end T is
// m.Head.End). restoreIfEmpty says an empty database may be filled.
// takeOver says this disk takes the replica over: the staging came from
// the database before it, so no staged file is on the chain, and the
// verdict is the one of the staging with them all aside but the ones the
// history names.
func decideStart(ctx context.Context, l capture.Local, m history.Meta, named namedSum, restoreIfEmpty, takeOver bool) (startVerdict, error) {
	var v startVerdict
	end := m.Head.End
	replica := [16]byte(m.Head.Replica)
	own := func(e capture.Entry) bool { return e.Err == nil && e.File.Header.Replica == replica }

	// The first file of a new replica, left outside the staging folder by
	// a start that ended once its head was made: when the head ends at it,
	// it is taken as in the staging folder, where the start then puts it,
	// unless the same bytes are there. Otherwise it goes aside.
	if n := l.New; n != nil {
		v.newWhy = "the first file of a new replica the head does not end at"
		first := slices.IndexFunc(l.Entries, func(e capture.Entry) bool { return own(e) && e.File.Min() == 1 && e.File.TXID() == 1 })
		switch {
		case takeOver || !own(*n) || n.File.Min() != 1 || n.File.TXID() != 1 || end.TXID != 1 || n.File.Post != end.State:
		case first >= 0 && l.Entries[first].SHA256 == n.SHA256:
			v.newFate = capture.NewDrop
		case first >= 0:
			v.newWhy = "the first file of the replica, other bytes than the one staged"
		default:
			// A file of its name in the staging folder is not of the
			// replica (or first would be it): the start moves it aside
			// before it puts the first file there (capture.NewStage).
			v.newFate = capture.NewStage
			others := slices.DeleteFunc(slices.Clone(l.Entries), func(e capture.Entry) bool { return e.Name == n.Name })
			l.Entries = append([]capture.Entry{*n}, others...)
		}
	}

	// The chain: staged files of the replica (kept ones aside), each from
	// the one before, the first from T.
	chain := map[string]bool{}
	var last *capture.Entry
	next, pre := end.TXID+1, end.State
	for i := range l.Entries {
		if takeOver {
			break
		}
		e := &l.Entries[i]
		if !own(*e) || e.Kept || e.File.Min() != next {
			continue
		}
		if e.File.Header.Pre != pre {
			break
		}
		chain[e.Name] = true
		last = e
		next, pre = e.File.TXID()+1, e.File.Post
	}
	// The files of TXIDs up to T whose bytes are those the history names,
	// and those before T whose object the store did not answer for.
	matches, unproven := map[string]bool{}, map[string]bool{}
	var atEnd *capture.Entry
	var compared []int
	for i, e := range l.Entries {
		if own(e) && e.File.TXID() <= end.TXID && e.File.Min() == e.File.TXID() {
			compared = append(compared, i)
		}
	}
	txids := make([]uint64, len(compared))
	for j, i := range compared {
		txids[j] = l.Entries[i].File.TXID()
	}
	sums, err := namedSums(ctx, m, named, txids)
	if err != nil {
		return v, err
	}
	for j, i := range compared {
		e := &l.Entries[i]
		r := sums[j]
		if r.Err != nil {
			// A file before T only decides whether it is removed: it
			// stays as it is. The file of T decides where the database
			// is: the start fails, as on a failed read of the head.
			if e.File.TXID() == end.TXID {
				return v, r.Err
			}
			unproven[e.Name] = true
			continue
		}
		if r.OK && r.Sum == history.Digest(e.SHA256) {
			matches[e.Name] = true
			if e.File.TXID() == end.TXID && e.File.Post == end.State && (atEnd == nil || atEnd.Kept) {
				atEnd = e
			}
		}
	}

	// K, from the chain end g: the chain when there is one, else the file
	// of T. With no file at T there is no proof: where in the WAL T is only
	// the staged file says.
	var g *capture.Entry
	switch {
	case last != nil:
		g = last
	case atEnd != nil:
		g = atEnd
	}
	var where history.Where
	if g != nil {
		ok, err := l.GoesOnFrom(g.File)
		if err != nil {
			return v, err
		}
		where.GoesOn = ok
	}
	where.AtEnd = l.State == end.State
	where.Empty = l.Empty
	k, err := history.Decide(where)
	if err != nil {
		return v, err
	}
	v.k = k
	v.next, err = history.Decide(history.Local{K: k, RestoreIfEmpty: restoreIfEmpty,
		PageSize: k == history.KEmpty && end.State.PageSize != uint32(l.PageSize)})
	if err != nil {
		return v, err
	}
	// The chain start O: g when the database goes on from it, the file of T
	// when the database is T.
	var start string
	switch k {
	case history.KGoOn:
		v.from, start = g.File, g.Name
	case history.KAtEnd:
		if atEnd != nil {
			start = atEnd.Name
		}
	}
	if atEnd != nil && start == atEnd.Name {
		f := atEnd.File
		v.counted = []capture.Counted{{TXID: f.TXID(), SHA256: atEnd.SHA256, Size: f.Size, Kept: atEnd.Kept}}
	}
	for _, e := range l.Entries {
		kind := history.StagedRest
		why := "not of this database"
		switch {
		case chain[e.Name]:
			kind, why = history.StagedChain, "after the end, and the database does not go on from it"
		case takeOver && !matches[e.Name] && e.Err == nil && e.File.Header.Replica == replica && e.File.TXID() > end.TXID:
			why = "staged before this disk took the replica over"
		case matches[e.Name]:
			kind = history.StagedNamed
		case unproven[e.Name]:
			kind = history.StagedUnproven
		case e.Err != nil:
			why = "damaged or not readable: " + e.Err.Error()
		case e.File.Header.Replica != replica:
			why = "of another replica"
		case e.File.TXID() > end.TXID:
			why = "after the end, and not on the chain from it"
		default:
			why = "not the object the replica names for its TXID"
		}
		fate, err := history.Decide(history.Staged{Kind: kind, Start: e.Name == start, K: k})
		if err != nil {
			return v, err
		}
		if fateHook != nil {
			fateHook(e.Name, fate)
		}
		switch fate {
		case history.FateAside:
			v.aside = append(v.aside, capture.Aside{Name: e.Name, Why: why})
		case history.FateDelete:
			v.drop = append(v.drop, e.Name)
		}
	}
	if v.next == history.NextFullCopy {
		switch {
		case g == nil:
			v.why = fmt.Errorf("no staged file leads from TXID %d of the replica to the database, and the database is not that state", end.TXID)
		case g.File.Header.FrameTo > 0 && g.File.Header.WALSalt != l.WALSalt:
			// While the staging folder is there, the driver checkpoints
			// in a process that does not replicate only to start the WAL
			// over past its _wal_limit.
			v.why = fmt.Errorf("the WAL started over since the staged file of TXID %d, and the database file is not that state: a checkpoint copied frames that were not staged, most likely of a program that did not call Start, such as a migration that wrote past its _wal_limit, or the database file was replaced", g.File.TXID())
		default:
			v.why = fmt.Errorf("the database does not go on from the staged file of TXID %d, and is not the state of TXID %d (the WAL started over, lost frames, or the database file was changed)", g.File.TXID(), end.TXID)
		}
	}
	return v, nil
}

// namedParallel is the most requests namedSums sends at once.
const namedParallel = 8

// namedSums is named for each of txids, namedParallel at a time, in their
// order: the proof of the staged files a start (decideStart) and
// RemoveLocal (restore.CheckLocal) compare. Only an error of ctx fails
// it: the error of one TXID is its result.
func namedSums(ctx context.Context, m history.Meta, named namedSum, txids []uint64) ([]restore.Named, error) {
	out := make([]restore.Named, len(txids))
	sem := make(chan struct{}, namedParallel)
	var wg sync.WaitGroup
	for j, txid := range txids {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			r := &out[j]
			r.Sum, r.OK, r.Err = named(ctx, m, txid)
		}()
	}
	wg.Wait()
	return out, ctx.Err()
}

// namedSum is the namedSum of the store of r.
func (r *replicator) namedSum(ctx context.Context, m history.Meta, txid uint64) (history.Digest, bool, error) {
	return storeNamedSum(r.client, r.path)(ctx, m, txid)
}

// storeNamedSum is the namedSum of the replica at path in the store of
// client.
func storeNamedSum(client storeAPI, path string) namedSum {
	return func(ctx context.Context, m history.Meta, txid uint64) (history.Digest, bool, error) {
		return namedSumOf(ctx, client, path, m, txid)
	}
}

func namedSumOf(ctx context.Context, client storeAPI, path string, m history.Meta, txid uint64) (history.Digest, bool, error) {
	if txid == 1 {
		for _, f := range m.Files() {
			if f.Level == history.Snapshot && f.Min == 1 && f.Max == 1 {
				return f.SHA256, true, nil
			}
		}
		return history.Digest{}, false, nil
	}
	for _, run := range m.Head.Runs {
		if !run.Has(txid) {
			continue
		}
		layout := history.Layout{Path: path, Replica: m.Head.Replica}
		info, err := client.Head(ctx, layout.Log(run.Lo+txid-run.TXID))
		if errors.Is(err, s3.ErrNotFound) {
			return history.Digest{}, false, nil
		} else if err != nil {
			return history.Digest{}, false, err
		}
		var d history.Digest
		if b, err := hex.DecodeString(info.Metadata[metaSHA256]); err != nil || len(b) != len(d) {
			return d, false, nil
		} else {
			copy(d[:], b)
		}
		return d, true, nil
	}
	return history.Digest{}, false, nil
}
