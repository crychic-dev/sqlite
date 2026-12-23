// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/restore"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// A RestoreOption picks the state Restore and RestoreFile bring back,
// gives the check of a restore what the program's indexes need, or lets
// Restore take the replica over. Without one, the latest state.
type RestoreOption func(*restoreOptions)

type restoreOptions struct {
	txid   uint64
	at     time.Time
	n      int // At and AtTXID given
	driver []any
	// takeOver lets Restore take the replica over (TakeOver).
	takeOver bool
	// schema gives the connection of integrity_check the functions and
	// collations of the program.
	schema func(*csqlite.Conn) error
	// placing, set by tests, runs as RestoreFile places the database: with
	// "restored" once the restore is done, and "linked" once the database
	// is at its name.
	placing func(step string)
}

// target is the state o picks.
func (o restoreOptions) target() restore.Target {
	switch {
	case o.txid > 0:
		return restore.AtTXID(o.txid)
	case !o.at.IsZero():
		return restore.At(o.at)
	}
	return restore.Latest()
}

// At picks the last state staged by the time t, by the clock of the
// machine that staged it. In the last 30 minutes that is any staged file
// (about one a second, each with the commits of its second, which are not
// told apart), in the last 24 hours the last of a minute, before that the
// last of an hour. The time is when a commit was staged, not when it was
// made: the state may lack the commits of the last second or so before t.
// The times never go back along the states (Point.Time), so the state is
// the last whose time is not after t, also when that clock went back.
// It is the last state the replica can restore when the restore runs,
// which files merged meanwhile can make an earlier one: the Point returned
// says which.
func At(t time.Time) RestoreOption {
	return func(o *restoreOptions) { o.at, o.n = t, o.n+1 }
}

// AtTXID picks the state Point.TXID txid. A TXID that merging left inside
// a file is refused, with the nearest TXID before it that restores.
// Snapshots and the fork points of ErrTakenOver always restore.
func AtTXID(txid uint64) RestoreOption {
	return func(o *restoreOptions) { o.txid, o.n = txid, o.n+1 }
}

// TakeOver lets Restore take the replica over from the machine that
// wrote it last. Stop that machine first if it runs. RestoreFile, Verify
// and RemoveLocal refuse it.
func TakeOver() RestoreOption {
	return func(o *restoreOptions) { o.takeOver = true }
}

// DriverOptions gives the check of the restored database the functions,
// collations and tokenizers among opts, the options the program opens the
// database with (sqlite.Open), which its indexes and search tables may need:
// an index on x COLLATE name, or on an expression that calls a function of
// the program, or an FTS5 table made with a tokenizer of the program.
// Without them, PRAGMA integrity_check fails on such an index or table.
// Those sqlite.Register gave are taken without it. The other options are
// not used.
func DriverOptions(opts ...sqlite.Option) RestoreOption {
	return func(o *restoreOptions) {
		for _, opt := range opts {
			o.driver = append(o.driver, opt)
		}
	}
}

func restoreOpts(opts []RestoreOption) (restoreOptions, error) {
	var o restoreOptions
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case o.n > 1:
		return o, errors.New("replica: restore at one TXID or one time: At and AtTXID are given more than one")
	case o.n == 1 && o.at.IsZero() && o.txid == 0:
		return o, errors.New("replica: At takes a time, and AtTXID a TXID above 0")
	}
	schema, err := replhook.SchemaFrom(o.driver)
	if err != nil {
		return o, fmt.Errorf("replica: DriverOptions: %w", err)
	}
	o.schema = schema
	return o, nil
}

// ErrNoReplica is the error of Restore, RestoreFile, Verify and
// RemoveLocal when there is no replica at the URL: no head. Restore, which
// lists the path, fails with ErrHeadMissing instead when objects of a
// replica are there.
var ErrNoReplica = errors.New("replica: there is no replica at the URL")

// restoreErr is err of package restore as an error of this package.
func restoreErr(err error) error {
	switch {
	case errors.Is(err, restore.ErrNoReplica):
		return fmt.Errorf("%w: %w", ErrNoReplica, err)
	case errors.Is(err, headcas.ErrBroken):
		return fmt.Errorf("%w: %w", ErrBroken, err)
	}
	return err
}

// RestoreFile rebuilds a state of the replica as the new database file
// name, to look at or to copy from: the latest, or the one opts pick, such
// as the state before a bad deploy. It writes nothing beside the file and
// never takes the replica over: to put the database back, use Restore. It reads the head of the replica and the
// files it names, never a listing. Every file is checked: its SHA-256, the
// replica it is of, and the state of the database before and after it,
// then PRAGMA integrity_check runs. The file is put in place only after
// every check passed. It never writes over a file, and leaves nothing
// beside it.
//
// To bring data back from a copy of an earlier state, write it to the
// database as new writes.
func RestoreFile(ctx context.Context, name string, store Store, opts ...RestoreOption) (Point, error) {
	o, err := restoreOpts(opts)
	if err != nil {
		return Point{}, err
	}
	if o.takeOver {
		return Point{}, errors.New("replica: RestoreFile never takes the replica over: TakeOver is for Restore")
	}
	if err := restoreTarget(name); err != nil {
		return Point{}, err
	}
	client, path, err := store.open()
	if err != nil {
		return Point{}, err
	}
	res, err := restore.Restore(ctx, restore.Config{Store: client, Path: path, Beside: name, Schema: o.schema}, o.target())
	if err != nil {
		return Point{}, restoreErr(err)
	}
	defer res.Remove()
	if err := placeRestored(name, res.Name, o); err != nil {
		return Point{}, err
	}
	return pointAt(res.Point.TXID, res.Point.Time), nil
}

// placeRestored puts the restored database file restored in place as
// name: a hard link, never over a file.
func placeRestored(name, restored string, o restoreOptions) error {
	if o.placing != nil {
		o.placing("restored")
	}
	// A WAL or a journal may have come while the restore ran, and may come
	// as the database is placed: SQLite would apply it to the database.
	if err := restoreTarget(name); err != nil {
		return err
	}
	if err := os.Link(restored, name); err != nil {
		return fmt.Errorf("replica: placing the restored database: %w", err)
	}
	if o.placing != nil {
		o.placing("linked")
	}
	if err := nothingAt(name+"-wal", name+"-journal"); err != nil {
		return unplace(name, restored, err)
	}
	return nil
}

// Verify restores the latest state of the replica into a temporary file,
// with every check RestoreFile makes, and removes it. Then it reads the
// head again and checks that each object it names and the restore did not
// read is in the store. On AWS S3 and R2, whose listings show each delete
// at once, that is one listing of the replica and a HEAD request for each
// object the listing did not give. Elsewhere it is a HEAD request for
// each object. It reads the replica only, and needs free space for one
// database in os.TempDir. A backup never restored is not known to be one:
// run it now and then. opts may hold DriverOptions. At and AtTXID are refused: Verify checks the
// latest state.
func Verify(ctx context.Context, store Store, opts ...RestoreOption) (Point, error) {
	o, err := restoreOpts(opts)
	if err != nil {
		return Point{}, err
	}
	if o.n > 0 {
		return Point{}, errors.New("replica: Verify checks the latest state: At and AtTXID are refused")
	}
	if o.takeOver {
		return Point{}, errors.New("replica: Verify never takes the replica over: TakeOver is for Restore")
	}
	client, path, err := store.open()
	if err != nil {
		return Point{}, err
	}
	dir, err := os.MkdirTemp("", "replica-verify-")
	if err != nil {
		return Point{}, err
	}
	defer os.RemoveAll(dir)
	v, err := restore.Verify(ctx, restore.Config{Store: client, Path: path, Beside: filepath.Join(dir, "verify.db"), Schema: o.schema, ListsDeletes: store.listsDeletes()})
	if err != nil {
		return Point{}, restoreErr(err)
	}
	return pointAt(v.Point.TXID, v.Point.Time), nil
}

// restoreTarget checks that nothing of a database is at name: the file,
// its WAL (which SQLite would apply to the restored file) and its journal.
// It lists all it finds.
func restoreTarget(name string) error {
	return nothingAt(name, name+"-wal", name+"-journal")
}

// unplace removes name, the restored database RestoreFile linked there,
// after err: a file came beside it. It removes name only while it is still
// the link to restored, the file of the restore.
func unplace(name, restored string, err error) error {
	placed, perr := os.Lstat(name)
	ours, oerr := os.Stat(restored)
	if perr != nil || oerr != nil || !os.SameFile(placed, ours) {
		return fmt.Errorf("replica: a WAL or a journal came beside %s as the restored database was placed, and %s is no longer that database: it is left as it is (%w)", name, name, err)
	}
	if rerr := os.Remove(name); rerr != nil {
		return fmt.Errorf("replica: a WAL or a journal came beside %s as the restored database was placed, and removing it failed: %w (%w)", name, rerr, err)
	}
	return fmt.Errorf("replica: a WAL or a journal came beside %s as the restored database was placed, and SQLite would apply it: the restored database is removed (%w)", name, err)
}

// nothingAt checks that no file is at any of names. It lists all it finds.
func nothingAt(names ...string) error {
	var there []string
	for _, n := range names {
		if _, err := os.Lstat(n); err == nil {
			there = append(there, n)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	switch len(there) {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("replica: %s is there: a restore does not write over it", there[0])
	}
	return fmt.Errorf("replica: %s and %s are there: a restore does not write over them",
		strings.Join(there[:len(there)-1], ", "), there[len(there)-1])
}

// Restore puts a state of the replica in place as the database name: the
// latest, or the one At or AtTXID picks. Stop the program first. Restore
// refuses a database, -wal or -journal already at name: move them aside,
// it never writes over a file. Every file is checked as RestoreFile
// checks it.
//
// The next Start goes on from the restored state. Restored to the latest
// state, the staging folder gets the file of its end, so that Start goes
// on from it also over commits made before it that are still in the WAL.
// When it is earlier than the latest (a roll back), Start uploads it as
// the newest state of the replica, after every state the replica holds.
// Before it writes to the store or puts the database in place, Restore
// moves aside what this disk staged for the database it replaces: it is
// never uploaded. Never copy staged files from another machine, and never
// move files from the aside folder back into the staging folder: they are
// kept for a person to read or delete. Restore fails with ErrNoReplica
// when the store holds no replica, and with ErrHeadMissing when the head
// is gone and objects of a replica are there.
//
// To put your own database back after Restore, put back all three of its
// files, or move the -wal and -shm at name aside first: SQLite applies a
// newer -wal to an older database, and the result is broken.
//
// When another machine wrote the replica last, or the replica holds
// uploads this disk does not have, Restore needs TakeOver, and without it
// fails with ErrOtherWriter, having written nothing. With TakeOver it
// takes the replica over in the store before it restores: the other
// machine stops the next time it writes. Every error of Restore with
// TakeOver is a *StartError, whose Fenced says whether it changed the
// head of the replica: an error after the takeover, such as a store down
// as Restore downloads the replica, says HeadWritten.
func Restore(ctx context.Context, name string, store Store, opts ...RestoreOption) (Point, error) {
	o, err := restoreOpts(opts)
	var state string // the database whose state file says Fenced, "" before it is known
	var out headcas.Outcome
	p, err := restoreInPlace(ctx, name, store, o, err, &state, &out)
	if err != nil && o.takeOver {
		return Point{}, startError(err, state, out)
	}
	return p, err
}

// restoreInPlace is Restore with the options o, or their error oerr. It
// sets state to the database once its name is resolved, and out with what
// it did to the head.
func restoreInPlace(ctx context.Context, name string, store Store, o restoreOptions, oerr error, state *string, out *headcas.Outcome) (Point, error) {
	if oerr != nil {
		return Point{}, oerr
	}
	if err := store.check(); err != nil {
		return Point{}, err
	}
	name, err := resolvedName(name)
	if err != nil {
		return Point{}, err
	}
	*state = name
	// No process replicates the database until the end.
	lk, err := capture.TryLockStaging(name)
	if errors.Is(err, capture.ErrStagedElsewhere) {
		return Point{}, fmt.Errorf("replica: a process replicates %s: stop it before Restore", name)
	} else if err != nil {
		return Point{}, err
	}
	defer lk.Unlock()
	if dir, ok, err := readIntent(name); err != nil {
		return Point{}, err
	} else if ok {
		return Point{}, fmt.Errorf("replica: a RemoveLocal of %s stopped half way, moving its files into %s: run replica.RemoveLocal again to end it, then Restore", name, dir)
	}
	if err := restoreTarget(name); err != nil {
		return Point{}, fmt.Errorf("%w. Stop the program, move %s with its -wal and -shm aside (do not delete them), and run Restore again", err, name)
	}
	client, path, err := store.open()
	if err != nil {
		return Point{}, err
	}
	if err := restoreHead(ctx, name, store.URL, client, path, o.takeOver, out); err != nil {
		return Point{}, err
	}
	res, err := restore.Restore(ctx, restore.Config{Store: client, Path: path, Beside: name, Schema: o.schema}, o.target())
	if err != nil {
		return Point{}, restoreErr(err)
	}
	defer res.Remove()
	if o.txid == 0 && o.at.IsZero() {
		if err := putChainStart(ctx, name, client, path, res); err != nil {
			return Point{}, fmt.Errorf("replica: putting the object of the end in the staging folder of %s: %w", name, err)
		}
	}
	if err := placeRestored(name, res.Name, o); err != nil {
		return Point{}, err
	}
	if err := capture.SyncDir(filepath.Dir(name)); err != nil {
		return Point{}, fmt.Errorf("replica: %s is in place, and syncing its folder failed: %w", name, err)
	}
	// The database of this disk holds that state from now on: the local
	// point of a fork, also before its next Start.
	if err := headcas.HeldAtFile(headState(name), store.URL, res.Meta.Head.Replica, res.Point.TXID); err != nil {
		return Point{}, fmt.Errorf("replica: %s is in place, and writing its state of the replica failed: %w", name, err)
	}
	return pointAt(res.Point.TXID, res.Point.Time), nil
}

// putChainStart puts the log object of the end of the replica, res.Meta,
// into the staging folder of the database name, which Restore restored
// to that end, unless a staged file of that TXID is there: the next Start
// goes on from it, also after a migration that ran before it and left its
// commits in the WAL. The object is read with the SHA-256 of its upload,
// and is put in only while the head read after it still names its key
// above the floor (a key at or below it may have been deleted and made
// again). An object gone or not named, or bytes that do not check, are
// not put: the next Start then finds no file at the end.
func putChainStart(ctx context.Context, name string, client storeAPI, path string, res *restore.Result) error {
	m := res.Meta
	end := m.Head.End
	if res.Point.TXID != end.TXID || end.TXID == 1 {
		return nil
	}
	replica := [16]byte(m.Head.Replica)
	entries, err := capture.StagedEntries(name)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Err == nil && e.File.Header.Replica == replica && e.File.Min() == end.TXID && e.File.TXID() == end.TXID {
			return nil
		}
	}
	var seq uint64
	for _, run := range m.Head.Runs {
		if run.Has(end.TXID) {
			seq = run.Lo + end.TXID - run.TXID
		}
	}
	if seq == 0 {
		return nil
	}
	layout := history.Layout{Path: path, Replica: m.Head.Replica}
	key := layout.Log(seq)
	info, err := client.Head(ctx, key)
	if errors.Is(err, s3.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	var sum [sha256.Size]byte
	if b, err := hex.DecodeString(info.Metadata[metaSHA256]); err != nil || len(b) != len(sum) {
		return nil
	} else {
		copy(sum[:], b)
	}
	body, err := client.Get(ctx, key, 0, -1)
	if errors.Is(err, s3.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	defer body.Close()
	want := capture.ChainStart{Replica: replica, TXID: end.TXID, Post: end.State, SHA256: sum}
	_, err = capture.PutChainStart(name, body, want, func() (bool, error) {
		raw, _, err := client.GetObject(ctx, layout.Head(), 64<<20)
		if err != nil {
			return false, err
		}
		h, err := history.DecodeHead(raw)
		if err != nil {
			return false, err
		}
		txid, ok := h.TXIDAt(seq)
		return h.Replica == m.Head.Replica && ok && txid == end.TXID && seq > h.Floor, nil
	})
	return err
}

// restoreHead is the part of Restore over the head of the replica at path
// (design 5.6, steps 2 to 4): it reads the head and its tail and goes on
// when this disk wrote them, or with takeOver, and fails with
// ErrOtherWriter otherwise, writing nothing. It then moves aside what the
// staging folder of the database name holds but the files of the states
// the replica names, up to its end, and the files of a new replica not
// made, and with takeOver takes the replica over as a Start does.
func restoreHead(ctx context.Context, name, url string, client storeAPI, path string, takeOver bool, out *headcas.Outcome) error {
	entries, err := capture.StagedEntries(name)
	if err != nil {
		return fmt.Errorf("replica: reading the staging folder of %s: %w", name, err)
	}
	made, err := newFiles(name)
	if err != nil {
		return fmt.Errorf("replica: reading the folder of the first file of a new replica of %s: %w", name, err)
	}
	moved := false
	local := headcas.Local{
		// No database is at name.
		Empty: true,
		// E (design 2): the bytes of each file of the staging folder that
		// checks, staged or kept.
		Held: func(replica history.ID, sum history.Digest) bool {
			return slices.ContainsFunc(entries, func(e capture.Entry) bool {
				return e.Err == nil && e.SHA256 == sum && e.File.Header.Replica == [16]byte(replica)
			})
		},
		Decide: func(ctx context.Context, m history.Meta, _ bool) (headcas.Mode, error) {
			// Once: a Decide after it, over an end the start moved on,
			// finds only files the replica names below that end.
			if !moved {
				moved = true
				var err error
				if entries, err = restoreAside(ctx, name, client, path, m, entries, made); err != nil {
					return 0, err
				}
			}
			return headcas.Resume, nil
		},
	}
	host, _ := os.Hostname()
	cfg := headcas.Config{
		Store: client, Path: path, URL: url, StateFile: headState(name),
		Process: processID, Host: host, PID: int64(os.Getpid()), Started: processStarted,
		// Restore removes nothing from the replica: the retention of
		// Start is enough for the checks of the versions it writes.
		Limits: headcas.Limits{Retention: 24 * time.Hour},
		Sleep:  headSleep,
	}
	opt := headcas.Options{TakeOver: takeOver, Restore: true, Outcome: out}
	_, err = headcas.Start(ctx, cfg, local, opt, func(context.Context, history.Layout) (history.Meta, error) {
		return history.Meta{}, errors.New("replica: Restore makes no replica")
	})
	return publicErr(err, name, url)
}

// restoreAside moves aside, before Restore writes to the store or puts a
// database in place (design 5.6, step 3), the files of the staging folder
// of the database name (entries) but those of a TXID up to the end of m
// whose bytes are the ones the replica names for it, and the files of a
// new replica in made. It gives the entries left. The files moved are not
// of the database Restore puts in place: never uploaded.
func restoreAside(ctx context.Context, name string, client storeAPI, path string, m history.Meta, entries []capture.Entry, made []string) ([]capture.Entry, error) {
	end := m.Head.End
	replica := [16]byte(m.Head.Replica)
	var compared []int
	for i, e := range entries {
		if e.Err == nil && e.File.Header.Replica == replica && e.File.TXID() <= end.TXID && e.File.Min() == e.File.TXID() {
			compared = append(compared, i)
		}
	}
	txids := make([]uint64, len(compared))
	for j, i := range compared {
		txids[j] = entries[i].File.TXID()
	}
	sums, err := namedSums(ctx, m, storeNamedSum(client, path), txids)
	if err != nil {
		return nil, err
	}
	named := map[string]bool{}
	for j, i := range compared {
		if r := sums[j]; r.Err != nil {
			// Nothing moved yet: Restore stops, and runs again.
			return nil, fmt.Errorf("replica: comparing the staged file %s with the replica: %w", entries[i].Name, r.Err)
		} else if r.OK && r.Sum == history.Digest(entries[i].SHA256) {
			named[entries[i].Name] = true
		}
	}
	var aside []capture.Aside
	var left []capture.Entry
	for _, e := range entries {
		in := history.Staged{Kind: history.StagedRest, K: history.KOther}
		if named[e.Name] {
			// The next start goes on from the database Restore puts in
			// place: a file the replica names stays, the one of the end
			// being where the chain starts.
			in = history.Staged{Kind: history.StagedNamed, Start: true, K: history.KAtEnd}
		}
		fate, err := history.Decide(in)
		if err != nil {
			return nil, err
		}
		switch fate {
		case history.FateAside:
			aside = append(aside, capture.Aside{Name: e.Name, Why: "staged for the database Restore replaced"})
		case history.FateKeep:
			left = append(left, e)
		default:
			return nil, fmt.Errorf("replica: Restore found %v for the staged file %s", fate, e.Name)
		}
	}
	now := time.Now()
	if _, err := capture.MoveAside(name, capture.StageDir(name), "restore", aside, now); err != nil {
		return nil, err
	}
	var news []capture.Aside
	for _, f := range made {
		news = append(news, capture.Aside{Name: f, Why: "the first file of a new replica not made"})
	}
	if _, err := capture.MoveAside(name, capture.NewDir(name), "restore", news, now); err != nil {
		return nil, err
	}
	return left, nil
}
