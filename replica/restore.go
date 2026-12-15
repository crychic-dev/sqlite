// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/restore"
)

// A RestoreOption picks the state RestoreFile brings back, or gives the
// check of a restore what the program's indexes need. Without one, the
// latest state.
type RestoreOption func(*restoreOptions)

type restoreOptions struct {
	txid   uint64
	at     time.Time
	n      int // At and AtTXID given
	driver []any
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

// DriverOptions gives the check of the restored database the functions and
// collations among opts, the options the program opens the database with
// (sqlite.Open), which its indexes may need: an index on x COLLATE name, or
// on an expression that calls a function of the program. Without them,
// PRAGMA integrity_check fails on such an index. Those sqlite.Register
// gave are taken without it. The other options are not used.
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

// ErrNoReplica is the error of RestoreFile, Verify and RemoveLocal when
// there is no replica at the URL: no head.
var ErrNoReplica = errors.New("replica: there is no replica at the URL")

// restoreErr is err of package restore as an error of this package.
func restoreErr(err error) error {
	if errors.Is(err, restore.ErrNoReplica) {
		return fmt.Errorf("%w: %w", ErrNoReplica, err)
	}
	return err
}

// RestoreFile rebuilds a state of the replica as the new database file
// name, to look at or to copy: the latest, or the one opts pick, such as
// the state before a bad deploy. It reads the head of the replica and the
// files it names, never a listing. Every file is checked: its SHA-256, the
// replica it is of, and the state of the database before and after it,
// then PRAGMA integrity_check runs. The file is put in place only after
// every check passed. It never writes over a file, and leaves nothing
// beside it.
//
// A copy of an earlier state is not the replica's state: Start that takes
// the replica over with it fails with ErrDiverged, and AcceptLocal would
// put it after the latest state as a new one. To bring data back from it, write it to the
// database as new writes.
func RestoreFile(ctx context.Context, name string, store Store, opts ...RestoreOption) (Point, error) {
	o, err := restoreOpts(opts)
	if err != nil {
		return Point{}, err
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
	if o.placing != nil {
		o.placing("restored")
	}
	// A WAL or a journal may have come while the restore ran, and may come
	// as the database is placed: SQLite would apply it to the database.
	if err := restoreTarget(name); err != nil {
		return Point{}, err
	}
	if err := os.Link(res.Name, name); err != nil {
		return Point{}, fmt.Errorf("replica: placing the restored database: %w", err)
	}
	if o.placing != nil {
		o.placing("linked")
	}
	if err := nothingAt(name+"-wal", name+"-journal"); err != nil {
		return Point{}, unplace(name, res.Name, err)
	}
	return pointAt(res.Point.TXID, res.Point.Time), nil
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
