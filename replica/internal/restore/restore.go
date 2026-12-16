// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package restore reads a replica of the new layout back into a database
// file: the latest state, the state of a TXID, or the last state staged by
// a time (design 6.10). It also checks that every object the head names is
// there (Verify) and tells whether a local database is the latest state of
// the replica, for RemoveLocal (design 6.11).
//
// A restore reads the head and the manifest it names, and, for the latest
// state, a time or a TXID after the end of the head, the tail: the log
// objects after the end, up to the first 404 (design 5.11). It plans from
// those alone with the planner of package history, and reads no other
// object than those the plan takes: no LIST. It downloads the data objects
// of the log first, then reads the head: its floor must be below every log
// key read, the 404 that ended the tail too, else it begins again from
// that head. Then it downloads the files of the plan but the snapshot,
// streams the snapshot into a temporary file beside the database it is
// for and applies the rest one after the other. Each file is checked
// against its key, the manifest and the state it applies to, and the
// state after it is computed from the pages and held to the one its
// trailer and the metadata say. The result is checked with PRAGMA
// integrity_check before it is given. A named object that is gone (404)
// means the history moved on meanwhile: the restore throws its work away
// and begins again from the head, a few times.
package restore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Store is what a restore needs of the store. *s3.Client has these
// methods, and so has the store in memory of the tests.
type Store interface {
	GetObject(ctx context.Context, key string, limit int64) (body []byte, etag string, err error)
	Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error)
	Head(ctx context.Context, key string) (s3.Info, error)
	// GetRange reads the tail of the head: each log object by its ends.
	GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error)
	// List is for Verify, which lists the files of the replica once.
	List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error]
}

// Config is where a restore reads and writes.
type Config struct {
	Store Store
	// Path is where the replica is in the bucket, with no slash at either
	// end.
	Path string
	// Beside is the database file the restore is for. The restored file
	// and the files downloaded go beside it, named after it, so that the
	// caller can link or rename the result in place on the same file
	// system.
	Beside string
	// Schema gives the connection of integrity_check the functions and
	// collations of the program, which its indexes may need. Nil gives
	// none. The check itself is never relaxed.
	Schema func(*csqlite.Conn) error
	// ListsDeletes says the store documents that a listing no longer shows
	// a key once its DELETE returned, as S3 and R2 do. Verify takes an
	// object a listing gives as there only then: otherwise it asks for each
	// with HEAD.
	ListsDeletes bool

	// noCheck leaves integrity_check out, for the tests whose pages are
	// not a database of SQLite.
	noCheck bool
	// onAttempt, when set, is called as each attempt begins, from 1.
	onAttempt func(n int)
}

// Target is the state a restore brings back.
type Target struct {
	txid uint64
	at   time.Time
}

// Latest is the end of the head.
func Latest() Target { return Target{} }

// AtTXID is the state of TXID txid, above 0.
func AtTXID(txid uint64) Target { return Target{txid: txid} }

// At is the last state staged by the time t, by the clock of the writer
// that staged it.
func At(t time.Time) Target { return Target{at: t} }

// latest says t is the end of the head.
func (t Target) latest() bool { return t.txid == 0 && t.at.IsZero() }

func (t Target) String() string {
	switch {
	case t.txid > 0:
		return fmt.Sprintf("TXID %d", t.txid)
	case !t.at.IsZero():
		return "the time " + t.at.UTC().Format(time.RFC3339Nano)
	}
	return "the latest state"
}

var (
	// ErrNoReplica: there is no head at the path.
	ErrNoReplica = errors.New("restore: there is no replica at the path")
	// ErrBadFile: an object the head names is not what the head and the
	// manifest say it is, or does not apply to the state before it.
	ErrBadFile = errors.New("restore: an object of the replica is not what its head says")
	// ErrIntegrity: every file checked out, and the database they make
	// fails PRAGMA integrity_check.
	ErrIntegrity = errors.New("restore: the restored database fails integrity_check")
	// ErrMissing: Verify found an object the head names gone.
	ErrMissing = errors.New("restore: an object the head names is not in the store")
)

// Point is a state the restore reached: its TXID, the state, and the time
// of the last file applied. It has no sequence number: a restore reaches
// TXIDs before the floor of the head too, through merged files, and those
// have none in the head.
type Point struct {
	TXID  uint64
	State lsr.State
	Time  int64
}

// At says p is the point a of the history.
func (p Point) At(a history.Point) bool {
	return p.TXID == a.TXID && p.State == a.State && p.Time == a.Time
}

// Result is a restored database: a file beside Config.Beside, synced and
// closed, that the caller links or renames into place, or removes.
type Result struct {
	// Name is the file.
	Name string
	// Point is the TXID it is the state of, the state, and the time of
	// the last file applied.
	Point Point
	// Meta is the version of the head it was restored from, with the tail
	// the restore read taken in.
	Meta history.Meta
	// read is the keys of the data files the restore read.
	read map[string]bool
}

// Remove removes the file of r.
func (r *Result) Remove() error {
	if err := os.Remove(r.Name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
