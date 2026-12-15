// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package headcas writes the head of a replica, the one object that is
// written over, and decides at start whether this machine may write it.
//
// Every write of the head is a compare and swap: If-None-Match to make
// it, If-Match with the ETag of the version it follows to write over it
// (R1). Before a write goes out, the state file in the staging folder
// records the version it writes over and the bytes of every write sent
// over that version, and is synced. Each write carries a new random
// attempt ID, so no two writes are the same bytes. A write with no answer
// of 200 is settled by reading the head (R5): bytes equal to a write of
// this process confirm that write, the ETag of the version written over
// means nothing landed, anything else means another writer.
//
// Start reads the head and decides: a restart of this disk (the head is
// the version the state file recorded, or one of the writes it recorded),
// a take over by a token or AlwaysTakeOver, or ErrOtherWriter. It then
// checks the local database reaches the end of the head (ErrDiverged
// otherwise, unless a token accepts it), probes the store, and writes a
// version with a new epoch. With no head at the path, it makes a new
// replica, or sends again the write that makes one it recorded.
//
// Nothing here uploads data or reads the database: the caller gives what
// the start needs to know of the database (Local) and a function that
// uploads the first snapshot (Create).
package headcas

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Store is what the head needs of the store. *s3.Client has these
// methods, and so has the store in memory of the tests.
type Store interface {
	PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (etag string, err error)
	GetObject(ctx context.Context, key string, limit int64) (body []byte, etag string, err error)
	Head(ctx context.Context, key string) (s3.Info, error)
	List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error]
	Delete(ctx context.Context, key string) error
	GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) (body []byte, newETag string, modified bool, err error)
	PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error)
	CreateMultipartUpload(ctx context.Context, key string, opt s3.PutOptions) (string, error)
	UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (string, error)
	CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []s3.Part, ifNoneMatch bool) (string, error)
	AbortMultipartUpload(ctx context.Context, key, uploadID string) error
	GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error)
}

// Config is what a writer of the head is.
type Config struct {
	Store Store
	// Path is where the replica is in the bucket, with no slash at either
	// end.
	Path string
	// URL is the replica URL, with no secret: the state file records it,
	// to tell a replica at another URL from this one.
	URL string
	// StateFile is the state file in the staging folder.
	StateFile string
	// Process is the random ID of the process, and Host, PID and Started
	// (Unix milliseconds) say which it is: they go in each version.
	Process history.ID
	Host    string
	PID     int64
	Started int64
	// Limits are how long the checks of each version keep files, and
	// Wall the wall clock they judge by (nil is the machine's). What the
	// writer knows of its epoch is not here: the Committer keeps what its
	// epoch took off the lists, and each Change gives the rest.
	Limits Limits
	Wall   func() time.Time
	// Now is the clock of Hmin, Sleep waits. Nil is the machine's.
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error

	// Hooks of the tests: before the write of a head goes out, after the
	// state file recorded it, and before the snapshot of a new replica is
	// uploaded. An error stops there, as a crash would.
	beforeSend   func(raw []byte) error
	beforeCreate func() error
}

// Limits are the times of history.Rules.
type Limits struct {
	// L0Keep and L1Keep: 0 is the 30 minutes and 24 hours of the design.
	L0Keep, L1Keep time.Duration
	// Retention must be given.
	Retention time.Duration
}

func (c *Config) defaults() error {
	if c.Limits.Retention <= 0 {
		return errors.New("headcas: no retention")
	}
	if c.Limits.L0Keep == 0 {
		c.Limits.L0Keep = 30 * time.Minute
	}
	if c.Limits.L1Keep == 0 {
		c.Limits.L1Keep = 24 * time.Hour
	}
	if c.Wall == nil {
		c.Wall = time.Now
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Sleep == nil {
		c.Sleep = sleep
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-t.C:
		return nil
	}
}

// newID is a random ID from crypto/rand, which a clone of a machine with
// its memory does not share.
func newID() history.ID {
	var id history.ID
	rand.Read(id[:])
	return id
}

// headLimit is the largest head read, manifestLimit the largest manifest.
const (
	headLimit     = 64 << 20
	manifestLimit = 1 << 30
)

var (
	// ErrOtherWriter: the head was written by a writer this disk is not,
	// and no token or AlwaysTakeOver let this one take over. Nothing was
	// written to the bucket.
	ErrOtherWriter = errors.New("headcas: another writer writes this replica")
	// ErrDiverged: the local database does not reach the end of the
	// replica, and no token accepted it. Nothing was written to the
	// bucket.
	ErrDiverged = errors.New("headcas: the database and the replica went different ways")
	// ErrAcceptEmpty: AcceptLocal with an empty database. An empty database
	// is restored from the replica, never put after it as its latest
	// state.
	ErrAcceptEmpty = errors.New("headcas: AcceptLocal with an empty database: an empty database is restored from the replica, start without the token to restore it")
	// ErrHeadMissing: the head is gone from a path that had a replica.
	ErrHeadMissing = errors.New("headcas: the head of the replica is missing")
	// ErrTakenOver: another writer wrote the head over a version this
	// writer confirmed or read. The writer stops.
	ErrTakenOver = errors.New("headcas: another writer took the replica over")
	// ErrNoConditionalWrites: the store does not keep conditional writes,
	// found by the probe or by two 412 answers to a write over the ETag
	// the head still has. The writer stops.
	ErrNoConditionalWrites = errors.New("headcas: the store does not keep conditional writes")
	// ErrStaleReads: the probe read an object with If-None-Match of the
	// ETag it had before a write, and the store did not give the object
	// written: a cache in front of it, or a store that does not answer
	// conditional reads. A check of the head would read an old one.
	ErrStaleReads = errors.New("headcas: a conditional read of the store gave an old version")
	// ErrNoBodyHash: the probe sent a body signed with a wrong SHA-256 and
	// the store took it, or did not refuse it for its hash: it does not
	// check the bytes of a large upload against their SHA-256.
	ErrNoBodyHash = errors.New("headcas: the store does not check the SHA-256 of a body")
	// ErrSlowDown: the probe got 429 at a step four times in a row. The
	// store limits the rate, which passes: start again later.
	ErrSlowDown = errors.New("headcas: the store is limiting the rate of requests")
	// ErrBroken: the tail of the head does not follow it, and the head
	// read again is the same: the replica is broken. Nothing was written
	// to the bucket.
	ErrBroken = errors.New("headcas: the replica is broken: its log does not follow its head")
	// ErrNotConfirmed: the write is not confirmed. It did not land, or
	// the head could not be read to tell. Write again, over the same base:
	// a write that landed after all is then confirmed by its bytes.
	ErrNotConfirmed = errors.New("headcas: the write of the head is not confirmed")
	// ErrCheck: the version fails the checks against the one before, a bug
	// of the writer. Nothing was sent.
	ErrCheck = errors.New("headcas: the version fails its checks")
)

// errNoETag: an answer about the head that should carry its ETag has none.
// Every write of the head goes over the ETag of its base, so a base with
// no ETag is never taken.
var errNoETag = errors.New("headcas: no ETag in the answer about the head")

// OtherWriterError is ErrOtherWriter with what it knows of the writer of
// the head.
type OtherWriterError struct {
	// Token takes over this version of the head (Options.TakeOver).
	Token   string
	Replica history.ID
	Version uint64
	Host    string
	PID     int64
	// End is where the data of the replica ends: the last data object of
	// the tail of the head, or else the end of the head.
	End history.Point
	// Unheld, when not 0, is the TXID of a data object after the end of a
	// head this disk wrote whose bytes are on no file of this disk (table
	// two, row 7, on this disk's head).
	Unheld uint64
	// Fork is where this disk's history leaves the replica, when this
	// disk wrote the replica before. Nil otherwise.
	Fork *Fork
}

func (e *OtherWriterError) Error() string {
	s := fmt.Sprintf("%v: version %d of replica %v, written by %s pid %d, ends at TXID %d; to take it over, start with the token %s",
		ErrOtherWriter, e.Version, e.Replica, e.Host, e.PID, e.End.TXID, e.Token)
	if e.Unheld != 0 {
		s += fmt.Sprintf("; this machine wrote the head, but the write of TXID %d after it is on no file of its disk: another machine started from an image of this disk put it, or a takeover took in the last writes of the writer before, or the staging folder here was lost or damaged", e.Unheld)
	}
	if e.Fork != nil {
		s += "; this machine wrote it until " + e.Fork.String()
	}
	return s
}

func (e *OtherWriterError) Unwrap() error { return ErrOtherWriter }

// DivergedError is ErrDiverged with where each side is.
type DivergedError struct {
	// Token accepts the local database as it is (Options.AcceptLocal).
	// An empty database has none: it is restored, never accepted.
	Token      string
	Local      uint64 // the last TXID of the local database
	LocalTime  int64
	LocalState lsr.State
	End        history.Point // of the replica
}

func (e *DivergedError) Error() string {
	if e.Token == "" {
		return fmt.Sprintf("%v: the database is empty and its staged files do not follow the replica at TXID %d; an empty database is restored from the replica: remove the database with its staging folder and start again to restore it",
			ErrDiverged, e.End.TXID)
	}
	return fmt.Sprintf("%v: the database is at TXID %d (time %d), the replica at TXID %d (time %d); to put the database after the replica, start with the token %s",
		ErrDiverged, e.Local, e.LocalTime, e.End.TXID, e.End.Time, e.Token)
}

func (e *DivergedError) Unwrap() error { return ErrDiverged }

// HeadMissingError is ErrHeadMissing at start, with what the path holds.
type HeadMissingError struct {
	// Replicas are the replica IDs of the objects under the path, and
	// Newest the time of the newest of them.
	Replicas []string
	Newest   time.Time
}

func (e *HeadMissingError) Error() string {
	if len(e.Replicas) == 0 {
		return fmt.Sprintf("%v: this machine wrote a replica at this path, and the path is empty", ErrHeadMissing)
	}
	return fmt.Sprintf("%v: the path holds objects of replica %s, the newest of %v", ErrHeadMissing, strings.Join(e.Replicas, ", "), e.Newest)
}

func (e *HeadMissingError) Unwrap() error { return ErrHeadMissing }

// TakenOverError is ErrTakenOver with the new writer and the fork.
type TakenOverError struct {
	Host  string
	PID   int64
	Epoch uint64
	Fork  Fork
}

func (e *TakenOverError) Error() string {
	return fmt.Sprintf("%v: %s pid %d writes it in epoch %d; this machine wrote it until %v", ErrTakenOver, e.Host, e.PID, e.Epoch, e.Fork)
}

func (e *TakenOverError) Unwrap() error { return ErrTakenOver }

// Fork is where the history of a writer leaves the replica: the replica
// has its states up to TXID, the writer alone those after.
type Fork struct {
	TXID uint64
	// LowerBound: the replica marks no place where the writer's history
	// leaves it at or before TXID, the end of the last version the writer
	// confirmed. A twin of the same epoch, cloned with its memory, may
	// have written the versions after it: in the replica, and the fork
	// may be later.
	LowerBound bool
	// BeforeOldest: the lower bound TXID is before the oldest snapshot of
	// the replica, at Oldest. The fork may be before that snapshot or
	// after it: which cannot be told.
	BeforeOldest bool
	Oldest       uint64
}

func (f Fork) String() string {
	switch {
	case f.BeforeOldest:
		return fmt.Sprintf("TXID %d or later, before the oldest snapshot, at %d, or after it: which cannot be told", f.TXID, f.Oldest)
	case f.LowerBound:
		return fmt.Sprintf("TXID %d or later", f.TXID)
	}
	return fmt.Sprintf("TXID %d", f.TXID)
}

// ForkOf is the fork of a writer of epoch, read from the head h of a
// writer after it (history.Decide, table four). end is the end of the last
// version the writer confirmed, and sent are the versions it sent after
// that one whose outcome it does not know.
//
// The local point L is end, or the end of a version of sent at which the
// start mark that ended epoch is: each level 0 file a version of the
// writer names past end, the writer uploaded to a key of its epoch with
// If-None-Match, so a version of epoch that ends there names the writer's
// own files, whoever wrote it, and the replica holds them. The mark is at
// the end of the last version of epoch: it is the fork when it is not after
// L. Anywhere else it can be at the end of a twin, cloned with its memory,
// that went its own way after L, and so can a head of epoch, with no mark
// yet: the fork is L, as a lower bound. When L is before the oldest
// snapshot, the fork may be before it or after it.
func ForkOf(h history.Head, epoch, end uint64, sent []history.Head) (Fork, error) {
	var oldest uint64
	for _, m := range h.Marks {
		if m.Snapshot {
			oldest = m.TXID
			break
		}
	}
	local, at := end, uint64(0)
	in := history.ForkIn{Local: true, Mark: history.ForkMarkNone}
	for _, m := range h.Marks {
		if s := m.Start; s == (history.Span{}) || epoch < s.From || epoch >= s.To {
			continue
		}
		if m.TXID > local && slices.ContainsFunc(sent, func(v history.Head) bool {
			return v.Epoch == epoch && v.End.TXID == m.TXID && v.End.State == m.State
		}) {
			local = m.TXID
		}
		at, in.Mark = m.TXID, history.ForkMarkAfter
		if m.TXID <= local {
			in.Mark = history.ForkMarkAtOrBefore
		}
		break
	}
	in.NotBeforeOldest = local >= oldest
	kind, err := history.Decide(in)
	if err != nil {
		return Fork{}, err
	}
	switch kind {
	case history.ForkExact:
		return Fork{TXID: at}, nil
	case history.ForkLowerBound:
		return Fork{TXID: local, LowerBound: true}, nil
	case history.ForkUnknownBeforeOld:
		return Fork{TXID: local, LowerBound: true, BeforeOldest: true, Oldest: oldest}, nil
	}
	return Fork{}, fmt.Errorf("headcas: the fork of a writer with a local point is %v", kind)
}

// Fork is the fork of this disk, from what its state file says, read
// from the head h of a writer after it, of the replica of s.
func (s State) Fork(h history.Head) (Fork, error) {
	var sent []history.Head
	for _, raw := range s.Attempts {
		// A write recorded that does not decode proves nothing: without
		// it the fork is at worst a lower bound.
		if v, err := history.DecodeHead(raw); err == nil {
			sent = append(sent, v)
		}
	}
	return ForkOf(h, s.Epoch, s.End, sent)
}

// TakeOverToken is the token that takes over the version h of the head:
// its replica, version and lineage.
func TakeOverToken(h history.Head) string {
	return fmt.Sprintf("takeover.%v.%016x.%v", h.Replica, h.Version, h.Writer.Lineage)
}

// AcceptToken is the token that accepts a local database in state s
// after the version h of the head.
func AcceptToken(h history.Head, s lsr.State) string {
	return fmt.Sprintf("accept.%v.%016x.%v.%08x.%08x", h.Replica, h.Version, s.Sum, s.Pages, s.PageSize)
}
