// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
)

var (
	// ErrOtherWriter is under the error of Start when another machine
	// writes the replica, or wrote it last, and this one is not told to
	// take it over (TakeOver, AlwaysTakeOver). The error of Start is a
	// *StartError, whose Fenced says whether this machine changed the head
	// (HeadNotWritten when it never sent a write of it), over an
	// *OtherWriterError, with the token.
	ErrOtherWriter = errors.New("replica: another machine writes this replica")
	// ErrTakenOver is under the error of a replicator another machine
	// took the replica over from, with a token or AlwaysTakeOver: it
	// stops, and writes to the database in this process fail with
	// ErrStopped. Reads go on. The error is a *TakenOverError, with the
	// fork point.
	ErrTakenOver = errors.New("replica: another machine took this replica over")
	// ErrHeadMissing is under the error of Start, and of a replicator
	// that stops, when the head of the replica (<path>/head) is gone from
	// a path that had a replica. The replica cannot be read or written
	// any more.
	ErrHeadMissing = errors.New("replica: the head of the replica is missing")
	// ErrStopped is under the error of each write to a database whose
	// replicator stopped in this process (ErrTakenOver, ErrHeadMissing,
	// ErrNoConditionalWrites), and of Sync. Reads go on. Only a new
	// process ends it. The error is a *StoppedError, under which is why.
	ErrStopped = errors.New("replica: writes to this database are stopped in this process")
	// ErrDiverged is under the error of Start when a machine takes the
	// replica over with a database that is not where the replica ends, nor
	// goes on from there, as an old disk image, or when another program
	// wrote to an empty database while Start restored the replica into it.
	// The error of Start is a *StartError, whose Fenced says whether this
	// machine changed the head, over a *DivergedError, with the token that
	// puts the database after the replica (AcceptLocal). On
	// the machine that writes the replica, such a database goes after the
	// end as a full copy instead.
	ErrDiverged = errors.New("replica: the database and the replica went apart")
	// ErrNoConditionalWrites is under the error of Start, and of a
	// replicator that stops, on a store that does not keep conditional
	// writes (If-None-Match, If-Match), which keep two machines from
	// writing over each other.
	ErrNoConditionalWrites = errors.New("replica: the store does not keep conditional writes")
	// ErrStagingFull is under Status.Err, and of EventStagingFull, while
	// staging is stopped at StagingLimit.
	ErrStagingFull = errors.New("replica: staging stopped at StagingLimit")
	// ErrNotReplicator is the error of Sync in a process that follows
	// another process of the machine, which uploads the writes of both:
	// call Sync in the process that replicates the database
	// (State.Replicator).
	ErrNotReplicator = errors.New("replica: another process of this machine replicates the database: call Sync in that process")
	// ErrOtherReplica is under the error of Start when another process of
	// the machine replicates the database to another replica.
	ErrOtherReplica = errors.New("replica: another process replicates the database to another replica")
)

// A ForkPoint is where the history of a machine that was taken over
// leaves the replica: the replica holds its states up to TXID, the
// machine alone holds what it wrote after. Restore it with AtTXID to find
// those writes (docs/replication.md, "Bringing writes back").
type ForkPoint struct {
	TXID uint64
	// LowerBound says the replica marks no place where this machine
	// stopped (a clone of a machine with its memory, which wrote under the
	// same epoch). TXID is the end of the last version of the head it
	// wrote: the replica holds it, and may hold some writes after.
	LowerBound bool
	// BeforeOldest says TXID, a lower bound, is before the oldest
	// snapshot the replica keeps, at Oldest: the fork may be before that
	// snapshot or after it, which cannot be told. TXID no longer restores:
	// Oldest does.
	BeforeOldest bool
	Oldest       uint64
}

// String says the fork point, and that the database of the machine may
// be before it: the fork point is where the history of the replica leaves
// the machine, not where its database is now (design 6.5).
func (f ForkPoint) String() string {
	var at string
	switch {
	case f.BeforeOldest:
		at = fmt.Sprintf("TXID %d or later, before the oldest snapshot of the replica, at TXID %d, or after it: which cannot be told", f.TXID, f.Oldest)
	case f.LowerBound:
		at = fmt.Sprintf("TXID %d or later", f.TXID)
	default:
		at = fmt.Sprintf("TXID %d", f.TXID)
	}
	return at + " (" + forkCaveat + ")"
}

// forkCaveat is what each fork point says of the local database.
const forkCaveat = "the database of this machine may be before it, after a power loss under synchronous=NORMAL, a failed sync or a database put in its place, and a diff of it against the replica may hold changes backward: do not write such a diff back as it is"

func forkPoint(f headcas.Fork) ForkPoint {
	return ForkPoint{TXID: f.TXID, LowerBound: f.LowerBound, BeforeOldest: f.BeforeOldest, Oldest: f.Oldest}
}

// An OtherWriterError is the error of Start when another machine writes
// the replica. errors.Is(err, ErrOtherWriter) holds.
type OtherWriterError struct {
	Path string // the database
	URL  string // the replica
	// Token takes over this version of the head: Start with
	// TakeOver(Token). It is void once the head is written again, such as
	// by the other machine while it runs.
	Token   string
	Replica string // the ID of the replica
	Version uint64 // of the head
	// Host and PID are the machine and the process that wrote the head
	// last, and End where the replica ends.
	Host string
	PID  int64
	End  Point
	// Fork, when this machine wrote the replica before, is where its
	// history leaves it. Nil otherwise.
	Fork *ForkPoint
	// unheld, when not 0, is the TXID of a write after the end of a head
	// this machine wrote whose bytes are on no file of its disk.
	unheld uint64
}

func (e *OtherWriterError) Error() string {
	s := fmt.Sprintf("%v: %s is written by %s pid %d, and ends at TXID %d (version %d of the head of replica %s). Stop that machine first if it runs; to take the replica over from it, start %s with replica.TakeOver(%q)",
		ErrOtherWriter, e.URL, e.Host, e.PID, e.End.TXID, e.Version, e.Replica, e.Path, e.Token)
	if e.unheld != 0 {
		s += fmt.Sprintf(". This machine wrote the head, but the write of TXID %d after it is on no file of its disk: another machine started from an image of this disk put it, or a takeover took in the last writes of the machine before, or the staging folder here was lost or damaged", e.unheld)
	}
	if e.Fork != nil {
		s += fmt.Sprintf(". This machine wrote the replica until %v", *e.Fork)
	}
	return s
}

func (e *OtherWriterError) Unwrap() error { return ErrOtherWriter }

// A TakenOverError says another machine took the replica over: this one
// stopped. errors.Is(err, ErrTakenOver) holds.
type TakenOverError struct {
	Path string // the database
	URL  string // the replica
	// Host and PID are the machine and the process that wrote the head,
	// and Epoch the epoch it writes in.
	Host  string
	PID   int64
	Epoch uint64
	// Fork is where the history of this machine leaves the replica.
	Fork ForkPoint
}

func (e *TakenOverError) Error() string {
	return fmt.Sprintf("%v: %s pid %d writes %s now. The replica holds the writes of %s up to %v, and what this machine wrote after it is only on its disk",
		ErrTakenOver, e.Host, e.PID, e.URL, e.Path, e.Fork)
}

func (e *TakenOverError) Unwrap() error { return ErrTakenOver }

// A HeadMissingError says the head of the replica is gone.
// errors.Is(err, ErrHeadMissing) holds.
type HeadMissingError struct {
	URL string // the replica
	// Replicas are the IDs of the replicas whose objects are at the path,
	// and Newest the time of the newest of those objects, as Start found
	// them. Empty for a replicator that stopped.
	Replicas []string
	Newest   time.Time
}

func (e *HeadMissingError) Error() string {
	switch {
	case len(e.Replicas) > 0:
		return fmt.Sprintf("%v: %s has no head, and holds objects of replica %s, the newest of %v. If another machine started a replica there at the same moment, start again; else start with a new path",
			ErrHeadMissing, e.URL, strings.Join(e.Replicas, ", "), e.Newest.UTC().Format(time.RFC3339))
	case e.Newest.IsZero() && e.Replicas == nil:
		return fmt.Sprintf("%v: %s has no head: the database of this machine is the latest state, start with a new path to make a new replica of it", ErrHeadMissing, e.URL)
	}
	return fmt.Sprintf("%v: %s", ErrHeadMissing, e.URL)
}

func (e *HeadMissingError) Unwrap() error { return ErrHeadMissing }

// A DivergedError is the error of Start when the database is not where
// the replica ends. errors.Is(err, ErrDiverged) holds.
type DivergedError struct {
	Path string // the database
	URL  string // the replica
	// Token puts the database, as it is, after the end of the replica:
	// Start with AcceptLocal(Token). The replica keeps every state up to
	// its end. Empty for an empty database, which Start restores from the
	// replica and never accepts, and when Written.
	Token string
	// Local is where the history of the database ends, as its staging
	// folder says (TXID 0 when it says nothing), and End where the
	// replica ends.
	Local Point
	End   Point
	// Written says another program wrote to the new database while the
	// replica was restored into it: nothing was copied over it.
	Written bool
}

func (e *DivergedError) Error() string {
	switch {
	case e.Written:
		return fmt.Sprintf("%v: another program wrote to %s while %s was restored into it: nothing was copied over it. Stop that program, and start again", ErrDiverged, e.Path, e.URL)
	case e.Token == "":
		return fmt.Sprintf("%v: %s is empty, and its staging folder %s-replica holds writes that do not go on from %s at TXID %d. To restore the replica into it, call replica.RemoveLocal, then start again",
			ErrDiverged, e.Path, e.Path, e.URL, e.End.TXID)
	}
	return fmt.Sprintf("%v: %s is at TXID %d (%s), and %s ends at TXID %d (%s), which the database does not go on from. After a power loss or a failed sync, a replica that ends at the later TXID holds writes the database lost: take it with replica.RemoveLocal, then start again. To keep the database as it is and put it after the replica, start with replica.AcceptLocal(%q)",
		ErrDiverged, e.Path, e.Local.TXID, when(e.Local.Time), e.URL, e.End.TXID, when(e.End.Time), e.Token)
}

func (e *DivergedError) Unwrap() error { return ErrDiverged }

// A CutError is why a full copy follows (EventFullCopy, and Status.Err
// until the next upload) when a failed sync of the WAL (linux, darwin) cut
// commits, as a power loss does with synchronous=NORMAL. Staged says
// whether the cut took commits the replicator had staged, those of TXID
// From to To: the replica holds them, and they restore by their TXIDs while
// Retention keeps them. Unstaged says whether it took commits not staged
// yet, which have no TXID and are in no replica. Each is MaybeLost when
// what the cut took cannot be told. The full copy puts the database as it
// is after them: replication and writes go on.
type CutError struct {
	Path, URL string
	Staged    Loss
	From, To  Point
	Unstaged  Loss
	// Replica is the ID of the replica the TXIDs are of, as in
	// EventNewReplica.
	Replica string
	// Generation is the numbering the TXIDs are of, counted within one
	// run of the process: 0 when the process starts, and one more each
	// time a staged file was found damaged before its upload, whose TXID
	// and those after it were then given out again to the states staged
	// since (EventFullCopy says each time). A TXID of another generation
	// names another state. Two reports of two runs may give the same
	// Generation for TXIDs that name different states.
	Generation int
}

// A Loss says whether a cut of the WAL took commits (CutError).
type Loss int

const (
	NotLost   Loss = iota // it took none
	Lost                  // it took some
	MaybeLost             // it may have: what it took cannot be told
)

func (e *CutError) Error() string {
	var took []string
	numbering := ""
	if e.Generation > 0 {
		numbering = fmt.Sprintf(" of numbering %d", e.Generation)
	}
	switch e.Staged {
	case Lost:
		took = append(took, fmt.Sprintf("cut the commits of TXID %d (%s) to %d (%s)%s, which the database lost: %s holds them, restorable by TXID",
			e.From.TXID, when(e.From.Time), e.To.TXID, when(e.To.Time), numbering, e.URL))
	case MaybeLost:
		took = append(took, fmt.Sprintf("may have cut the commits of TXID %d (%s) to %d (%s)%s: %s holds them, restorable by TXID",
			e.From.TXID, when(e.From.Time), e.To.TXID, when(e.To.Time), numbering, e.URL))
	}
	switch e.Unstaged {
	case Lost:
		took = append(took, "cut commits not staged yet, which the database lost and no replica holds")
	case MaybeLost:
		took = append(took, "may have cut commits not staged yet, which no replica holds")
	}
	return fmt.Sprintf("replica: a failed sync of the WAL of %s %s. A full copy of the database as it is follows", e.Path, strings.Join(took, ", and it "))
}

func when(t time.Time) string {
	if t.IsZero() {
		return "no time known"
	}
	return t.UTC().Format(time.RFC3339)
}

// A StartError is every error of Start. Fenced says whether the Start
// changed the head of the replica, which stops the machine that wrote it
// before at its next write. errors.Is and errors.As find the error under
// it (Err), such as an *OtherWriterError.
type StartError struct {
	Fenced Fenced
	Err    error
}

// Fenced says whether a Start changed the head of the replica (StartError).
type Fenced int

const (
	// HeadNotWritten: the Start changed no head, no write of the head
	// this machine sent is on its way, and the head it read is not the
	// one this machine last wrote.
	HeadNotWritten Fenced = iota + 1
	// HeadWritten: a write of the head of this machine landed, in this
	// Start or in one before it whose head this Start read. Another
	// machine that wrote the replica before stops at its next write
	// (ErrTakenOver).
	HeadWritten
	// HeadMaybeWritten: a write of the head of this machine may have
	// landed, or may still land, such as one that got no answer: the
	// machine that wrote the replica before may have stopped.
	HeadMaybeWritten
)

func (f Fenced) String() string {
	switch f {
	case HeadNotWritten:
		return "head not written"
	case HeadWritten:
		return "head written"
	case HeadMaybeWritten:
		return "head maybe written"
	}
	return fmt.Sprintf("Fenced(%d)", int(f))
}

func (e *StartError) Error() string {
	switch e.Fenced {
	case HeadWritten:
		return fmt.Sprintf("%v (this machine wrote the head of the replica: a machine that wrote it before stops its writes)", e.Err)
	case HeadMaybeWritten:
		return fmt.Sprintf("%v (this machine may already have changed the head of the replica, and the machine that wrote it before may have stopped its writes)", e.Err)
	}
	return e.Err.Error()
}

func (e *StartError) Unwrap() error { return e.Err }

// startError is err of a Start, which did o to the head of the database
// name ("" when not known), as a *StartError (design 6.6, table five).
func startError(err error, name string, o headcas.Outcome) error {
	path := ""
	if name != "" {
		path = headState(name)
	}
	f, ferr := headcas.Fenced(path, o)
	switch {
	case ferr != nil:
	case f == history.FencedNot:
		return &StartError{Fenced: HeadNotWritten, Err: err}
	case f == history.FencedWrote:
		return &StartError{Fenced: HeadWritten, Err: err}
	case f == history.FencedMaybe:
		return &StartError{Fenced: HeadMaybeWritten, Err: err}
	default:
		ferr = fmt.Errorf("replica: table five gave %v", f)
	}
	// A bug of table five: what the Start did is not known.
	return &StartError{Fenced: HeadMaybeWritten, Err: errors.Join(err, ferr)}
}

// A StoppedError is the error of a write to a database whose replicator
// stopped in this process, and of Sync. errors.Is(err, ErrStopped) holds,
// and so does errors.Is with why it stopped (Err), such as ErrTakenOver.
type StoppedError struct {
	Path string // the database
	Err  error  // why it stopped
}

func (e *StoppedError) Error() string {
	return fmt.Sprintf("%v (%s): %v", ErrStopped, e.Path, e.Err)
}

func (e *StoppedError) Is(target error) bool { return target == ErrStopped }
func (e *StoppedError) Unwrap() error        { return e.Err }

// An OtherReplicaError is the error of Start when another process of the
// machine replicates the database to another replica than Store.URL says.
// errors.Is(err, ErrOtherReplica) holds.
type OtherReplicaError struct {
	Path      string // the database
	PID       int    // the process that replicates it
	HolderURL string // the replica it replicates to
	URL       string // the replica of this process
}

func (e *OtherReplicaError) Error() string {
	return fmt.Sprintf("replica: %s is replicated by pid %d to %s, not %s", e.Path, e.PID, e.HolderURL, e.URL)
}

func (e *OtherReplicaError) Unwrap() error { return ErrOtherReplica }

// A CloseError is the error of db.Close when what was staged could not all
// be uploaded: it stays staged for the next Start.
type CloseError struct {
	Path    string // the database
	Pending int64  // the bytes staged and not uploaded
	Dir     string // where they stay
	Err     error  // why the upload failed
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("replica: %d bytes staged and not uploaded stay in %s for the next replica.Start: %v", e.Pending, e.Dir, e.Err)
}

func (e *CloseError) Unwrap() error { return e.Err }

// point is p as a Point of this package.
func point(p history.Point) Point { return pointAt(p.TXID, p.Time) }

// pointAt is the Point of txid, whose last commit was at ms, in
// milliseconds since the epoch (0 for not known).
func pointAt(txid uint64, ms int64) Point {
	var t time.Time
	if ms != 0 {
		t = time.UnixMilli(ms)
	}
	return Point{TXID: txid, Time: t}
}

// publicErr is err, an error of the head (package headcas), as the error
// of this package that says the same, for the database path and the
// replica url. Other errors are as they are.
func publicErr(err error, path, url string) error {
	var ow *headcas.OtherWriterError
	var to *headcas.TakenOverError
	var hm *headcas.HeadMissingError
	var dv *headcas.DivergedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ow):
		e := &OtherWriterError{Path: path, URL: url, Token: ow.Token, Replica: ow.Replica.String(), Version: ow.Version,
			Host: ow.Host, PID: ow.PID, End: point(ow.End), unheld: ow.Unheld}
		if ow.Fork != nil {
			f := forkPoint(*ow.Fork)
			e.Fork = &f
		}
		return e
	case errors.As(err, &to):
		return &TakenOverError{Path: path, URL: url, Host: to.Host, PID: to.PID, Epoch: to.Epoch, Fork: forkPoint(to.Fork)}
	case errors.Is(err, headcas.ErrTakenOver):
		return fmt.Errorf("%w: %s: %v", ErrTakenOver, url, err)
	case errors.As(err, &hm):
		return &HeadMissingError{URL: url, Replicas: hm.Replicas, Newest: hm.Newest}
	case errors.Is(err, headcas.ErrHeadMissing):
		return &HeadMissingError{URL: url}
	case errors.As(err, &dv):
		e := &DivergedError{Path: path, URL: url, Token: dv.Token, End: point(dv.End),
			Local: Point{TXID: dv.Local}}
		if dv.LocalTime != 0 {
			e.Local.Time = time.UnixMilli(dv.LocalTime)
		}
		return e
	case errors.Is(err, headcas.ErrAcceptEmpty):
		return fmt.Errorf("replica: AcceptLocal with the empty database %s: an empty database is restored from the replica, start without it", path)
	case errors.Is(err, headcas.ErrNoConditionalWrites):
		return fmt.Errorf("%w: %s: %v", ErrNoConditionalWrites, url, err)
	case errors.Is(err, headcas.ErrBroken):
		return fmt.Errorf("replica: %s: %v", url, err)
	case errors.Is(err, headcas.ErrStaleReads), errors.Is(err, headcas.ErrNoBodyHash):
		return fmt.Errorf("replica: the store of %s cannot keep a replica: %v", url, err)
	case errors.Is(err, headcas.ErrSlowDown):
		return fmt.Errorf("replica: %s limits the rate of requests: start again later: %w", url, err)
	}
	return err
}

// localPoint is p, a point of the staged files, as a Point.
func localPoint(p capture.Point) Point {
	var t time.Time
	if p.Time != 0 {
		t = time.UnixMilli(p.Time)
	}
	return Point{TXID: p.TXID, Time: t}
}
