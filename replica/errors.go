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
	// ErrOtherWriter is under the error of Start and Restore when another
	// machine wrote the replica last. Stop that machine if it runs, then
	// run Restore with TakeOver. The error of Start is a *StartError, whose
	// Fenced says whether this machine changed the head, over an
	// *OtherWriterError.
	ErrOtherWriter = errors.New("replica: another machine writes this replica")
	// ErrNeedsRestore is under the error of Start when the database is
	// empty and the replica holds data. Run Restore, or Start with
	// RestoreIfEmpty.
	ErrNeedsRestore = errors.New("replica: the database is empty and the replica holds data")
	// ErrTakenOver is under the error of a replicator another machine
	// took the replica over from, by Restore with TakeOver or by
	// RestoreIfEmpty: it stops, and writes to the database in this process fail with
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
	// ErrNoConditionalWrites). Reads go on. Only a new process ends it.
	// The error is a *StoppedError, under which is why. With SyncCommit it
	// is also under the refusal of a write once db.Close or a failed Start
	// ended replication, until the next Start, under no *StoppedError.
	ErrStopped = errors.New("replica: writes to this database are stopped in this process")
	// ErrNoConditionalWrites is under the error of Start, and of a
	// replicator that stops, on a store that does not keep conditional
	// writes (If-None-Match, If-Match), which keep two machines from
	// writing over each other.
	ErrNoConditionalWrites = errors.New("replica: the store does not keep conditional writes")
	// ErrStaleReads is under the error of Start, and of a replicator that
	// stops, on a store whose conditional read (If-None-Match) gave an old
	// version of an object: a cache in front of it, or a store that does
	// not answer conditional reads. Such a store cannot keep a replica:
	// use the store without the cache.
	ErrStaleReads = errors.New("replica: a conditional read of the store gave an old version")
	// ErrNoBodyHash is under the error of Start, and of a replicator that
	// stops, on a store that took a body whose SHA-256 was wrong: it does
	// not check the bytes of a large upload. Such a store cannot keep a
	// replica.
	ErrNoBodyHash = errors.New("replica: the store does not check the SHA-256 of a body")
	// ErrBroken is under the error of Start, Restore, RestoreFile and
	// Verify when the log of the replica does not follow its head, and the
	// head read again is the same: something other than this driver
	// wrote or removed objects of the replica. They fail before they
	// write, but for a Start, or a Restore with TakeOver, that finds the
	// log broken just after it wrote the head: the Fenced of its
	// *StartError then says HeadWritten. Start, Restore, Verify, and
	// RestoreFile of the latest state or of a time read the log after the
	// head, and fail again. RestoreFile with AtTXID of a TXID up to where
	// the head ends does not read it: copy that state out with it, put it
	// in place as the database, and start a new replica from it at a new
	// path.
	ErrBroken = errors.New("replica: the replica is broken: its log does not follow its head")
	// ErrStagingFull is under Status.Err, and of EventStagingFull, while
	// staging is stopped at StagingLimit.
	ErrStagingFull = errors.New("replica: staging stopped at StagingLimit")
	// ErrNotReplicator is under the error of Start with SyncCommit when
	// another process of the machine replicates the database, and of Start
	// in another process while one replicates it with SyncCommit:
	// SyncCommit needs the one process that writes the database.
	ErrNotReplicator = errors.New("replica: another process of this machine replicates the database")
	// ErrOtherReplica is under the error of Start when another process of
	// the machine replicates the database to another replica.
	ErrOtherReplica = errors.New("replica: another process replicates the database to another replica")
)

// A ForkPoint is where the history of a machine that was taken over
// leaves the replica: the replica holds its states up to TXID, the
// machine alone holds what it wrote after. Restore it with AtTXID to find
// those writes (docs/backup/replication.md, "Bringing writes back").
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
	// Unknown says the database of this machine never held a state the
	// replica holds, as far as its disk shows (a new machine that took the
	// replica over and was taken over before its database held the
	// replica): there is no fork point to give, and TXID is 0.
	Unknown bool
}

// String says the fork point, and that the database of the machine may
// be before it: the fork point is where the history of the replica leaves
// the machine, not where its database is now (design 6.5).
func (f ForkPoint) String() string {
	var at string
	switch {
	case f.Unknown:
		at = "unknown: the database of this machine never held a state of the replica, as far as its disk shows"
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
	return ForkPoint{TXID: f.TXID, LowerBound: f.LowerBound, BeforeOldest: f.BeforeOldest, Oldest: f.Oldest, Unknown: f.Unknown}
}

// An OtherWriterError is the error of Start and Restore when another
// machine wrote the replica last. errors.Is(err, ErrOtherWriter) holds. It
// has no token: the way out is Restore with TakeOver.
type OtherWriterError struct {
	Path    string // the database
	URL     string // the replica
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
	s := fmt.Sprintf("%v: %s is written by %s pid %d, and ends at TXID %d (version %d of the head of replica %s). Stop that machine first if it runs. To take the replica over: stop this program, move %s and its -wal and -shm aside, and run replica.Restore with replica.TakeOver(). To keep this database instead, put its three files back after that Restore: the next Start uploads it as the newest state. When %s is empty, Start with replica.RestoreIfEmpty() also takes the replica over",
		ErrOtherWriter, e.URL, e.Host, e.PID, e.End.TXID, e.Version, e.Replica, e.Path, e.Path)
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

// A StartError is every error of Start, and of Restore with TakeOver.
// Fenced says whether the Start or the Restore changed the head of the
// replica, which stops the machine that wrote it before at its next write.
// errors.Is and errors.As find the error under it (Err), such as an
// *OtherWriterError.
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
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ow):
		e := &OtherWriterError{Path: path, URL: url, Replica: ow.Replica.String(), Version: ow.Version,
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
	case errors.Is(err, headcas.ErrNoHead):
		return fmt.Errorf("%w: %s", ErrNoReplica, url)
	case errors.Is(err, headcas.ErrNoConditionalWrites):
		return fmt.Errorf("%w: %s: %v", ErrNoConditionalWrites, url, err)
	case errors.Is(err, headcas.ErrBroken):
		return fmt.Errorf("%w: %s: %v", ErrBroken, url, err)
	case errors.Is(err, headcas.ErrStaleReads):
		return fmt.Errorf("%w: the store of %s cannot keep a replica, such as behind a cache: %v", ErrStaleReads, url, err)
	case errors.Is(err, headcas.ErrNoBodyHash):
		return fmt.Errorf("%w: the store of %s cannot keep a replica: %v", ErrNoBodyHash, url, err)
	case errors.Is(err, headcas.ErrSlowDown):
		return fmt.Errorf("replica: %s limits the rate of requests: start again later: %w", url, err)
	}
	return err
}

// needsRestore is ErrNeedsRestore for the empty database path over the
// replica at url, which holds data up to end.
func needsRestore(path, url string, end history.Point) error {
	return fmt.Errorf("%w: %s is empty, and %s holds data up to TXID %d (%s). Stop this program and run replica.Restore, or start with replica.RestoreIfEmpty()",
		ErrNeedsRestore, path, url, end.TXID, when(point(end).Time))
}

// localPoint is p, a point of the staged files, as a Point.
func localPoint(p capture.Point) Point {
	var t time.Time
	if p.Time != 0 {
		t = time.UnixMilli(p.Time)
	}
	return Point{TXID: p.TXID, Time: t}
}
