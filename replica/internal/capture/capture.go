// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package capture copies each change of a database in WAL mode into files
// of the replica's format (.lsr, package lsr) in a local staging folder,
// from which the replicator uploads them, and runs the database's
// checkpoints, so that no frame is checkpointed before it is copied. It
// keeps the state of the database as it stages (lsr.State: the hash of
// each page, their sum, the page count and the page size), and each file
// says the state it applies to and the state it leaves.
//
// Every Interval the capturer opens a read transaction and reads the
// WAL header SQLite sees in it: the generation of the WAL (its salts), its
// last committed frame (mxFrame) and a count of the commits made (iChange,
// one more for each commit of any process, kept when the WAL starts over).
// It reads the frames after the last one it staged up to that frame,
// checks each as SQLite's recovery does, and stages the pages as one file
// of the next TXID, synced before it counts. A frame after mxFrame, of a
// transaction that has not committed, is never read.
//
// It keeps that read transaction open until the next one has staged the WAL
// to its end (keep): while it is open, no checkpoint of any process copies a
// frame past it into the database, nor starts the WAL over, so no commit
// leaves the WAL before it is staged, whatever another process does.
//
// The count of commits checks that: the commit frames read must be exactly
// the commits made since the last read, also across a new generation of the
// WAL. When they are not, the capturer stages a full copy of the database as
// the next TXID instead. The count alone cannot tell: SQLite sets it back to
// 0 when it rebuilds the index of the WAL, as after a process was killed
// while it wrote the header of the index, and it wraps around at 2^32.
//
// Connections of the driver to the database have no automatic checkpoints
// and cannot run a checkpoint (replhook.AttachOpen). The capturer checkpoints
// once the WAL holds CheckpointFrames frames, holding the driver's write
// lock of the file: it reads the WAL to its end, stages it and checkpoints,
// so that no frame of this process is checkpointed before it is staged.
// That lock keeps out the writers of this process only: the read
// transaction the WAL was read in stays open while the checkpoint runs on
// another connection, and SQLite copies no frame after a reader's, so a
// commit of another process in between stays in the WAL, and is staged
// next. Once it copied the WAL whole, the capturer keeps a new read, which
// then reads the database alone and keeps no writer from starting the WAL
// over. A writer of the driver does it as it gives the lock back
// (committed), as SQLite's automatic checkpoints run after a commit, so the
// WAL stays short.
// While readers keep the WAL from starting over, the writers do it once
// each CheckpointFrames frames, not at each commit: each time is a staged
// file, a sync of its folder and a checkpoint that copies a few frames.
// A step does it too when it finds the WAL that long and no writer holds the
// lock: it never waits for the lock, so that a long write transaction holds
// staging off no longer than its own commit. Once the WAL is past
// the _wal_limit of the writer, also when that is fewer frames, the writer
// does it and that checkpoint waits for the readers, so that the WAL starts
// over though reads overlap (checkpointAt).
//
// Open attaches the database as the driver may have it open already: under
// the driver's write lock, every commit of this process is before the
// attach or after it, and the capturer pins the database as it is then
// with a read transaction. It reads the database pinned and its state, and
// tells Options.Start what it found (Local): the staged files, whether the
// database holds nothing, and whether it goes on from the last staged file,
// whose header says where in the WAL staging stopped. Start says how to go
// on (Plan), as the replicator decides it with the replica. The commits
// after the attach are in the WAL after the pinned state: no one
// checkpoints but the capturer, which waits for the start to end, and a
// statement that started before the attach, which the count of commits
// finds (a full copy follows then).
package capture

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	// The driver fills in replhook.
	_ "github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// Options are the options of Open.
type Options struct {
	// Interval is the time between two reads of the WAL. Default 1s.
	Interval time.Duration
	// CheckpointFrames is how many frames the WAL grows by before the
	// capturer checkpoints it. Default 4000 (about 16 MB of 4 KiB pages): at 1000, as
	// SQLite's automatic checkpoints, a write costs about a tenth more.
	CheckpointFrames uint32
	// Limit is the most bytes of staged files not uploaded yet (see Count):
	// past it, staging stops until they are uploaded, and a full copy of
	// the database follows them. Checkpoints go on, so the WAL stays
	// bounded. The last full copy, which staging goes on from, does not
	// count, and the step that passes the limit stages no more after that
	// one read of the WAL. 0 is no limit.
	Limit int64
	// MergeKeep is the most bytes of staged files counted that stay on the
	// disk for the merges to read once a confirmed head names them (Named):
	// the newest. Default 64 MiB.
	MergeKeep int64
	// OnError, if set, gets the errors of the reads made in the background,
	// and an error under ErrFullCopy for each full copy staged because the
	// WAL could not be followed. Open, Close and the goroutine of the
	// background steps call it with no lock of the capturer held. It should
	// return soon, as a log does, and must not call Close, which waits for
	// that goroutine, nor wait for a write to the database: the caller of
	// Close may hold the write lock.
	OnError func(error)
	// Start is called once Open has attached the database and pinned it,
	// with what Open found. An error stops Open. The Plan says how Open goes
	// on. Nil stages for no replica (standalone), as the tests of the
	// capturer alone do.
	Start func(Local) (Plan, error)
	// Hold keeps the staging folder locked after Close, until Unlock, so
	// that the caller can upload what Close staged, and call Count, before
	// another process stages the database.
	Hold bool
	// Locked, when not nil, is the lock of the staging of the database,
	// taken by the caller, which Open uses instead of taking it: the
	// capturer lets it go as it would its own, also when Open fails.
	Locked *StagingLock
	// OnMoved, if set, gets each move of files of the staging folder into a
	// folder aside, once it is durable. It is called as OnError is.
	OnMoved func(Moved)
	// Now is the clock of the times written in the staged files: when each
	// was staged. A snapshot has the time of its last TXID. Nil is the
	// machine's.
	Now func() time.Time
	// Gate, when not nil, is the gate the driver asks before a call that
	// committed to the database returns (replhook.AttachGated), from the
	// moment Open attached it.
	Gate *replhook.Gate
}

// A Mark is the TXID of the last file staged and the numbering it is of
// (Numbering), as one value.
type Mark struct {
	TXID      uint64
	Numbering int
}

// A Point is a TXID, the state of the database there, and when it was
// staged.
type Point struct {
	TXID  uint64
	State lsr.State
	// Time is when the file of TXID was staged, the time in its header
	// (Unix milliseconds).
	Time int64
}

// Local is what Open finds once it attached and pinned the database, for
// Options.Start.
type Local struct {
	// Entries are the files of the staging folder, each read whole, in
	// TXID order: staged and kept files of any replica, and those whose name
	// or bytes do not read as one (Entry.Err).
	Entries []Entry
	// Staged are the staged files of Entries that check, kept files left
	// out, in TXID order, of any replica.
	Staged []StagedFile
	// Empty says the database is new: a page or none, nothing in
	// sqlite_schema and a schema cookie of 0 (no change of the schema ever
	// came), read with the WAL. user_version, application_id and the frames
	// that wrote them do not count: a Fill brings its own.
	Empty bool
	// PageSize is the page size of the database, and State its state as it
	// is pinned, with the WAL.
	PageSize int
	State    lsr.State
	// WALSalt is the salt of the WAL as it is pinned, which changes each
	// time the WAL starts over: a staged file of another salt was staged
	// from a WAL before (lsr.Header.WALSalt).
	WALSalt [8]byte
	// GoesOn says the database is where the last staged file ends, from
	// its file and the frames of the WAL up to where that file stopped
	// (Plan.GoOn stages the frames after).
	GoesOn bool
	// GoesOnFrom says whether the database, as it is pinned, goes on from
	// the staged file f: its file and the frames of the WAL up to where f
	// stopped are the state f leaves (Plan.From).
	GoesOnFrom func(f StagedFile) (bool, error)
	// Snapshot drops every staged file and stages the database, as it is
	// pinned, as TXID 1 of replica: a full file from the empty database.
	// Plan.FromSnapshot goes on from it.
	Snapshot func(replica [16]byte) (StagedFile, error)
	// MoveAside moves the files of the staging folder named in files into
	// a folder aside now, durable before it returns, and tells of the move
	// (Options.OnMoved): a takeover moves the staged files that are not of
	// the database it takes before it writes the head (design 5.3, S6).
	// The files moved are no longer entries of the start. Moved says what
	// moved, also when it fails half way.
	MoveAside func(files []Aside) (Moved, error)
	// New is the file of TXID 1 of a new replica that a start left in
	// NewDir, read whole and checked, when its head was made and it did not
	// take its name in the staging folder: the name it takes there is in
	// File.Name. Plan.New says what becomes of it.
	New *Entry
}

// What becomes of Local.New and the other files of NewDir (Plan.New).
type NewFate int

const (
	// NewAside moves them into a folder aside, never removed.
	NewAside NewFate = iota
	// NewStage puts Local.New into the staging folder, never over a file,
	// and the other files aside.
	NewStage
	// NewDrop removes Local.New, whose bytes the staging folder holds at
	// its name, and moves the other files aside.
	NewDrop
)

// How a Plan goes on.
type How int

const (
	// GoOn goes on from the staged file Plan.From, of Plan.Replica, which
	// the database goes on from (Local.GoesOnFrom): it stages the frames of
	// the WAL after it.
	GoOn How = iota + 1
	// At goes on from Plan.At, where the database is (or is but for page
	// 1, with Plan.Page1, as after a Fill), else Open fails with ErrNotAt.
	// A file of no page, or of page 1, is staged as At.TXID+1, which says
	// where in the WAL staging goes on.
	At
	// Full stages the database as a full file after Plan.At: a database
	// that nothing proves goes on from the end of the replica.
	Full
	// Fill copies the database Plan.Fill, in rollback journal mode, into
	// the database (SQLite's backup, one transaction), under the driver's
	// write lock, once it finds the database still empty (else
	// ErrNotEmpty). The page sizes must be the same. Fill is the state
	// Plan.At, whose page 1 is Plan.Page1. Before the copy, Open writes a
	// mark with that state and Page1 (WriteFill), which the caller drops
	// once Open returned: after a crash, the next Open finds it
	// (it then stages a full copy). It then goes on as At does, but for a
	// database another process committed to once the copy committed: it
	// stages a full copy of it (errCommittedAfterFill).
	Fill
	// FromSnapshot goes on from the snapshot Local.Snapshot staged.
	FromSnapshot
)

// A Plan says how Open goes on.
type Plan struct {
	How How
	// Replica is the replica the files staged from now on are of.
	Replica [16]byte
	At      Point
	Fill    string
	Page1   []byte
	// Uploaded is the last TXID uploaded, which the head the start
	// confirmed names (Named).
	Uploaded uint64
	// Why is the reason of a Full plan, reported as a FullCopyError, nil for
	// none (a local database accepted is no loss of the WAL).
	Why error
	// Since is the time of the end of the replica (Unix milliseconds): no
	// file staged from now on has an earlier time, also when this
	// machine's clock is behind the one that staged the end.
	Since int64
	// From is the staged file GoOn goes on from, by its path.
	From string
	// Aside are the files of the staging folder Open moves into a folder
	// aside before it goes on, Drop those it removes, by base name. Nothing
	// else in the folder is moved or removed. Aside are never uploaded nor
	// removed: Options.OnMoved gets where they went.
	Aside []Aside
	Drop  []string
	// Counted are the staged files the replica holds that this run counts
	// from the start, in TXID order: the chain start, when it is the end of
	// the replica, or the first file of a new replica.
	Counted []Counted
	// New says what becomes of Local.New and the other files of NewDir,
	// NewWhy why they go aside.
	New    NewFate
	NewWhy string
}

// ErrNotEmpty is the error of Open when the database is no longer empty
// as it copies Plan.Fill into it.
var ErrNotEmpty = errors.New("capture: the database is not empty")

// ErrChanged is the error of Open when the end of the WAL is no longer the
// one the start pinned as it copies Plan.Fill into the database: a commit
// came since (one that leaves the database empty too, such as PRAGMA
// user_version), or a checkpoint started the WAL over. The copy would
// write over what came.
var ErrChanged = errors.New("capture: the database changed since the start read it")

// PageSizeError is the error of Open when Plan.Fill has pages of another
// size than the database, which is empty: a database in WAL mode cannot
// change its page size. It is only returned once the database was found
// empty under the write lock, so it holds nothing.
type PageSizeError struct {
	Fill, Database int
}

func (e *PageSizeError) Error() string {
	return fmt.Sprintf("capture: the database to copy in has pages of %d bytes and the database %d", e.Fill, e.Database)
}

// ErrNotAt is the error of Open when the database is not at Plan.At.
var ErrNotAt = errors.New("capture: the database is not at the state given")

// errCommittedAfterFill is the reason of the full copy of a fill another
// process committed after.
var errCommittedAfterFill = errors.New("another process committed to the database once the restore was copied in")

// ErrFullCopy is under the error reported for a full copy of the database
// staged because the WAL went on in a way the capturer could not follow, or
// the database is not where the staged files end.
var ErrFullCopy = errors.New("capture: staged a full copy of the database")

// A FullCopyError is the error reported for a full copy, under
// ErrFullCopy: the TXID and the time of the copy, and why it was staged.
// Cut, when not nil, is the commits a failed sync of the WAL cut that were
// staged, and Why then is nil when the cut is all there is to say.
type FullCopyError struct {
	TXID uint64
	Time time.Time
	Why  error
	Cut  *CutError
}

func (e *FullCopyError) Error() string {
	switch {
	case e.Cut == nil:
		return fmt.Sprintf("%v (TXID %d): %v", ErrFullCopy, e.TXID, e.Why)
	case e.Why == nil:
		return fmt.Sprintf("%v (TXID %d): %v", ErrFullCopy, e.TXID, e.Cut)
	}
	return fmt.Sprintf("%v (TXID %d): %v, and %v", ErrFullCopy, e.TXID, e.Why, e.Cut)
}

func (e *FullCopyError) Unwrap() []error {
	errs := []error{ErrFullCopy}
	if e.Why != nil {
		errs = append(errs, e.Why)
	}
	if e.Cut != nil {
		errs = append(errs, e.Cut)
	}
	return errs
}

// A CutError is why a full copy follows when a failed sync of the WAL cut
// commits (internal/vfs cuts the WAL at the first byte written since its
// last good sync, which synchronous=NORMAL allows). Staged says whether the
// cut took commits that were staged, those of TXID From to To, which the
// staged files hold, and Unstaged whether it took commits not staged yet,
// which have no TXID and are in no staged file. Each is LossMaybe where
// what the cut took cannot be told. The full copy goes after them, as the
// database is.
type CutError struct {
	Staged   Loss
	From, To Point
	Unstaged Loss
	// Replica is the replica the TXIDs are of, and Generation the
	// numbering: the times Damaged gave the TXIDs after a damaged file out
	// again in this run of the process before the cut (Capturer.numbering).
	Replica    [16]byte
	Generation int
}

// A Loss says whether a cut of the WAL took commits.
type Loss int

const (
	LossNone  Loss = iota // it took none
	LossCut               // it took some
	LossMaybe             // it may have: what it took cannot be told
)

func (e *CutError) Error() string {
	var took []string
	switch e.Staged {
	case LossCut:
		took = append(took, fmt.Sprintf("cut the commits of TXID %d to %d, which were staged", e.From.TXID, e.To.TXID))
	case LossMaybe:
		took = append(took, fmt.Sprintf("may have cut the commits of TXID %d to %d, which were staged", e.From.TXID, e.To.TXID))
	}
	switch e.Unstaged {
	case LossCut:
		took = append(took, "cut commits not staged yet")
	case LossMaybe:
		took = append(took, "may have cut commits not staged yet")
	}
	return "a failed sync of the WAL " + strings.Join(took, ", and ") + ": the database lost what was cut"
}

// ErrStagingFull is under the error reported when staging stops at
// Options.Limit, and the error of Sync while it is stopped.
var ErrStagingFull = errors.New("capture: the staged files not uploaded reached the limit")

// closeWait is how long Close waits for the driver's write lock to
// checkpoint. Tests shorten it.
var closeWait = 5 * time.Second

// stepWait is the longest a writer whose WAL is long waits for a step to
// end, holding the driver's write lock (committed). A step stages a file and
// syncs it, tens of milliseconds on a slow disk.
const stepWait = 100 * time.Millisecond

// A Capturer stages the changes of one database file.
type Capturer struct {
	opt  Options
	path string // the database, as SQLite names it
	dir  string // the staging folder of its level 0 files
	mode os.FileMode
	// conn is the connection the WAL is read with. hold is another, which
	// keeps the last read transaction that staged the WAL to its end open
	// until the next one did (holding, keep): while one is open, no
	// checkpoint of any process starts the WAL over or copies a frame past
	// the end it read, so a frame not staged yet stays in the WAL. The two
	// change places each time.
	conn, hold *csqlite.Conn
	holding    bool
	// started says the start went through: from then on a read that staged
	// the WAL to its end is kept.
	started bool
	// ckpt runs the checkpoints.
	ckpt   *csqlite.Conn
	detach func()
	unlock func()   // of lockStaging
	wal    *os.File // the WAL, once it exists

	ctx    context.Context // done once Close starts
	cancel context.CancelFunc
	done   chan struct{} // closed when the loop has stopped

	// mu: one step at a time. Whoever holds it never waits for the driver's
	// write lock: a writer that holds that lock may wait for mu
	// (committed). Take the write lock first, then mu.
	mu lock
	// long says a full copy, or the start, holds mu: a writer does not
	// wait for it. gaveUp says a writer waited stepWait in vain: the others
	// do not wait until a step ends.
	long, gaveUp atomic.Bool
	// pinned says the read transaction of the start is open on conn:
	// beginRead and endRead leave it as it is.
	pinned bool
	// What is staged: the database file and frames 1 to pos of the WAL
	// generation gen, after change commits.
	gen    [8]byte
	pos    uint32
	cksum  [2]uint32 // of frame pos, when pos > 0
	change uint32
	// lost, when not nil, says why the WAL can no longer be followed: the
	// next step stages a full copy.
	lost error
	// cutCheck says a failed sync stopped the WAL: until the cuts of the WAL
	// are checked and the WAL opens again, nothing is staged, checkpointed
	// or marked (checkCuts). cuts are those taken and not checked yet.
	// cutLost, when not nil, is the commits the cuts took, staged or not:
	// the next full copy names them.
	// A report of cuts is of one numbering: Damaged tells the one it holds
	// with its full copy, before the TXIDs are given out again.
	cutCheck bool
	cuts     []vfs.WALCut
	cutLost  *CutError
	// checkedSeq is the Seq of the last cut checked, and lossSeq of the
	// last one that took commits, staged or not, with lossReport the
	// commits the cuts took up to it (CutSince).
	// cutTook says the cut checkCut checked last took commits.
	checkedSeq, lossSeq uint64
	lossReport          *CutError
	cutTook             bool
	// numbering is the times Damaged gave the TXIDs after a damaged file
	// out again (CutError.Generation).
	numbering int
	// numberingNow is numbering, for Numbering.
	numberingNow atomic.Int64
	// lastMark is the TXID of the last file staged and its numbering, for
	// Last, and renumbering says Damaged runs.
	lastMark    atomic.Pointer[Mark]
	renumbering atomic.Bool
	// ends is where each TXID staged from the WAL generation endsGen
	// ends in it, in order, so that a cut tells which commits it took. A
	// generation holds at most a few thousand commits unless a read keeps
	// it from starting over, and then the WAL grows by a page or more for
	// each of these few bytes.
	ends    []walEnd
	endsGen [8]byte

	pageSize int
	// replica is the replica of the files staged (Plan.Replica).
	replica [16]byte
	txid    uint64     // of the last staged file
	time    int64      // in the header of the last staged file, when it was staged
	since   int64      // Plan.Since: no file is staged with an earlier time
	state   lsr.State  // of the database it leaves
	sums    []lsr.Hash // the hash of each page there, of pgno-1, 0 for the lock page
	hasher  *lsr.Hasher
	// entries are the files of the staging folder as Open found them.
	entries []Entry
	// newEntry is Local.New.
	newEntry *Entry
	// resuming is what Open found of the last staged file, for GoOn.
	resuming *resumption
	// pinned1 is the database as the start read it pinned.
	pinned1 pinnedDB
	// s1 is the WAL header the read the start pinned reads (s1Err when it
	// could not be read): a fill copies only while the WAL still ends
	// there.
	s1         csqlite.WALHeader
	s1Err      error
	frame      []byte
	commitPage []byte // the page of the last commit frame scanned (capture)
	fullCopies int
	closed     bool
	// full says staging stopped at the limit: lost says so, and the full
	// copy waits until nothing staged is pending. stopped is lost then, nil
	// else, read without mu (Stopped).
	full    bool
	stopped atomic.Pointer[error]
	// failing is the error of the last step in the background, nil once one
	// went through (Failing).
	failing atomic.Pointer[error]

	snapMu lock          // one snapshot at a time
	snap   *csqlite.Conn // the connection snapshots read with, under mu
	// later holds the errors of the checkpoints run for a writer of the
	// driver (committed), which the next step of run reports.
	later []error
	// walSkip is the frames of the WAL below which no checkpoint waits for
	// readers again, after one that they held off (checkpointAt).
	walSkip atomic.Int64
	// ckptAt is the frames the WAL held at the last PASSIVE checkpoint
	// that ran (passive). Both are 0 once the WAL has started over, which
	// ckptSalt, the salt of the WAL the last writer left, tells (due). All
	// three are written holding the driver's write lock of the file.
	ckptAt, ckptSalt atomic.Uint32
	// frameLen is the bytes of a frame of the WAL, 0 until Open has read
	// the page size: a writer may commit before.
	frameLen atomic.Int64

	// walTries counts the checkpoints that waited for readers at the limit
	// of a writer, and walRestarts those that started the WAL over.
	walTries, walRestarts atomic.Int64

	durable atomic.Uint64 // the last TXID whose name is synced
	staged  chan struct{} // gets a value when durable moves

	sizeMu  sync.Mutex
	acked   uint64       // the last TXID uploaded
	pending []stagedSize // the files staged after acked, in TXID order
	// pendingBytes is the size of pending, written with sizeMu held and
	// read without it (Pending): a writer holds sizeMu as it commits, and
	// sqlite.Stats waits for no writer. oldest is the time of the first of
	// pending, in Unix milliseconds, 0 for none (Lag).
	pendingBytes atomic.Int64
	oldest       atomic.Int64

	// The maintenance of the staging folder (maintain), under keptMu:
	// inRun are the staged files this run counted, in TXID order, each
	// under the name it has now. named is the last TXID a confirmed head
	// names, and merged the last one the merged files it names hold. taken
	// are the staged files whose kept name another file took, told once,
	// and tells what maintain tells OnError once keptMu is let go.
	keptMu        sync.Mutex
	inRun         []Counted
	named, merged uint64
	taken         map[string]bool
	tells         []error
	// unsynced says maintain removed a file since Passing last synced the
	// folder.
	unsynced bool
}

// Open starts staging the changes of the database name, which the driver
// may have open already (replhook.AttachOpen): it fails when a statement of
// this process wrote to it before. The database is put in WAL mode. Open
// stages a copy of the whole database first, unless the staged files end
// where the database is, or Options.Start says otherwise. ctx bounds the
// wait for the driver's write lock.
func Open(ctx context.Context, name string, opt Options) (*Capturer, error) {
	if opt.Interval <= 0 {
		opt.Interval = time.Second
	}
	if opt.CheckpointFrames == 0 {
		opt.CheckpointFrames = 4000
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	conn, err := openConn(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenURI|csqlite.OpenNoMutex)
	if err != nil {
		if opt.Locked != nil {
			opt.Locked.Unlock()
		}
		return nil, err
	}
	c := &Capturer{opt: opt, conn: conn, hasher: lsr.NewHasher(), mu: newLock(), snapMu: newLock(), done: make(chan struct{}), staged: make(chan struct{}, 1), taken: map[string]bool{}}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	// A write of the driver after Attach waits for the capturer to be open.
	c.mu.Lock()
	err = c.open(ctx)
	later := c.later
	c.later = nil
	// A writer that gets mu next finds the capturer closed, not c.conn
	// closing (release).
	c.closed = err != nil
	c.mu.Unlock()
	if err != nil {
		c.release(false)
		return nil, errors.Join(append([]error{err}, later...)...)
	}
	for _, e := range later {
		c.report(e)
	}
	go c.run()
	return c, nil
}

func (c *Capturer) open(ctx context.Context) error {
	if c.path = c.conn.Filename("main"); c.path == "" {
		return errors.New("capture: a memory or temporary database cannot be replicated")
	}
	// One process stages the database: the others are refused before they
	// touch its staging.
	var err error
	if c.opt.Locked != nil {
		c.unlock = c.opt.Locked.Unlock
	} else if c.unlock, _, err = lockStaging(c.path); err != nil {
		return err
	}
	// The capturer never waits for a lock: what is busy is tried again at
	// the next step. Nor does SQLite checkpoint for it, after a Fill.
	if err := c.conn.BusyTimeout(0); err != nil {
		return err
	}
	if err := c.conn.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
		return err
	}
	if c.ckpt, err = openSide(c.path); err != nil {
		return err
	}
	if c.hold, err = openSide(c.path); err != nil {
		return err
	}
	if mode, err := pragma(c.conn, "journal_mode=WAL"); err != nil {
		return fmt.Errorf("capture: putting the database in WAL mode: %w", err)
	} else if mode != "wal" {
		return fmt.Errorf("capture: the database is in journal mode %s, not WAL", mode)
	}
	ps, err := pragma(c.conn, "page_size")
	if err != nil {
		return err
	}
	if _, err := fmt.Sscan(ps, &c.pageSize); err != nil {
		return err
	}
	c.frame = make([]byte, frameSize(c.pageSize))
	c.frameLen.Store(frameSize(c.pageSize))
	c.commitPage = make([]byte, c.pageSize)
	st, err := os.Stat(c.path)
	if err != nil {
		return err
	}
	c.mode = st.Mode().Perm()
	c.dir = StageDir(c.path)
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	// A file staged by a process killed before it synced the folder has a
	// name that a power loss may still take, and the folders may be new.
	// The start may upload what is staged (an empty database fills after
	// it): the names are synced first.
	if err := syncUp(c.path); err != nil {
		return err
	}
	// A snapshot left by an earlier process is not uploaded: after a
	// restart its TXIDs may name other states.
	if err := os.RemoveAll(SnapshotDir(c.path)); err != nil {
		return err
	}
	// The first file of a new replica an earlier start did not put in
	// place is read, for the start to decide on (Local.New).
	if err := c.readNew(); err != nil {
		return err
	}
	// A writer of the driver does not wait for the start (committed).
	defer c.goLong()()
	c.detach, err = replhook.AttachGated(ctx, c.path, c.committed, c.pinStart, c.opt.Gate)
	if err != nil {
		return err
	}
	c.s1, c.s1Err = c.conn.WALHeader()
	local, err := c.local()
	if err != nil {
		return err
	}
	start := c.opt.Start
	if start == nil {
		start = standalone
	}
	plan, err := start(local)
	if err == nil {
		err = c.start(ctx, plan)
	}
	// The read of the start, which staged the database to its end, is kept.
	c.started = err == nil
	c.unpin()
	if err != nil {
		return err
	}
	c.setDurable(c.txid)
	c.publish()
	return c.countPending(plan.Uploaded)
}

// publish makes the TXID of the last file staged and its numbering what
// Last gives. c.mu is held, or Open runs.
func (c *Capturer) publish() {
	c.lastMark.Store(&Mark{TXID: c.txid, Numbering: c.numbering})
}

// Last is the TXID of the last file staged and the numbering it is of, as
// the last step, Damaged or Open left them, ok false before Open staged
// and while Damaged gives TXIDs out again. It takes no lock: a call that
// commits reads it as it begins.
func (c *Capturer) Last() (m Mark, ok bool) {
	if c.renumbering.Load() {
		return Mark{}, false
	}
	p := c.lastMark.Load()
	if p == nil {
		return Mark{}, false
	}
	return *p, true
}

// local is what the start found, for Options.Start, read in the read
// transaction the start pinned. It reads every file of the staging folder
// whole, and changes none: what happens to each is the start's to decide.
func (c *Capturer) local() (Local, error) {
	l := Local{PageSize: c.pageSize}
	var err error
	if l.Entries, err = entries(c.dir); err != nil {
		return l, err
	}
	c.entries = l.Entries
	l.New = c.newEntry
	for _, e := range l.Entries {
		if e.Err == nil && !e.Kept {
			l.Staged = append(l.Staged, e.File)
		}
	}
	if l.Empty, err = c.empty(); err != nil {
		return l, err
	}
	all, err := c.readAll()
	if err != nil {
		return l, err
	}
	l.State = all.state
	l.WALSalt = all.wal.Salt
	c.pinned1 = all
	l.GoesOnFrom = c.goesOnFrom
	// A full copy owed when the process before ended is not written down:
	// the WAL it lost, or the frames it checkpointed unstaged, leave a
	// database the last staged file does not go on to (goesOnFrom).
	if n := len(l.Staged); n > 0 {
		if l.GoesOn, err = c.goesOnFrom(l.Staged[n-1]); err != nil {
			return l, err
		}
	}
	l.Snapshot = c.snapshotFirst
	l.MoveAside = c.moveAsideNow
	return l, nil
}

// moveAsideNow is Local.MoveAside.
func (c *Capturer) moveAsideNow(files []Aside) (Moved, error) {
	m, err := moveAside(c.path, c.dir, "start", files, c.opt.Now())
	gone := func(e Entry) bool {
		return slices.ContainsFunc(m.Files, func(a Aside) bool { return a.Name == e.Name })
	}
	c.entries = slices.DeleteFunc(slices.Clone(c.entries), gone)
	if err != nil {
		return m, err
	}
	if len(m.Files) > 0 && c.opt.OnMoved != nil {
		c.opt.OnMoved(m)
	}
	return m, nil
}

// goesOnFrom is Local.GoesOnFrom. What it found of the last file it said
// yes to is kept for GoOn.
func (c *Capturer) goesOnFrom(f StagedFile) (bool, error) {
	if r := c.resuming; r != nil && r.last.Name == f.Name {
		return true, nil
	}
	r, err := c.prepareResume(f, c.pinned1)
	if err != nil || r == nil {
		return false, err
	}
	c.resuming = r
	return true, nil
}

// snapshotFirst is Local.Snapshot. The file of TXID 1 of the new replica
// is staged in NewDir, not in the staging folder, which stays as the start
// found it until the head of the new replica is confirmed: a head that
// another machine made first leaves the start with what it decided on
// those files (design 5.9). Plan FromSnapshot then puts it in place
// (finishCreate).
func (c *Capturer) snapshotFirst(replica [16]byte) (StagedFile, error) {
	if err := c.settleNew(NewAside, "the first file of a new replica begun before"); err != nil {
		return StagedFile{}, err
	}
	dir := NewDir(c.path)
	if err := os.RemoveAll(dir); err != nil {
		return StagedFile{}, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return StagedFile{}, err
	}
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return StagedFile{}, err
	}
	c.replica = replica
	c.txid, c.state, c.time = 0, lsr.Empty(uint32(c.pageSize)), 0
	stage := c.dir
	c.dir = dir
	err := c.fullCopy(nil)
	c.dir = stage
	if err != nil {
		return StagedFile{}, err
	}
	return readStaged(filepath.Join(dir, FileName(1, 1)))
}

// finishCreate puts the file of TXID 1 of a new replica whose head is
// confirmed into the staging folder: the files there are not of the new
// replica, and go aside first, never removed, but the temporary files of
// writes that did not finish. The rename takes no name a file has.
func (c *Capturer) finishCreate() error {
	list, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	var aside []Aside
	for _, e := range list {
		if strings.HasSuffix(e.Name(), ".tmp") {
			if err := remove(filepath.Join(c.dir, e.Name())); err != nil {
				return err
			}
			continue
		}
		in := history.KeepIn{Why: history.KeepOnNewReplica, Kept: strings.HasSuffix(e.Name(), keptSuffix)}
		if v, err := decideKeep(filepath.Join(c.dir, e.Name()), in); err != nil {
			return err
		} else if v == history.KeepAside {
			aside = append(aside, Aside{Name: e.Name(), Why: "staged before a new replica"})
		}
	}
	m, err := moveAside(c.path, c.dir, "new", aside, c.opt.Now())
	if err != nil {
		return err
	}
	if len(m.Files) > 0 && c.opt.OnMoved != nil {
		c.opt.OnMoved(m)
	}
	if err := syncDir(c.dir); err != nil {
		return err
	}
	dir, name := NewDir(c.path), FileName(1, 1)
	if err := place(filepath.Join(dir, name), filepath.Join(c.dir, name)); err != nil {
		return err
	}
	if err := syncDir(c.dir); err != nil {
		return err
	}
	return dropNew(c.path)
}

// clearFirst moves aside a file of the staging folder that has the name of
// the first file of a new replica, which NewStage puts there: of a replica
// before, or damaged, since the start found no first file of the replica
// staged. The rename takes no name a file has.
func (c *Capturer) clearFirst() error {
	name := filepath.Base(c.newEntry.File.Name)
	if _, err := os.Lstat(filepath.Join(c.dir, name)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	m, err := moveAside(c.path, c.dir, "new", []Aside{{Name: name, Why: "in the place of the first file of a new replica: of a replica before, or damaged"}}, c.opt.Now())
	c.entries = slices.DeleteFunc(slices.Clone(c.entries), func(e Entry) bool {
		return slices.ContainsFunc(m.Files, func(a Aside) bool { return a.Name == e.Name })
	})
	if err != nil {
		return err
	}
	if len(m.Files) > 0 && c.opt.OnMoved != nil {
		c.opt.OnMoved(m)
	}
	return nil
}

// readNew removes the temporary files of NewDir, which a start that ended
// left, and reads its file of TXID 1 whole (Local.New), unless it does not
// check: the start moves that aside.
func (c *Capturer) readNew() error {
	dir := NewDir(c.path)
	list, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	for _, e := range list {
		name := filepath.Join(dir, e.Name())
		if strings.HasSuffix(e.Name(), ".tmp") {
			if err := remove(name); err != nil {
				return err
			}
			continue
		}
		if e.Name() != FileName(1, 1) {
			continue
		}
		f, sum, bad, err := checkStaged(name)
		if err != nil {
			return err
		}
		if bad == nil {
			f.Name = filepath.Join(c.dir, e.Name())
			c.newEntry = &Entry{Name: e.Name(), File: f, SHA256: sum}
		}
	}
	return nil
}

// settleNew does what fate says to Local.New, and moves the other files of
// NewDir aside, for why, never removing one: a complete file there may be
// the only copy of a database that is gone. Then NewDir goes.
func (c *Capturer) settleNew(fate NewFate, why string) error {
	dir := NewDir(c.path)
	list, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if why == "" {
		why = "the first file of a new replica the head does not end at"
	}
	var aside []Aside
	for _, e := range list {
		name := filepath.Join(dir, e.Name())
		first := c.newEntry != nil && e.Name() == c.newEntry.Name
		switch {
		case first && fate == NewStage:
			if err := c.clearFirst(); err != nil {
				return err
			}
			if err := place(name, c.newEntry.File.Name); err != nil {
				return err
			}
			if err := syncDir(c.dir); err != nil {
				return err
			}
			c.entries = append(c.entries, *c.newEntry)
		case first && fate == NewDrop:
			if err := remove(name); err != nil {
				return err
			}
		default:
			aside = append(aside, Aside{Name: e.Name(), Why: why})
		}
	}
	c.newEntry = nil
	m, err := moveAside(c.path, dir, "new", aside, c.opt.Now())
	if err != nil {
		return err
	}
	if len(m.Files) > 0 && c.opt.OnMoved != nil {
		c.opt.OnMoved(m)
	}
	return dropNew(c.path)
}

// dropNew removes NewDir of the database path: a file of a new replica
// whose head was not confirmed, which no head names, or one a start put in
// place already.
func dropNew(path string) error {
	dir := NewDir(path)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dir))
}

// pinnedDB is the database as a read transaction sees it: the hash of each
// page, its state, and its page 1.
type pinnedDB struct {
	sums  []lsr.Hash
	state lsr.State
	page1 []byte
	wal   csqlite.WALHeader
}

// readAll reads the whole database, in the read transaction of the
// capturer (the start's, pinned).
func (c *Capturer) readAll() (pinnedDB, error) {
	if err := c.beginRead(); err != nil {
		return pinnedDB{}, err
	}
	defer c.endRead()
	var d pinnedDB
	var err error
	if d.wal, err = c.conn.WALHeader(); err != nil {
		return d, err
	}
	size, err := c.conn.PageCount()
	if err != nil {
		return d, err
	}
	lock := lsr.LockPage(uint32(c.pageSize))
	d.sums = make([]lsr.Hash, size)
	var sum lsr.Hash
	page := make([]byte, c.pageSize)
	for p := uint32(1); p <= size; p++ {
		if p == lock {
			continue
		}
		if err := c.conn.ReadPage(p, page); err != nil {
			return d, err
		}
		if p == 1 {
			d.page1 = slices.Clone(page)
		}
		d.sums[p-1] = c.hasher.Page(p, page)
		sum = sum.Add(d.sums[p-1])
	}
	d.state = lsr.State{Sum: sum, Pages: size, PageSize: uint32(c.pageSize)}
	return d, nil
}

// butPage1 says whether d is the state s but for page 1, which is page1 in
// s: the same page size and page count, and every other page the same. A
// copy into an empty database (Plan.Fill) leaves that, page 1 changed in
// the fields SQLite's backup writes. It gives the hash of page1.
func (d pinnedDB) butPage1(c *Capturer, s lsr.State, page1 []byte) (lsr.Hash, bool) {
	if len(page1) != c.pageSize || len(d.sums) == 0 || d.state.Pages != s.Pages || d.state.PageSize != s.PageSize {
		return lsr.Hash{}, false
	}
	then := c.hasher.Page(1, page1)
	return then, d.state.Sum.Sub(d.sums[0]).Add(then) == s.Sum
}

// goLong says a long operation holds mu, until the function it returns.
func (c *Capturer) goLong() func() {
	was := c.long.Swap(true)
	return func() { c.long.Store(was) }
}

// pinStart opens the read transaction the start reads the database in.
func (c *Capturer) pinStart() error {
	if err := beginRead(c.conn); err != nil {
		return err
	}
	c.pinned = true
	return nil
}

// unpin ends the read transaction of pinStart.
func (c *Capturer) unpin() {
	if c.pinned {
		c.pinned = false
		c.endRead()
	}
}

// emptyAt says the database path holds nothing (State.Empty), read on a
// connection of its own.
func emptyAt(path string) (bool, error) {
	conn, err := openConn(path, csqlite.OpenReadOnly|csqlite.OpenNoMutex)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	return emptyOn(conn)
}

// empty says the database holds nothing (State.Empty).
func (c *Capturer) empty() (bool, error) {
	if c.pinned {
		return emptyIn(c.conn)
	}
	return emptyOn(c.conn)
}

// emptyOn says the database of conn holds nothing (State.Empty), read in a
// read transaction.
func emptyOn(conn *csqlite.Conn) (bool, error) {
	if err := beginRead(conn); err != nil {
		return false, err
	}
	defer conn.Exec("ROLLBACK")
	return emptyIn(conn)
}

// emptyIn says the database of conn, in a read transaction, holds nothing.
func emptyIn(conn *csqlite.Conn) (bool, error) {
	// Read in a transaction, so the frames of the WAL count. A frame there
	// that leaves a page and nothing in sqlite_schema changed the header of
	// page 1 alone: user_version and application_id, which a PRAGMA of a
	// DSN may set as each connection opens, hold no data, and the copy
	// brings its own.
	size, err := conn.PageCount()
	if err != nil {
		return false, err
	}
	if size > 1 {
		return false, nil
	}
	s, _, err := conn.Prepare("SELECT 1 FROM sqlite_schema LIMIT 1")
	if err != nil {
		return false, err
	}
	defer s.Finalize()
	row, err := s.Step()
	if err != nil || row {
		return false, err
	}
	// A database whose schema never changed: the schema cookie, which each
	// change of the schema moves on, is still 0. One whose tables were all
	// dropped, then vacuumed down to a page, is a state of its own, which
	// a restore must never write over.
	v, err := pragma(conn, "schema_version")
	return err == nil && v == "0", err
}

// fill copies the database p.Fill into the database, which must be empty
// (Plan.Fill), under the driver's write lock, and pins the database copied
// before it lets the lock go: no write of this process comes in between.
// The read the start pinned is let go once the copy found the WAL ends
// where that read found it (copyIn).
func (c *Capturer) fill(ctx context.Context, p Plan) error {
	unlock, err := replhook.Lock(ctx, c.path)
	if err != nil {
		return err
	}
	defer unlock()
	if err := c.copyIn(p); err != nil {
		return err
	}
	return c.pinStart()
}

// copyIn is the copy of fill, under the driver's write lock. It copies
// on a connection of its own: the one of the start holds
// its read until the copy holds SQLite's write lock of the database. The
// check is made there, under that lock, which keeps every other connection
// from a commit: the database is still empty, and the WAL ends where the
// read of the start found it (sameEnd). The write lock of the driver keeps
// this process out, not another program, and Empty does not see a commit
// of user_version. The read of the start keeps a checkpoint from taking the
// frames after it out of the WAL, so that its end cannot come back to the
// one the start read.
func (c *Capturer) copyIn(p Plan) error {
	src, err := csqlite.Open(p.Fill, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
	if err != nil {
		return err
	}
	defer src.Close()
	ps, err := pragma(src, "page_size")
	if err != nil {
		return err
	}
	if n, err := strconv.Atoi(ps); err != nil {
		return err
	} else if n != c.pageSize {
		// The database the start read was empty: only a database that
		// holds nothing may be called one that can be moved aside.
		return &PageSizeError{Fill: n, Database: c.pageSize}
	}
	to, err := openSide(c.path)
	if err != nil {
		return err
	}
	defer to.Close()
	if err := WriteFill(c.path, FillMark{Replica: p.Replica, TXID: p.At.TXID, State: p.At.State, Page1: p.Page1}); err != nil {
		return err
	}
	if fillWindow != nil {
		fillWindow()
	}
	err = to.Backup(src, func() error {
		if empty, err := emptyAt(c.path); err != nil {
			return err
		} else if !empty {
			return ErrNotEmpty
		}
		now, err := to.WALHeader()
		if c.s1Err != nil || err != nil || !sameEnd(c.s1, now) {
			return ErrChanged
		}
		c.unpin()
		return nil
	})
	if errors.Is(err, ErrNotEmpty) || errors.Is(err, ErrChanged) {
		// Nothing was copied: the mark would make the next Open take the
		// database, which holds what the other writer put there, for the
		// state copied.
		return errors.Join(err, DropFill(c.path))
	} else if err != nil {
		return fmt.Errorf("capture: copying the restored database in: %w", err)
	}
	if afterFill != nil {
		return afterFill()
	}
	return nil
}

// sameEnd says the WAL headers a and b end at the same frame of the same
// WAL: the last frame, its checksum and both salts. A WAL started over
// takes a new first salt and a random second one.
func sameEnd(a, b csqlite.WALHeader) bool {
	return a.MaxFrame == b.MaxFrame && a.Salt == b.Salt && a.Checksum == b.Checksum
}

// closeWindow, when set by a test, runs as Close ends, before the
// connections of the capturer close.
var closeWindow func()

// afterFill, when set by a test, runs once fill copied, as a crash there.
var afterFill func() error

// SetAfterFill has f run once a fill copied the restore into the database,
// under the write lock of the driver, before the start pins it: an error
// of f fails the start as a crash there would. It is for the tests of
// package replica. nil turns it off.
func SetAfterFill(f func() error) { afterFill = f }

// fillWindow, when set by a test, runs once fill found the database empty
// and before it copies.
var fillWindow func()

// pragma is the value PRAGMA p gives.
func pragma(c *csqlite.Conn, p string) (string, error) {
	s, _, err := c.Prepare("PRAGMA " + p)
	if err != nil {
		return "", err
	}
	defer s.Finalize()
	if row, err := s.Step(); err != nil || !row {
		return "", fmt.Errorf("PRAGMA %s: no value (%v)", p, err)
	}
	return s.ColumnText(0)
}

// release gives back what Open took, but the lock of the staging folder
// when hold.
func (c *Capturer) release(hold bool) {
	if c.wal != nil {
		c.wal.Close()
	}
	c.conn.Close()
	if c.hold != nil {
		c.hold.Close()
	}
	if c.ckpt != nil {
		c.ckpt.Close()
	}
	if c.snap != nil {
		c.snap.Close()
	}
	if c.detach != nil {
		c.detach()
	}
	if c.unlock != nil && !hold {
		c.unlock()
		c.unlock = nil
	}
}

// start goes on as p says.
func (c *Capturer) start(ctx context.Context, p Plan) error {
	if p.How != FromSnapshot {
		if err := c.settleNew(p.New, p.NewWhy); err != nil {
			return err
		}
	}
	if err := c.settle(p); err != nil {
		return err
	}
	if p.How == FromSnapshot {
		// The files of the replica before go aside, and the first file of
		// the new one takes its place, before the staging is counted:
		// only files of the new replica count.
		if c.txid != 1 {
			return errors.New("capture: no snapshot staged to go on from")
		}
		if err := c.finishCreate(); err != nil {
			return err
		}
	}
	// Before anything is staged, for the limit.
	if err := c.countPending(p.Uploaded); err != nil {
		return err
	}
	c.replica = p.Replica
	c.since = p.Since
	c.keptMu.Lock()
	c.inRun = slices.Clone(p.Counted)
	c.named, c.merged = p.Uploaded, p.Uploaded
	c.keptMu.Unlock()
	switch p.How {
	case FromSnapshot:
		return nil
	case GoOn:
		return c.goOnFrom(p)
	case Full:
		c.txid, c.state, c.time = p.At.TXID, p.At.State, p.At.Time
		return c.fullCopy(p.Why)
	case At:
		ok, err := c.at(p.At, p.Page1, c.pinned1)
		if err == nil && !ok {
			err = fmt.Errorf("%w: TXID %d", ErrNotAt, p.At.TXID)
		}
		return err
	case Fill:
		// The read of the start is kept until the fill checked the WAL
		// still ends where it read it (copyIn).
		if err := c.fill(ctx, p); err != nil {
			return err
		}
		// fill pinned a read of the database copied: it is staged but
		// for page 1, or whole when another process committed in
		// between, in that read.
		d, err := c.readAll()
		if err != nil {
			return err
		}
		ok, err := c.at(p.At, p.Page1, d)
		if err != nil || ok {
			return err
		}
		c.txid, c.state, c.time = p.At.TXID, p.At.State, p.At.Time
		return c.fullCopy(errCommittedAfterFill)
	}
	return fmt.Errorf("capture: a plan of how %d", p.How)
}

// settle does to the files of the staging folder what p says, before
// anything is staged: the temporary files of writes that did not finish go,
// p.Aside go into a folder aside, p.Drop are removed, and the folder is
// synced. A move is told (Options.OnMoved) once durable, whatever fails
// after it.
func (c *Capturer) settle(p Plan) error {
	list, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	for _, e := range list {
		if strings.HasSuffix(e.Name(), ".tmp") {
			if err := remove(filepath.Join(c.dir, e.Name())); err != nil {
				return err
			}
		}
	}
	m, err := moveAside(c.path, c.dir, "start", p.Aside, c.opt.Now())
	if err != nil {
		return err
	}
	if len(m.Files) > 0 && c.opt.OnMoved != nil {
		c.opt.OnMoved(m)
	}
	for _, name := range p.Drop {
		if err := remove(filepath.Join(c.dir, name)); err != nil {
			return err
		}
	}
	return syncDir(c.dir)
}

// goOnFrom goes on from the staged file p.From, of p.Replica (GoOn).
func (c *Capturer) goOnFrom(p Plan) error {
	var last StagedFile
	for _, e := range c.entries {
		if e.Err == nil && e.File.Name == p.From {
			last = e.File
		}
	}
	if last.Name == "" {
		return fmt.Errorf("capture: no staged file %s to go on from", p.From)
	}
	c.txid, c.state, c.time = last.TXID(), last.Post, last.Header.Time
	switch {
	case c.over():
		// Staging stopped at the limit before: it stays stopped, and the
		// full copy follows the upload of what is staged.
		c.note(c.stop())
		return nil
	case c.resuming == nil || c.resuming.last.Name != p.From:
		return fmt.Errorf("%w: the database does not go on from the staged file %s", ErrNotAt, p.From)
	}
	return c.resume(c.resuming)
}

// run takes a step every Interval until Close.
func (c *Capturer) run() {
	defer close(c.done)
	t := time.NewTicker(c.opt.Interval)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		c.mu.Lock()
		err := c.step()
		c.publish()
		later := c.later
		c.later = nil
		c.mu.Unlock()
		switch {
		case err == nil:
			c.failing.Store(nil)
		case c.ctx.Err() == nil:
			c.failing.Store(&err)
		}
		for _, e := range later {
			c.report(e)
		}
		if err != nil && c.ctx.Err() == nil {
			c.report(err)
		}
	}
}

// note keeps err for OnError, which the next step, or Close, gives it with
// no lock held. c.mu is held.
func (c *Capturer) note(err error) {
	c.later = append(c.later, err)
}

func (c *Capturer) report(err error) {
	if c.opt.OnError != nil {
		c.opt.OnError(err)
	}
}

// Sync stages what was committed up to now. ctx bounds the wait for the
// capturer, and so does Close. It does not wait for the driver's write lock.
func (c *Capturer) Sync(ctx context.Context) error {
	_, err := c.SyncMark(ctx)
	return err
}

// SyncMark is Sync, which also gives the TXID of the last file staged
// once it staged, and the numbering it is of, read as its step ended.
func (c *Capturer) SyncMark(ctx context.Context) (Mark, error) {
	ctx, cancel := c.bind(ctx)
	defer cancel()
	if err := c.mu.LockCtx(ctx); err != nil {
		return Mark{}, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return Mark{}, errors.New("capture: closed")
	}
	err := c.step()
	c.publish()
	if err != nil {
		return Mark{}, err
	}
	if c.full {
		return Mark{}, c.lost
	}
	return Mark{TXID: c.txid, Numbering: c.numbering}, nil
}

// bind gives ctx, ended too when Close starts.
func (c *Capturer) bind(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// Close stages what is left, checkpoints and stops. With staging stopped at
// the limit, it stages nothing and gives an error under ErrStagingFull. When
// a write transaction keeps the driver's write lock longer than closeWait,
// the WAL is left as it is, staged: the next Open stages a full copy when
// the database no longer goes on from the staged files. Connections of the driver to the database are as before
// replication from their next statement on.
func (c *Capturer) Close() error { return c.CloseBy(context.Background()) }

// CloseBy is Close, which waits for the driver's write lock until ctx is
// done too.
func (c *Capturer) CloseBy(ctx context.Context) error {
	c.cancel()
	<-c.done
	later, err := c.close(ctx)
	// No step comes for what was noted.
	for _, e := range later {
		c.report(e)
	}
	return err
}

// close is Close once the background steps stopped. It returns what was
// noted for OnError.
func (c *Capturer) close(ctx context.Context) ([]error, error) {
	// A snapshot reads with c.snap, which release closes.
	c.snapMu.Lock()
	defer c.snapMu.Unlock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil
	}
	// Once closed, nothing else stages or checkpoints: the last checkpoint
	// can take the write lock before mu.
	c.closed = true
	err := c.step()
	c.mu.Unlock()
	// When a write transaction keeps the lock past closeWait, the WAL is
	// left as it is, staged, for the next Open. What that transaction
	// commits once replication ended is not staged, and the connections
	// then checkpoint as they like, the last one as it closes: it may reach
	// the database file only. The next Open then finds that the database
	// does not go on from the staged files, and stages a full copy.
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, closeWait)
		err = c.checkpoint(ctx)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			err = nil
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// What was committed since staging stopped is in the database only:
	// the next Open stages it as a full copy.
	if c.full {
		err = errors.Join(c.lost, err)
	}
	if closeWindow != nil {
		closeWindow()
	}
	c.release(c.opt.Hold)
	later := c.later
	c.later = nil
	return later, err
}

// Base is the TXID of the last staged file, or the state Open went on
// from (Plan.At) while none is staged, and the checksum of the database
// there.
func (c *Capturer) Base() (uint64, lsr.State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.txid, c.state
}

// TXID is the TXID of the last staged file.
func (c *Capturer) TXID() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.txid
}

// FullCopies is how many full copies were staged after the first.
func (c *Capturer) FullCopies() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fullCopies
}

// Dir is the staging folder of the level 0 files.
func (c *Capturer) Dir() string { return c.dir }

// Path is the database, as SQLite names it.
func (c *Capturer) Path() string { return c.path }

// step stages what was committed, or a full copy when the WAL was lost, and
// checkpoints when the WAL is long enough. Past the limit it stops staging
// and only checkpoints, until nothing staged is pending.
func (c *Capturer) step() error {
	// The writers may wait for the next step.
	defer c.gaveUp.Store(false)
	if vfs.WALStopped(c.path) {
		// The cut, when the process is alone, is made as the sync fails:
		// it is checked before the connections close and the WAL opens.
		c.cutCheck = true
		c.lose(errWALStopped)
		if err := c.checkCuts(); err != nil {
			return err
		}
		if err := c.walStopped(); err != nil {
			return err
		}
	}
	if c.cutCheck {
		// A cut made later is made before the WAL opens again, also by
		// this call.
		stopped := vfs.WALStopped(c.path)
		if err := c.checkCuts(); err != nil {
			return err
		}
		if stopped {
			return errWALWaits
		}
		c.cutCheck = false
	}
	// A staged file whose folder did not sync is not uploaded until it does.
	if err := c.syncNames(); err != nil {
		return err
	}
	if err := c.goOn(); err != nil {
		return err
	}
	if !c.full && c.over() {
		c.note(c.stop())
	}
	if c.full {
		return c.checkpointLost()
	}
	if c.lost != nil {
		return c.copyLost()
	}
	return c.stageAndCheckpoint()
}

// errWALStopped is why a full copy follows after a failed sync stopped the
// WAL. When the cut took commits, the full copy names them
// (FullCopyError.Cut).
var errWALStopped = errors.New("a failed sync of the WAL or the database stopped the WAL, which may have cut commits not staged yet")

// errWALWaits is the error of a step while the WAL a failed sync stopped
// does not open yet: nothing is staged meanwhile.
var errWALWaits = errors.New("capture: a failed sync stopped the WAL, which does not open yet")

// checkCuts takes the cuts the driver made of the WAL after a failed sync
// (vfs.TakeWALCuts) and checks each (checkCut). A cut whose check fails is
// checked again at the next call.
func (c *Capturer) checkCuts() error {
	c.cuts = append(c.cuts, vfs.TakeWALCuts(c.path)...)
	for len(c.cuts) > 0 {
		cut := c.cuts[0]
		if err := c.checkCut(cut); err != nil {
			return err
		}
		c.checkedSeq = cut.Seq
		if c.cutTook {
			r := *c.cutLost
			c.lossSeq, c.lossReport = cut.Seq, &r
		}
		c.cuts = c.cuts[1:]
	}
	return nil
}

// CutSeq is the number of the last cut of a WAL the process made
// (vfs.WALCutSeq): a Sync notes it as it begins, for CutSince.
func CutSeq() uint64 { return vfs.WALCutSeq() }

// CutSince says whether a failed sync cut commits from the WAL after the
// cut numbered seq (CutSeq): the commits the cuts took, a *CutError, when
// one checked did. A cut made since that no step checked yet may have:
// an error says so.
func (c *Capturer) CutSince(seq uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lossSeq > seq {
		r := *c.lossReport
		return &r
	}
	if last := vfs.WALCutSeqOf(c.path); last > seq && last > c.checkedSeq {
		return errCutUnchecked
	}
	return nil
}

// errCutUnchecked is the error of CutSince for a cut no step checked yet.
var errCutUnchecked = errors.New("capture: a failed sync of the WAL cut it, which may have taken commits, and is not checked yet")

// checkCut notes the commits cut took (cutLost), from what the cut says
// and what was staged. Staged ones: of the generation staged, fewer frames
// than were staged, maybe only when the cut left part of a frame, as the
// frames cut may only repeat the last commit (vfs.WALCut.Partial). A
// header that did not read cannot tell which generation was cut: the TXIDs
// staged from the last generation staged may have been. Commits not
// staged: the WAL index counted more frames of the generation cut than the
// cut kept and than were staged from it (none when it is another than the
// one staged, as after staging stopped at the limit and the WAL started
// over). With no index, the frames the file held past those may have been,
// and with no header, any.
// The database lost those commits, as synchronous=NORMAL allows, and the
// staged files hold the staged ones: the full copy that follows goes after
// them, and names them. Staging is taken to end where the cut left the
// WAL. A start after a crash finds that the database does not go on from
// the staged files the cut took, and stages the full copy, as this process
// would have.
func (c *Capturer) checkCut(cut vfs.WALCut) error {
	// The report held and this one become one (table six): of the same
	// replica and numbering only.
	if l := c.cutLost; l != nil {
		merge, err := history.Decide(history.MergeIn{SameKind: true, SameReplica: l.Replica == c.replica, SameGeneration: l.Generation == c.numbering})
		if err != nil {
			return err
		}
		if !merge {
			return fmt.Errorf("capture: a report of cuts of numbering %d is held at numbering %d: Damaged tells it first", l.Generation, c.numbering)
		}
	}
	// What the cut took of each kind of commit, as far as it can be told.
	// A cut whose Ftruncate returned an error may have taken them or not.
	tookStaged, tookUnstaged := history.TookNone, history.TookNone
	var end uint32 // the last frame staged of the generation cut
	switch {
	case !cut.Header:
		if c.pos > 0 {
			tookStaged = history.TookUnknown
		}
		tookUnstaged = history.TookUnknown
	default:
		if cut.Salt == c.gen {
			end = c.pos
		}
		switch {
		case cut.Frames >= end:
		case cut.Partial:
			// The frames cut may only repeat the last commit staged.
			tookStaged = history.TookUnknown
		default:
			tookStaged = history.TookSome
		}
		switch kept := max(cut.Frames, end); {
		case cut.Index && cut.MaxFrame > kept:
			tookUnstaged = history.TookSome
		case !cut.Index && cut.Before > kept:
			tookUnstaged = history.TookUnknown
		}
	}
	staged, err := lossOf(tookStaged, cut.Failed)
	if err != nil {
		return err
	}
	unstaged, err := lossOf(tookUnstaged, cut.Failed)
	if err != nil {
		return err
	}
	c.cutTook = staged != LossNone || unstaged != LossNone
	if unstaged != LossNone {
		c.cutLost = c.cutLost.merge(&CutError{Unstaged: unstaged, Replica: c.replica, Generation: c.numbering})
	}
	if staged == LossNone {
		return nil
	}
	// The commits lost are those past the frames the cut kept. Staging is
	// taken to end there when the WAL still holds them, and at no frame
	// otherwise.
	var named, kept uint32
	var cksum [2]uint32
	if cut.Header {
		named = cut.Frames
	}
	if named > 0 {
		sum, ok, err := c.walSum(cut.Salt, cut.Frames)
		if err != nil {
			return err
		}
		if ok {
			kept, cksum = cut.Frames, sum
		}
	}
	i, _ := slices.BinarySearchFunc(c.ends, named+1, func(e walEnd, to uint32) int { return cmp.Compare(e.to, to) })
	if c.endsGen != c.gen || i == len(c.ends) {
		return fmt.Errorf("capture: no staged TXID ends past frame %d of the WAL, where a cut left it, and frame %d was staged", named, c.pos)
	}
	c.cutLost = c.cutLost.merge(&CutError{Staged: staged, From: Point{TXID: c.ends[i].txid, Time: c.ends[i].time}, To: Point{TXID: c.txid, Time: c.time},
		Replica: c.replica, Generation: c.numbering})
	c.ends = c.ends[:i]
	c.pos, c.cksum = kept, cksum
	return nil
}

// lossOf is how one column of the report of a cut tells what it took
// (table six).
func lossOf(took history.Took, failed bool) (Loss, error) {
	l, err := history.Decide(history.LossIn{Took: took, Failed: failed})
	if err != nil {
		return LossNone, err
	}
	switch l {
	case history.LossNone:
		return LossNone, nil
	case history.LossCut:
		return LossCut, nil
	case history.LossMaybe:
		return LossMaybe, nil
	}
	return LossNone, fmt.Errorf("capture: a loss %v", l)
}

// merge is the commits e and f say were cut, both, e or f nil for none.
// The staged TXIDs are those of both, surely cut only when both say so.
// Commits not staged were surely cut when either says so.
func (e *CutError) merge(f *CutError) *CutError {
	switch {
	case e == nil:
		return f
	case f == nil:
		return e
	}
	m := *e
	switch {
	case f.Staged == LossNone:
	case m.Staged == LossNone:
		m.Staged, m.From, m.To = f.Staged, f.From, f.To
	default:
		if m.Staged != f.Staged {
			m.Staged = LossMaybe
		}
		if f.From.TXID < m.From.TXID {
			m.From = f.From
		}
		if f.To.TXID > m.To.TXID {
			m.To = f.To
		}
	}
	switch {
	case m.Unstaged == LossCut || f.Unstaged == LossCut:
		m.Unstaged = LossCut
	case f.Unstaged == LossMaybe:
		m.Unstaged = LossMaybe
	}
	return &m
}

// walSum gives the checksum of frame n of the WAL file, of generation
// salt, as SQLite's recovery reads it. It says false when the WAL is not
// of that generation or does not reach frame n.
func (c *Capturer) walSum(salt [8]byte, n uint32) ([2]uint32, bool, error) {
	wal, err := os.Open(c.path + "-wal")
	if errors.Is(err, fs.ErrNotExist) {
		return [2]uint32{}, false, nil
	} else if err != nil {
		return [2]uint32{}, false, err
	}
	defer wal.Close()
	wh, err := readWALHeader(wal)
	var pe *fs.PathError
	switch {
	case errors.As(err, &pe):
		return [2]uint32{}, false, err
	case err != nil || wh.salt != salt || wh.pageSize != c.pageSize:
		return [2]uint32{}, false, nil
	}
	sum, err := scanFrames(wal, wh, 0, n, wh.cksum, func(*frame) error { return nil })
	if errors.Is(err, errFrame) {
		return [2]uint32{}, false, nil
	}
	return sum, err == nil, err
}

// A walEnd is where a TXID staged from the WAL ends in it: frame to.
type walEnd struct {
	txid uint64
	time int64
	to   uint32
}

// moved notes that staging moved to frame c.pos of generation c.gen, as
// TXID c.txid (ends). A TXID staged at the same frame as the one before
// staged no frame: the first of them is kept.
func (c *Capturer) moved() {
	if c.endsGen != c.gen {
		c.ends, c.endsGen = c.ends[:0], c.gen
	}
	if n := len(c.ends); c.pos > 0 && (n == 0 || c.ends[n-1].to < c.pos) {
		c.ends = append(c.ends, walEnd{txid: c.txid, time: c.time, to: c.pos})
	}
}

// walStopped closes the connections of the capturer after a failed sync
// stopped the WAL of the database: the WAL opens again only once every
// connection that has it open is closed (internal/vfs). A failed sync of the
// WAL may have cut frames, and a failed sync of the database stops the WAL
// too and cuts nothing: a full copy follows either way, which names the
// commits the cut took (checkCut). A snapshot under way
// keeps its connection until a step after it.
func (c *Capturer) walStopped() error {
	c.lose(errWALStopped)
	if c.wal != nil {
		c.wal.Close()
		c.wal = nil
	}
	if c.snapMu.TryLock() {
		if c.snap != nil {
			c.snap.Close()
			c.snap = nil
		}
		c.snapMu.Unlock()
	}
	// A new connection does not open the WAL before it reads.
	conn, err := openReader(c.path)
	if err != nil {
		return err
	}
	hold, err := openReader(c.path)
	if err != nil {
		conn.Close()
		return err
	}
	// The old connections go even when they close with an error: they may
	// be closed all the same, and c.conn and c.hold are never closed
	// connections. The read c.hold kept goes with it: the WAL is lost, and
	// the full copy that follows is kept instead.
	err = c.conn.Close()
	c.conn = conn
	if e := c.hold.Close(); e != nil && err == nil {
		err = e
	}
	c.hold, c.holding = hold, false
	if e := c.ckpt.Close(); e != nil && err == nil {
		err = e
	}
	ckpt, e := openSide(c.path)
	if e != nil {
		// The next step tries again: c.ckpt is never a closed connection.
		ckpt, _ = csqlite.Open(":memory:", csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
		err = errors.Join(err, e)
	}
	c.ckpt = ckpt
	return err
}

// over says whether the staged files not uploaded passed Options.Limit.
func (c *Capturer) over() bool {
	return c.opt.Limit > 0 && c.counted() > c.opt.Limit
}

// stop stops staging at the limit, and returns the error to report. It
// replaces why the WAL was lost, if it was: the full copy follows all the
// same.
func (c *Capturer) stop() error {
	c.full = true
	// Nothing is staged now: the WAL is checkpointed as if no frame were
	// waiting to be, and the hold would keep it from starting over.
	c.letGo()
	c.lost = fmt.Errorf("%w (%d bytes, at TXID %d): staging stops until they are uploaded", ErrStagingFull, c.opt.Limit, c.txid)
	// A pointer to a copy: c.lost changes under mu, and Stopped reads
	// without it.
	err := c.lost
	c.stopped.Store(&err)
	return err
}

// Failing is the error of the last step in the background, such as a
// staging folder that cannot be written, nil once a step went through. It
// takes no lock a writer holds.
func (c *Capturer) Failing() error {
	if p := c.failing.Load(); p != nil {
		return *p
	}
	return nil
}

// Stopped is the error of the stop of staging at the limit, nil while
// staging goes on. It takes no lock a writer holds.
func (c *Capturer) Stopped() error {
	if p := c.stopped.Load(); p != nil {
		return *p
	}
	return nil
}

// copyLost stages the full copy that follows a lost WAL, or stops staging
// when the staged files not uploaded, the last full copy too, passed the
// limit: the new copy would make that one count.
func (c *Capturer) copyLost() error {
	if c.opt.Limit > 0 && c.Pending() > c.opt.Limit {
		c.note(c.stop())
		return nil
	}
	return c.fullCopy(c.lost)
}

// stageAndCheckpoint stages what was committed and, when the WAL holds
// CheckpointFrames frames, checkpoints it under the driver's write lock if
// no writer holds it. A writer that does checkpoints as it gives the lock
// back (committed), as the writers of the driver mostly do first: waiting
// for the lock here would hold staging off for as long as the writers
// ahead keep it, a long transaction too.
func (c *Capturer) stageAndCheckpoint() error {
	frames, err := c.capture()
	switch {
	case err != nil:
		return err
	case c.lost != nil:
		return c.copyLost()
	case frames < c.opt.CheckpointFrames || c.over():
		return nil
	}
	unlock, ok, err := replhook.TryLock(c.path)
	if err != nil || !ok {
		return err
	}
	defer unlock()
	// No writer asks here: the limit of the WAL is left to the next one.
	return c.checkpointHeld(0)
}

// committed is called by the driver each time a writer gives the write lock
// of the file back, with the frames of the WAL it left (replhook.AttachOpen).
// Once the WAL holds CheckpointFrames frames, the capturer stages it and
// checkpoints it there, as SQLite's automatic checkpoints run after a
// commit: no writer runs meanwhile. A step under way has the capturer: the
// next write tries again, and a step that finds the WAL long leaves the
// checkpoint to the writers while one holds the lock. So once the WAL has
// grown by twice CheckpointFrames, the writer waits for the step, which
// never waits for the write lock, up to stepWait, and once a writer waited
// in vain, the others do not until a step ends. It does not wait for a full
// copy.
func (c *Capturer) committed(frames, salt uint32, limit int64) {
	if !c.due(frames, salt, limit) {
		return
	}
	if !c.mu.TryLock() {
		if uint64(frames-c.ckptAt.Load()) < 2*uint64(c.opt.CheckpointFrames) || c.long.Load() || c.gaveUp.Load() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), stepWait)
		err := c.mu.LockCtx(ctx)
		cancel()
		if err != nil {
			c.gaveUp.Store(true)
			return
		}
	}
	defer c.mu.Unlock()
	// After a failed sync of the WAL nothing checkpoints until the cuts are
	// checked (checkCuts): a checkpoint could start the WAL over.
	if c.closed || c.cutCheck {
		return
	}
	// The writer holds its lock: OnError runs after the next step, with none.
	if !c.full && c.over() {
		c.note(c.stop())
	}
	// Even when staging stopped: the frames of the staged files go next.
	err := c.syncNames()
	switch {
	case err != nil:
	case c.full:
		// Staging stopped: the frames are not staged, a full copy follows
		// (checkpointLost).
		err = c.checkpointAt(frames, limit)
	case c.lost == nil:
		err = c.checkpointHeld(limit)
	}
	if err != nil {
		c.note(err)
	}
}

// due says whether the writer that leaves the WAL at frames frames stages
// and checkpoints it: when the WAL has grown by CheckpointFrames since the
// last PASSIVE checkpoint that ran, or is past limit, its _wal_limit (past).
// Without readers that is each CheckpointFrames frames, as the WAL starts
// over after each checkpoint. While readers overlap it is too, where a
// checkpoint at each commit would stage a file, sync its folder and copy a
// few frames each time. salt changes when the WAL starts over
// (csqlite.Conn.WALNow). The writer holds the driver's write lock of the
// file.
func (c *Capturer) due(frames, salt uint32, limit int64) bool {
	at := c.ckptAt.Load()
	if salt != c.ckptSalt.Load() || frames < at {
		// It started over: a checkpoint had copied all of it. The salt
		// tells, and so does a WAL shorter than it was, should a WAL made
		// anew have the salt of the one before.
		c.ckptSalt.Store(salt)
		c.ckptAt.Store(0)
		c.walSkip.Store(0)
		at = 0
	}
	return frames-at >= c.opt.CheckpointFrames || c.past(frames, limit)
}

// past says whether a WAL of frames frames is past limit bytes, the
// _wal_limit of a writer (0 for none), and not under the length where the
// next wait for its readers comes after one in vain (walSkip): the
// checkpoint of that writer then waits for the readers (checkpointAt).
func (c *Capturer) past(frames uint32, limit int64) bool {
	size := c.frameLen.Load()
	return limit > 0 && size > 0 && int64(frames) >= max(limit/size, c.walSkip.Load())
}

// checkpointHeld stages the WAL to its end and checkpoints it. The read the
// WAL was staged in is kept (keep): what another process commits meanwhile
// stays in the WAL. Call it holding the driver's write lock of the file: no
// frame of this process comes meanwhile, so SQLite copies them all, unless a
// reader still uses some. A WAL found lost is left to the next step, which
// stages a full copy. Past limit, a RESTART follows (restartWAL), with a
// read kept all along: the RESTART moves it (stageLocked, holdAlone). Last,
// a new read is kept where the checkpoint left the WAL:
// on a WAL copied whole it takes no reader slot (WAL_READ_LOCK(0)), so the
// next writer can start the WAL over.
func (c *Capturer) checkpointHeld(limit int64) error {
	frames, err := c.capture()
	if err == nil && c.lost == nil {
		err = c.syncNames()
	}
	if err == nil && c.lost == nil {
		err = c.passive(frames)
	}
	if err == nil && c.lost == nil && c.past(frames, limit) {
		if beforeRestart != nil {
			beforeRestart()
		}
		err = c.restartWAL(frames, limit)
	}
	if c.lost == nil {
		if _, e := c.capture(); err == nil {
			err = e
		}
	}
	return err
}

// stageLockedHook, when set by a test, runs as stageLocked starts.
var stageLockedHook func()

// beforeRestart, when set by a test, runs between the checkpoint of
// checkpointHeld and the RESTART that follows it.
var beforeRestart func()

// openReader opens a connection of the capturer to the database path that
// never waits for a lock, and has not read the database yet.
func openReader(path string) (*csqlite.Conn, error) {
	conn, err := openConn(path, csqlite.OpenReadWrite|csqlite.OpenNoMutex)
	if err != nil {
		return nil, err
	}
	if err := conn.BusyTimeout(0); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// openSide opens a connection of the capturer beside conn to the database
// path, as ckpt and hold: it never waits for a lock, and runs no checkpoint
// of its own.
func openSide(path string) (*csqlite.Conn, error) {
	conn, err := openConn(path, csqlite.OpenReadWrite|csqlite.OpenNoMutex)
	if err != nil {
		return nil, err
	}
	err = conn.BusyTimeout(0)
	if err == nil {
		err = conn.Exec("PRAGMA wal_autocheckpoint=0")
	}
	// A connection checkpoints the WAL only once it has read the database:
	// before, SQLite does not know it is in WAL mode, and a checkpoint does
	// nothing.
	if err == nil {
		if err = beginRead(conn); err == nil {
			conn.Exec("ROLLBACK")
			return conn, nil
		}
	}
	conn.Close()
	return nil, err
}

// checkpointAt checkpoints the WAL, which holds frames frames. While
// readers overlap, a PASSIVE checkpoint copies the frames but no writer
// finds the WAL free of readers, so it never starts over and grows as long
// as that lasts. Once it is past limit bytes, the _wal_limit of the writer
// the checkpoint runs for (0 for none), the checkpoint is a RESTART that
// waits replhook.WALWait for the readers, as the driver does for a file
// that is not replicated. When they do not end in time, it still copied
// what it could, and the next wait comes once the WAL has grown by another
// quarter of the limit, whatever checkpoints run meanwhile for a step or
// for a writer with another limit. Call it holding the driver's write lock.
func (c *Capturer) checkpointAt(frames uint32, limit int64) error {
	if !c.past(frames, limit) {
		return c.passive(frames)
	}
	return c.restartWAL(frames, limit)
}

// restartWAL is the RESTART of checkpointAt, for a WAL of frames frames
// past limit. It waits for the readers and copies every frame of the WAL:
// the read the capturer keeps would make it wait in vain, and a commit of
// another process after the checkpoint before it would be copied unstaged,
// and lost to the capturer once the next writer starts the WAL over (a full
// copy follows then). SQLite's RESTART takes the write lock of the WAL
// first, before it reads how long the WAL is, and holds it to its end: once
// it holds it, the capturer stages the WAL to its end (stageLocked), so
// that the frames it copies are all staged. When
// another connection keeps the write lock longer than the RESTART waits for
// it, SQLite checkpoints PASSIVE in its place, and the kept read, still
// open, keeps that from copying a frame not staged. The read stageLocked
// keeps, at the end of the WAL, lets the RESTART copy every frame, and is
// moved to one that reads the database alone before the RESTART asks to
// start the WAL over (holdAlone): no moment is left without a kept read.
// While staging stopped at the limit, nothing is staged, and a full copy
// follows all the same.
func (c *Capturer) restartWAL(frames uint32, limit int64) error {
	c.walTries.Add(1)
	if err := c.ckpt.BusyTimeout(int(replhook.WALWait / time.Millisecond)); err != nil {
		return err
	}
	staging := !c.full && c.lost == nil
	// A panic as it stages fails the RESTART, which the VFS then lets have
	// no write lock: the capturer no longer knows what it staged, and stages
	// a full copy next.
	var refused error
	locked := func() (err error) {
		returned := false
		defer func() {
			if !returned {
				refused = fmt.Errorf("capture: staging the WAL for a RESTART panicked: %v", panicked(recover()))
				c.lose(refused)
				err = refused
			}
		}()
		refused = c.stageLocked()
		returned = true
		return refused
	}
	if staging {
		err := c.ckpt.OnWALWriteLock(locked)
		if err == nil {
			err = c.ckpt.OnWALRestart(c.holdAlone)
		}
		if err != nil {
			c.ckpt.OnWALWriteLock(nil)
			c.ckpt.BusyTimeout(0)
			return err
		}
	}
	_, _, err := c.checkpointMode(csqlite.CheckpointRestart)
	if refused != nil {
		err = refused
	}
	if staging {
		if e := c.ckpt.OnWALWriteLock(nil); e != nil && err == nil {
			err = e
		}
		if e := c.ckpt.OnWALRestart(nil); e != nil && err == nil {
			err = e
		}
	}
	// The capturer never waits for a lock otherwise.
	if e := c.ckpt.BusyTimeout(0); e != nil && err == nil {
		err = e
	}
	switch {
	case busy(err):
		c.walSkip.Store(int64(frames) + max(limit/frameSize(c.pageSize)/4, 1))
		return nil
	case err == nil:
		// The next writer starts the WAL over, which due sees.
		c.walRestarts.Add(1)
	}
	return err
}

// stageLocked stages the WAL to its end, as c.ckpt takes the write lock
// of the WAL for a checkpoint of restartWAL: no commit comes until that
// checkpoint ends, so it copies only frames staged. The read the WAL is
// staged in is kept in place of the one kept before: it reads the WAL to its
// end, so the RESTART copies every frame, and holdAlone moves it before the
// RESTART starts the WAL over. When staging fails, or finds the WAL lost,
// the WAL is lost: the next step stages a full copy, whatever the count of
// commits says (it may have been set back to 0 meanwhile, see keep). Then
// the kept read goes, and the checkpoint goes on and copies frames not
// staged: should the process end before that step, the next start finds
// that the database does not go on from the staged files, and stages a full
// copy too. It runs inside the checkpoint, on the goroutine that holds mu.
func (c *Capturer) stageLocked() error {
	if stageLockedHook != nil {
		stageLockedHook()
	}
	_, err := c.capture()
	if err == nil && c.lost == nil {
		err = c.syncNames()
	}
	if err != nil {
		c.lose(fmt.Errorf("staging the WAL as a RESTART took its write lock failed: %w", err))
	}
	if c.lost == nil {
		return nil
	}
	c.letGo()
	return nil
}

// holdAlone keeps, in place of the read kept at the end of the WAL, one
// that reads the database file alone (WAL_READ_LOCK(0)), as the RESTART of
// restartWAL asks to start the WAL over (csqlite.Conn.OnWALRestart). SQLite
// asks only once every frame is copied into the database, holding the write
// lock of the WAL, so a read begun then reads the database alone, and every
// frame was staged (stageLocked). That read does not keep the WAL from
// starting over, which takes WAL_READ_LOCK(1) to (4), and it keeps what
// follows the RESTART safe until the next step keeps a read of its own: no
// checkpoint copies a frame while it lasts (copying takes WAL_READ_LOCK(0)
// exclusive), so a commit that comes after stays in the WAL, and the WAL
// starts over only while every frame in it was copied before, all of them
// staged. Without it, another process could commit, checkpoint that commit
// into the database and start the WAL over, after an index rebuilt
// meanwhile set the count of commits back to 0, and the capturer would miss
// the commit. When the new read does not read the database alone, it goes,
// the read kept before stays, and the RESTART fails.
func (c *Capturer) holdAlone() error {
	if c.pinned || !c.started || c.full || c.lost != nil {
		return nil
	}
	if c.holding {
		// SQLite asks again after each wait for the readers.
		if alone, err := c.hold.ReadsDatabaseAlone(); err != nil || alone {
			return err
		}
	}
	if err := beginRead(c.conn); err != nil {
		return err
	}
	alone, err := c.conn.ReadsDatabaseAlone()
	if err == nil && (!alone || !c.reached()) {
		err = errors.New("capture: a read begun as the WAL starts over reads frames of it")
	}
	if err != nil {
		c.conn.Exec("ROLLBACK")
		return err
	}
	c.keep()
	return nil
}

// syncNames makes the names of the staged files durable, which comes before
// a checkpoint lets their frames go.
func (c *Capturer) syncNames() error {
	if c.Durable() >= c.txid {
		return nil
	}
	if err := syncDir(c.dir); err != nil {
		return err
	}
	c.setDurable(c.txid)
	return nil
}

// passive checkpoints the WAL, of frames frames, PASSIVE: it never waits,
// and copies what no reader still uses. One that could not run, as when a
// checkpoint of another process runs, does not count: the next commit tries
// again.
func (c *Capturer) passive(frames uint32) error {
	_, _, err := c.checkpointMode(csqlite.CheckpointPassive)
	switch {
	case err == nil:
		c.ckptAt.Store(frames)
	case !busy(err):
		return err
	}
	return nil
}

// busy says whether err is SQLITE_BUSY.
func busy(err error) bool {
	var e *csqlite.Error
	return errors.As(err, &e) && e.Code() == 5
}

// checkpoint stages the WAL to its end under the driver's write lock of the
// file and checkpoints it PASSIVE, waiting for the lock until ctx is done.
// The read the WAL was staged in is kept: a commit of another process after
// the capture stays in the WAL, for the next capturer. When the WAL was
// lost, it stages a full copy instead, after the lock, so that writers do
// not wait for it, and leaves the checkpoint to a later one. With
// staging stopped at the limit, it only checkpoints. Call it without mu: it
// takes mu after the write lock.
func (c *Capturer) checkpoint(ctx context.Context) error {
	unlock, err := replhook.Lock(ctx, c.path)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.full {
		defer unlock()
		return c.truncate()
	}
	err = func() error {
		frames, err := c.capture()
		if err != nil || c.lost != nil {
			return err
		}
		// The names of the staged files are kept before the frames go.
		if err := syncDir(c.dir); err != nil {
			return err
		}
		c.setDurable(c.txid)
		return c.passive(frames)
	}()
	unlock()
	if err != nil || c.lost == nil {
		return err
	}
	return c.copyLost()
}

// truncate checkpoints the WAL. TRUNCATE starts it over, empty. With
// readers it cannot: the frames are still copied, and the next writer starts
// the WAL over. Call it holding the driver's write lock.
func (c *Capturer) truncate() error {
	if _, _, err := c.checkpointMode(csqlite.CheckpointTruncate); err != nil && !busy(err) {
		return err
	}
	return nil
}

// checkpointLost checkpoints without staging, when the WAL is long enough:
// once the WAL is lost, its frames are not staged. It does when no writer
// holds the driver's write lock: one that does checkpoints as it gives the
// lock back (committed). The full copy that follows is known in memory
// only: a start after the process ended finds that the database does not go
// on from the staged files, as the frames the checkpoint copies are in no
// staged file, and stages a full copy after them.
func (c *Capturer) checkpointLost() error {
	if err := c.beginRead(); err != nil {
		return err
	}
	h, err := c.conn.WALHeader()
	c.endRead()
	if err != nil || h.MaxFrame < c.opt.CheckpointFrames {
		return err
	}
	unlock, ok, err := replhook.TryLock(c.path)
	if err != nil || !ok {
		return err
	}
	defer unlock()
	return c.truncate()
}

// beginRead opens a read transaction on the capturer's connection, unless
// the start pinned one.
func (c *Capturer) beginRead() error {
	if c.pinned {
		return nil
	}
	return beginRead(c.conn)
}

// beginRead opens a read transaction on conn.
func beginRead(conn *csqlite.Conn) error {
	if err := conn.Exec("BEGIN"); err != nil {
		return err
	}
	s, _, err := conn.Prepare("SELECT 1 FROM sqlite_schema LIMIT 1")
	if err == nil {
		_, err = s.Step()
		s.Finalize()
	}
	if err != nil {
		conn.Exec("ROLLBACK")
	}
	return err
}

// endRead ends the read transaction of beginRead, unless the start pinned
// it. A read whose WAL is staged to its end is kept instead (keep).
func (c *Capturer) endRead() {
	switch {
	case c.pinned:
	case c.reached():
		c.keep()
	default:
		c.conn.Exec("ROLLBACK")
	}
}

// reached says whether what is staged reaches the end of the WAL the read
// transaction of c.conn sees, while staging goes on: then, kept, that read
// keeps every frame not staged in the WAL.
func (c *Capturer) reached() bool {
	if !c.started || c.full || c.lost != nil {
		return false
	}
	h, err := c.conn.WALHeader()
	return err == nil && h.Salt == c.gen && h.MaxFrame == c.pos
}

// keep keeps the read transaction of c.conn open, on c.hold, until the next
// read that reached the end of its WAL, and ends the one kept before. A
// read transaction keeps every frame of the WAL from being copied into the
// database past its end (a checkpoint copies no frame past the read mark of
// a reader, WAL_READ_LOCK(1) to (4)), or at all when it reads the database
// alone (WAL_READ_LOCK(0), taken when every frame was copied), and the WAL
// from starting over while it reads frames of it: starting over takes
// WAL_READ_LOCK(1) to (4) exclusive. So a commit that is not staged stays in
// the WAL until the next read stages it, whatever checkpoints another
// process runs, also one whose index of the WAL was rebuilt (walIndexRecover),
// which sets iChange, the count of commits capture checks, back to 0. The
// next read begins while this one is open, and ends it only once it staged
// its WAL to its end. Each step keeps a read: one reader of the WAL more,
// as long as the capturer runs, which a checkpoint that waits for the
// readers (restartWAL) moves to WAL_READ_LOCK(0) (holdAlone).
func (c *Capturer) keep() {
	c.letGo()
	c.conn, c.hold = c.hold, c.conn
	c.holding = true
}

// letGo ends the read transaction kept on c.hold.
func (c *Capturer) letGo() {
	if c.holding {
		c.holding = false
		c.hold.Exec("ROLLBACK")
	}
}

// walFile is the WAL, opened once.
func (c *Capturer) walFile() (*os.File, error) {
	if c.wal == nil {
		f, err := os.Open(c.path + "-wal")
		if err != nil {
			return nil, err
		}
		c.wal = f
	}
	return c.wal, nil
}

// lose records that the WAL can no longer be followed.
func (c *Capturer) lose(why error) {
	if c.lost == nil {
		c.lost = why
	}
}

// A version of a page in the WAL: frame n, whose checksum carries on from
// prev.
type version struct {
	n    uint32
	prev [2]uint32
}

// captureHook, when set by a test, runs as a capture starts, before it reads
// the WAL (true), and as it ends (false).
var captureHook func(start bool)

// scannedHook, when set by a test, runs once a capture scanned the frames
// of the WAL, before it stages them.
var scannedHook func()

// capture stages the frames committed since the last step. It returns the
// number of frames in the WAL. Once the WAL is lost it does nothing: the
// frames it would read no longer go on from what is staged.
func (c *Capturer) capture() (uint32, error) {
	if c.lost != nil {
		return 0, nil
	}
	if captureHook != nil {
		captureHook(true)
		defer captureHook(false)
	}
	if err := c.beginRead(); err != nil {
		return 0, err
	}
	defer c.endRead()
	h, err := c.conn.WALHeader()
	if err != nil {
		return 0, err
	}
	commits := h.Change - c.change
	from, cksum := c.pos, c.cksum
	switch {
	case h.Salt != c.gen:
		from = 0 // a new generation: all its frames are new
	case h.MaxFrame < c.pos:
		c.lose(fmt.Errorf("the WAL has %d frames, %d were staged", h.MaxFrame, c.pos))
		return 0, nil
	}
	if h.MaxFrame == from {
		if commits != 0 {
			c.lose(fmt.Errorf("%d commits are not in the WAL", commits))
		} else if h.Salt != c.gen {
			// The WAL started over and holds nothing yet.
			c.gen, c.pos, c.change = h.Salt, 0, h.Change
			c.moved()
		}
		return h.MaxFrame, nil
	}
	wal, err := c.walFile()
	if err != nil {
		return 0, err
	}
	wh, err := readWALHeader(wal)
	if err != nil || wh.salt != h.Salt || wh.pageSize != c.pageSize {
		c.lose(fmt.Errorf("the WAL file is not the WAL SQLite reads (%v)", err))
		return 0, nil
	}
	if from == 0 {
		cksum = wh.cksum
	}
	last := map[uint32]version{}
	var n, last1 uint32 // commits, and the commit of frame MaxFrame
	var repeat frame    // the last frame, if a commit frame: pgno and commit
	end, err := scanFrames(wal, wh, from, h.MaxFrame, cksum, func(f *frame) error {
		last[f.pgno] = version{f.n, f.prev}
		last1 = f.commit
		if f.commit == 0 {
			repeat = frame{}
			return nil
		}
		// With synchronous=FULL and no powersafe overwrite, SQLite
		// repeats the last frame of a commit up to a sector boundary
		// (walFrames). A repeat is not a commit of its own. A commit that
		// writes exactly that frame again is not counted either: the
		// count comes short, which stages a full copy, never misses a
		// commit.
		if f.pgno == repeat.pgno && f.commit == repeat.commit && bytes.Equal(f.data, c.commitPage) {
			return nil
		}
		n++
		repeat.pgno, repeat.commit = f.pgno, f.commit
		copy(c.commitPage, f.data)
		return nil
	})
	switch {
	case errors.Is(err, errFrame):
		c.lose(err)
		return 0, nil
	case err != nil:
		return 0, err
	case end != h.Checksum || last1 != h.Pages:
		c.lose(errors.New("the frames of the WAL end elsewhere than its header says"))
		return 0, nil
	case n != commits:
		c.lose(fmt.Errorf("%d commits since the last step, %d of them in the WAL", commits, n))
		return 0, nil
	}
	if scannedHook != nil {
		scannedHook()
	}
	if err := c.stageFrames(wal, wh, last, h, from); err != nil {
		if errors.Is(err, errFrame) {
			c.lose(err)
			return 0, nil
		}
		return 0, err
	}
	return h.MaxFrame, nil
}

// stageFrames stages as the next TXID the pages of last, the latest version
// of each page in frames from+1 to at.MaxFrame of the WAL whose header SQLite
// reads is at. Once the file is placed, it moves the hashes and the WAL
// position there, even if it then returns an error.
func (c *Capturer) stageFrames(wal *os.File, wh walHeader, last map[uint32]version, at csqlite.WALHeader, from uint32) error {
	size := at.Pages
	old := uint32(len(c.sums))
	lock := lsr.LockPage(uint32(c.pageSize))
	for p := old + 1; p <= size; p++ {
		if _, ok := last[p]; !ok && p != lock {
			return fmt.Errorf("page %d is new and not in the WAL: %w", p, errFrame)
		}
	}
	pgnos := make([]uint32, 0, len(last))
	for p := range last {
		if p <= size && p != lock {
			pgnos = append(pgnos, p)
		}
	}
	slices.Sort(pgnos)
	h := c.header(size)
	h.WALSalt, h.FrameFrom, h.FrameTo = at.Salt, from, at.MaxFrame
	hashes := make([]lsr.Hash, len(pgnos))
	sum := c.state.Sum
	for p := size + 1; p <= old; p++ {
		sum = sum.Sub(c.sums[p-1]) // the database got shorter
	}
	placed, s, err := stageFile(c.dir, c.mode, true, h, nil, func(put func(uint32, []byte) error) (lsr.Hash, error) {
		for i, p := range pgnos {
			v := last[p]
			data, err := readFrame(wal, wh, v.n, v.prev, c.frame)
			if err != nil {
				return lsr.Hash{}, err
			}
			hashes[i] = c.hasher.Page(p, data)
			if p <= old {
				sum = sum.Sub(c.sums[p-1])
			}
			sum = sum.Add(hashes[i])
			if err := put(p, data); err != nil {
				return lsr.Hash{}, err
			}
		}
		return sum, nil
	})
	if !placed {
		return err
	}
	c.addPending(h.MaxTXID, s.Size, false, h.Time)
	if err == nil {
		defer c.setDurable(h.MaxTXID)
	}
	if size < old {
		c.sums = c.sums[:size]
	} else {
		c.sums = append(c.sums, make([]lsr.Hash, size-old)...)
	}
	for i, p := range pgnos {
		c.sums[p-1] = hashes[i]
	}
	c.txid, c.state, c.time = h.MaxTXID, s.Post, h.Time
	c.gen, c.pos, c.cksum, c.change = at.Salt, at.MaxFrame, at.Checksum, at.Change
	c.moved()
	return err
}

// header is the header of the next staged file, for a database of size
// pages.
func (c *Capturer) header(size uint32) lsr.Header {
	return c.headerAfter(c.last(), size)
}

// last is where the last staged file leaves the database.
func (c *Capturer) last() Point {
	return Point{TXID: c.txid, State: c.state, Time: c.time}
}

// headerAfter is the header of a staged file that goes on from p, for a
// database of size pages. Its time is now, or the time of p or Plan.Since
// when the clock is behind them. The times never go back along the files,
// so the last file staged by a time t is found by halves (At): with a clock
// that went back, they hold at the last time until the clock passes it.
func (c *Capturer) headerAfter(p Point, size uint32) lsr.Header {
	return lsr.Header{
		Replica:  c.replica,
		MinTXID:  p.TXID + 1,
		MaxTXID:  p.TXID + 1,
		Pre:      p.State,
		Pages:    size,
		PageSize: uint32(c.pageSize),
		Time:     max(c.opt.Now().UnixMilli(), p.Time, c.since),
	}
}

// fullCopy stages every page of the database as the next TXID, a full
// file: a snapshot for TXID 1. why is the reason when the WAL was lost.
func (c *Capturer) fullCopy(why error) error {
	return c.fullCopyAfter(c.last(), why, nil, nil)
}

// fullCopyAfter stages every page of the database as a full file that goes
// on from from, as TXID from.TXID+1. Nothing of the capturer moves until
// the file has its name: a copy that fails before leaves staging where it
// was. clear, when not nil, runs before the file takes its name
// (stageFile). Once it has, took runs first, when not nil, and then the
// capturer goes on from the copy, even if it then returns an error.
func (c *Capturer) fullCopyAfter(from Point, why error, clear func() error, took func()) error {
	defer c.goLong()()
	if err := c.beginRead(); err != nil {
		return err
	}
	defer c.endRead()
	h, err := c.conn.WALHeader()
	if err != nil {
		return err
	}
	size, err := c.conn.PageCount()
	if err != nil {
		return err
	}
	lock := lsr.LockPage(uint32(c.pageSize))
	sums := make([]lsr.Hash, size)
	hdr := c.headerAfter(from, size)
	hdr.Full = true
	hdr.WALSalt, hdr.FrameFrom, hdr.FrameTo = h.Salt, h.MaxFrame, h.MaxFrame
	page := make([]byte, c.pageSize)
	placed, s, err := stageFile(c.dir, c.mode, true, hdr, clear, func(put func(uint32, []byte) error) (lsr.Hash, error) {
		var sum lsr.Hash
		for p := uint32(1); p <= size; p++ {
			if p == lock {
				continue
			}
			if err := c.conn.ReadPage(p, page); err != nil {
				return lsr.Hash{}, err
			}
			sums[p-1] = c.hasher.Page(p, page)
			sum = sum.Add(sums[p-1])
			if err := put(p, page); err != nil {
				return lsr.Hash{}, err
			}
		}
		return sum, nil
	})
	if !placed {
		return err
	}
	if took != nil {
		took()
	}
	c.addPending(hdr.MaxTXID, s.Size, true, hdr.Time)
	if err == nil {
		defer c.setDurable(hdr.MaxTXID)
	} else if d := c.Durable(); d > from.TXID {
		// The copy has its name, which the failed sync of the folder did
		// not make durable, and the names after from it took the place of
		// are gone: Durable covers only the names before it, until the
		// next sync of the folder (syncNames).
		c.setDurable(from.TXID)
	}
	c.txid, c.state, c.sums = hdr.MaxTXID, s.Post, sums
	c.time = hdr.Time
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	c.moved()
	cut := c.cutLost
	if cut != nil && why == errWALStopped {
		why = nil // the cut says what happened
	}
	c.lost, c.cutLost = nil, nil
	if why != nil || cut != nil {
		c.fullCopies++
		c.note(&FullCopyError{TXID: hdr.MaxTXID, Time: time.UnixMilli(hdr.Time), Why: why, Cut: cut})
	}
	return err
}

// A resumption is what prepareResume found: the database pinned goes on
// from the staged file last, which leaves it in then (the hash of each page
// there), with the frames of since after it.
type resumption struct {
	last  StagedFile
	then  []lsr.Hash
	since map[uint32]version
	db    pinnedDB
	wal   *os.File
	wh    walHeader
	from  uint32
}

// prepareResume says whether the database, as d read it pinned, goes on
// from the last staged file: it works out the state of the database where
// that file ends from the database file and the frames of the WAL up to
// where the file stopped, and holds it to the state the file leaves. It
// gives nil when it does not. It stages nothing.
func (c *Capturer) prepareResume(last StagedFile, d pinnedDB) (*resumption, error) {
	defer c.goLong()()
	if int(last.Header.PageSize) != c.pageSize {
		return nil, nil
	}
	h := d.wal
	size := d.state.Pages
	lock := lsr.LockPage(uint32(c.pageSize))
	page := make([]byte, c.pageSize)

	// The frames staged are those to the end of generation salt. Without
	// one of them in the WAL, the database file is where staging ended:
	// the WAL started over after a checkpoint of them all.
	salt, end := last.Header.WALSalt, last.Header.FrameTo
	same := h.Salt == salt && end > 0
	if same && h.MaxFrame < end {
		return nil, nil
	}
	from := uint32(0)
	if same {
		from = end
	}
	base := map[uint32]version{}  // the latest version of each page up to end
	since := map[uint32]version{} // and after it
	var wh walHeader
	var endCommit uint32
	var wal *os.File
	var err error
	if h.MaxFrame > 0 {
		if wal, err = c.walFile(); err != nil {
			return nil, err
		}
		if wh, err = readWALHeader(wal); err != nil || wh.salt != h.Salt || wh.pageSize != c.pageSize {
			return nil, nil
		}
		ck, err := scanFrames(wal, wh, 0, h.MaxFrame, wh.cksum, func(f *frame) error {
			if f.n <= from {
				base[f.pgno] = version{f.n, f.prev}
				endCommit = f.commit
			} else {
				since[f.pgno] = version{f.n, f.prev}
			}
			return nil
		})
		if errors.Is(err, errFrame) || err == nil && ck != h.Checksum {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
	}
	// The size of the database where staging ended.
	var then uint32
	if same {
		if then = endCommit; then == 0 {
			return nil, nil
		}
	} else {
		st, err := os.Stat(c.path)
		if err != nil {
			return nil, err
		}
		then = uint32(st.Size() / int64(c.pageSize))
	}
	// Its state there: the pages written since were what the frames up to
	// end, or else the database file, hold.
	db, err := os.Open(c.path)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	thenSums := make([]lsr.Hash, then)
	var was lsr.Hash
	for p := uint32(1); p <= then; p++ {
		if p == lock {
			continue
		}
		if _, ok := since[p]; !ok && p <= size {
			thenSums[p-1] = d.sums[p-1]
			was = was.Add(d.sums[p-1])
			continue
		}
		data := page
		if v, ok := base[p]; ok {
			if data, err = readFrame(wal, wh, v.n, v.prev, c.frame); err != nil {
				return nil, nil
			}
		} else if err := readFull(db, page, int64(p-1)*int64(c.pageSize)); err != nil {
			return nil, nil
		}
		thenSums[p-1] = c.hasher.Page(p, data)
		was = was.Add(thenSums[p-1])
	}
	if (lsr.State{Sum: was, Pages: then, PageSize: uint32(c.pageSize)}) != last.Post {
		return nil, nil
	}
	return &resumption{last: last, then: thenSums, since: since, db: d, wal: wal, wh: wh, from: from}, nil
}

// resume goes on from the staged file r.last, staging the frames after
// it.
func (c *Capturer) resume(r *resumption) error {
	defer c.goLong()()
	h := r.db.wal
	c.txid, c.state, c.sums = r.last.TXID(), r.last.Post, r.then
	c.time = r.last.Header.Time
	if len(r.since) > 0 {
		if err := c.stageFrames(r.wal, r.wh, r.since, h, r.from); err != nil {
			return err
		}
		if c.state != r.db.state {
			return fmt.Errorf("capture: resuming: the state is %v after the frames, the database's is %v", c.state, r.db.state)
		}
	}
	c.sums = r.db.sums
	c.state = r.db.state
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	c.moved()
	return nil
}

// at goes on from r.TXID if the database, as d read it, is in r.State. It
// then stages a file of no page as the next TXID, which says where in the
// WAL staging goes on, for a start after a crash. With page1, page 1 of
// that state, a database that is there but for page 1 goes on from it too,
// with its page 1 staged as the next TXID.
func (c *Capturer) at(r Point, page1 []byte, d pinnedDB) (bool, error) {
	defer c.goLong()()
	h := d.wal
	if d.state == r.State {
		c.txid, c.state, c.sums = r.TXID, r.State, slices.Clone(d.sums)
		c.time = r.Time
		c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
		c.moved()
		return true, c.stagePages(nil, d.state.Pages, h)
	}
	then, ok := d.butPage1(c, r.State, page1)
	if !ok {
		return false, nil
	}
	c.txid, c.state, c.sums = r.TXID, r.State, slices.Clone(d.sums)
	c.time = r.Time
	c.sums[0] = then
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	c.moved()
	return true, c.stagePages(d.page1, d.state.Pages, h)
}

// stagePages stages page1, page 1 of the database of size pages now, or no
// page when nil, as the next TXID: the database the WAL header h
// describes, where the staged files are but for that page.
func (c *Capturer) stagePages(page1 []byte, size uint32, h csqlite.WALHeader) error {
	hdr := c.header(size)
	hdr.WALSalt, hdr.FrameFrom, hdr.FrameTo = h.Salt, h.MaxFrame, h.MaxFrame
	sum := c.state.Sum
	var hash lsr.Hash
	if page1 != nil {
		hash = c.hasher.Page(1, page1)
		sum = sum.Sub(c.sums[0]).Add(hash)
	}
	placed, s, err := stageFile(c.dir, c.mode, true, hdr, nil, func(put func(uint32, []byte) error) (lsr.Hash, error) {
		if page1 != nil {
			return sum, put(1, page1)
		}
		return sum, nil
	})
	if !placed {
		return err
	}
	c.addPending(hdr.MaxTXID, s.Size, false, hdr.Time)
	if err == nil {
		defer c.setDurable(hdr.MaxTXID)
	}
	if page1 != nil {
		c.sums[0] = hash
	}
	c.txid, c.state, c.time = hdr.MaxTXID, s.Post, hdr.Time
	return err
}

// setDurable records that the names of the staged files up to txid are
// synced, and signals Staged.
func (c *Capturer) setDurable(txid uint64) {
	was := c.durable.Swap(txid)
	select {
	case c.staged <- struct{}{}:
	default:
	}
	// The chain start moved on from a file counted: the maintenance has
	// that file to do. c.mu is held, so what it tells waits for the next
	// step.
	c.keptMu.Lock()
	var err error
	if n := len(c.inRun); txid != was && n > 0 && c.inRun[n-1].TXID == was {
		err = c.maintain()
	}
	tells := c.takeTells()
	c.keptMu.Unlock()
	for _, e := range append(tells, err) {
		if e != nil {
			c.note(e)
		}
	}
}

// Numbering is how many times Damaged gave the TXIDs after a damaged file
// out again: a TXID of another numbering may be of another state.
func (c *Capturer) Numbering() int { return int(c.numberingNow.Load()) }

// Durable is the last TXID staged whose name is synced: a crash keeps the
// files up to it.
func (c *Capturer) Durable() uint64 { return c.durable.Load() }

// Staged gets a value when Durable moves on.
func (c *Capturer) Staged() <-chan struct{} { return c.staged }

// The size of a staged file not uploaded yet.
type stagedSize struct {
	txid uint64
	size int64
	full bool  // a full copy
	at   int64 // when it was staged, in Unix milliseconds
}

// goOn stages the full copy that follows a stop at the limit, once nothing
// staged is pending.
func (c *Capturer) goOn() error {
	if !c.full || c.pendingCount() > 0 {
		return nil
	}
	c.full = false
	c.stopped.Store(nil)
	return c.fullCopy(c.lost)
}

func (c *Capturer) addPending(txid uint64, size int64, full bool, at int64) {
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	if txid > c.acked {
		c.pending = append(c.pending, stagedSize{txid, size, full, at})
		c.pendingBytes.Add(size)
		c.setOldest()
	}
}

// setOldest sets oldest from pending. sizeMu is held.
func (c *Capturer) setOldest() {
	var at int64
	if len(c.pending) > 0 {
		at = max(c.pending[0].at, 1)
	}
	c.oldest.Store(at)
}

// Lag is how long before now the oldest staged file not uploaded was
// staged, 0 for none. It takes no lock a writer holds.
func (c *Capturer) Lag(now time.Time) time.Duration {
	at := c.oldest.Load()
	if at == 0 {
		return 0
	}
	return max(now.Sub(time.UnixMilli(at)), 0)
}

// countPending finds the staged files after uploaded, the last TXID
// uploaded.
func (c *Capturer) countPending(uploaded uint64) error {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	var pending []stagedSize
	var bytes int64
	for _, e := range entries { // in TXID order: the names are zero-padded hex
		_, max, ok := parseName(e.Name())
		if !ok || max <= uploaded {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		h, err := readHeader(filepath.Join(c.dir, e.Name()))
		if err != nil {
			return err
		}
		pending = append(pending, stagedSize{max, info.Size(), h.Full, h.Time})
		bytes += info.Size()
	}
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	c.acked, c.pending = uploaded, pending
	c.pendingBytes.Store(bytes)
	c.setOldest()
	return nil
}

// counted is the size of the staged files not uploaded that count against
// Options.Limit: all but the last full copy.
func (c *Capturer) counted() int64 {
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	last := -1
	for i, s := range c.pending {
		if s.full {
			last = i
		}
	}
	var n int64
	for i, s := range c.pending {
		if i != last {
			n += s.size
		}
	}
	return n
}

func (c *Capturer) pendingCount() int {
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	return len(c.pending)
}

// Pending is the size of the staged files not uploaded yet.
func (c *Capturer) Pending() int64 { return c.pendingBytes.Load() }

// A Counted is a staged file this run counts: the replica holds the object
// uploaded from it, of SHA-256 SHA256 and Size bytes. Kept says it has its
// KeptName.
type Counted struct {
	TXID   uint64
	SHA256 history.Digest
	Size   int64
	Kept   bool
}

// mergeKeep is the default of Options.MergeKeep.
const mergeKeep = 64 << 20

// Count records that the staged file of f.TXID counts, the replica holding
// the object uploaded from it: it is no longer pending, nor counts against
// Options.Limit, and the maintenance of the staging folder runs (maintain).
// Files count in TXID order.
func (c *Capturer) Count(f Counted) error {
	c.uploaded(f.TXID)
	c.keptMu.Lock()
	if n := len(c.inRun); n > 0 && c.inRun[n-1].TXID >= f.TXID {
		c.keptMu.Unlock()
		return fmt.Errorf("capture: the staged file of TXID %d counts after the one of TXID %d", f.TXID, c.inRun[n-1].TXID)
	}
	c.inRun = append(c.inRun, f)
	return c.maintained(c.maintain())
}

// Named records that a confirmed version of the head names the TXIDs up to
// named, and that the merged files it names hold those up to merged, and
// runs the maintenance of the staging folder (maintain).
func (c *Capturer) Named(named, merged uint64) error {
	c.keptMu.Lock()
	c.named, c.merged = max(c.named, named), max(c.merged, merged)
	return c.maintained(c.maintain())
}

// Passing readies the staging folder for a version of the head whose floor
// passes the log objects of the TXIDs after from up to to: the maintenance
// runs, which removes the files of those TXIDs it can, then the folder is
// synced when a file was removed since it last was, so that no file the
// floor passes comes back after a crash, with no object left to compare it
// with. It gives the first of those TXIDs a staged or kept file of this
// replica still holds, the chain start aside: the floor stops before it.
// 0 for none.
func (c *Capturer) Passing(from, to uint64) (uint64, error) {
	c.keptMu.Lock()
	err := c.maintain()
	var first uint64
	if err == nil {
		first, err = c.stillStaged(from, to)
	}
	if err == nil && c.unsynced {
		if err = syncDir(c.dir); err == nil {
			c.unsynced = false
		}
	}
	return first, c.maintained(err)
}

// stillStaged is the first TXID after from up to to a staged or kept file of
// this replica holds, the chain start aside, 0 for none. keptMu is held.
func (c *Capturer) stillStaged(from, to uint64) (uint64, error) {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return 0, err
	}
	durable := c.Durable()
	var first uint64
	for _, e := range entries {
		base := strings.TrimSuffix(e.Name(), keptSuffix)
		lo, hi, ok := parseName(base)
		if !ok || hi <= from || lo > to || lo == durable && hi == durable && base == e.Name() {
			continue
		}
		// A file that does not read is no file of this replica: the next
		// start moves it aside, never comparing it.
		if h, err := readHeader(filepath.Join(c.dir, e.Name())); err != nil || h.Replica != c.replica {
			continue
		}
		if t := max(lo, from+1); first == 0 || t < first {
			first = t
		}
	}
	return first, nil
}

// maintained lets keptMu go, which is held, tells OnError what maintain
// had to tell, and gives err.
func (c *Capturer) maintained(err error) error {
	tells := c.takeTells()
	c.keptMu.Unlock()
	for _, e := range tells {
		c.report(e)
	}
	return err
}

// takeTells gives what maintain had to tell, and forgets it. keptMu is
// held.
func (c *Capturer) takeTells() []error {
	t := c.tells
	c.tells = nil
	return t
}

// forget takes the files moved off the files this run counted.
func (c *Capturer) forget(moved []Aside) {
	gone := map[string]bool{}
	for _, a := range moved {
		gone[a.Name] = true
	}
	c.keptMu.Lock()
	defer c.keptMu.Unlock()
	c.inRun = slices.DeleteFunc(c.inRun, func(f Counted) bool {
		name := FileName(f.TXID, f.TXID)
		if f.Kept {
			name = KeptName(name)
		}
		return gone[name]
	})
}

// uploaded takes the staged files up to txid off the pending ones.
func (c *Capturer) uploaded(txid uint64) {
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	if txid > c.acked {
		c.acked = txid
		i := 0
		for i < len(c.pending) && c.pending[i].txid <= txid {
			c.pendingBytes.Add(-c.pending[i].size)
			i++
		}
		c.pending = slices.Delete(c.pending, 0, i)
		c.setOldest()
	}
}

// maintain does to each file this run counted what the maintenance table
// says (history.KeepIn), the only removes and renames of the staging folder
// while staging runs. The file of Durable is the chain start, which a
// restart goes on from. A file counted that no confirmed head names yet
// stays as it is: the next start finds the object of the tail by it. One
// that one names takes its KeptName while a merge reads it, and is removed
// once none does: once the merged files a confirmed head names hold its
// TXID, or past the newest Options.MergeKeep bytes of those they do not
// hold yet. A kept name that is taken already is never written over: the
// staged file keeps its name, and OnError is told once. Every other file
// of the folder stays as it is, for the next start to decide: files not
// counted, of other runs or replicas, and kept files this run did not
// make. Neither a rename nor a remove is synced. keptMu is held.
func (c *Capturer) maintain() error {
	durable := c.Durable()
	limit := c.opt.MergeKeep
	if limit == 0 {
		limit = mergeKeep
	}
	// The files a merge reads, the newest first.
	from := len(c.inRun)
	var bytes int64
	for i := len(c.inRun) - 1; i >= 0; i-- {
		f := c.inRun[i]
		if f.TXID <= c.merged || bytes+f.Size > limit {
			break
		}
		bytes += f.Size
		from = i
	}
	var err error
	n := 0
	for i, f := range c.inRun {
		if err == nil {
			var gone bool
			gone, err = c.maintainOne(&f, durable, i >= from)
			if gone {
				continue
			}
		}
		c.inRun[n] = f
		n++
	}
	clear(c.inRun[n:])
	c.inRun = c.inRun[:n]
	return err
}

// maintainOne does to the counted file f what the maintenance table says,
// merge saying a merge reads it, and says whether it left the folder.
func (c *Capturer) maintainOne(f *Counted, durable uint64, merge bool) (bool, error) {
	name := filepath.Join(c.dir, FileName(f.TXID, f.TXID))
	if f.Kept {
		name = KeptName(name)
	}
	v, err := decideKeep(name, history.KeepIn{Start: f.TXID == durable, Counted: true, Kept: f.Kept,
		Named: f.TXID <= c.named, Merge: merge, Ours: true})
	if err != nil {
		return false, err
	}
	switch v {
	case history.KeepRemove:
		err = remove(name)
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			delete(c.taken, name)
		}
		c.unsynced = c.unsynced || err == nil
	case history.KeepRename:
		err = keepName(name)
		switch {
		case err == nil:
			f.Kept = true
			delete(c.taken, name)
			return false, nil
		case errors.Is(err, fs.ErrExist):
			if !c.taken[name] {
				c.taken[name] = true
				c.tells = append(c.tells, fmt.Errorf("capture: %s stays as it is: %s is there, which this run did not make (%w)", name, KeptName(name), err))
			}
			return false, nil
		}
	default:
		return false, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		// Removed or moved by another hand: nothing left to do to it.
		return true, fmt.Errorf("capture: the staged file %s this run counted is gone: %w", name, err)
	}
	return err == nil, err
}

// Damaged stages again from at, where the replica goes on, once the staged
// file of TXID at.TXID+1, which goes on from it, was found damaged as it
// was read for its upload (why): the database as it is now is staged as a
// full copy of that TXID in its place. The damaged file and the staged
// files after it, which went on from what it held, were never uploaded
// (uploads go in TXID order): they are moved into a folder aside, never
// removed, a full copy among them that restores alone too. The full copy
// is told (FullCopyError), and the move (Options.OnMoved). A copy that
// cannot be written changes nothing: staging goes on after the files
// there.
//
// The copy is written and synced under a temporary name first, then the
// files move aside, then the copy takes the name of the damaged file,
// never over a file: a crash in between leaves the files after at in the
// staging folder, or aside with no file at at.TXID+1, and the next start
// decides on what it finds, as on any staged file.
func (c *Capturer) Damaged(ctx context.Context, at Point, why error) error {
	if err := c.mu.LockCtx(ctx); err != nil {
		return err
	}
	// The TXIDs after at may be given out again: Last says nothing
	// meanwhile.
	c.renumbering.Store(true)
	err := c.damaged(at, why)
	c.publish()
	c.renumbering.Store(false)
	later := c.later
	c.later = nil
	c.mu.Unlock()
	for _, e := range later {
		c.report(e)
	}
	return err
}

func (c *Capturer) damaged(at Point, why error) error {
	if c.closed {
		return errors.New("capture: closed")
	}
	if at.TXID >= c.txid {
		return fmt.Errorf("capture: the staged file of TXID %d is damaged, and the last one staged is TXID %d", at.TXID+1, c.txid)
	}
	// Until the copy has the name of the damaged file, the capturer goes on
	// from the files staged after it as before, the WAL position and the
	// hash of each page theirs: a copy that fails changes nothing, and the
	// next upload finds the damaged file again.
	// The files after at go aside. When only the sync of the staging folder
	// fails after the folder aside synced, every file is durable aside: the
	// copy takes its name, and the error is returned after. Any other
	// failure of the move places no copy.
	var syncErr error
	clear := func() error {
		files, err := entries(c.dir)
		if err != nil {
			return err
		}
		var aside []Aside
		for _, e := range files {
			// What the replica goes on from (uploaded and kept files
			// among them) stays.
			in := history.KeepIn{Why: history.KeepOnDamage, Kept: e.Kept,
				Ours:  e.Err == nil && e.File.Header.Replica == c.replica,
				After: e.Err != nil || e.File.Min() > at.TXID}
			if v, err := decideKeep(filepath.Join(c.dir, e.Name), in); err != nil {
				return err
			} else if v != history.KeepAside {
				continue
			}
			why := "staged after the damaged file, not uploaded"
			switch {
			case e.Err != nil:
				why = "damaged or not readable: " + e.Err.Error()
			case e.File.Min() == at.TXID+1:
				why = "damaged, not uploaded"
			}
			aside = append(aside, Aside{Name: e.Name, Why: why})
		}
		m, err := moveAside(c.path, c.dir, "damaged", aside, c.opt.Now())
		c.forget(m.Files)
		var fse *fromSyncError
		if errors.As(err, &fse) {
			// Durable aside: the copy may take the name of the damaged
			// file. The move is not told, since a crash may leave the
			// files in the staging folder too.
			syncErr, err = err, nil
		} else if err == nil && len(m.Files) > 0 && c.opt.OnMoved != nil {
			c.opt.OnMoved(m)
		}
		return err
	}
	why = fmt.Errorf("the staged file of TXID %d was damaged on the local disk, and was not uploaded: %w", at.TXID+1, why)
	// Staged commits after at that a cut took are only in the files that go
	// aside, never uploaded: told here, with the numbering they are of, as
	// the TXIDs after at are given out again. Those up to at stay in the
	// report of the cut, which the replica holds.
	if cut := c.cutLost; cut != nil && cut.Staged != LossNone && cut.To.TXID > at.TXID {
		verb := "cut"
		if cut.Staged == LossMaybe {
			verb = "may have cut"
		}
		why = fmt.Errorf("%w, and a failed sync of the WAL %s the commits of TXID %d to %d (numbering %d), which the database lost and only the staged files moved aside hold",
			why, verb, max(cut.From.TXID, at.TXID+1), cut.To.TXID, cut.Generation)
	}
	err := c.fullCopyAfter(at, why, clear, func() {
		c.sizeMu.Lock()
		keep := 0
		for keep < len(c.pending) && c.pending[keep].txid <= at.TXID {
			keep++
		}
		for _, p := range c.pending[keep:] {
			c.pendingBytes.Add(-p.size)
		}
		c.pending = c.pending[:keep]
		c.setOldest()
		c.sizeMu.Unlock()
		// Staging that stopped at the limit goes on: what made it stop goes.
		c.full = false
		c.stopped.Store(nil)
		// The TXIDs after at go, never uploaded: a cut that took staged
		// commits took those up to at from the replica's view.
		for n := len(c.ends); n > 0 && c.ends[n-1].txid > at.TXID; n-- {
			c.ends = c.ends[:n-1]
		}
		// The staged commits a cut took after at are in why. The rest of
		// the report stays, of the numbering before, and is told with the
		// copy.
		switch cut := c.cutLost; {
		case cut == nil || cut.Staged == LossNone:
		case cut.From.TXID > at.TXID:
			c.cutLost = nil
			if cut.Unstaged != LossNone {
				c.cutLost = &CutError{Unstaged: cut.Unstaged, Replica: cut.Replica, Generation: cut.Generation}
			}
		case cut.To.TXID > at.TXID:
			cut.To = Point{TXID: at.TXID, Time: at.Time}
		}
		c.numbering++
		c.numberingNow.Store(int64(c.numbering))
	})
	return errors.Join(err, syncErr)
}

// Unlock lets another process stage the database, after Close with
// Options.Hold. It does nothing more when called again.
func (c *Capturer) Unlock() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed && c.unlock != nil {
		c.unlock()
		c.unlock = nil
	}
}

// openConn opens a connection of the capturer to the database path. It
// leaves the WAL as it is when it closes as the last connection of the
// database, where SQLite would checkpoint it with no lock that keeps
// another process's commit out: a commit not staged would go into the
// database, and the next capturer would stage a full copy where it stages
// that commit from the WAL. The capturer checkpoints with checkpoints of
// its own, beside the read it keeps (keep). The VFS refuses such a
// checkpoint to any connection while a process replicates the file
// (replhook.ExclusiveGuard): this holds also once the lock of the staging
// is let go.
func openConn(path string, flags int) (*csqlite.Conn, error) {
	conn, err := csqlite.Open(path, flags, "")
	if err != nil {
		return nil, err
	}
	if err := conn.NoCheckpointOnClose(); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// checkpointMode checkpoints the database on c.ckpt in mode. A connection
// that has not read the database since the WAL was made does not know the
// database is in WAL mode, and its checkpoint does nothing (log -1): it
// reads the database once, and checkpoints again.
func (c *Capturer) checkpointMode(mode int) (log, ckpt int, err error) {
	log, ckpt, err = c.ckpt.Checkpoint(mode)
	if err != nil || log >= 0 {
		return log, ckpt, err
	}
	if err := beginRead(c.ckpt); err != nil {
		return log, ckpt, err
	}
	c.ckpt.Exec("ROLLBACK")
	return c.ckpt.Checkpoint(mode)
}

// standalone is the Start of a capturer with none, of no replica: it goes
// on from the last staged file when the database goes on from it, from a
// full copy after it when it does not, with every file of the folder moved aside, and from a snapshot when
// none is staged.
func standalone(l Local) (Plan, error) {
	if len(l.Staged) == 0 {
		_, err := l.Snapshot([16]byte{})
		return Plan{How: FromSnapshot}, err
	}
	last := l.Staged[len(l.Staged)-1]
	p := Plan{Replica: last.Header.Replica}
	if l.GoesOn {
		p.How, p.From = GoOn, last.Name
		return p, nil
	}
	p.How, p.At = Full, Point{TXID: last.TXID(), State: last.Post}
	p.Why = errors.New("the database is not where the staged files end")
	for _, e := range l.Entries {
		p.Aside = append(p.Aside, Aside{Name: e.Name, Why: "standalone"})
	}
	return p, nil
}
