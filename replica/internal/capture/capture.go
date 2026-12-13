// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package capture copies each change of a database in WAL mode into LTX
// files in a local staging folder, from which the replicator uploads them,
// and runs the database's checkpoints, so that no frame is checkpointed
// before it is copied.
//
// Every Interval the capturer opens a read transaction and reads the
// WAL header SQLite sees in it: the generation of the WAL (its salts), its
// last committed frame (mxFrame) and a count of the commits made (iChange,
// one more for each commit of any process, kept when the WAL starts over).
// It reads the frames after the last one it staged up to that frame,
// checks each as SQLite's recovery does, and stages the pages as one LTX
// file of the next TXID, synced before it counts. A frame after mxFrame,
// of a transaction that has not committed, is never read.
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
// with a read transaction. The last staged file says where in the WAL
// staging stopped and the checksum of the database there. The capturer
// reads the database pinned, works out its checksum at that point, and goes
// on from there only if it is the same. Otherwise it stages a full copy.
// The commits after the attach are in the WAL after the pinned state: no
// one checkpoints but the capturer, which waits for the start to end, and a
// statement that started before the attach, which the count of commits
// finds (a full copy follows then).
package capture

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"

	// The driver fills in replhook.
	_ "github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
)

// Options are the options of Open.
type Options struct {
	// Interval is the time between two reads of the WAL. Default 1s.
	Interval time.Duration
	// CheckpointFrames is how many frames the WAL grows by before the
	// capturer checkpoints it. Default 4000 (about 16 MB of 4 KiB pages): at 1000, as
	// SQLite's automatic checkpoints, a write costs about a tenth more.
	CheckpointFrames uint32
	// Limit is the most bytes of level 0 files staged and not uploaded yet
	// (see Done): past it, staging stops until they are uploaded, and a full
	// copy of the database follows them. Checkpoints go on, so the WAL
	// stays bounded. The last full copy, which staging goes on from, does
	// not count, and the step that passes the limit stages no more after
	// that one read of the WAL. 0 is no limit.
	Limit int64
	// Uploaded is the last TXID uploaded when Open runs. Plan.Uploaded
	// moves it on.
	Uploaded ltx.TXID
	// OnError, if set, gets the errors of the reads made in the background,
	// and an error under ErrFullCopy for each full copy staged because the
	// WAL could not be followed. Open, Close and the goroutine of the
	// background steps call it with no lock of the capturer held. It should
	// return soon, as a log does, and must not call Close, which waits for
	// that goroutine, nor wait for a write to the database: the caller of
	// Close may hold the write lock.
	OnError func(error)
	// Start, if set, is called once Open has the database and the lock of
	// its staging, before it attaches the database, with what Open found.
	// An error stops Open. The Plan says how Open goes on.
	Start func(State) (Plan, error)
	// Hold keeps the staging folder locked after Close, until Unlock, so
	// that the caller can upload what Close staged, and call Done, before
	// another process stages the database.
	Hold bool
	// Locked, when not nil, is the lock of the staging of the database,
	// taken by the caller, which Open uses instead of taking it: the
	// capturer lets it go as it would its own, also when Open fails.
	Locked *StagingLock
}

// A StagedFile is a staged LTX file, of one TXID.
type StagedFile struct {
	Min, TXID ltx.TXID     // the first and last TXID it holds: one but after a restore
	Pre, Post ltx.Checksum // the checksums of the database before and after it
	Time      time.Time    // when it was staged, as its header says
}

// A Restart starts the staged files over: a full copy of the database as
// TXID+1, whose pre-apply checksum is Post (a snapshot for TXID 0).
type Restart struct {
	TXID ltx.TXID
	Post ltx.Checksum
}

// State is what Open finds before it attaches the database, for
// Options.Start.
type State struct {
	// Staged are the staged files in TXID order (their headers and
	// trailers, not checked).
	Staged []StagedFile
	// Empty says the database is new: a page or none, nothing in
	// sqlite_schema and a schema cookie of 0 (no change of the schema ever
	// came), read with the WAL. user_version, application_id and the frames
	// that wrote them do not count: a Fill brings its own.
	Empty bool
	// Tables says sqlite_schema holds a table.
	Tables bool
	// PageSize is the page size of the database.
	PageSize int
}

// A Plan says how Open goes on. The zero Plan goes on from the staged
// files, or stages a full copy as the first TXID when there are none.
type Plan struct {
	// Fill, when not "", is a database file in rollback journal mode that
	// Open copies into the database (SQLite's backup, one transaction), with
	// the driver's write lock held, once it finds the database still empty
	// (else ErrNotEmpty). The page sizes must be the same. Fill is the
	// state At (whose page 1 is Page1), or the one Restart stages after.
	// Before the copy, Open writes a mark with that state and Page1
	// (WriteFill), which the caller drops once Open returned: after a
	// crash, the next Open goes on from the mark (At with AtCopy, and
	// Page1).
	Fill string
	// Restart, when set, drops the staged files and stages a full copy.
	Restart *Restart
	// At, when set, goes on from TXID At.TXID with no copy, when the
	// database's checksum is At.Post: the staged files up to it go. Else
	// Open stages a full copy as At.TXID+1 when AtCopy, an error under
	// ErrFullCopy is reported, and the staged files go, and it fails with
	// an error under ErrNotAt when not.
	At     *Restart
	AtCopy bool
	// Page1, when not nil, is page 1 of At. A database that is At but for
	// page 1, as after a Fill (SQLite gives the copy the schema cookie and
	// the change counter of the database it copies into), goes on from At
	// with its page 1 staged as the next TXID.
	Page1 []byte
	// Uploaded, when above 0, is the last TXID uploaded now, past
	// Options.Uploaded.
	Uploaded ltx.TXID
}

// ErrNotEmpty is the error of Open when the database is no longer empty
// as it copies Plan.Fill into it.
var ErrNotEmpty = errors.New("capture: the database is not empty")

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

// ErrFullCopy is under the error reported for a full copy of the database
// staged because the WAL went on in a way the capturer could not follow, or
// the database is not where the staged files end.
var ErrFullCopy = errors.New("capture: staged a full copy of the database")

// A FullCopyError is the error reported for a full copy, under
// ErrFullCopy: the TXID and the time of the copy, and why it was staged.
type FullCopyError struct {
	TXID ltx.TXID
	Time time.Time
	Why  error
}

func (e *FullCopyError) Error() string {
	return fmt.Sprintf("%v (TXID %s): %v", ErrFullCopy, e.TXID, e.Why)
}

func (e *FullCopyError) Unwrap() []error { return []error{ErrFullCopy, e.Why} }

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
	// fullMarked says the mark that the next stage is a full copy is
	// written (writeFullMark): the next full copy drops it.
	fullMarked bool

	pageSize   int
	txid       ltx.TXID       // of the last staged file
	post       ltx.Checksum   // the checksum of the database it leaves
	sums       []ltx.Checksum // the checksum of each page there, of pgno-1, 0 for the lock page
	summer     *pageSummer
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
	acked   ltx.TXID     // the last TXID uploaded
	pending []stagedSize // the files staged after acked, in TXID order
	// pendingBytes is the size of pending, written with sizeMu held and
	// read without it (Pending): a writer holds sizeMu as it commits, and
	// sqlite.Stats waits for no writer. oldest is the time of the first of
	// pending, in Unix milliseconds, 0 for none (Lag).
	pendingBytes atomic.Int64
	oldest       atomic.Int64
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
	conn, err := openConn(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenURI|csqlite.OpenNoMutex)
	if err != nil {
		if opt.Locked != nil {
			opt.Locked.Unlock()
		}
		return nil, err
	}
	c := &Capturer{opt: opt, conn: conn, summer: newPageSummer(), mu: newLock(), snapMu: newLock(), done: make(chan struct{}), staged: make(chan struct{}, 1)}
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
	// A snapshot left by an earlier process is not uploaded: after a
	// restart its TXIDs may name other states.
	if err := os.RemoveAll(SnapshotDir(c.path)); err != nil {
		return err
	}
	// Nor is what a compaction killed on the way left, which may take the
	// room staging needs.
	if err := dropCompactions(c.path); err != nil {
		return err
	}
	var plan Plan
	if c.opt.Start != nil {
		files, err := stagedFiles(c.dir)
		if err != nil {
			return err
		}
		empty, err := c.empty()
		if err != nil {
			return err
		}
		tables, err := c.tables()
		if err != nil {
			return err
		}
		if plan, err = c.opt.Start(State{Staged: files, Empty: empty, Tables: tables, PageSize: c.pageSize}); err != nil {
			return err
		}
		if plan.Uploaded > c.opt.Uploaded {
			c.opt.Uploaded = plan.Uploaded
		}
	}
	// Before anything is staged, for the limit.
	if err := c.countPending(); err != nil {
		return err
	}
	// A writer of the driver does not wait for the start (committed).
	defer c.goLong()()
	c.detach, err = replhook.AttachOpen(ctx, c.path, c.committed, func() error {
		if plan.Fill != "" {
			if err := c.fill(plan); err != nil {
				return err
			}
		}
		return c.pinStart()
	})
	if err != nil {
		return err
	}
	err = c.start(plan)
	// The read of the start, which staged the database to its end, is kept.
	c.started = err == nil
	c.unpin()
	if err != nil {
		return err
	}
	// The last staged file may be from before a crash that left its name
	// unsynced, and the folders may be new.
	if err := syncUp(c.path); err != nil {
		return err
	}
	c.setDurable(c.txid)
	return c.countPending()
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

// tables says sqlite_schema holds a table (State.Tables).
func (c *Capturer) tables() (bool, error) {
	if err := c.beginRead(); err != nil {
		return false, err
	}
	defer c.endRead()
	s, _, err := c.conn.Prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' LIMIT 1")
	if err != nil {
		return false, err
	}
	defer s.Finalize()
	return s.Step()
}

// fill copies the database p.Fill into the database, which must be empty
// (Plan.Fill). Call it holding the driver's write lock.
func (c *Capturer) fill(p Plan) error {
	if empty, err := c.empty(); err != nil {
		return err
	} else if !empty {
		return ErrNotEmpty
	}
	state := p.At
	if state == nil {
		state = p.Restart
	}
	if state == nil {
		return errors.New("capture: a Fill without its state")
	}
	src, err := csqlite.Open(p.Fill, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
	if err != nil {
		return err
	}
	defer src.Close()
	// After the empty check above: only a database that holds nothing may
	// be called one that can be deleted.
	ps, err := pragma(src, "page_size")
	if err != nil {
		return err
	}
	if n, err := strconv.Atoi(ps); err != nil {
		return err
	} else if n != c.pageSize {
		return &PageSizeError{Fill: n, Database: c.pageSize}
	}
	if err := WriteFill(c.path, FillMark{TXID: state.TXID, Post: state.Post, Page1: p.Page1}); err != nil {
		return err
	}
	if fillWindow != nil {
		fillWindow()
	}
	// The write lock of the driver keeps this process out, not another
	// program: the backup takes SQLite's write lock of the database first,
	// copying nothing, and another connection makes sure the database is
	// still empty before it copies. A write that came in between stays.
	err = c.conn.Backup(src, func() error {
		if empty, err := emptyAt(c.path); err != nil {
			return err
		} else if !empty {
			return ErrNotEmpty
		}
		return nil
	})
	if errors.Is(err, ErrNotEmpty) {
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

// closeWindow, when set by a test, runs as Close ends, before the
// connections of the capturer close.
var closeWindow func()

// afterFill, when set by a test, runs once fill copied, as a crash there.
var afterFill func() error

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

// start goes on as p says: from the staged files, or with a full copy.
func (c *Capturer) start(p Plan) error {
	// The WAL was lost before the last process ended, after a checkpoint
	// that copied frames not staged (stageLocked): the staged files and the
	// WAL no longer tell where the database is.
	why, marked, err := readFullMark(c.path)
	if err != nil {
		return err
	}
	c.fullMarked = marked
	switch {
	case p.At != nil:
		ok, err := c.at(*p.At, p.Page1)
		switch {
		case err != nil:
			return err
		case ok:
			// The whole database is the state At.
			if err := c.dropFullMark(); err != nil {
				return err
			}
			return dropStaged(c.dir, func(t ltx.TXID) bool { return t <= p.At.TXID })
		case !p.AtCopy:
			return fmt.Errorf("%w: TXID %s", ErrNotAt, p.At.TXID)
		}
		if err := dropStaged(c.dir, func(ltx.TXID) bool { return true }); err != nil {
			return err
		}
		c.txid, c.post = p.At.TXID, p.At.Post
		return c.fullCopy(fmt.Errorf("the database is not at TXID %s", p.At.TXID))
	case p.Restart != nil:
		return c.restart(*p.Restart)
	}
	last, post, ok, err := lastStaged(c.dir)
	if err != nil {
		return err
	}
	if !ok {
		return c.fullCopy(nil)
	}
	// Staging stopped at the limit before: it stays stopped, and the full
	// copy follows the upload of what is staged.
	if c.over() {
		c.txid, c.post = last.MaxTXID, post
		c.note(c.stop())
		return nil
	}
	if marked {
		c.txid, c.post = last.MaxTXID, post
		return c.fullCopy(fmt.Errorf("the WAL was lost before the process ended: %s", why))
	}
	if resumed, err := c.resume(last, post); err != nil || resumed {
		return err
	}
	c.txid, c.post = last.MaxTXID, post
	return c.fullCopy(errors.New("the database is not where the staged files end"))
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
	ctx, cancel := c.bind(ctx)
	defer cancel()
	if err := c.mu.LockCtx(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("capture: closed")
	}
	if err := c.step(); err != nil {
		return err
	}
	if c.full {
		return c.lost
	}
	return nil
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
// the WAL is left as it is, staged, for the next Open. Connections of the
// driver to the database are as before replication from their next
// statement on.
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
	// left as it is, staged, for the next Open.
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
func (c *Capturer) Base() (ltx.TXID, ltx.Checksum) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.txid, c.post
}

// TXID is the TXID of the last staged file.
func (c *Capturer) TXID() ltx.TXID {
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
		if err := c.walStopped(); err != nil {
			return err
		}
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
// WAL.
var errWALStopped = errors.New("a failed sync of the WAL or the database stopped the WAL, which may have cut frames already staged")

// walStopped closes the connections of the capturer after a failed sync
// stopped the WAL of the database: the WAL opens again only once every
// connection that has it open is closed (internal/vfs). A failed sync of the
// WAL may have cut frames that were staged, which the database no longer
// has, so a full copy follows. A failed sync of the database stops the WAL
// too and cuts nothing, and vfs does not tell the two apart: it costs a full
// copy all the same. A snapshot under way keeps its connection until a step
// after it.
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
	c.lost = fmt.Errorf("%w (%d bytes, at TXID %s): staging stops until they are uploaded", ErrStagingFull, c.opt.Limit, c.txid)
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
	if c.closed {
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
		// Staging stopped: the frames are not staged, a full copy follows.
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
	// a full copy next. So does a lost WAL whose mark could not be written
	// (stageLocked).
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
// commits says (it may have been set back to 0 meanwhile, see keep), and so
// does the next start should the process end before that step, for the mark
// written first (writeFullMark). Then the kept read goes, and the checkpoint
// goes on and copies frames not staged. When the mark cannot be written, it
// returns the error, which fails the RESTART before it copies a frame, and
// the kept read stays. It runs inside the checkpoint, on the goroutine that
// holds mu.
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
	if err := c.markFull(); err != nil {
		return fmt.Errorf("capture: the WAL is lost, and the mark of the full copy that follows could not be written: %w", err)
	}
	c.letGo()
	return nil
}

// markFull writes the mark that the next stage is a full copy, for c.lost,
// unless written already.
func (c *Capturer) markFull() error {
	if c.fullMarked {
		return nil
	}
	if err := writeFullMark(c.path, c.lost); err != nil {
		return err
	}
	c.fullMarked = true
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
// lock back (committed).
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
// reads is at. Once the file is placed, it moves the checksums and the WAL
// position there, even if it then returns an error.
func (c *Capturer) stageFrames(wal *os.File, wh walHeader, last map[uint32]version, at csqlite.WALHeader, from uint32) error {
	size := at.Pages
	old := uint32(len(c.sums))
	lock := ltx.LockPgno(uint32(c.pageSize))
	for p := old + 1; p <= size; p++ {
		if _, ok := last[p]; !ok && p != lock {
			return fmt.Errorf("page %d is new and not in the WAL: %w", p, errFrame)
		}
	}
	pgnos := make([]uint32, 0, len(last))
	for p := range last {
		if p <= size {
			pgnos = append(pgnos, p)
		}
	}
	slices.Sort(pgnos)
	h := c.header(size)
	setWALPos(&h, at.Salt, from, at.MaxFrame)
	sums := make([]ltx.Checksum, len(pgnos))
	post := c.post
	for p := size + 1; p <= old; p++ {
		post ^= c.sums[p-1] // the database got shorter
	}
	placed, n, err := stageFile(c.dir, c.mode, h, func(put func(uint32, []byte) error) (ltx.Checksum, error) {
		for i, p := range pgnos {
			v := last[p]
			data, err := readFrame(wal, wh, v.n, v.prev, c.frame)
			if err != nil {
				return 0, err
			}
			sums[i] = c.summer.sum(p, data)
			if p <= old {
				post ^= c.sums[p-1]
			}
			post ^= sums[i]
			if err := put(p, data); err != nil {
				return 0, err
			}
		}
		post |= ltx.ChecksumFlag
		return post, nil
	})
	if !placed {
		return err
	}
	c.addPending(h.MaxTXID, n, false, h.Timestamp)
	if err == nil {
		defer c.setDurable(h.MaxTXID)
	}
	if size < old {
		c.sums = c.sums[:size]
	} else {
		c.sums = append(c.sums, make([]ltx.Checksum, size-old)...)
	}
	for i, p := range pgnos {
		c.sums[p-1] = sums[i]
	}
	c.txid, c.post = h.MaxTXID, post
	c.gen, c.pos, c.cksum, c.change = at.Salt, at.MaxFrame, at.Checksum, at.Change
	return err
}

// header is the header of the next staged file, for a database of size
// pages.
func (c *Capturer) header(size uint32) ltx.Header {
	h := ltx.Header{
		Version:   ltx.Version,
		PageSize:  uint32(c.pageSize),
		Commit:    size,
		MinTXID:   c.txid + 1,
		MaxTXID:   c.txid + 1,
		Timestamp: time.Now().UnixMilli(),
	}
	if c.txid > 0 {
		h.PreApplyChecksum = c.post
	}
	return h
}

// fullCopy stages every page of the database as the next TXID, a snapshot
// for TXID 1. why is the reason when it is not the first.
func (c *Capturer) fullCopy(why error) error {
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
	lock := ltx.LockPgno(uint32(c.pageSize))
	sums := make([]ltx.Checksum, size)
	hdr := c.header(size)
	setWALPos(&hdr, h.Salt, h.MaxFrame, h.MaxFrame)
	page := make([]byte, c.pageSize)
	var post ltx.Checksum
	placed, n, err := stageFile(c.dir, c.mode, hdr, func(put func(uint32, []byte) error) (ltx.Checksum, error) {
		for p := uint32(1); p <= size; p++ {
			if p == lock {
				continue
			}
			if err := c.conn.ReadPage(p, page); err != nil {
				return 0, err
			}
			sums[p-1] = c.summer.sum(p, page)
			post ^= sums[p-1]
			if err := put(p, page); err != nil {
				return 0, err
			}
		}
		post |= ltx.ChecksumFlag
		return post, nil
	})
	if !placed {
		return err
	}
	c.addPending(hdr.MaxTXID, n, true, hdr.Timestamp)
	if err == nil {
		defer c.setDurable(hdr.MaxTXID)
	}
	c.txid, c.post, c.sums = hdr.MaxTXID, post, sums
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	c.lost = nil
	if why != nil {
		c.fullCopies++
		c.note(&FullCopyError{TXID: hdr.MaxTXID, Time: time.UnixMilli(hdr.Timestamp), Why: why})
	}
	if err != nil {
		return err
	}
	// The copy is durable: a start after it goes on from it.
	return c.dropFullMark()
}

// dropFullMark drops the mark that the next stage is a full copy, if
// written (writeFullMark). When it fails, the mark stays, and the next start
// stages a full copy again.
func (c *Capturer) dropFullMark() error {
	if !c.fullMarked {
		return nil
	}
	if err := dropFullMark(c.path); err != nil {
		return err
	}
	c.fullMarked = false
	return nil
}

// resume goes on from the last staged file, last, which leaves the database
// with checksum post, if the database is there or after it. It reads the
// whole database, works out its checksum where the file ends from the
// frames written since, and stages those frames when it is the same.
func (c *Capturer) resume(last ltx.Header, post ltx.Checksum) (bool, error) {
	defer c.goLong()()
	if int(last.PageSize) != c.pageSize {
		return false, nil
	}
	if err := c.beginRead(); err != nil {
		return false, err
	}
	defer c.endRead()
	h, err := c.conn.WALHeader()
	if err != nil {
		return false, err
	}
	size, err := c.conn.PageCount()
	if err != nil {
		return false, err
	}
	lock := ltx.LockPgno(uint32(c.pageSize))
	sums := make([]ltx.Checksum, size)
	var now ltx.Checksum
	page := make([]byte, c.pageSize)
	for p := uint32(1); p <= size; p++ {
		if p == lock {
			continue
		}
		if err := c.conn.ReadPage(p, page); err != nil {
			return false, err
		}
		sums[p-1] = c.summer.sum(p, page)
		now ^= sums[p-1]
	}
	now |= ltx.ChecksumFlag

	// The frames staged are those to end of generation salt. Without one
	// of them in the WAL, the database file is where staging ended: the
	// WAL started over after a checkpoint of them all.
	salt, end := walPos(last)
	same := h.Salt == salt && end > 0
	if same && h.MaxFrame < end {
		return false, nil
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
	if h.MaxFrame > 0 {
		if wal, err = c.walFile(); err != nil {
			return false, err
		}
		if wh, err = readWALHeader(wal); err != nil || wh.salt != h.Salt || wh.pageSize != c.pageSize {
			return false, nil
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
			return false, nil
		} else if err != nil {
			return false, err
		}
	}
	// The size of the database where staging ended.
	var then uint32
	if same {
		if then = endCommit; then == 0 {
			return false, nil
		}
	} else {
		st, err := os.Stat(c.path)
		if err != nil {
			return false, err
		}
		then = uint32(st.Size() / int64(c.pageSize))
	}
	// Its checksum there: the pages written since were what the frames up
	// to end, or else the database file, hold.
	db, err := os.Open(c.path)
	if err != nil {
		return false, err
	}
	defer db.Close()
	thenSums := make([]ltx.Checksum, then)
	var was ltx.Checksum
	for p := uint32(1); p <= then; p++ {
		if p == lock {
			continue
		}
		if _, ok := since[p]; !ok && p <= size {
			thenSums[p-1] = sums[p-1]
			was ^= sums[p-1]
			continue
		}
		data := page
		if v, ok := base[p]; ok {
			if data, err = readFrame(wal, wh, v.n, v.prev, c.frame); err != nil {
				return false, nil
			}
		} else if err := readFull(db, page, int64(p-1)*int64(c.pageSize)); err != nil {
			return false, nil
		}
		thenSums[p-1] = c.summer.sum(p, data)
		was ^= thenSums[p-1]
	}
	if was|ltx.ChecksumFlag != post {
		return false, nil
	}
	c.txid, c.post, c.sums = last.MaxTXID, post, thenSums
	if len(since) > 0 {
		if err := c.stageFrames(wal, wh, since, h, from); err != nil {
			return false, err
		}
		if c.post != now {
			return false, fmt.Errorf("capture: resuming: the checksum is %s after the frames, the database's is %s", c.post, now)
		}
	}
	c.sums = sums
	c.post = now
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	return true, nil
}

// at goes on from r.TXID, with no file staged, if the database is at
// r.Post now: it reads the database whole. With page1, the page 1 of that
// state, a database that is there but for page 1 goes on from it too, with
// its page 1 staged as the next TXID.
func (c *Capturer) at(r Restart, page1 []byte) (bool, error) {
	defer c.goLong()()
	if err := c.beginRead(); err != nil {
		return false, err
	}
	defer c.endRead()
	h, err := c.conn.WALHeader()
	if err != nil {
		return false, err
	}
	size, err := c.conn.PageCount()
	if err != nil {
		return false, err
	}
	lock := ltx.LockPgno(uint32(c.pageSize))
	sums := make([]ltx.Checksum, size)
	var now ltx.Checksum
	page := make([]byte, c.pageSize)
	var first []byte // page 1 as it is
	for p := uint32(1); p <= size; p++ {
		if p == lock {
			continue
		}
		if err := c.conn.ReadPage(p, page); err != nil {
			return false, err
		}
		if p == 1 {
			first = slices.Clone(page)
		}
		sums[p-1] = c.summer.sum(p, page)
		now ^= sums[p-1]
	}
	stage := false
	if now|ltx.ChecksumFlag != r.Post {
		if len(page1) != c.pageSize || size == 0 {
			return false, nil
		}
		then := c.summer.sum(1, page1)
		if (now^sums[0]^then)|ltx.ChecksumFlag != r.Post {
			return false, nil
		}
		sums[0], stage = then, true
	}
	c.txid, c.post, c.sums = r.TXID, r.Post, sums
	c.gen, c.pos, c.cksum, c.change = h.Salt, h.MaxFrame, h.Checksum, h.Change
	if stage {
		return true, c.stagePage1(first, size, h)
	}
	return true, nil
}

// stagePage1 stages data, page 1 of the database of size pages now, as the
// next TXID: the database the WAL header h describes, where the staged
// files are but for that page.
func (c *Capturer) stagePage1(data []byte, size uint32, h csqlite.WALHeader) error {
	hdr := c.header(size)
	setWALPos(&hdr, h.Salt, h.MaxFrame, h.MaxFrame)
	sum := c.summer.sum(1, data)
	post := (c.post ^ c.sums[0] ^ sum) | ltx.ChecksumFlag
	placed, n, err := stageFile(c.dir, c.mode, hdr, func(put func(uint32, []byte) error) (ltx.Checksum, error) {
		return post, put(1, data)
	})
	if !placed {
		return err
	}
	c.addPending(hdr.MaxTXID, n, false, hdr.Timestamp)
	if err == nil {
		defer c.setDurable(hdr.MaxTXID)
	}
	c.sums[0] = sum
	c.txid, c.post = hdr.MaxTXID, post
	return err
}

// restart drops the staged files and stages a full copy as r.TXID+1. The
// files after r.TXID go first, so that none is left behind the copy. Those
// before go once it is placed: a crash between leaves either the copy to
// go on from, or the old files, and the next start decides again.
func (c *Capturer) restart(r Restart) error {
	if err := dropStaged(c.dir, func(t ltx.TXID) bool { return t > r.TXID }); err != nil {
		return err
	}
	c.txid, c.post = r.TXID, r.Post
	if err := c.fullCopy(nil); err != nil {
		return err
	}
	return dropStaged(c.dir, func(t ltx.TXID) bool { return t <= r.TXID })
}

// setDurable records that the names of the staged files up to txid are
// synced, and signals Staged.
func (c *Capturer) setDurable(txid ltx.TXID) {
	c.durable.Store(uint64(txid))
	select {
	case c.staged <- struct{}{}:
	default:
	}
}

// Durable is the last TXID staged whose name is synced: a crash keeps the
// files up to it.
func (c *Capturer) Durable() ltx.TXID { return ltx.TXID(c.durable.Load()) }

// Staged gets a value when Durable moves on.
func (c *Capturer) Staged() <-chan struct{} { return c.staged }

// The size of a staged file not uploaded yet.
type stagedSize struct {
	txid ltx.TXID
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

func (c *Capturer) addPending(txid ltx.TXID, size int64, full bool, at int64) {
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

// countPending finds the staged files after Options.Uploaded, once Open
// staged what it stages.
func (c *Capturer) countPending() error {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	var pending []stagedSize
	var bytes int64
	for _, e := range entries { // in TXID order: the names are zero-padded hex
		_, max, err := ltx.ParseFilename(e.Name())
		if err != nil || max <= c.opt.Uploaded {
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
		// A full copy holds no frames of the WAL (setWALPos).
		pending = append(pending, stagedSize{max, info.Size(), h.WALSize == 0, h.Timestamp})
		bytes += info.Size()
	}
	c.sizeMu.Lock()
	defer c.sizeMu.Unlock()
	c.acked, c.pending = c.opt.Uploaded, pending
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

// Done records that the staged files up to txid are uploaded, or never
// will be, and removes them but the last staged file, which the capturer
// goes on from after a restart.
func (c *Capturer) Done(txid ltx.TXID) error {
	durable := c.Durable()
	c.sizeMu.Lock()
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
	c.sizeMu.Unlock()
	keep := min(txid, durable-1)
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if _, max, err := ltx.ParseFilename(e.Name()); err == nil && max <= keep {
			if err := remove(filepath.Join(c.dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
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
