// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// SyncCommit makes each call that commits wait, before it returns, until
// its commit is in the store.
//
// A call returns nil once its commits, and every commit made before it
// began to wait, are in the replica: a restore after this machine is lost
// holds them. The error of a write that ran outside a transaction (a
// constraint that failed) comes back as it is, after the same wait and
// with the same promise for what committed before it.
//
// A call that committed nothing returns an error that satisfies
// errors.Is(err, ErrNotCommitted), with its own error under it: it was
// refused before it ran, or it failed before it could commit (its SQL did
// not compile, its context ended or the busy timeout passed while it
// waited for the write lock, a statement in a transaction failed). Retry
// it. Writes are refused so once the oldest call waiting has waited 10
// seconds, or staging stopped at StagingLimit (ErrBackupUnavailable), and
// once replication ended (ErrStopped).
//
// Any other error of the driver satisfies errors.Is(err,
// ErrOutcomeUnknown): the call may have committed, in whole or in part,
// and may not be in the replica yet. Do not retry it blindly, unless the
// write can run twice. Any statement of the call whose outcome is not
// known gives this error, even when others surely committed. Its Committed
// field is true when the driver can show that some change of the call
// committed on this disk: some, not all. False tells nothing. The error of
// SQLite, when there was one, stays in it for errors.Is and errors.As. No
// error satisfies both ErrOutcomeUnknown and ErrNotCommitted. While this
// process replicates and is not taken over, what committed is uploaded
// later: its Wait returns true once it is in the replica.
//
// Errors of database/sql itself come as they are: a context that ended
// before the call got a connection of the pool, sql.ErrTxDone once the
// context of a transaction ended before its Commit. The call did not reach
// the driver, and ran nothing.
//
// The call waits after the write lock is let go: other writes commit
// meanwhile, and the commits made during one upload share the next one. A
// commit usually waits one or two uploads more than without it, two to
// four requests to the store one after another (docs/backup/replication.md,
// "What it costs"). A write with rows (INSERT ... RETURNING) reads them all
// into memory before it waits. Reads never wait, and may see commits whose
// calls still wait. The error of a read (a query that writes nothing)
// comes as it is.
//
// SyncCommit needs synchronous=FULL, the default of the driver: Start
// fails below it, and so does a write on a connection set below it. It
// needs the one process of the machine that replicates the database: Start
// fails with ErrNotReplicator when another process replicates it, and in
// another process when this one does. Once db.Close ended replication,
// writes to the file in this process are refused until a new Start.
func SyncCommit() Option { return func(o *options) { o.syncCommit = true } }

var (
	// ErrOutcomeUnknown: with SyncCommit, a call that may have committed,
	// in whole or in part, and could not wait until it was in the store
	// (*OutcomeUnknownError). Do not retry it blindly.
	ErrOutcomeUnknown = errors.New("replica: the call may have committed and may not be in the replica")
	// ErrNotCommitted: with SyncCommit, a call that committed nothing:
	// refused before it ran, or failed before it could commit. Only the
	// error of that call satisfies it. ErrStopped and ErrBackupUnavailable
	// do not on their own.
	ErrNotCommitted = errors.New("replica: nothing was committed")
	// ErrBackupUnavailable is under the refusal of a write with SyncCommit
	// while the store does not take the commits: the oldest call waiting
	// has waited 10 seconds, or staging stopped at StagingLimit. Writes go
	// again once the store takes them.
	ErrBackupUnavailable = errors.New("replica: the store has not taken the commits waiting for it")
)

// An OutcomeUnknownError is the error of a call under SyncCommit that may
// have committed and could not wait until it was in the store, or whose
// commit SQLite could not tell. errors.Is(err, ErrOutcomeUnknown) holds
// (Is), and so does errors.Is with the error of SQLite in Err.
// errors.Is(err, ErrNotCommitted) never holds.
type OutcomeUnknownError struct {
	// Committed is true when the driver can show that a statement of the
	// call changed rows and committed on this disk: SQLite counted rows
	// it changed (its triggers too), its savepoint stayed and the commit
	// that held it succeeded. Some of the call is then on this disk, not
	// all of it. False tells nothing: all, some or none of the call may
	// have committed (no rows changed, a statement that changes no rows,
	// an IO error, a transaction, or a wait for commits made before it).
	Committed bool
	// Err is the error of SQLite, as it came, nil when the call ran
	// without one.
	Err error
	// Cause is why the wait ended, as it is: the error of the context,
	// the error of the replicator that stopped (ErrTakenOver under it), or
	// the error of Start or of db.Close that ended replication. Nil when
	// the wait went through and SQLite could not tell a commit. Never the
	// refusal that satisfies ErrNotCommitted.
	Cause error
	// TXID is the last state this call may have committed into, and Lo
	// and Hi bound the TXIDs of its commits (above Lo, up to Hi), once a
	// staging covered the call before the wait ended: Status(db).Latest.TXID
	// at or past TXID then says it is in the replica. All three are 0 when
	// no staging covered it yet: do not compare them with Status, use Wait.
	TXID   uint64
	Lo, Hi uint64
	// Fork is where this machine was taken over, nil when it was not.
	Fork *ForkPoint

	g     *gate
	since uint64
}

func (e *OutcomeUnknownError) Error() string {
	s := ErrOutcomeUnknown.Error()
	if e.Committed {
		s += " (some of it committed on this disk)"
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	if e.Cause != nil {
		s += ": the wait ended: " + e.Cause.Error()
	}
	if e.TXID != 0 {
		s += fmt.Sprintf(" (its commits are TXIDs %d to %d at most)", e.Lo+1, e.Hi)
	}
	return s
}

// Is says target is ErrOutcomeUnknown.
func (e *OutcomeUnknownError) Is(target error) bool { return target == ErrOutcomeUnknown }

// Unwrap gives Err and Cause, the ones that are not nil.
func (e *OutcomeUnknownError) Unwrap() []error {
	var errs []error
	for _, err := range []error{e.Err, e.Cause} {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// Wait waits until the commits of the call are in the replica and
// returns true. When no staging covered the call yet, it first has the
// replicator stage, which covers it. It returns false once this machine
// was taken over or replication ended: the commits may or may not be in
// the replica then (Fork, Lo and Hi tell, when not 0). The error is that
// of ctx.
func (e *OutcomeUnknownError) Wait(ctx context.Context) (bool, error) {
	if e.g == nil {
		return false, nil
	}
	for {
		_, err := e.g.wait(ctx, e.since)
		switch {
		case err == nil:
			return true, nil
		case ctx.Err() != nil:
			return false, ctx.Err()
		case e.g.endedErr() != nil:
			return false, nil
		}
		// A round that failed for the waits it held, such as a local
		// error: the next may go through.
		if err := sleep(ctx, roundRetry); err != nil {
			return false, err
		}
	}
}

// notCommittedError is the refusal of a write under SyncCommit before the
// call ran anything.
type notCommittedError struct{ cause error }

func (e *notCommittedError) Error() string {
	return ErrNotCommitted.Error() + ": " + e.cause.Error()
}
func (e *notCommittedError) Is(target error) bool { return target == ErrNotCommitted }
func (e *notCommittedError) Unwrap() error        { return e.cause }

// cutShortError is the error of a call under SyncCommit whose statements
// committed, and are in the replica, until a statement after them was
// refused: that one did not run.
type cutShortError struct{ cause error }

func (e *cutShortError) Error() string {
	return "replica: the statements before committed and are in the replica, and the next did not run: " + e.cause.Error()
}
func (e *cutShortError) Unwrap() error { return e.cause }

// backupWait is how long the oldest call may wait before writes are
// refused with ErrBackupUnavailable. Tests shorten it.
var backupWait = 10 * time.Second

// roundRetry is the first wait before the gate tries again a round that
// failed of an error that may pass (a store that does not answer), doubled
// up to roundRetryMax.
const (
	roundRetry    = 100 * time.Millisecond
	roundRetryMax = 2 * time.Second
)

// errGateClosed ends the waits db.Close did not cover, and refuses the
// writes after it.
var errGateClosed = fmt.Errorf("%w: db.Close ended replication", ErrStopped)

// errClosing refuses the writes that come as db.Close ends replication.
var errClosing = fmt.Errorf("%w: db.Close is ending replication", ErrStopped)

// A gate makes each call that committed to the database wait until its
// commits are in the replica (SyncCommit). The driver asks it as each call
// that may have committed ends (replhook.Gate). One goroutine runs the
// rounds: each stages what was committed, which covers every call that
// waited as it began, and uploads it until it counts.
type gate struct {
	hook replhook.Gate
	name string
	// r is the replicator once Start went through: the waits of the calls
	// that came before wait for it.
	r atomic.Pointer[replicator]

	// round is held by a round, of the goroutine or of db.Close.
	round sync.Mutex

	mu      sync.Mutex
	waiters []*waiter
	ended   error // why the gate ended, nil while it goes on
	closing bool  // db.Close runs
	kick    chan struct{}
	stop    chan struct{} // closed as the gate ends
}

// A waiter is a call that waits.
type waiter struct {
	at    time.Time
	since uint64 // the cut of the WAL as the call began (replhook.Mark.Cut)
	done  chan struct{}
	// Under gate.mu: err is how the wait ended, once done is closed, nil
	// for counted. hi is the mark of the staging that covered it, when
	// hiOK.
	err  error
	hi   capture.Mark
	hiOK bool
	out  bool // done is closed
}

func newGate(name string) *gate {
	g := &gate{name: name, kick: make(chan struct{}, 1), stop: make(chan struct{})}
	g.hook = replhook.Gate{Refuse: g.refuse, Lo: g.lo, Done: g.done}
	return g
}

// lo is replhook.Gate.Lo.
func (g *gate) lo() (replhook.Mark, bool) {
	cut := capture.CutSeq()
	r := g.r.Load()
	if r == nil {
		return replhook.Mark{Cut: cut}, false
	}
	m, ok := r.c.Last()
	return replhook.Mark{TXID: m.TXID, Numbering: m.Numbering, Cut: cut}, ok
}

// refuse is replhook.Gate.Refuse.
func (g *gate) refuse() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.ended != nil:
		return &notCommittedError{g.ended}
	case g.closing:
		return &notCommittedError{errClosing}
	case len(g.waiters) > 0 && time.Since(g.waiters[0].at) > backupWait:
		return &notCommittedError{fmt.Errorf("%w: the oldest commit of %s has waited %v", ErrBackupUnavailable, g.name, time.Since(g.waiters[0].at).Round(time.Second))}
	}
	if r := g.r.Load(); r != nil {
		if err := r.c.Stopped(); err != nil {
			return &notCommittedError{fmt.Errorf("%w: %w", ErrBackupUnavailable, fromCapture(err))}
		}
	}
	return nil
}

// done is replhook.Gate.Done: what the call c gives its caller (the
// results of SyncCommit).
func (g *gate) done(ctx context.Context, c replhook.Call) error {
	if !c.Wait {
		// Refused before anything committed.
		var nc *notCommittedError
		if errors.As(c.Err, &nc) {
			return c.Err
		}
		return &notCommittedError{c.Err}
	}
	w, werr := g.wait(ctx, c.Lo.Cut)
	g.mu.Lock()
	hi, hiOK := w.hi, w.hiOK
	g.mu.Unlock()
	var now capture.Mark
	nowOK := false
	if r := g.r.Load(); r != nil {
		now, nowOK = r.c.Last()
	}
	return g.result(c, werr, hi, hiOK, now, nowOK)
}

// result is what a call that did c gives, once its wait ended with werr
// (nil: its commits count), hi the mark of the staging that covered it
// when hiOK, and now the last staged now, when nowOK (the results
// SyncCommit promises, TestSyncCommitResult).
func (g *gate) result(c replhook.Call, werr error, hi capture.Mark, hiOK bool, now capture.Mark, nowOK bool) error {
	serr := c.Err
	if c.Refused {
		// The refusal of a statement after some committed: nothing
		// satisfies ErrNotCommitted, which says the call wrote nothing.
		var nc *notCommittedError
		if errors.As(serr, &nc) {
			serr = nc.cause
		}
	}
	if werr == nil && !c.Unknown {
		if c.Refused {
			return &cutShortError{serr}
		}
		return c.Err
	}
	e := &OutcomeUnknownError{Committed: c.Changed, Err: serr, Cause: werr, g: g, since: c.Lo.Cut}
	// The TXIDs bound the call only while they name the states they named
	// as it ran: a staged file found damaged gives them out again.
	if hiOK && c.LoOK && nowOK && c.Lo.Numbering == hi.Numbering && now.Numbering == hi.Numbering {
		e.TXID, e.Lo, e.Hi = hi.TXID, c.Lo.TXID, hi.TXID
	}
	var to *TakenOverError
	if errors.As(werr, &to) {
		f := to.Fork
		e.Fork = &f
	}
	return e
}

// wait waits until what was committed before it is counted, a round
// covering it. w says what covered it.
func (g *gate) wait(ctx context.Context, since uint64) (*waiter, error) {
	w := &waiter{at: time.Now(), since: since, done: make(chan struct{})}
	g.mu.Lock()
	if g.ended != nil {
		w.out, w.err = true, g.ended
		g.mu.Unlock()
		return w, w.err
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()
	select {
	case g.kick <- struct{}{}:
	default:
	}
	select {
	case <-w.done:
		return w, w.err
	case <-ctx.Done():
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if w.out {
		return w, w.err
	}
	g.drop(w)
	return w, ctx.Err()
}

// drop takes w off the waiters, done with err. g.mu is held.
func (g *gate) drop(w *waiter) {
	for i, x := range g.waiters {
		if x == w {
			g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
			break
		}
	}
	if !w.out {
		w.out = true
		close(w.done)
	}
}

// deliver ends the waits of ws with err, those not ended.
func (g *gate) deliver(ws []*waiter, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, w := range ws {
		if !w.out {
			w.err = err
			g.drop(w)
		}
	}
}

// take gives the calls waiting now.
func (g *gate) take() []*waiter {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*waiter(nil), g.waiters...)
}

// endedErr is why the gate ended, nil while it goes on.
func (g *gate) endedErr() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ended
}

// end ends the gate with why: the calls that wait get it, and the writes
// after are refused with it. It runs once: a second why is dropped.
func (g *gate) end(why error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ended != nil {
		return
	}
	g.ended = why
	for len(g.waiters) > 0 {
		w := g.waiters[0]
		w.err = why
		g.drop(w)
	}
	close(g.stop)
}

// run runs the rounds of r until ctx ends, or the gate.
func (g *gate) run(ctx context.Context, r *replicator) {
	retry := roundRetry
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.stop:
			return
		case <-g.kick:
		}
		for len(g.take()) > 0 {
			g.round.Lock()
			err := g.roundOf(ctx, r)
			g.round.Unlock()
			if err == nil {
				retry = roundRetry
				continue
			}
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-g.stop:
				return
			case <-time.After(retry):
			}
			retry = min(2*retry, roundRetryMax)
		}
	}
}

// roundOf runs one round of r for the calls waiting as it begins: a
// staging, which covers them, and the upload of what it staged until it
// counts. An error that will not pass ends their waits, one that may keep
// them waiting, and is returned.
func (g *gate) roundOf(ctx context.Context, r *replicator) error {
	ws := g.take()
	if len(ws) == 0 {
		return nil
	}
	since := ws[0].since
	for _, w := range ws {
		since = min(since, w.since)
	}
	hi, err := r.syncMark(ctx, since)
	if err != nil {
		if !passes(err) {
			g.deliver(ws, err)
		}
		return err
	}
	g.mu.Lock()
	for _, w := range ws {
		if !w.out {
			w.hi, w.hiOK = hi, true
		}
	}
	g.mu.Unlock()
	if err := r.uploadTo(ctx, hi.TXID); err != nil {
		if st := r.stopped.Load(); st != nil {
			g.deliver(ws, st)
		}
		return err
	}
	if end := r.countedEnd(); end < hi.TXID {
		return fmt.Errorf("replica: the objects counted end at TXID %d, before %d", end, hi.TXID)
	}
	g.deliver(ws, nil)
	return nil
}

// passes says err of a staging may pass: the round is tried again, and the
// calls wait on. The rest are local errors, which do not pass while the
// calls that wait hold their connections.
func passes(err error) bool {
	var se *csqlite.Error
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return true
	case errors.Is(err, ErrStagingFull):
		return true
	case errors.As(err, &se) && se.Code() == 5: // SQLITE_BUSY
		return true
	}
	return false
}

// syncMark stages what was committed up to now, as sync does, and gives
// the mark of the last file staged then: every commit made before it is at
// or before its TXID. A cut after the cut numbered since that took commits
// fails it.
func (r *replicator) syncMark(ctx context.Context, since uint64) (capture.Mark, error) {
	if st := r.stopped.Load(); st != nil {
		return capture.Mark{}, st
	}
	m, err := r.c.SyncMark(ctx)
	if errors.Is(err, capture.ErrStagingFull) {
		if err := r.uploadTo(ctx, r.c.Durable()); err != nil {
			return capture.Mark{}, fmt.Errorf("%w: %w", ErrStagingFull, err)
		}
		m, err = r.c.SyncMark(ctx)
	}
	if err != nil {
		var cut *capture.CutError
		if errors.As(r.c.CutSince(since), &cut) {
			return capture.Mark{}, errors.Join(r.publicCut(cut), err)
		}
		return capture.Mark{}, fromCapture(err)
	}
	err = r.c.CutSince(since)
	if cut := (*capture.CutError)(nil); errors.As(err, &cut) {
		return capture.Mark{}, r.publicCut(cut)
	}
	return m, err
}

// closeRound is the last round of the gate of r, which db.Close runs with
// the sync of its own: the calls that waited as it began count once it
// went through. The waits after it, and those it did not cover, end with
// errGateClosed.
func (g *gate) closeRound(sync func() error) {
	g.round.Lock()
	ws := g.take()
	err := sync()
	if err != nil {
		g.deliver(ws, err)
	} else {
		g.deliver(ws, nil)
	}
	g.round.Unlock()
	g.end(errGateClosed)
}

// startClose refuses the writes that come from now on: db.Close runs.
func (g *gate) startClose() {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()
}

// checkFull fails when the connection of db Start reads it with has
// synchronous below FULL: SyncCommit needs FULL, under which a failed sync
// of the WAL never takes a commit that returned.
func checkFull(ctx context.Context, db *sql.DB, name string) error {
	var n int
	if err := db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&n); err != nil {
		return err
	}
	if n < 2 {
		return fmt.Errorf("replica: SyncCommit needs synchronous=FULL, the default of the driver, and %s is opened with %d: remove the _pragma=synchronous of its DSN", name, n)
	}
	return nil
}
