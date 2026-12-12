// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package replica keeps a copy of a SQLite database of the driver in S3
// (AWS S3, Cloudflare R2, MinIO and the other stores that speak its API),
// about a second behind, and brings it back.
//
//	db, err := sqlite.Open("app.db")
//	if err != nil {
//		return err
//	}
//	defer db.Close()
//	if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
//		return err
//	}
//
// Call Start right after opening the database, before the program writes
// to it. On a machine where the database is new, Start restores the
// replica into it first. Each commit reaches the store about a second later,
// writes never wait for it, and db.Close uploads what is left.
//
// The replica is laid out as <path>/<level>/<min>-<max>.ltx, in LTX files.
//
// # One replicator per replica
//
// A replica must have one process writing to it. On one machine this is
// enforced: the process that holds the lock of the staging folder beside
// the database uploads, and the others that call Start write with no
// checkpoint of their own, make no request to the store, and take over
// when it stops. A process of the driver that never calls Start does the
// same while another replicates the database, but takes no lock to take
// over. Across machines it is the program's job. S3 has no way to let
// only the owner of a lease write, so no replicator can enforce it there. What Start and the uploads do find is a second
// replicator in normal running and after an outage: they stop it with
// ErrConflict. In some races they do not, such as when the old machine
// still runs while a new one takes over. Two histories may then end up in the replica: a
// restore checks every checksum, so it never builds a mix of the two, but
// it may fail or bring back the old machine's history. When a database
// moves to another machine, stop the old program before the new one
// starts.
//
// # Restoring to a time
//
// At picks files by the time in their headers, which comes from the clock
// of the machine that staged them. Restore checks the first file it leaves
// out of each level and trusts the times of the rest. If that clock went back, a restore to a time may give a state a
// little before or after it. A restore to a TXID or to the latest state
// does not use the times.
package replica

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Credentials are the keys requests are signed with. Printing them never
// shows the secret or the session token.
type Credentials = s3.Credentials

// A CredentialsProvider gives the credentials of each request, such as the
// AWS SDK's provider of an instance role, wrapped.
type CredentialsProvider = s3.CredentialsProvider

// StaticCredentials gives the same credentials to every request.
func StaticCredentials(c Credentials) CredentialsProvider { return s3.Static(c) }

// Store says where a replica is and how to reach it.
type Store struct {
	// URL is s3://bucket/path, one path for each database. Query parameters:
	// endpoint, the scheme and host of the store (default
	// https://s3.<region>.amazonaws.com), and region (default AWS_REGION,
	// else us-east-1). R2 takes region=auto.
	URL string
	// Credentials sign the requests. nil reads AWS_ACCESS_KEY_ID,
	// AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN.
	Credentials CredentialsProvider
	// AllowHTTP takes an http:// endpoint on a host other than this machine,
	// such as MinIO in another container. http:// on localhost, 127.0.0.1
	// or ::1 needs no AllowHTTP.
	AllowHTTP bool
}

// An Option changes how Start replicates.
type Option func(*options)

type options struct {
	syncInterval time.Duration
	retention    time.Duration
	stagingLimit int64
	singleWriter bool
	onEvent      func(Event)

	schedule         func(*schedule) // set by tests: changes the schedule
	checkpointFrames uint32          // set by tests: capture.Options.CheckpointFrames
	manual           bool            // set by tests: nothing runs in the background, only Sync and Close upload
	onError          func(error)     // set by tests: gets each error of the background as it is reported
	restoredHook     func()          // set by tests: runs once Start restored the replica beside the database
	takeoverHook     func() error    // set by tests: runs once a process that waited took the lock, before it opens the staging, and its error fails the takeover
	verifyHook       func()          // set by tests: runs as a process that took over checks the replica, once it read where the replica ends
	closeHook        func()          // set by tests: runs as db.Close ends replication, once the capturer closed and before the last upload
}

// SyncInterval is the most time between a commit and its copy into the
// staging folder beside the database. Default 1s. Longer is fewer uploads
// and a longer window of writes a lost machine takes with it.
func SyncInterval(d time.Duration) Option { return func(o *options) { o.syncInterval = d } }

// Retention is how far back Restore can go at least. A snapshot of the
// database is uploaded every Retention or every day, the more often.
// Default 24h.
func Retention(d time.Duration) Option { return func(o *options) { o.retention = d } }

// StagingLimit is the most bytes of changes staged and not uploaded, such
// as while the store is down. Past it, staging stops and checkpoints go
// on, so the WAL stays bounded and writes never wait. Once the store is
// back, a full copy of the database follows what was staged: the changes in
// between have no point of their own to restore to. The last full copy,
// which staging goes on from, is not counted: the staging folder may hold
// one database more. Default 1 GiB.
func StagingLimit(bytes int64) Option { return func(o *options) { o.stagingLimit = bytes } }

// SingleWriter says the program makes sure only one process replicates to
// the replica, so Start does not check that the store refuses a second
// write of a key. Without it, such a store fails with
// ErrNoConditionalWrites.
func SingleWriter() Option { return func(o *options) { o.singleWriter = true } }

// A Point is a state of the database in the replica.
type Point struct {
	// TXID numbers the state: each copy into staging takes the next one
	// and holds every commit since the one before.
	TXID uint64
	// Time is when the state was staged, by the clock of the machine that
	// staged it.
	Time time.Time
}

// A State is where replication of a database is, as Status gives it.
type State struct {
	// Phase is what replication does now.
	Phase Phase
	// Replicator is the process of this machine that uploads the
	// database: os.Getpid() when it is this one, 0 when none does now.
	// Another process uploads what this one writes, and Sync waits for it.
	Replicator int
	// Latest is the newest state in the replica.
	Latest Point
	// Lag is how long the oldest staged commit not in the replica yet has
	// waited, 0 when there is none. Commits of the last SyncInterval are
	// not staged yet and not counted.
	Lag time.Duration
	// Pending is the bytes staged and not in the replica yet.
	Pending int64
	// Err is what keeps the replica behind, nil when nothing does: the
	// error of the last upload, under ErrStagingFull while staging is
	// stopped, under ErrConflict once uploads stopped for good.
	Err error
	// Lease is how the lease of the replica stands, nil without one.
	Lease *LeaseStatus
	// Restores counts the restores of the replica into the database by
	// this process since Start, the last at LastRestore.
	Restores    int64
	LastRestore time.Time
	// FullCopies counts the full copies of the database this process
	// staged since Start, the last at LastFullCopy: after a WAL another
	// program checkpointed, a failed sync, or staging stopped at
	// StagingLimit.
	FullCopies   int64
	LastFullCopy time.Time
}

// ErrStagingFull is under Status.Err, and of EventStagingFull, while staging is
// stopped at StagingLimit.
var ErrStagingFull = errors.New("replica: staging stopped at StagingLimit")

// ErrDiverged is under the error of Start when the database holds data the
// replica does not lead to: another machine wrote to the replica, something
// wrote to a new database before Start, or the database was replaced by
// hand.
var ErrDiverged = errors.New("replica: the database and the replica went apart")

// A replicator copies one database file to S3.
type replicator struct {
	opt    options
	store  Store
	client *s3.Client
	path   string // of the replica in the bucket
	name   string // the database, as SQLite names it
	file   os.FileInfo
	c      *capture.Capturer
	// schema gives a connection the functions and collations of db, for
	// the check of a restore.
	schema func(*csqlite.Conn) error

	// What start found and did.
	end remoteEnd // where the replica ended, or ends once the staged files it uploads are in
	// at is the state of the replica the database was at with no file
	// staged, when start went on from there (capture.Plan.At), for the
	// state file: a process that takes over with nothing staged goes on
	// from it.
	at        *capture.Restart
	restored  *restored
	dropFill  bool // the mark of a copy into the database is done with once start succeeds
	db        *sql.DB
	closeOnce sync.Once
	closeErr  error
	// events gives OnEvent its events, nil for a replicator that tells no
	// one (RemoveLocal).
	events *notifier

	// stop is done once Close starts. It ends run and the Syncs.
	stop   context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed when run returns
	closed bool          // under busy: Close has uploaded, nothing more goes

	// busy holds a value while the replicator works on the replica: one
	// upload, compaction or deletion at a time.
	busy  chan struct{}
	files []remoteFile // the files of the replica, in key order, under busy
	sched schedule
	// A snapshot taken and not uploaded yet, under busy.
	snap     string
	snapTXID ltx.TXID
	// Under busy: the last TXID of a file of the replica this replicator
	// knows of, and when it last saw that the replica ends there.
	top     ltx.TXID
	checked time.Time
	// verified says the replica was found to end where the staged files go
	// on from, under busy: Start checks it before it returns, a process
	// that takes over before its first upload (verify).
	verified bool
	// probesDue is when dropProbes runs next, under busy: zero for not
	// until the next probe.
	probesDue time.Time

	mu     sync.Mutex
	status State
	// failing says the last upload failed, and failedAt is when the last
	// EventUploadFailed went, under mu.
	failing  bool
	failedAt time.Time

	// What the state file says of this process, under stateMu, which
	// writes of the file hold.
	stateMu sync.Mutex
	id      string
	phase   string
	// stale says the last write of the state file failed: the run loop
	// writes it again. Read without stateMu (staleState).
	stale atomic.Bool
}

// closeTime is how long db.Close takes at most to end replication: to
// stage what is left, checkpoint and upload. Tests shorten it.
var closeTime = 10 * time.Second

// The databases Start was called for, by database.
var running struct {
	sync.Mutex
	dbs map[*sql.DB]*node
}

// A node is a database Start was called for in this process. Either this
// process replicates it (r), or another process of the machine holds the
// lock of its staging and this one follows: it writes with no checkpoint
// of its own (replhook.Follow) and waits for the lock in the background,
// to take over once that process lets it go.
type node struct {
	db     *sql.DB
	name   string
	schema func(*csqlite.Conn) error // of db, replhook.SchemaOf
	file   os.FileInfo
	store  Store
	opt    options
	unbind func()
	// events gives OnEvent the events of the database, until close.
	events *notifier

	stop   context.Context // done once db.Close starts
	cancel context.CancelFunc
	waited chan struct{} // closed once wait returned, or at once for a holder
	setup  chan struct{} // closed once Start set n up, or gave up

	mu       sync.Mutex
	r        *replicator // nil while another process replicates
	unfollow func()      // of replhook.Follow, while this process follows
	// failed is why the last takeover failed, nil after one that did not,
	// and failedAt when the last EventTakeoverFailed went.
	failed   error
	failedAt time.Time

	closeOnce sync.Once
	closeErr  error
}

// holder is the replicator of n, nil while another process replicates.
func (n *node) holder() *replicator {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.r
}

// Start replicates the database file of db to store until db.Close. db
// comes from sqlite.Open, or from sql.Open("sqlite", ...): db.Close ends
// replication either way. Call it in every process that opens the
// database, right after opening it and before writing to it: the service,
// and the commands that run beside it, such as migrations and cron jobs.
//
// On one machine one process uploads at a time: the one that holds the
// lock of the staging folder beside the database. When another process
// does already, Start makes no request to the store and reads no
// credentials: it checks that the other process replicates to the same
// replica, waits until it is ready, and returns. This process then writes
// with no checkpoint of its own, the other process uploads its writes, and
// this one takes over, in the background, once the other lets the lock go.
//
// Start fails when a statement of this process wrote to the file through
// the driver while it was not replicated, since the process first opened
// it, so that a program that writes first fails the first time it runs,
// and not on the day a new machine has to restore. A PRAGMA of the DSN is
// no such write, and a write through another database's connection that
// attached the file (ATTACH) is not seen. The database must be in WAL mode.
//
// When the database is new (no page but the first, nothing in
// sqlite_schema, and no change of its schema ever made: its schema cookie
// is 0) and the replica holds a database, the process that holds
// the lock restores the latest state of the replica into db, checking every
// file as RestoreFile does, and the others wait for it. When the replica is
// empty too, it starts the replica from the database. A database with data
// the replica does not lead to fails with ErrDiverged: RemoveLocal, then
// Start again, takes the replica's.
//
// Start fails when the store cannot be reached by the process that holds
// the lock, and for a database in memory or read only. ctx bounds the
// requests, the restore, and the waits for the write lock and for the
// process that replicates.
func Start(ctx context.Context, db *sql.DB, store Store, opts ...Option) error {
	_, err := start(ctx, db, store, opts)
	return err
}

// start is Start. It returns the replicator when this process replicates,
// nil when another does.
func start(ctx context.Context, db *sql.DB, store Store, opts []Option) (*replicator, error) {
	o := options{syncInterval: time.Second, retention: 24 * time.Hour, stagingLimit: 1 << 30}
	for _, opt := range opts {
		opt(&o)
	}
	if o.syncInterval <= 0 || o.retention <= 0 || o.stagingLimit <= 0 {
		return nil, errors.New("replica: SyncInterval, Retention and StagingLimit take a value above 0")
	}
	// Only the process that holds the lock makes a client of the store.
	if err := store.check(); err != nil {
		return nil, err
	}
	running.Lock()
	_, twice := running.dbs[db]
	running.Unlock()
	if twice {
		return nil, errors.New("replica: the database is replicated already: call replica.Start once")
	}
	name, onClose, schema, err := bind(ctx, db)
	if err != nil {
		return nil, err
	}
	file, err := os.Stat(name)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(intentName(name)); err == nil {
		return nil, fmt.Errorf("replica: a RemoveLocal of %s did not end (%s is there): run it again", name, intentName(name))
	}
	// SQLite keeps a WAL for each name of the file, and the lock of the
	// staging is by name: a process that opened another name would
	// replicate the file too, from a WAL of its own.
	if n, err := links(name, file); err != nil {
		return nil, err
	} else if n > 1 {
		return nil, fmt.Errorf("replica: %s has %d names (hard links): a replicated database has one, remove the others", name, n)
	}
	running.Lock()
	for _, n := range running.dbs {
		if os.SameFile(file, n.file) {
			twice = true
		}
	}
	running.Unlock()
	if twice {
		return nil, fmt.Errorf("replica: %s is replicated already, through another sql.DB: call replica.Start once for each database file", name)
	}
	n := &node{db: db, name: name, schema: schema, file: file, store: store, opt: o, waited: make(chan struct{}), setup: make(chan struct{}),
		events: newNotifier(o.onEvent, name)}
	n.stop, n.cancel = context.WithCancel(context.Background())
	// From here on db.Close ends Start, and what Start began: n.close waits
	// for the setup to end, and undoes it.
	unbind, ok := onClose(n.close)
	if !ok {
		return nil, fmt.Errorf("replica: %s: %w", name, errDBClosed)
	}
	n.mu.Lock()
	n.unbind = unbind
	n.mu.Unlock()
	if err := n.begin(ctx); err != nil {
		unbind()
		close(n.waited)
		close(n.setup)
		n.events.end()
		if n.stop.Err() != nil {
			return nil, fmt.Errorf("replica: %s: %w (%w)", name, errDBClosed, err)
		}
		return nil, err
	}
	r := n.r
	running.Lock()
	if running.dbs == nil {
		running.dbs = map[*sql.DB]*node{}
	}
	running.dbs[db] = n
	running.Unlock()
	if r == nil {
		go n.wait()
	} else {
		close(n.waited)
	}
	close(n.setup)
	if n.stop.Err() != nil {
		// n.close undoes it.
		return nil, fmt.Errorf("replica: %s: %w", name, errDBClosed)
	}
	return r, nil
}

// errDBClosed is the error of Start when db.Close came before it ended.
var errDBClosed = errors.New("db.Close came before replica.Start ended")

// begin replicates the database of n from this process, or follows the
// process that does, until db.Close (n.stop) or ctx ends.
func (n *node) begin(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(n.stop, cancel)()
	lk, err := capture.TryLockStaging(n.name)
	switch {
	case err == nil:
		r, err := n.lead(ctx, lk)
		if err != nil {
			return err
		}
		n.mu.Lock()
		n.r = r
		n.mu.Unlock()
	case errors.Is(err, capture.ErrStagedElsewhere):
		if err := n.follow(ctx); err != nil {
			return err
		}
		if n.holder() == nil {
			// sqlite.Stats reports Status while the file is followed.
			if err := replhook.SetStats(n.name, n.stats); err != nil {
				n.unfollow()
				n.unfollow = nil
				return err
			}
		}
	default:
		return err
	}
	return nil
}

// errWrittenBefore is the error of Start when the program wrote to the
// database name before it.
func errWrittenBefore(name string) error {
	return fmt.Errorf("replica: %s was written before replica.Start: call replica.Start right after sqlite.Open (or sql.Open), before migrations and queue.New", name)
}

// newReplicator is a replicator for n, which does not run yet.
func (n *node) newReplicator() *replicator {
	r := &replicator{opt: n.opt, store: n.store, name: n.name, schema: n.schema, file: n.file, db: n.db, id: newID(), events: n.events,
		sched: defaultSchedule(n.opt.retention), done: make(chan struct{}), busy: make(chan struct{}, 1)}
	if n.opt.schedule != nil {
		n.opt.schedule(&r.sched)
	}
	return r
}

// lead replicates the database of n from this process, which holds the
// lock lk: it checks the replica, restores it into a database that holds
// nothing, and starts the replicator. lk goes with a failure.
func (n *node) lead(ctx context.Context, lk *capture.StagingLock) (*replicator, error) {
	r := n.newReplicator()
	if err := r.writeState(phaseStarting); err != nil {
		lk.Unlock()
		return nil, err
	}
	client, path, err := n.store.client()
	if err == nil && !n.opt.singleWriter {
		err = probe(ctx, client, path)
	}
	var files []remoteFile
	if err == nil {
		files, err = listRemote(ctx, client, path)
	}
	var end remoteEnd
	if err == nil {
		end, err = readEnd(ctx, client, files)
	}
	if err != nil {
		lk.Unlock()
		return nil, err
	}
	r.client, r.path, r.files, r.end = client, path, files, end
	r.status.Latest = Point{TXID: uint64(end.txid), Time: end.time}
	r.status.Phase = PhaseReplicating
	r.top, r.checked, r.verified = end.txid, r.sched.now(), true
	// Its probe, and those of the processes before it, go (dropProbes).
	r.probesDue = r.checked
	r.c, err = capture.Open(ctx, n.name, capture.Options{
		Interval:         n.opt.syncInterval,
		CheckpointFrames: n.opt.checkpointFrames,
		Limit:            n.opt.stagingLimit,
		Uploaded:         end.txid,
		OnError:          r.report,
		Hold:             true,
		Locked:           lk,
		Start: func(st capture.State) (capture.Plan, error) {
			return r.plan(ctx, st)
		},
	})
	if r.restored != nil {
		os.Remove(r.restored.tmp)
	}
	var pse *capture.PageSizeError
	switch {
	case errors.Is(err, replhook.ErrWritten):
		return nil, errWrittenBefore(n.name)
	case errors.Is(err, capture.ErrNotAt), errors.Is(err, capture.ErrNotEmpty):
		// The database is not where the replica ends, or was written to
		// while the replica was restored for it.
		return nil, r.diverged(err, capture.State{})
	case errors.As(err, &pse):
		// SQLite's backup cannot change the page size of a database in WAL
		// mode, nor can anything else. A rebuild of the replica with the
		// database's page size (VACUUM) would number anew the rows of a
		// table with no INTEGER PRIMARY KEY and no index: not the state the
		// replica holds. Capture found the database empty before it said so.
		return nil, fmt.Errorf("replica: the replica has pages of %d bytes and the new database %s pages of %d, which a database in WAL mode cannot change: delete %s, %s-wal and %s-shm, which hold nothing, and open the database with _pragma=page_size(%d)",
			pse.Fill, n.name, pse.Database, n.name, n.name, n.name, pse.Fill)
	case err != nil:
		return nil, err
	}
	fail := func(err error) (*replicator, error) {
		// Held (Options.Hold): the staging folder stays locked until
		// Unlock.
		r.c.Close()
		r.c.Unlock()
		return nil, err
	}
	if r.dropFill {
		if err := capture.DropFill(n.name); err != nil {
			return fail(err)
		}
	}
	// sqlite.Stats reports Status while the file is attached.
	if err := replhook.SetStats(n.name, r.stats); err != nil {
		return fail(err)
	}
	if r.restored != nil {
		p := Point{TXID: uint64(r.restored.txid), Time: time.Now()}
		r.setStatus(func(s *State) {
			s.Restores++
			s.LastRestore = p.Time
		})
		r.emit(Event{Kind: EventRestored, Point: p})
	}
	if err := r.writeState(phaseReady); err != nil {
		return fail(err)
	}
	// The processes that follow may go on.
	if err := lk.Ready(); err != nil {
		return fail(err)
	}
	r.stop, r.cancel = context.WithCancel(context.Background())
	go r.run(r.stop)
	return r, nil
}

// follow makes this process write as a follower of the process that holds
// the lock of the staging of the database of n, and waits until that one
// is ready: then the database holds what it restored, if it did. When the
// lock goes free meanwhile, this process takes it, and leads.
func (n *node) follow(ctx context.Context) error {
	unfollow, err := replhook.Follow(ctx, n.name)
	if errors.Is(err, replhook.ErrWritten) {
		return errWrittenBefore(n.name)
	} else if err != nil {
		return err
	}
	for {
		st, ready, _ := readyState(n.name)
		if ready {
			if !sameReplica(st.URL, n.store.URL) {
				unfollow()
				return &OtherReplicaError{Path: n.name, PID: st.PID, HolderURL: st.URL, URL: n.store.URL}
			}
			n.unfollow = unfollow
			return nil
		}
		lk, err := capture.TryLockStaging(n.name)
		if err == nil {
			// Following until the file is attached: no checkpoint of this
			// process comes in between.
			r, err := n.lead(ctx, lk)
			unfollow()
			if err != nil {
				return err
			}
			n.mu.Lock()
			n.r = r
			n.mu.Unlock()
			return nil
		} else if !errors.Is(err, capture.ErrStagedElsewhere) {
			unfollow()
			return err
		}
		select {
		case <-ctx.Done():
			unfollow()
			return fmt.Errorf("replica: waiting for the process that replicates %s to be ready: %w", n.name, ctx.Err())
		case <-time.After(readyPoll):
		}
	}
}

// readyPoll is how often a process that follows looks at the state file
// and at the lock, as it waits for the holder to be ready or to go.
const readyPoll = 100 * time.Millisecond

// wait waits for the lock of the staging while this process follows, and
// takes over once it gets it, until db.Close. A takeover that fails lets
// the lock go, and is tried again later.
func (n *node) wait() {
	defer close(n.waited)
	every := readyPoll
	for {
		select {
		case <-n.stop.Done():
			return
		case <-time.After(every):
		}
		lk, err := capture.TryLockStaging(n.name)
		if err != nil {
			continue
		}
		if n.opt.takeoverHook != nil {
			if err := n.opt.takeoverHook(); err != nil {
				lk.Unlock()
				n.tookOver(err)
				every = min(2*every, time.Minute)
				continue
			}
		}
		r := n.newReplicator()
		if err := r.resume(n.stop, lk); err != nil {
			n.tookOver(err)
			every = min(2*every, time.Minute)
			continue
		}
		n.tookOver(nil)
		n.mu.Lock()
		n.r = r
		unfollow := n.unfollow
		n.unfollow = nil
		n.mu.Unlock()
		unfollow()
		r.emit(Event{Kind: EventTookOver})
		return
	}
}

// tookOver notes how a try to take over went: a failure goes to Status
// while no process replicates, and to OnEvent, the first and then once a
// minute at most.
func (n *node) tookOver(err error) {
	if err != nil {
		err = fmt.Errorf("replica: this process could not take over the replication of %s: %w", n.name, err)
	}
	n.mu.Lock()
	n.failed = err
	send := err != nil && time.Since(n.failedAt) >= time.Minute
	if send {
		n.failedAt = time.Now()
	}
	n.mu.Unlock()
	if send {
		n.events.add(Event{Kind: EventTakeoverFailed, Err: err})
	}
}

// resume takes over replication from another process of the machine that
// let the lock go, lk now this one's: it goes on from the staging folder
// and the WAL that process left. It makes no request: before its first
// upload, the replicator checks that the replica ends where the staged
// files go on from (verify). lk goes with a failure.
func (r *replicator) resume(ctx context.Context, lk *capture.StagingLock) error {
	client, path, err := r.store.client()
	if err != nil {
		lk.Unlock()
		return err
	}
	r.client, r.path = client, path
	var uploaded ltx.TXID
	if old, ok, err := readStateFile(r.name); err == nil && ok && sameReplica(old.URL, r.store.URL) {
		// What the other process uploaded, until verify knows.
		uploaded = ltx.TXID(old.Latest)
		r.status.Latest = Point{TXID: old.Latest, Time: old.LatestTime}
		if old.AtTXID > 0 {
			r.at = &capture.Restart{TXID: ltx.TXID(old.AtTXID), Post: ltx.Checksum(old.AtPost)}
		}
	}
	r.status.Phase = PhaseReplicating
	if err := r.writeState(phaseStarting); err != nil {
		lk.Unlock()
		return err
	}
	r.c, err = capture.Open(ctx, r.name, capture.Options{
		Interval:         r.opt.syncInterval,
		CheckpointFrames: r.opt.checkpointFrames,
		Limit:            r.opt.stagingLimit,
		Uploaded:         uploaded,
		OnError:          r.report,
		Hold:             true,
		Locked:           lk,
		Start: func(st capture.State) (capture.Plan, error) {
			if len(st.Staged) > 0 || r.at == nil {
				return capture.Plan{}, nil
			}
			// The other process staged nothing: the database is where
			// the replica ended as it started, or a full copy goes on
			// from there. Not the first TXID: the replica goes on.
			return capture.Plan{At: r.at, AtCopy: true}, nil
		},
	})
	if err != nil {
		return err
	}
	if err := replhook.SetStats(r.name, r.stats); err != nil {
		r.c.Close()
		r.c.Unlock()
		return err
	}
	r.writeState(phaseReady)
	if err := lk.Ready(); err != nil {
		r.c.Close()
		r.c.Unlock()
		return err
	}
	r.stop, r.cancel = context.WithCancel(context.Background())
	go r.run(r.stop)
	return nil
}

// verify checks, once, before the first upload of a process that took
// over, that the replica ends where the staged files go on from. When it
// does not, another process wrote to the replica meanwhile: uploads stop
// with ErrConflict, as when an upload finds a file of another replicator.
// busy is held.
func (r *replicator) verify(ctx context.Context) error {
	if r.verified {
		return nil
	}
	if err := r.conflict(); err != nil {
		// What was staged since can no longer go to the replica either,
		// as after a conflict an upload found (uploadFiles).
		return errors.Join(err, r.c.Done(r.c.Durable()))
	}
	if !r.opt.singleWriter {
		if err := probe(ctx, r.client, r.path); err != nil {
			return err
		}
	}
	files, err := listRemote(ctx, r.client, r.path)
	if err != nil {
		return err
	}
	end, err := readEnd(ctx, r.client, files)
	if err != nil {
		return err
	}
	if r.opt.verifyHook != nil {
		r.opt.verifyHook()
	}
	// The staged files and the state the capturer goes on from, as one
	// step of the capturer left them: a commit staged between two reads
	// would be taken for another history.
	staged, txid, post, err := r.c.StagedAndBase(ctx)
	if err != nil {
		return err
	}
	on := false
	if len(staged) == 0 {
		// Nothing staged: the capturer went on from a state of the
		// replica (capture.Plan.At).
		on = txid == end.txid && post == end.post
	} else if d, err := decide(end, capture.State{Staged: staged}, nil); err == nil && d == resume {
		on = true
	}
	if !on {
		err := fmt.Errorf("%w: %s ends at TXID %s, which the staging of %s does not go on from: another process wrote to the replica before this one took over", ErrConflict, r.store.URL, end.txid, r.name)
		r.setStatus(func(s *State) { s.Err = err })
		// What is staged can no longer go to the replica.
		return errors.Join(err, r.c.Done(r.c.Durable()))
	}
	r.files, r.end, r.top, r.checked = files, end, end.txid, r.sched.now()
	r.probesDue = r.checked
	r.setStatus(func(s *State) { s.Latest = Point{TXID: uint64(end.txid), Time: end.time} })
	r.verified = true
	return r.c.Done(end.txid)
}

// close is what db.Close runs: this process stops following, or ends
// replication (replicator.close). It runs once.
func (n *node) close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		<-n.setup
		running.Lock()
		if running.dbs[n.db] == n {
			delete(running.dbs, n.db)
		}
		running.Unlock()
		n.mu.Lock()
		unbind := n.unbind
		n.mu.Unlock()
		unbind()
		<-n.waited
		n.mu.Lock()
		r, unfollow := n.r, n.unfollow
		n.unfollow = nil
		n.mu.Unlock()
		if r != nil {
			n.closeErr = r.close()
		}
		if unfollow != nil {
			unfollow()
		}
		n.events.end()
	})
	return n.closeErr
}

// bind is the database file of db and onClose, of replhook.Bind, and what
// a check of a restore needs of the program, of replhook.SchemaOf.
func bind(ctx context.Context, db *sql.DB) (name string, onClose func(func() error) (func(), bool), schema func(*csqlite.Conn) error, err error) {
	c, err := db.Conn(ctx)
	if err != nil {
		return "", nil, nil, err
	}
	defer c.Close()
	err = c.Raw(func(dc any) error {
		if name, onClose, err = replhook.Bind(dc); err != nil {
			return err
		}
		schema, err = replhook.SchemaOf(dc)
		return err
	})
	return name, onClose, schema, err
}

// find is the node of the database of db.
func find(ctx context.Context, db *sql.DB) (*node, error) {
	running.Lock()
	n := running.dbs[db]
	running.Unlock()
	if n != nil {
		return n, nil
	}
	// Another sql.DB of the file.
	name, _, _, err := bind(ctx, db)
	if err != nil {
		return nil, err
	}
	if fi, err := os.Stat(name); err == nil {
		running.Lock()
		defer running.Unlock()
		for _, n := range running.dbs {
			if os.SameFile(fi, n.file) {
				return n, nil
			}
		}
	}
	return nil, fmt.Errorf("replica: %s is not replicated: call replica.Start after opening the database", name)
}

// Sync stages what db committed up to now and uploads it. Once it returns,
// p holds every commit made before the call. Use it before answering a
// request whose write must not be lost with the machine.
//
// Sync runs in the process that replicates the database. In a process that
// follows another of the machine, it fails at once with ErrNotReplicator.
func Sync(ctx context.Context, db *sql.DB) (p Point, err error) {
	n, err := find(ctx, db)
	if err != nil {
		return Point{}, err
	}
	return n.sync(ctx)
}

func (n *node) sync(ctx context.Context) (Point, error) {
	r := n.holder()
	if r == nil {
		return Point{}, fmt.Errorf("%w: %s", ErrNotReplicator, n.name)
	}
	if err := r.Sync(ctx); err != nil {
		return Point{}, err
	}
	return r.Status().Latest, nil
}

// ErrNotReplicator is the error of Sync in a process that follows another
// process of the machine, which uploads the writes of both: call Sync in
// the process that replicates the database (State.Replicator).
var ErrNotReplicator = errors.New("replica: another process of this machine replicates the database: call Sync in that process")

// Status is where replication of the database of db is now. In a process
// that follows another, it is what that process last wrote in the state
// file beside the database.
func Status(db *sql.DB) (State, error) {
	n, err := find(context.Background(), db)
	if err != nil {
		return State{}, err
	}
	return n.status(), nil
}

func (n *node) status() State {
	if r := n.holder(); r != nil {
		return r.Status()
	}
	st, ready, err := readyState(n.name)
	var s State
	s.Phase = PhaseFollowing
	switch {
	case err != nil:
		s.Err = err
	case ready && !sameReplica(st.URL, n.store.URL):
		// The holder changed since Start: its numbers are another
		// replica's.
		s.Replicator = st.PID
		s.Err = &OtherReplicaError{Path: n.name, PID: st.PID, HolderURL: st.URL, URL: n.store.URL}
	case ready:
		s.Replicator = st.PID
		s.Latest = Point{TXID: st.Latest, Time: st.LatestTime}
		s.Pending = st.Pending
		if st.Oldest > 0 {
			s.Lag = max(time.Since(time.UnixMilli(st.Oldest)), 0)
		}
		s.Err = st.err()
	default:
		s.Err = fmt.Errorf("replica: no process replicates %s now", n.name)
		n.mu.Lock()
		if n.failed != nil {
			s.Err = n.failed
		}
		n.mu.Unlock()
	}
	return s
}

// writeState writes the state file of r, in phase phase. A failure is
// reported, and the run loop writes the file again until it goes through.
func (r *replicator) writeState(phase string) error {
	r.stateMu.Lock()
	r.phase = phase
	err := r.writeStateHeld()
	r.stateMu.Unlock()
	r.stateWritten(err)
	return err
}

// saveState writes the state file of r as it is now, in its phase, as
// writeState does.
func (r *replicator) saveState() {
	r.stateMu.Lock()
	err := r.writeStateHeld()
	r.stateMu.Unlock()
	r.stateWritten(err)
}

// stateWritten notes how the last write of the state file went: the
// processes that follow read nothing else, so a failure is reported and
// the file written again (run).
func (r *replicator) stateWritten(err error) {
	was := r.stale.Swap(err != nil)
	if err != nil && !was {
		r.report(fmt.Errorf("replica: writing %s, which the processes that follow read: %w", statePath(r.name), err))
	}
}

func (r *replicator) writeStateHeld() error {
	s := stateFile{PID: os.Getpid(), ID: r.id, Phase: r.phase, URL: r.store.URL}
	if r.at != nil {
		s.AtTXID, s.AtPost = uint64(r.at.TXID), uint64(r.at.Post)
	}
	var st State
	if r.c != nil {
		st = r.Status()
	} else {
		r.mu.Lock()
		st = r.status
		r.mu.Unlock()
	}
	s.Latest, s.LatestTime, s.Pending = st.Latest.TXID, st.Latest.Time, st.Pending
	if st.Lag > 0 {
		s.Oldest = time.Now().Add(-st.Lag).UnixMilli()
	}
	if st.Err != nil {
		s.ErrKind, s.Err = errKind(st.Err), st.Err.Error()
	}
	return writeStateFile(r.name, s)
}

// stats is Status for sqlite.Stats.
func (r *replicator) stats() replhook.Stats { return statsOf(r.Status()) }

// stats is Status for sqlite.Stats, in a process that follows.
func (n *node) stats() replhook.Stats { return statsOf(n.status()) }

// statsOf is s for sqlite.Stats.
func statsOf(s State) replhook.Stats {
	out := replhook.Stats{Phase: s.Phase.String(), Replicator: s.Replicator, LatestTXID: s.Latest.TXID, LatestTime: s.Latest.Time,
		Lag: s.Lag, Pending: s.Pending, Restores: s.Restores, LastRestore: s.LastRestore, FullCopies: s.FullCopies, LastFullCopy: s.LastFullCopy}
	if s.Err != nil {
		out.Err = s.Err.Error()
	}
	if s.Lease != nil {
		out.LeaseHolder, out.LeaseRenewed, out.LeaseRefusing = s.Lease.Holder, s.Lease.Renewed, s.Lease.Refusing
	}
	return out
}

// report takes an error of the work in the background, or a full copy the
// capturer staged, to Status and OnEvent.
func (r *replicator) report(err error) {
	if r.opt.onError != nil {
		r.opt.onError(fromCapture(err))
	}
	var full *capture.FullCopyError
	switch {
	case errors.As(err, &full):
		r.fullCopy(Point{TXID: uint64(full.TXID), Time: full.Time}, full.Why)
	case errors.Is(err, capture.ErrStagingFull):
		r.emit(Event{Kind: EventStagingFull, Err: fromCapture(err)})
	case errors.Is(err, ErrConflict):
		r.emit(Event{Kind: EventConflict, Err: err})
	default:
		now := time.Now()
		r.mu.Lock()
		send := !r.failing || now.Sub(r.failedAt) >= time.Minute
		r.failing = true
		if send {
			r.failedAt = now
		}
		r.mu.Unlock()
		if send {
			// The processes that follow read it there: nothing else may
			// write the state file while staging fails.
			r.saveState()
			r.emit(Event{Kind: EventUploadFailed, Time: now, Err: err})
		}
	}
}

// succeeded notes that an upload went through, and says whether it came
// after failures: then EventUploadsResumed goes.
func (r *replicator) succeeded() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	was := r.failing
	r.failing = false
	return was
}

// fullCopy counts a full copy staged as p, for why.
func (r *replicator) fullCopy(p Point, why error) {
	r.setStatus(func(s *State) {
		s.FullCopies++
		s.LastFullCopy = p.Time
	})
	r.emit(Event{Kind: EventFullCopy, Point: p, Err: why})
}

// emit gives e to OnEvent, if set, which gets it in a goroutine of its own
// (notifier): it may be called with any lock held.
func (r *replicator) emit(e Event) { r.events.add(e) }

// fromCapture is err with ErrStagingFull under it when the capturer
// stopped staging at the limit.
func fromCapture(err error) error {
	if errors.Is(err, capture.ErrStagingFull) && !errors.Is(err, ErrStagingFull) {
		return fmt.Errorf("%w: %w", ErrStagingFull, err)
	}
	return err
}

func (r *replicator) uploaded() ltx.TXID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ltx.TXID(r.status.Latest.TXID)
}

func (r *replicator) conflict() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if errors.Is(r.status.Err, ErrConflict) {
		return r.status.Err
	}
	return nil
}

func (r *replicator) setStatus(f func(*State)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f(&r.status)
}

// Status is where replication is now.
func (r *replicator) Status() State {
	r.mu.Lock()
	s := r.status
	r.mu.Unlock()
	s.Pending = r.c.Pending()
	s.Lag = r.c.Lag(time.Now())
	s.Replicator = os.Getpid()
	if errors.Is(s.Err, ErrConflict) && s.Phase == PhaseReplicating {
		s.Phase = PhaseStopped
	}
	if stopped := r.c.Stopped(); stopped != nil && !errors.Is(s.Err, ErrConflict) {
		s.Err = fromCapture(stopped)
	}
	if s.Err == nil {
		// Nothing new to upload while staging fails.
		s.Err = r.c.Failing()
	}
	return s
}

// Sync stages what was committed up to now and uploads it. When staging
// stopped at StagingLimit, it uploads what is staged first, so that staging
// goes on. Close ends it.
func (r *replicator) Sync(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.stop, cancel)()
	return fromCapture(r.sync(ctx))
}

// sync is Sync, also once Close started.
func (r *replicator) sync(ctx context.Context) error {
	err := r.c.Sync(ctx)
	if errors.Is(err, capture.ErrStagingFull) {
		if err := r.upload(ctx); err != nil {
			return err
		}
		err = r.c.Sync(ctx)
	}
	if err != nil {
		return err
	}
	return r.upload(ctx)
}

// close is what db.Close runs: it ends the Syncs under way, stages what is
// left, checkpoints, and uploads what is staged, within closeTime. What it
// could not upload stays staged, for the next Start. When staging stopped
// at StagingLimit, it first uploads what was staged, so that staging goes
// on with a full copy. If that fails, what was committed since is not
// staged, the error is under ErrStagingFull, and the next Start stages a
// full copy. It runs once.
func (r *replicator) close() error {
	r.closeOnce.Do(func() { r.closeErr = r.closeNow() })
	return r.closeErr
}

func (r *replicator) closeNow() error {
	r.cancel()
	<-r.done
	ctx, cancel := context.WithTimeout(context.Background(), closeTime)
	defer cancel()
	// As a Sync: staging stopped at StagingLimit goes on only once what is
	// staged is uploaded, and the capturer stages nothing as it closes
	// then. The errors that matter come again below: the one of the
	// capturer, when staging is still stopped, and the one of the upload.
	r.sync(ctx)
	err := fromCapture(r.c.CloseBy(ctx))
	if r.opt.closeHook != nil {
		r.opt.closeHook()
	}
	// The Syncs let go of busy soon, their requests ended. Another process
	// may stage the database once this one uploads no more.
	r.busy <- struct{}{}
	defer func() { <-r.busy }()
	if r.closed {
		return err
	}
	r.closed = true
	// A process that starts now waits for the lock (readyState), not for
	// this one.
	r.writeState(phaseClosed)
	uerr := r.uploadHeld(ctx)
	if uerr != nil {
		err = errors.Join(err, &CloseError{Path: r.name, Pending: r.c.Pending(), Dir: r.c.Dir(), Err: uerr})
	}
	r.setStatus(func(s *State) { s.Phase = PhaseClosed })
	// The processes that follow take over.
	r.writeState(phaseClosed)
	r.c.Unlock()
	return err
}

// errClosed is the error of an upload after Close.
var errClosed = errors.New("replica: closed")

// check checks that s has a URL that parses, with no request and no
// credentials read.
func (s Store) check() error {
	if s.URL == "" {
		return errors.New("replica: Store.URL is empty: leave out replica.Start to run without replication")
	}
	scfg, _, err := parseURL(s.URL)
	if err != nil {
		return err
	}
	if u, err := url.Parse(scfg.Endpoint); err == nil && u.Scheme == "http" {
		if host := u.Hostname(); host != "localhost" && !net.ParseIP(host).IsLoopback() && !s.AllowHTTP {
			return fmt.Errorf("replica: the endpoint %s is plain http: set Store.AllowHTTP to take it, as for a MinIO on another host", u.Redacted())
		}
	}
	return nil
}

// client is the client of the store and the path of the replica in the
// bucket.
func (s Store) client() (*s3.Client, string, error) {
	if err := s.check(); err != nil {
		return nil, "", err
	}
	scfg, path, err := parseURL(s.URL)
	if err != nil {
		return nil, "", err
	}
	scfg.Credentials, scfg.AllowHTTP = s.Credentials, s.AllowHTTP
	if scfg.Credentials == nil {
		scfg.Credentials = s3.EnvCredentials{}
	}
	if u, err := url.Parse(scfg.Endpoint); err == nil && u.Scheme == "http" {
		// Another host takes AllowHTTP, which check checked.
		if host := u.Hostname(); host == "localhost" || net.ParseIP(host).IsLoopback() {
			scfg.AllowHTTP = true
		}
	}
	client, err := s3.New(scfg)
	return client, path, err
}

// restored is the database Start restores into the database it opened.
type restored struct {
	tmp  string // the restored database, beside the database
	txid ltx.TXID
}

// plan decides how capture goes on, from what it found before it attaches
// the database: the staged files and whether the database holds nothing.
// It uploads the staged files a database that holds nothing leaves, and
// restores the replica to copy into it.
func (r *replicator) plan(ctx context.Context, st capture.State) (capture.Plan, error) {
	if err := dropLeftovers(r.name); err != nil {
		return capture.Plan{}, err
	}
	filled, isFilled, err := capture.ReadFill(r.name)
	if err != nil {
		return capture.Plan{}, err
	}
	var f *capture.FillMark
	if isFilled && !st.Empty {
		f = &filled
	}
	d, err := decide(r.end, st, f)
	if err != nil {
		return capture.Plan{}, r.diverged(err, st)
	}
	r.dropFill = isFilled || d == fill // a fill writes one
	end := capture.Restart{TXID: r.end.txid, Post: r.end.post}
	switch d {
	case resume:
		return capture.Plan{}, nil
	case first:
		return capture.Plan{Restart: &capture.Restart{}}, nil
	case at:
		r.at = &end
		return capture.Plan{At: &end}, nil
	case filledAt:
		// A copy into this database did not get to its end: the database
		// is the state copied, but for page 1. Anything else was written by
		// another writer, and is never taken for the next state.
		r.at = &end
		return capture.Plan{At: &end, Page1: f.Page1}, nil
	case fill:
		return r.fill(ctx, st)
	}
	panic("replica: no plan")
}

// fill uploads the staged files that go on from the replica's end, if any,
// and restores the replica beside the database, to copy into it.
func (r *replicator) fill(ctx context.Context, st capture.State) (capture.Plan, error) {
	var plan capture.Plan
	for _, f := range st.Staged {
		if f.TXID <= r.end.txid {
			continue
		}
		// The database was moved away or deleted, and what was staged of
		// it is not in the replica yet: it goes first.
		if err := r.putFile(ctx, 0, r.stagedName(f)); err != nil {
			return capture.Plan{}, err
		}
		r.end = remoteEnd{txid: f.TXID, post: f.Post}
		plan.Uploaded = f.TXID
		r.setStatus(func(s *State) { s.Latest = Point{TXID: uint64(f.TXID), Time: f.Time} })
	}
	if r.end.txid == 0 {
		return plan, nil
	}
	p, err := restoreBeside(ctx, r.client, r.path, r.name, restoreOptions{schema: r.schema})
	if err != nil {
		return capture.Plan{}, err
	}
	os.Remove(p.last)
	r.restored = &restored{tmp: p.tmp, txid: p.txid}
	page1, err := readPage1(p.tmp, p.pageSize)
	if err != nil {
		return capture.Plan{}, err
	}
	if r.opt.restoredHook != nil {
		r.opt.restoredHook()
	}
	if p.txid != r.end.txid {
		// The replica moved on since it was read: another process writes
		// to it.
		return capture.Plan{}, fmt.Errorf("%w: %s ended at TXID %s as Start began, and at TXID %s as it restored", ErrConflict, r.store.URL, r.end.txid, p.txid)
	}
	if err := rollbackMode(p.tmp); err != nil {
		return capture.Plan{}, err
	}
	end := capture.Restart{TXID: r.end.txid, Post: r.end.post}
	plan.Fill = p.tmp
	plan.At, plan.AtCopy, plan.Page1 = &end, true, page1
	return plan, nil
}

// readPage1 is page 1 of the database file name, of pages of size bytes.
func readPage1(name string, size int) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	page := make([]byte, size)
	if _, err := f.ReadAt(page, 0); err != nil {
		return nil, err
	}
	return page, nil
}

// stagedName is the file of the staged file f.
func (r *replicator) stagedName(f capture.StagedFile) string {
	return capture.StageDir(r.name) + string(os.PathSeparator) + ltx.FormatFilename(f.Min, f.TXID)
}

// What start does, by decide.
type decision int

const (
	resume   decision = iota // go on from the staged files
	first                    // drop the staged files, of another replica, and start the replica
	at                       // go on from the replica's end, where the database is, else ErrDiverged
	fill                     // upload what is staged, restore the replica and copy it into the database
	filledAt                 // go on from the replica's end, which a copy whose start did not end put in the database
)

// errApart is the error of decide when the database and the replica went
// apart, which diverged tells in full.
var errApart = errors.New("apart")

// decide is what start does, from where the replica ends, what is staged,
// whether the database holds nothing, and the mark of a copy into the
// database (nil for none). The database only goes forward: no state of the
// replica but its end is ever the base of what is uploaded.
func decide(end remoteEnd, st capture.State, filled *capture.FillMark) (decision, error) {
	var pending []capture.StagedFile
	for _, f := range st.Staged {
		if f.TXID > end.txid {
			pending = append(pending, f)
		}
	}
	// The staged files go on from the replica's end: from TXID 1 for an
	// empty one.
	on := end.txid == 0 && len(st.Staged) > 0 && st.Staged[0].TXID == 1
	for _, f := range st.Staged {
		if end.txid > 0 && (f.TXID == end.txid && f.Post == end.post || f.Min == end.txid+1 && f.Pre == end.post) {
			on = true
		}
	}
	switch {
	case st.Empty && len(pending) > 0 && !on:
		return 0, errApart
	case st.Empty && (end.txid > 0 || len(pending) > 0):
		return fill, nil
	case st.Empty:
		return resume, nil
	case filled != nil && len(pending) == 0 && filled.TXID == end.txid && filled.Post == end.post:
		// A copy whose start did not end: nothing was staged after it.
		// Once something was, the staged files go on, the mark aside.
		return filledAt, nil
	case end.txid == 0 && len(st.Staged) > 0 && !on:
		// Staged for another replica: nothing can go apart.
		return first, nil
	case end.txid == 0, on:
		return resume, nil
	case len(pending) == 0:
		return at, nil
	}
	return 0, errApart
}

// diverged is the error of a start that found the database and the replica
// apart.
func (r *replicator) diverged(err error, st capture.State) error {
	if !errors.Is(err, errApart) && !errors.Is(err, capture.ErrNotAt) && !errors.Is(err, capture.ErrNotEmpty) {
		return err
	}
	return &DivergedError{Path: r.name, URL: r.store.URL, TXID: uint64(r.end.txid), Staged: st.Empty, Written: errors.Is(err, capture.ErrNotEmpty)}
}

// dropLeftovers removes what a restore into the database name killed on
// the way left beside it (restoreBeside): name.<16 hex digits>.restoring
// and the .ltx beside it. Nothing else writes those names: Restore and
// RestoreFile refuse a name that is there, and Start holds the staging
// folder of name.
func dropLeftovers(name string) error {
	dir, base := filepath.Split(name)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		rest, ok := strings.CutPrefix(e.Name(), base+".")
		if !ok {
			continue
		}
		id, tail, _ := strings.Cut(rest, ".")
		if len(id) != 16 || strings.Trim(id, "0123456789abcdef") != "" || tail != "restoring" && tail != "restoring.ltx" {
			continue
		}
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
