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
// to it. Each commit reaches the store about a second later, writes never
// wait for it, and db.Close uploads what is left. To bring the replica to a
// new machine, run Restore there before the program starts.
//
// # One writer per replica
//
// The replica has one object that is written over, its head
// (<path>/head), and only with a conditional write: the version it names
// is the whole history of the replica. A restore only ever gives a state
// some version of the head named, or one of the log after its end that
// follows it, and Sync returns nil only once each object that holds the
// commits before it was put at its key of the log and a read of the head
// after it found the head still this machine's.
//
// One machine writes a replica. Start on another machine fails with
// ErrOtherWriter and writes nothing. To move the replica to another
// machine, stop the old one, then run Restore with TakeOver on the new one
// before its program starts. A machine taken over while it runs stops:
// Sync and the writes to the database in that process fail with
// ErrStopped, reads go on.
// On one machine, the process that holds the lock of the staging folder
// beside the database uploads, and the others that call Start write with
// no checkpoint of their own, make no request to the store, and take over
// when it stops.
//
// The replica is laid out as <path>/head, the log under
// <path>/<replica>/log/ (one object for each sequence number, shared by
// every writer), and the merged files, snapshots and manifests of each
// epoch (each start of a writer) under <path>/<replica>/e/.
package replica

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/restore"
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

	// mem, set by tests, is the store requests go to instead of the one
	// URL names, whose path is still the one of URL.
	mem storeAPI
}

// storeAPI is what replication needs of a store. *s3.Client has these
// methods, and so has the store in memory of the tests.
type storeAPI interface {
	PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (etag string, err error)
	GetObject(ctx context.Context, key string, limit int64) (body []byte, etag string, err error)
	Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error)
	Head(ctx context.Context, key string) (s3.Info, error)
	HeadOnce(ctx context.Context, key string) (s3.Info, error)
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

// An Option changes how Start replicates.
type Option func(*options)

type options struct {
	syncInterval   time.Duration
	retention      time.Duration
	stagingLimit   int64
	onEvent        func(Event)
	restoreIfEmpty bool
	syncCommit     bool

	checkpointFrames uint32              // set by tests: capture.Options.CheckpointFrames
	manual           bool                // set by tests: nothing runs in the background, only a sync and Close upload
	onError          func(error)         // set by tests: gets each error of the background as it is reported
	restoredHook     func()              // set by tests: runs once Start restored the replica beside the database
	takeoverHook     func() error        // set by tests: runs once a process that waited took the lock, before it opens the staging, and its error fails the takeover
	planHook         func()              // set by tests: runs as the start decides how to go on, before it reads the head
	closeHook        func()              // set by tests: runs as db.Close ends replication, once the capturer closed and before the last upload
	schedule         func(*schedule)     // set by tests: changes when the work on the replica runs
	maintHook        func(*history.Meta) // set by tests: changes each version the work on the replica changed, before its checks
	passHook         func()              // set by tests: runs as each pass of the work on the replica begins
	boundHook        func()              // set by tests: runs once Start found the file of db, before db.Close is told to end what Start begins
	syncHook         func()              // set by tests: runs as a Sync begins, once it noted the cuts of the WAL before it
}

// SyncInterval is the most time between a commit and its copy into the
// staging folder beside the database. Default 1s. Longer is fewer uploads
// and a longer window of writes a lost machine takes with it.
func SyncInterval(d time.Duration) Option { return func(o *options) { o.syncInterval = d } }

// Retention is how far back Restore can go at least. Default 24h.
func Retention(d time.Duration) Option { return func(o *options) { o.retention = d } }

// StagingLimit is the most bytes of changes staged and not uploaded, such
// as while the store is down. Past it, staging stops and checkpoints go
// on, so the WAL stays bounded and writes never wait. Once the store is
// back, a full copy of the database follows what was staged: the changes in
// between have no point of their own to restore to. The last full copy,
// which staging goes on from, is not counted: the staging folder may hold
// one database more. Default 1 GiB.
func StagingLimit(bytes int64) Option { return func(o *options) { o.stagingLimit = bytes } }

// RestoreIfEmpty restores the replica into the database when the database
// is empty and the replica holds data: for a machine with no disk that
// lasts, which starts from the replica each time. When another machine
// wrote the replica last, Start takes the replica over from it: that
// machine stops the next time it uploads (ErrTakenOver). What it uploads
// after this Start wrote the head never counts, and what it uploaded
// before stays in the replica. Use it only
// where the platform runs one instance at a time and stops the old one
// before it starts a new one. What this disk staged before is moved
// aside, never uploaded: it came from a database that is no longer here.
//
// A database is empty when no table, index or view was ever made in it.
// A database that is the latest state of the replica is not restored
// again: Start goes on from it, with this option, or on the disk that
// made the replica. A database Restore put in place goes on from what
// Restore put there, with or without this option. The option changes
// nothing for a database that holds data.
func RestoreIfEmpty() Option { return func(o *options) { o.restoreIfEmpty = true } }

// A Point is a state of the database in the replica.
type Point struct {
	// TXID numbers the state: each copy into staging takes the next one
	// and holds every commit since the one before.
	TXID uint64
	// Time is when the state was staged, by the clock of the machine that
	// staged it. It never goes back along the TXIDs: when that clock went
	// back, it holds at the time of the state before until the clock passes
	// it.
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
	// Latest is the last commit this machine uploaded whose upload counted
	// (a read of the head after it found the head still its own): the
	// newest state in the replica.
	Latest Point
	// Replica is the ID of the replica, Epoch the epoch this process
	// writes it in, Lineage the ID of the staging folder of this machine,
	// and Version the version of the head confirmed last. Zero in a
	// process that follows.
	Replica string
	Epoch   uint64
	Lineage string
	Version uint64
	// Lag is how long the oldest staged commit not in the replica yet has
	// waited, 0 when there is none. Commits of the last SyncInterval are
	// not staged yet and not counted.
	Lag time.Duration
	// Pending is the bytes staged and not in the replica yet.
	Pending int64
	// Err is what keeps the replica behind, nil when nothing does: the
	// error of the last upload, under ErrStagingFull while staging is
	// stopped, a *StoppedError once replication stopped for good. After a
	// failed sync of the WAL cut commits, or may have, it holds the
	// *CutError that says which until the next upload.
	Err error
	// Fork, once another machine took the replica over, is where the
	// history of this machine leaves it.
	Fork *ForkPoint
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

// A replicator copies one database file to S3.
type replicator struct {
	opt options
	// outcome, of the replicator Start runs, is what its start did to
	// the head: nil for a takeover in the background.
	outcome *headcas.Outcome
	store   Store
	client  storeAPI
	path    string // of the replica in the bucket
	name    string // the database, as SQLite names it
	file    os.FileInfo
	c       *capture.Capturer
	// lk is the lock of the staging folder, which this process holds.
	lk *capture.StagingLock
	// schema gives a connection the functions and collations of db, for
	// the check of a restore.
	schema func(*csqlite.Conn) error
	db     *sql.DB
	// events gives OnEvent its events.
	events *notifier
	// gate makes the calls that commit wait, with SyncCommit, nil without.
	gate *gate

	// What start found and did.
	com        *headcas.Committer
	restored   *restore.Result // the replica restored beside the database, to copy into it
	dropFill   bool            // the mark of a copy into the database is done with once start succeeds
	verdict    startVerdict    // what the start does with the database and its staging folder
	newReplica *headcas.NewReplica
	// startMode is how the start went on (headcas.Started.Mode).
	startMode headcas.Mode

	// asideAtStart is the folder a takeover moved staged files into before
	// its head one, for the error of a start that fails after it.
	asideAtStart string

	closeOnce sync.Once
	closeErr  error

	// stop is done once Close starts. It ends run and the Syncs.
	stop   context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed when run returns
	closed bool          // under busy: Close has uploaded, nothing more goes

	// busy holds a value while the replicator writes to the replica: one
	// round of the commit path at a time.
	busy chan struct{}
	// Under busy: the last object counted, at the end of the
	// head or of the tail, the objects counted that no confirmed version
	// names (the tail), in order, and the object made last whose check
	// read did not count it yet, nil for none. sending is the PUT of a
	// data object whose outcome is not known yet, nil for none: it goes
	// again, with the same bytes, before anything else. confirmedL0s holds
	// the state after the data objects of this epoch a confirmed version
	// named, and the SHA-256 of what went up, by TXID, from confirmedLow.
	last         history.Point
	tail         []tailObject
	made         *tailObject
	sending      *sending
	confirmedL0s map[uint64]confirmedL0
	confirmedLow uint64
	// headErr is the error of the last write of the head that failed, while
	// no write of it landed since: Status says it though the uploads go on.
	headErr error
	// n counts the objects of this epoch with a number in their key
	// (manifests, merged files, snapshots).
	n atomic.Uint64

	// The work on the replica (maintain.go): when it runs, what it keeps
	// under busy, and the wall clock of the version being built, under
	// busy. wake tells it the end moved, and maintDone is closed once it
	// returned.
	sched     schedule
	maint     maintenance
	wall      time.Time
	wake      chan struct{}
	maintDone chan struct{}
	// stopped is why replication stopped for good, nil while it goes on.
	// Set under busy, read with no lock.
	stopped atomic.Pointer[StoppedError]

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
	// outcome is what the Start of n did to the head, for its error.
	outcome *headcas.Outcome
	// gate is the gate of SyncCommit, nil without it.
	gate *gate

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
// Start reads the head of the replica and decides whether this machine
// writes it. It does when it wrote the head last (a restart), when the
// path is empty (a new replica, from the database), or with
// RestoreIfEmpty on an empty database. The database on the disk is the
// truth: it goes on when its staged files and the WAL prove it is where
// the replica ends or goes on from there. When Start cannot prove that (a
// database put back or copied in, a migration that restarted the WAL, a
// power loss under synchronous=NORMAL, a lost staging folder), it uploads
// the whole database as the newest state of the replica and says why
// (EventFullCopy). The states before it stay in the replica. Staged files
// it neither uploads nor finds in the replica are moved aside, never
// removed (EventMovedAside).
//
// Start stops mainly when another machine wrote the replica last
// (ErrOtherWriter: run Restore with TakeOver), or when the database is
// empty (no page but the first, nothing in sqlite_schema, and no change of
// its schema ever made) and the replica holds data (ErrNeedsRestore: run
// Restore, or Start with RestoreIfEmpty). Its other stops are rare, and
// each error says the way out: an empty database whose page size is not
// the replica's, a database with two names, a staging folder it cannot
// read, a replica whose head is gone, a store that does not keep
// conditional writes (ErrNoConditionalWrites), which it checks before it
// writes. When it stops it has moved nothing on the disk and written
// nothing in the store but its probe.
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
// Start also fails for a database whose writes stopped in this process
// (ErrStopped): only a new process starts it again.
//
// A Start can also fail after it began to create a replica or to take one
// over. That is not a refusal: its error says what it wrote in the store.
//
// Every error of Start is a *StartError, whose Fenced says whether this
// machine changed the head of the replica: HeadNotWritten when it never
// sent a write of the head and read none of its own, HeadWritten when one
// landed, in this Start or in one before it whose head it read, and
// HeadMaybeWritten when one may have landed, or may still. errors.Is and
// errors.As find the error under it.
//
// ctx bounds the requests, the restore, and the waits for the write lock
// and for the process that replicates.
func Start(ctx context.Context, db *sql.DB, store Store, opts ...Option) error {
	_, err := start(ctx, db, store, opts)
	return err
}

// start is Start. It returns the replicator when this process replicates,
// nil when another does.
func start(ctx context.Context, db *sql.DB, store Store, opts []Option) (*replicator, error) {
	var name string
	var out headcas.Outcome
	r, err := startOutcome(ctx, db, store, opts, &name, &out)
	if err == nil {
		return r, nil
	}
	if name == "" {
		// It failed before it found the database: the state file of the
		// head says whether a start before left a write on its way. A
		// database it cannot find has none it can read.
		name, _, _, _ = bind(ctx, db)
	}
	return nil, startError(err, name, out)
}

// startOutcome is start, which sets name once it found the database, and
// out with what it did to the head.
func startOutcome(ctx context.Context, db *sql.DB, store Store, opts []Option, nameOut *string, out *headcas.Outcome) (*replicator, error) {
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
	*nameOut = name
	if err := replhook.Stopped(name); err != nil {
		return nil, fmt.Errorf("replica: %s: writes to it stopped in this process, and only a new process starts its replication again: %w", name, err)
	}
	if o.syncCommit {
		if err := checkFull(ctx, db, name); err != nil {
			return nil, err
		}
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
		return nil, twoNames(name, file, n)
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
	n := &node{db: db, name: name, schema: schema, file: file, store: store, opt: o, outcome: out, waited: make(chan struct{}), setup: make(chan struct{})}
	if o.syncCommit {
		n.gate = newGate(name)
	}
	n.stop, n.cancel = context.WithCancel(context.Background())
	if o.boundHook != nil {
		o.boundHook()
	}
	// From here on db.Close ends Start, and what Start began: n.close waits
	// for the setup to end, and undoes it.
	unbind, ok := onClose(n.close)
	if !ok {
		return nil, fmt.Errorf("replica: %s: %w", name, errDBClosed)
	}
	// The goroutine of OnEvent starts only here, where every way on ends
	// it: n.close, which reads it once the setup ended, or a failure of
	// begin below.
	n.events = newNotifier(o.onEvent, name)
	n.mu.Lock()
	n.unbind = unbind
	n.mu.Unlock()
	if err := n.begin(ctx); err != nil {
		if n.gate != nil {
			// The calls that committed as Start ran wait no more.
			n.gate.end(fmt.Errorf("%w: replica.Start failed: %w", ErrStopped, err))
		}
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
		r := n.starting()
		if err := r.open(ctx, lk); err != nil {
			if d := r.asideAtStart; d != "" {
				err = fmt.Errorf("%w (the staged files that were not of the database this machine took over are in %s, and stay there)", err, d)
			}
			return err
		}
		n.mu.Lock()
		n.r = r
		n.mu.Unlock()
		if g := n.gate; g != nil {
			// The calls that committed as Start ran wait from here.
			g.r.Store(r)
			go g.run(r.stop, r)
		}
	case errors.Is(err, capture.ErrStagedElsewhere) && n.opt.syncCommit:
		return fmt.Errorf("%w: %s, and SyncCommit needs the process that replicates the database alone", ErrNotReplicator, n.name)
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
	return fmt.Errorf("replica: %s was written before replica.Start: call replica.Start right after sqlite.Open (or sql.Open), before migrations and queue.New: %w", name, replhook.ErrWritten)
}

// newReplicator is a replicator for n, which does not run yet.
func (n *node) newReplicator() *replicator {
	r := &replicator{opt: n.opt, store: n.store, name: n.name, schema: n.schema, file: n.file, db: n.db, id: newID(), events: n.events,
		done: make(chan struct{}), busy: make(chan struct{}, 1), confirmedL0s: map[uint64]confirmedL0{},
		sched: defaultSchedule(n.opt.retention), wake: make(chan struct{}, 1), maintDone: make(chan struct{}), gate: n.gate,
		maint: maintenance{numbering: map[history.Key]int{}, times: map[uint64]int64{}}}
	if n.opt.schedule != nil {
		n.opt.schedule(&r.sched)
	}
	return r
}

// starting is a replicator for n that the Start of n opens: what its
// start does to the head goes to the error of that Start.
func (n *node) starting() *replicator {
	r := n.newReplicator()
	r.outcome = n.outcome
	return r
}

// open replicates the database of r from this process, which holds the
// lock lk: it decides from the head of the replica and the database how to
// go on (plan), restores the replica into a database that holds nothing,
// and starts the replicator. Both the process that starts first and one
// that takes over from another of the machine come here. lk goes with a
// failure.
func (r *replicator) open(ctx context.Context, lk *capture.StagingLock) error {
	r.lk = lk
	if err := r.writeState(phaseStarting); err != nil {
		lk.Unlock()
		return err
	}
	client, path, err := r.store.open()
	if err != nil {
		lk.Unlock()
		return err
	}
	r.client, r.path = client, path
	r.status.Phase = PhaseReplicating
	r.c, err = capture.Open(ctx, r.name, capture.Options{
		Interval:         r.opt.syncInterval,
		CheckpointFrames: r.opt.checkpointFrames,
		Now:              r.sched.now,
		Limit:            r.opt.stagingLimit,
		OnError:          r.report,
		Hold:             true,
		Locked:           lk,
		Start: func(l capture.Local) (capture.Plan, error) {
			return r.plan(ctx, l)
		},
		OnMoved: r.movedAside,
		Gate:    r.gateHook(),
	})
	if r.restored != nil {
		r.restored.Remove()
	}
	var pse *capture.PageSizeError
	switch {
	case errors.Is(err, replhook.ErrWritten):
		return errWrittenBefore(r.name)
	case errors.Is(err, capture.ErrNotEmpty), errors.Is(err, capture.ErrChanged):
		// Written to, or checkpointed, while the replica was restored for
		// it.
		return fmt.Errorf("replica: %s changed while %s was restored for it (a program wrote to it, or checkpointed it): the restore was not copied over it. To have the database of the replica, stop the programs that open %s, move it with its -wal and -shm aside, and start again. Started again as it is, a database that holds data becomes the newest state of the replica, as a full copy: %w", r.name, r.store.URL, r.name, err)
	case errors.As(err, &pse):
		return pageSizeError(r.name, pse.Fill, pse.Database)
	case err != nil:
		return err
	}
	fail := func(err error) error {
		// Held (Options.Hold): the staging folder stays locked until
		// Unlock.
		r.c.Close()
		r.c.Unlock()
		return err
	}
	if r.dropFill {
		if err := capture.DropFill(r.name); err != nil {
			return fail(err)
		}
	}
	// A fill copied the end of the head in, or the database went on from
	// it unless capture made a full copy of it instead: the local point of
	// a fork, in the state file before anything is uploaded. A full copy
	// after a fill, for a commit of another process, follows a database
	// that held the end. A full copy moves it once it counts.
	if r.startMode == headcas.Fill || r.startMode == headcas.Resume && r.c.FullCopies() == 0 {
		if err := r.com.HeldAtStart(r.last.TXID); err != nil {
			return fail(err)
		}
	}
	// sqlite.Stats reports Status while the file is attached.
	if err := replhook.SetStats(r.name, r.stats); err != nil {
		return fail(err)
	}
	if nr := r.newReplica; nr != nil {
		r.emit(Event{Kind: EventNewReplica, OldURL: nr.OldURL, OldReplica: nr.OldReplica.String(), OldEnd: nr.OldEnd, Replica: nr.Replica.String()})
	}
	if r.restored != nil {
		p := Point{TXID: r.restored.Point.TXID, Time: time.Now()}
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
	r.maint.sweepAt = r.sched.now().Add(r.sched.grace)
	r.stop, r.cancel = context.WithCancel(context.Background())
	go r.run(r.stop)
	go r.maintLoop(r.stop)
	return nil
}

// pageSizeError is the error of Start for a new database name of pages of
// local bytes, and a replica of pages of replica bytes.
func pageSizeError(name string, replica, local int) error {
	// SQLite's backup cannot change the page size of a database in WAL
	// mode, nor can anything else. A rebuild of the replica with the
	// database's page size (VACUUM) would number anew the rows of a
	// table with no INTEGER PRIMARY KEY and no index: not the state the
	// replica holds.
	// Another process may have the database open, and write to it once
	// Start failed: the person stops them all, checks, and keeps the files.
	return fmt.Errorf("replica: the replica has pages of %d bytes and the new database %s pages of %d, which a database in WAL mode cannot change: stop every process that has the database open, check that it is still empty, move %s, %s-wal and %s-shm aside (keep them), and start again with the database opened with _pragma=page_size(%d)",
		replica, name, local, name, name, name, replica)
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
			if st.SyncCommit {
				unfollow()
				return fmt.Errorf("%w: %s, with SyncCommit, which needs it alone (pid %d)", ErrNotReplicator, n.name, st.PID)
			}
			n.unfollow = unfollow
			return nil
		}
		lk, err := capture.TryLockStaging(n.name)
		if err == nil {
			// Following until the file is attached: no checkpoint of this
			// process comes in between.
			r := n.starting()
			err := r.open(ctx, lk)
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

// takeoverPoll is how often a process that follows tries the lock of the
// staging, for as long as it follows. A takeover comes at most this late
// after the holder goes, and each try opens two files.
const takeoverPoll = time.Second

// wait waits for the lock of the staging while this process follows, and
// takes over once it gets it, until db.Close. A takeover that fails lets
// the lock go, and is tried again later. The takeover starts as a
// restart of this machine (design 6.4): the head is the one the staging
// folder recorded, and the database goes on from the staged files, the
// frames of this process too, which no one checkpointed.
func (n *node) wait() {
	defer close(n.waited)
	every := takeoverPoll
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
		if err := r.open(n.stop, lk); err != nil {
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

// syncDB stages what db committed up to now and uploads it, for the tests.
// Once it returns nil, every commit made before the call is in the
// replica: the object that holds it went up, and a read of the head after
// it found the head still this machine's. A failed sync of the WAL while
// it runs that cut commits from the database fails it with a *CutError.
// In a process that follows another of the machine, it fails at once with
// ErrNotReplicator, and once replication stopped with ErrStopped.
func syncDB(ctx context.Context, db *sql.DB) (p Point, err error) {
	since := capture.CutSeq()
	n, err := find(ctx, db)
	if err != nil {
		return Point{}, err
	}
	return n.sync(ctx, since)
}

// sync is syncDB for n, which began after the cut numbered since.
func (n *node) sync(ctx context.Context, since uint64) (Point, error) {
	r := n.holder()
	if r == nil {
		return Point{}, fmt.Errorf("%w: %s", ErrNotReplicator, n.name)
	}
	if err := r.syncSince(ctx, since); err != nil {
		return Point{}, err
	}
	return r.Status().Latest, nil
}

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
	s := stateFile{PID: os.Getpid(), ID: r.id, Phase: r.phase, URL: r.store.URL, SyncCommit: r.opt.syncCommit}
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
		Replica: s.Replica, Epoch: s.Epoch, Lineage: s.Lineage, HeadVersion: s.Version,
		Lag: s.Lag, Pending: s.Pending, Restores: s.Restores, LastRestore: s.LastRestore, FullCopies: s.FullCopies, LastFullCopy: s.LastFullCopy}
	if s.Err != nil {
		out.Err = s.Err.Error()
	}
	if s.Fork != nil {
		out.Fork = s.Fork.String()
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
		r.fullCopy(Point{TXID: full.TXID, Time: full.Time}, full.Why, full.Cut)
	case errors.Is(err, capture.ErrStagingFull):
		r.emit(Event{Kind: EventStagingFull, Err: fromCapture(err)})
	case errors.Is(err, ErrStopped):
		// Told once, as it stopped (halt).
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

// fullCopy counts a full copy staged as p, for why, or after the commits
// cut took (a failed sync of the WAL), or both. Status.Err says the cut
// until the next upload.
func (r *replicator) fullCopy(p Point, why error, cut *capture.CutError) {
	if cut != nil {
		c := r.publicCut(cut)
		if why == nil {
			why = c
		} else {
			why = fmt.Errorf("%w, and %w", why, c)
		}
	}
	r.setStatus(func(s *State) {
		s.FullCopies++
		s.LastFullCopy = p.Time
		if cut != nil {
			s.Err = why
		}
	})
	r.emit(Event{Kind: EventFullCopy, Point: p, Err: why})
}

// publicCut is cut, the commits a cut of the WAL took, as this package
// says it.
func (r *replicator) publicCut(cut *capture.CutError) *CutError {
	return &CutError{Path: r.name, URL: r.store.URL, Staged: lossOf(cut.Staged), From: localPoint(cut.From), To: localPoint(cut.To), Unstaged: lossOf(cut.Unstaged),
		Replica: history.ID(cut.Replica).String(), Generation: cut.Generation}
}

// movedAside tells of files of the staging folder moved aside.
func (r *replicator) movedAside(m capture.Moved) {
	e := Event{Kind: EventMovedAside, Dir: m.Dir}
	for _, f := range m.Files {
		e.Moved = append(e.Moved, MovedFile{Name: f.Name, Why: f.Why})
	}
	r.emit(e)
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

func (r *replicator) setStatus(f func(*State)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f(&r.status)
}

// Status is where replication is now.
// gateHook is the gate of r for the driver, nil without SyncCommit.
func (r *replicator) gateHook() *replhook.Gate {
	if r.gate == nil {
		return nil
	}
	return &r.gate.hook
}

func (r *replicator) Status() State {
	r.mu.Lock()
	s := r.status
	r.mu.Unlock()
	s.Pending = r.c.Pending()
	s.Lag = r.c.Lag(time.Now())
	s.Replicator = os.Getpid()
	if st := r.stopped.Load(); st != nil {
		if s.Phase == PhaseReplicating {
			s.Phase = PhaseStopped
		}
		s.Err = st
		return s
	}
	if stopped := r.c.Stopped(); stopped != nil {
		s.Err = fromCapture(stopped)
	}
	if s.Err == nil {
		// Nothing new to upload while staging fails.
		s.Err = r.c.Failing()
	}
	return s
}

// Sync stages what was committed up to now and has it counted: each
// object that holds it went up and a read of the head after found the
// head still this writer's. When staging stopped at StagingLimit, it
// uploads what is staged first, so that staging goes on. Close ends it.
func (r *replicator) Sync(ctx context.Context) error {
	return r.syncSince(ctx, capture.CutSeq())
}

// syncSince is Sync, which began after the cut numbered since: a cut
// after it that took commits fails it (design I5).
func (r *replicator) syncSince(ctx context.Context, since uint64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.stop, cancel)()
	if r.opt.syncHook != nil {
		r.opt.syncHook()
	}
	return fromCapture(r.sync(ctx, since))
}

// noCutCheck is the since of a sync that no cut fails: that of db.Close,
// whose commits a cut took are told by EventFullCopy.
const noCutCheck = math.MaxUint64

// sync is Sync, also once Close started. A cut of the WAL after the cut
// numbered since that took commits fails it: those commits were made
// before it returned, and the database no longer holds them.
func (r *replicator) sync(ctx context.Context, since uint64) error {
	if st := r.stopped.Load(); st != nil {
		return st
	}
	err := r.c.Sync(ctx)
	if errors.Is(err, capture.ErrStagingFull) {
		if err := r.uploadTo(ctx, r.c.Durable()); err != nil {
			return err
		}
		err = r.c.Sync(ctx)
	}
	if err != nil {
		// A failed sync of the WAL fails the steps after it until every
		// connection let the WAL go: a cut those steps checked that took
		// commits is what the Sync says, with the error of its step.
		if since != noCutCheck {
			var cut *capture.CutError
			if errors.As(r.c.CutSince(since), &cut) {
				return errors.Join(r.publicCut(cut), err)
			}
		}
		return err
	}
	if err := r.uploadTo(ctx, r.c.Durable()); err != nil {
		return err
	}
	if since == noCutCheck {
		return nil
	}
	err = r.c.CutSince(since)
	if cut := (*capture.CutError)(nil); errors.As(err, &cut) {
		return r.publicCut(cut)
	}
	return err
}

// close is what db.Close runs: it ends the Syncs under way, stages what is
// left, checkpoints, and uploads what is staged, within closeTime. What it
// could not upload stays staged, for the next Start. When staging stopped
// at StagingLimit, it first uploads what was staged, so that staging goes
// on with a full copy. If that fails, what was committed since is not
// staged, the error is under ErrStagingFull, and the next Start stages a
// full copy. Once replication stopped, it uploads nothing, keeps the lock
// of the staging folder until the process ends, so that no process of the
// machine takes over, and returns why it stopped. It runs once.
func (r *replicator) close() error {
	r.closeOnce.Do(func() { r.closeErr = r.closeNow() })
	return r.closeErr
}

func (r *replicator) closeNow() error {
	if r.gate != nil {
		// Writes that come now would not be replicated.
		r.gate.startClose()
	}
	r.cancel()
	<-r.done
	<-r.maintDone
	ctx, cancel := context.WithTimeout(context.Background(), closeTime)
	defer cancel()
	// As a sync: staging stopped at StagingLimit goes on only once what is
	// staged is uploaded, and the capturer stages nothing as it closes
	// then. The errors that matter come again below: the one of the
	// capturer, when staging is still stopped, and the one of the upload.
	// The calls of SyncCommit that wait as it begins count once it went
	// through. The others get errClosed.
	if r.gate != nil {
		r.gate.closeRound(func() error { return r.sync(ctx, noCutCheck) })
	} else {
		r.sync(ctx, noCutCheck)
	}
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
	if st := r.stopped.Load(); st != nil {
		r.setStatus(func(s *State) { s.Phase = PhaseClosed })
		r.writeState(phaseClosed)
		// The lock of the staging folder stays held (design 6.6).
		return st
	}
	// A process that starts now waits for the lock (readyState), not for
	// this one.
	r.writeState(phaseClosed)
	uerr := r.uploadAll(ctx, headIfFull)
	if uerr == nil && len(r.tail) > 0 {
		// The head takes in the last objects counted, so that the next start
		// reads no tail. They count already: a write that fails is no
		// error of Close.
		r.writeHead(ctx)
	}
	if st := r.stopped.Load(); st != nil {
		r.setStatus(func(s *State) { s.Phase = PhaseClosed })
		r.writeState(phaseClosed)
		return st
	}
	if uerr != nil {
		err = errors.Join(err, &CloseError{Path: r.name, Pending: r.c.Pending(), Dir: r.c.Dir(), Err: uerr})
	}
	r.setStatus(func(s *State) { s.Phase = PhaseClosed })
	// The processes that follow take over.
	r.writeState(phaseClosed)
	r.c.Unlock()
	return err
}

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

// open is the client of the store and the path of the replica in the
// bucket.
func (s Store) open() (storeAPI, string, error) {
	if err := s.check(); err != nil {
		return nil, "", err
	}
	scfg, path, err := parseURL(s.URL)
	if err != nil {
		return nil, "", err
	}
	if s.mem != nil {
		return s.mem, path, nil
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
	if err != nil {
		return nil, "", err
	}
	return client, path, nil
}

// headState is the state file of the head of the database name, where its
// staging folder records what it knows of the head (package headcas): the
// ID of the folder, the last version of the head it wrote, and each write
// of the head it sent and did not hear the outcome of.
func headState(name string) string { return filepath.Join(name+"-replica", "head.json") }

// setLatest sets the status from p, the last object counted.
func (r *replicator) setLatest(p history.Point) {
	r.setStatus(func(s *State) { s.Latest = point(p) })
}

// setHead sets the status from m, the last version of the head this
// process confirmed.
func (r *replicator) setHead(m history.Meta) {
	r.setStatus(func(s *State) {
		s.Replica = m.Head.Replica.String()
		s.Epoch = m.Head.Epoch
		s.Version = m.Head.Version
		s.Lineage = r.com.Lineage().String()
	})
}

// lossOf is the Loss of l.
func lossOf(l capture.Loss) Loss {
	switch l {
	case capture.LossCut:
		return Lost
	case capture.LossMaybe:
		return MaybeLost
	}
	return NotLost
}

// twoNames is the error of Start on the database name, whose file fi has n
// names (hard links): it lists the other names in the folder of name. A
// Restore killed after it linked the database to its name leaves the file
// of the restore under its temporary name there.
func twoNames(name string, fi os.FileInfo, n uint64) error {
	var others []string
	dir := filepath.Dir(name)
	if entries, err := os.ReadDir(dir); err == nil {
		for _, e := range entries {
			p := filepath.Join(dir, e.Name())
			if p == name || !e.Type().IsRegular() {
				continue
			}
			if o, err := os.Lstat(p); err == nil && os.SameFile(o, fi) {
				others = append(others, p)
			}
		}
	}
	where := "in other folders"
	if len(others) > 0 {
		where = strings.Join(others, ", ")
		if len(others) < int(n)-1 {
			where += ", and others in other folders"
		}
	}
	return fmt.Errorf("replica: %s has %d names (hard links): a replicated database has one. Remove the others: %s (a Restore killed as it put the database in place leaves the file of the restore under a name ending in .restoring)", name, n, where)
}
