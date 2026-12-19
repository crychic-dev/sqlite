// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (linux || darwin) && (amd64 || arm64)

package replica

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/powerloss"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// TestPowerLoss plays a power loss on a machine that replicates a database.
// One log keeps, in the order they happened, everything the VFS does to the
// files of the database (vfs.SetTrace), everything the replicator does to
// its staged files (capture.SetTrace) and every write and delete the store
// answered. Then, for many moments of the log, the test builds what a power
// loss at that moment could leave: the files of the database and the staged
// files as internal/powerloss gives them, and the store with the objects it
// had answered for, and of the uploads under way each or not.
//
// TestKill kills a process, which loses nothing the process wrote. This
// test checks that each sync of the replicator comes before what relies on
// it: the sync of a staged file before its name, the sync of the names
// before an upload and before a checkpoint.

type plKind int

const (
	plDB         plKind = iota // db: a change of a file of the database
	plStage                    // stage: a change of the staging folder
	plPut                      // obj: the store got an upload
	plPutDone                  // obj: the store answered that it has the object
	plPutThere                 // obj: the store refused it, as the key has an object
	plPutFail                  // obj: the store refused it otherwise, or the upload broke
	plDelete                   // obj.key: the store got a delete
	plDeleted                  // obj.key: the store answered that the object is gone
	plDeleteFail               // obj.key: the store refused it, or the delete broke
	plAck                      // n: the commit of transaction n returned
	plSynced                   // n: a Sync that started after the commit of n returned
	plHead                     // head: a change of the state file of the head, or of its folder
	plStarted                  // Start returned
)

// plObject is an object of the replica. key is what follows the path of
// the replica in its key.
type plObject struct {
	key  string
	body []byte
	meta map[string]string
}

type plEntry struct {
	kind  plKind
	db    vfs.Change
	stage capture.Change
	head  headcas.FileChange
	data  []byte // of the staged file, for capture.ChangeWritten
	obj   *plObject
	n     int
}

func (e plEntry) String() string {
	switch e.kind {
	case plDB:
		return fmt.Sprintf("database: %s %s at %d, %d bytes", plDBNames[e.db.Kind], filepath.Base(e.db.Path), e.db.Off, len(e.db.Data))
	case plStage:
		s := fmt.Sprintf("staging: %s %s", plStageNames[e.stage.Kind], filepath.Base(e.stage.Path))
		if e.stage.Kind == capture.ChangeRename {
			s += " to " + filepath.Base(e.stage.To)
		}
		return s
	case plPut:
		return "store: upload of " + e.obj.key + " starts"
	case plPutDone:
		return "store: has " + e.obj.key
	case plPutThere:
		return "store: no upload of " + e.obj.key + ", which is there"
	case plPutFail:
		return "store: no upload of " + e.obj.key
	case plDelete:
		return "store: delete of " + e.obj.key + " starts"
	case plDeleted:
		return "store: deleted " + e.obj.key
	case plDeleteFail:
		return "store: no delete of " + e.obj.key
	case plAck:
		return fmt.Sprintf("commit %d returned", e.n)
	case plStarted:
		return "Start returned"
	case plHead:
		s := fmt.Sprintf("head state: %s %s", plHeadNames[e.head.Kind], filepath.Base(e.head.Path))
		if e.head.Kind == headcas.FileRename {
			s += " to " + filepath.Base(e.head.To)
		}
		return s
	}
	return fmt.Sprintf("Sync returned, after commit %d", e.n)
}

var (
	plDBNames    = [...]string{"create", "write", "truncate", "sync", "sync the directory of", "delete"}
	plStageNames = [...]string{"create", "wrote", "sync", "rename", "remove", "sync the folder"}
	plHeadNames  = [...]string{"wrote", "sync", "rename", "sync the folder"}
)

// plLog is the log of a run.
type plLog struct {
	mu  sync.Mutex
	log []plEntry
}

func (l *plLog) add(e plEntry) {
	l.mu.Lock()
	l.log = append(l.log, e)
	l.mu.Unlock()
}

// entries is the log up to now.
func (l *plLog) entries() []plEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.log)
}

// plRecord starts the log of the database in dir, of its staging folder
// stage and the folder fresh of the first file of a new replica, and of the
// state file of its head, head, and the mark of a fill beside it, until
// stop.
func plRecord(t *testing.T, dir, stage, fresh, head string) (l *plLog, stop func()) {
	l = &plLog{}
	prefix := dir + string(filepath.Separator)
	vfs.SetTrace(func(c vfs.Change) {
		if filepath.Dir(c.Path)+string(filepath.Separator) == prefix {
			l.add(plEntry{kind: plDB, db: c})
		}
	})
	capture.SetTrace(func(c capture.Change) {
		at := c.Path
		if c.Kind != capture.ChangeDirSync {
			at = filepath.Dir(at)
		}
		if at != stage && at != fresh && at != filepath.Dir(head) {
			return // a folder above, synced when the folders are made
		}
		e := plEntry{kind: plStage, stage: c}
		if c.Kind == capture.ChangeWritten {
			b, err := os.ReadFile(c.Path)
			if err != nil {
				t.Error(err)
			}
			e.data = b
		}
		l.add(e)
	})
	headcas.SetTrace(func(c headcas.FileChange) {
		at := c.Path
		if c.Kind != headcas.FileDirSync {
			at = filepath.Dir(at)
		}
		if at == filepath.Dir(head) {
			l.add(plEntry{kind: plHead, head: c})
		}
	})
	stop = func() {
		vfs.SetTrace(nil)
		capture.SetTrace(nil)
		headcas.SetTrace(nil)
	}
	t.Cleanup(stop)
	return l, stop
}

// plStore puts a logger in front of the store of cfg that writes each
// upload and delete of the replica into l, before the replicator gets the
// answer. The probe of the store is not logged: it has nothing to do with
// a power loss. closeStore waits for the requests under way: a request the
// replicator gave up, as Close does to the work under way, still reaches
// the store, and adds to l then.
func plStore(t *testing.T, cfg config, l *plLog) (_ config, closeStore func()) {
	t.Helper()
	api, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	s := &plAPI{storeAPI: api, t: t, l: l, path: path}
	cfg.api = s
	return cfg, s.wg.Wait
}

// plAPI is a store that logs the writes and deletes of the replica at
// path into l.
type plAPI struct {
	storeAPI
	t    *testing.T
	l    *plLog
	path string
	wg   sync.WaitGroup
}

// follow gives the key of the replica, and whether the log follows it.
func (s *plAPI) follow(op, key string) (string, bool) {
	rel, ok := strings.CutPrefix(key, s.path+"/")
	if !ok {
		s.t.Errorf("the test does not follow %s %s", op, key)
	}
	return rel, ok && !strings.HasPrefix(rel, "probe/")
}

// send runs the request do in full, even when the replicator gives it up,
// so that the log knows what became of it, and logs its outcome before the
// replicator gets the answer.
func (s *plAPI) send(ctx context.Context, do func(context.Context) (string, error), done func(error)) (string, error) {
	type answer struct {
		etag string
		err  error
	}
	ch := make(chan answer, 1)
	s.wg.Go(func() {
		etag, err := do(context.WithoutCancel(ctx))
		done(err)
		ch <- answer{etag, err}
	})
	select {
	case a := <-ch:
		return a.etag, a.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *plAPI) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	rel, ok := s.follow("PUT", key)
	if !ok {
		return s.storeAPI.PutObject(ctx, key, body, size, opt)
	}
	b := make([]byte, size)
	if n, err := body.ReadAt(b, 0); n < len(b) {
		return "", err
	}
	obj := &plObject{key: rel, body: b, meta: maps.Clone(opt.Metadata)}
	s.l.add(plEntry{kind: plPut, obj: obj})
	return s.send(ctx, func(ctx context.Context) (string, error) {
		return s.storeAPI.PutObject(ctx, key, bytes.NewReader(b), size, opt)
	}, s.putDone(obj))
}

// PutBytes is followed as PutObject.
func (s *plAPI) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	rel, ok := s.follow("PUT", key)
	if !ok {
		return s.storeAPI.PutBytes(ctx, key, b, opt)
	}
	b = bytes.Clone(b)
	obj := &plObject{key: rel, body: b, meta: maps.Clone(opt.Metadata)}
	s.l.add(plEntry{kind: plPut, obj: obj})
	return s.send(ctx, func(ctx context.Context) (string, error) {
		return s.storeAPI.PutBytes(ctx, key, b, opt)
	}, s.putDone(obj))
}

// putDone writes down the outcome of the PUT of obj.
func (s *plAPI) putDone(obj *plObject) func(error) {
	return func(err error) {
		switch {
		case err == nil:
			s.l.add(plEntry{kind: plPutDone, obj: obj})
		case errors.Is(err, s3.ErrPreconditionFailed):
			s.l.add(plEntry{kind: plPutThere, obj: obj})
		default:
			s.l.add(plEntry{kind: plPutFail, obj: obj})
		}
	}
}

func (s *plAPI) Delete(ctx context.Context, key string) error {
	rel, ok := s.follow("DELETE", key)
	if !ok {
		return s.storeAPI.Delete(ctx, key)
	}
	obj := &plObject{key: rel}
	s.l.add(plEntry{kind: plDelete, obj: obj})
	_, err := s.send(ctx, func(ctx context.Context) (string, error) {
		return "", s.storeAPI.Delete(ctx, key)
	}, func(err error) {
		if err == nil {
			s.l.add(plEntry{kind: plDeleted, obj: obj})
		} else {
			s.l.add(plEntry{kind: plDeleteFail, obj: obj})
		}
	})
	return err
}

// plState is the machine and the store at a moment of the log.
type plState struct {
	db, stage *powerloss.Disk
	// fresh is the folder of the first file of a new replica (NewDir).
	fresh   *powerloss.Disk
	store   map[string]*plObject
	going   map[*plObject]bool // the uploads under way
	leaving map[string]int     // the deletes under way of each key
	// head is the folder of the state file of the head.
	head  *powerloss.Disk
	acked int // the last commit that returned, -1 for none
	// started: Start returned. Before, a start that fills the database can
	// leave it filled and no proof that it is the end of the replica.
	started bool
	synced  int // the last commit a Sync returned after
}

// folder is the disk of the folder of the staged file path, or of the
// folder path for capture.ChangeDirSync. The mark of a fill is in the
// folder of the state file of the head.
func (s *plState) folder(path string, kind capture.ChangeKind) *powerloss.Disk {
	if kind != capture.ChangeDirSync {
		path = filepath.Dir(path)
	}
	if strings.HasSuffix(path, "-replica") {
		return s.head
	}
	if filepath.Base(path) == filepath.Base(capture.NewDir("x")) {
		return s.fresh
	}
	return s.stage
}

// apply is entry seq of the log.
func (s *plState) apply(seq int, e plEntry) (err error) {
	switch e.kind {
	case plDB:
		return s.db.Apply(seq, e.db)
	case plStage:
		name := filepath.Base(e.stage.Path)
		d := s.folder(e.stage.Path, e.stage.Kind)
		switch e.stage.Kind {
		case capture.ChangeCreate:
			d.Create(name)
			err = d.Truncate(seq, name, 0)
		case capture.ChangeWritten:
			err = d.Write(seq, name, 0, e.data)
		case capture.ChangeSync:
			err = d.Sync(name)
		case capture.ChangeRename:
			if to := s.folder(e.stage.To, e.stage.Kind); to != d {
				err = d.Move(name, to, filepath.Base(e.stage.To))
			} else {
				err = d.Rename(name, filepath.Base(e.stage.To))
			}
		case capture.ChangeRemove:
			err = d.Delete(name)
		case capture.ChangeDirSync:
			d.SyncDir()
		}
		if err != nil {
			return fmt.Errorf("entry %d: %v: %w", seq, e, err)
		}
	case plPut:
		s.going[e.obj] = true
	case plPutDone:
		delete(s.going, e.obj)
		s.store[e.obj.key] = e.obj
	case plPutThere:
		// The key has an object. When the log knows of none, it is the one
		// of an upload under way, which the store has and has not answered
		// for yet: the replicator takes its own file for uploaded from here.
		delete(s.going, e.obj)
		for o := range s.going {
			if o.key == e.obj.key && s.store[o.key] == nil {
				s.store[o.key] = o
			}
		}
		if s.store[e.obj.key] == nil {
			return fmt.Errorf("entry %d: %v, and the log knows of no upload of it", seq, e)
		}
	case plPutFail:
		delete(s.going, e.obj)
	case plDelete:
		s.leaving[e.obj.key]++
	case plDeleted:
		s.leaving[e.obj.key]--
		delete(s.store, e.obj.key)
	case plDeleteFail:
		s.leaving[e.obj.key]--
	case plAck:
		s.acked = e.n
	case plSynced:
		s.synced = e.n
	case plStarted:
		s.started = true
	case plHead:
		name := filepath.Base(e.head.Path)
		switch e.head.Kind {
		case headcas.FileWritten:
			s.head.Create(name)
			if err = s.head.Truncate(seq, name, 0); err == nil {
				err = s.head.Write(seq, name, 0, e.head.Data)
			}
		case headcas.FileSync:
			err = s.head.Sync(name)
		case headcas.FileRename:
			err = s.head.Rename(name, filepath.Base(e.head.To))
		case headcas.FileDirSync:
			s.head.SyncDir()
		}
		if err != nil {
			return fmt.Errorf("entry %d: %v: %w", seq, e, err)
		}
	}
	return nil
}

// plPoints is how many moments of the log the test plays a power loss at:
// POWERLOSS_POINTS, or 15, or 5 with -short. Each is played four ways.
func plPoints() int {
	if n, err := strconv.Atoi(os.Getenv("POWERLOSS_POINTS")); err == nil && n > 0 {
		return n
	}
	if testing.Short() {
		return 5
	}
	return 15
}

const plKept = 20 // a transaction deletes the rows of the one plKept before it

// plBlob is the n bytes of row i of transaction txn.
func plBlob(txn, i, n int) []byte {
	rng := rand.New(rand.NewPCG(uint64(txn), uint64(i)))
	b := make([]byte, n)
	for j := range b {
		b[j] = byte(rng.Uint32())
	}
	return b
}

// plCommit runs transaction n: three rows, less the rows of an older one.
func plCommit(db *sql.DB, n int) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i := range 3 {
		if _, err := tx.Exec(`INSERT INTO t VALUES (?, ?, ?)`, n, i, plBlob(n, i, 1500)); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM t WHERE txn = ?`, n-plKept); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE last SET n = ?`, n); err != nil {
		return err
	}
	return tx.Commit()
}

// plCheck says what is wrong with the database name, or the transaction it
// is at: it is sound and holds the transactions up to that one, each whole
// with the bytes it wrote, and none after it.
func plCheck(name string) (last int, err error) {
	db, err := sql.Open("sqlite", "file:"+name)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil {
		return 0, fmt.Errorf("integrity_check: %w", err)
	} else if ok != "ok" {
		return 0, fmt.Errorf("integrity_check: %s", ok)
	}
	if err := db.QueryRow(`SELECT n FROM last`).Scan(&last); err != nil {
		return 0, err
	}
	rows, err := db.Query(`SELECT txn, i, v FROM t ORDER BY txn, i`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	// The next row: i of transaction txn.
	txn, i := max(last-plKept+1, 0), 0
	for rows.Next() {
		var gotTxn, gotI int
		var v []byte
		if err := rows.Scan(&gotTxn, &gotI, &v); err != nil {
			return 0, err
		}
		if gotTxn != txn || gotI != i {
			return 0, fmt.Errorf("at transaction %d: row %d of transaction %d, want row %d of %d", last, gotI, gotTxn, i, txn)
		}
		if !bytes.Equal(v, plBlob(txn, i, 1500)) {
			return 0, fmt.Errorf("at transaction %d: row %d of transaction %d has other bytes than it wrote", last, i, txn)
		}
		if i++; i == 3 {
			txn, i = txn+1, 0
		}
	}
	if txn != last+1 || i != 0 {
		return 0, fmt.Errorf("at transaction %d: the rows end before row %d of transaction %d", last, i, txn)
	}
	return last, rows.Err()
}

type plCase struct {
	name, pragmas string
	// durable: a commit that returned is not lost, and the database is
	// never behind the staged files, so no full copy follows a power loss.
	durable bool
	// maintain: the run takes two seconds, in which the replicator also
	// merges into levels 1 and 2, takes snapshots, and deletes what left
	// the lists.
	maintain bool
	// fill: the database starts empty, over a replica another machine
	// wrote, and Start fills it (RestoreIfEmpty), as every start after.
	fill bool
}

var plCases = []plCase{
	{"full", "_pragma=synchronous(FULL)", true, false, false},
	// The WAL is synced at a checkpoint: the commits since can be lost, and
	// with them what was staged and uploaded of them. The replicator then
	// uploads a full copy of the database as the next TXID.
	{"normal", "_pragma=synchronous(NORMAL)", false, false, false},
	{"full with maintenance", "_pragma=synchronous(FULL)", true, true, false},
}

func TestPowerLoss(t *testing.T) {
	const txns = 90
	for _, tc := range plCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.checkpointFrames = 30
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(dir, "p.db")
			// From outside the driver, as a program run before: a write of
			// this process through it would make Start fail.
			outside(t, name,
				`CREATE TABLE t(txn INTEGER, i INTEGER, v BLOB)`,
				`CREATE INDEX ti ON t(txn)`,
				`CREATE TABLE last(n INTEGER)`,
				`INSERT INTO last VALUES (-1)`)
			var db *sql.DB

			// The run that is logged: the replicator starts on the database,
			// which has no replica yet, and a program writes. The staged
			// files go up in the background, and every few commits at a Sync.
			start := &plState{stage: powerloss.Empty(), fresh: powerloss.Empty(), head: powerloss.Empty(), store: map[string]*plObject{}, going: map[*plObject]bool{}, leaving: map[string]int{}, acked: -1, synced: -1}
			if start.db, err = powerloss.Start(dir); err != nil {
				t.Fatal(err)
			}
			l, stop := plRecord(t, dir, capture.StageDir(name), capture.NewDir(name), headState(name))
			rcfg, closeStore := plStore(t, cfg, l)
			rcfg.SyncInterval = 2 * time.Millisecond
			rcfg.DSN = tc.pragmas
			if tc.maintain {
				rcfg.Retention = 600 * time.Millisecond
				rcfg.schedule = func(s *schedule) {
					s.l1, s.l2 = 100*time.Millisecond, 300*time.Millisecond
					s.l0Keep, s.l1Keep = 200*time.Millisecond, 400*time.Millisecond
					s.grace = 100 * time.Millisecond
				}
			}
			ctx := context.Background()
			r, err := New(ctx, name, rcfg)
			if err != nil {
				t.Fatal(err)
			}
			db = r.db
			for n := range txns {
				if err := plCommit(db, n); err != nil {
					t.Fatal(err)
				}
				l.add(plEntry{kind: plAck, n: n})
				if tc.maintain {
					time.Sleep(25 * time.Millisecond)
				}
				if n%7 == 6 {
					if err := r.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					l.add(plEntry{kind: plSynced, n: n})
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			stop()
			// The log is whole once the requests Close gave up are done.
			closeStore()
			log := l.entries()
			if t.Failed() {
				t.FailNow()
			}
			// What the store got of each level, and what it deleted.
			puts := map[string]int{}
			deletes := 0
			for _, e := range log {
				switch e.kind {
				case plPutDone:
					// <replica>/e/<epoch>/<level>/...
					if parts := strings.Split(e.obj.key, "/"); len(parts) == 5 {
						puts[parts[3]]++
					} else {
						puts[e.obj.key]++
					}
				case plDeleted:
					deletes++
				}
			}
			t.Logf("the store got by level %v, and %d deletes", puts, deletes)
			if tc.maintain && (puts["1"] == 0 || puts["2"] == 0 || puts["9"] < 2 || deletes == 0) {
				t.Fatal("the run did not merge, take snapshots and delete")
			}
			plPlay(t, tc, cfg, start, log)
		})
	}
}

// TestPowerLossFill plays a power loss on a new machine whose empty
// database Start fills from the replica another machine wrote
// (RestoreIfEmpty): at every moment of the start, as it takes the replica
// over, writes the mark of the fill, copies the replica into the database,
// stages page 1 and drops the mark, and a few moments after it. The
// machine comes back with the same option. An empty database is filled
// again. A filled one is the end of the replica, and when Start had not
// returned nothing proves it, so it follows the replica as a full copy.
// Either way the database holds every commit of the replica, and the
// replica the database.
func TestPowerLossFill(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("runs on linux/amd64 only: the fill and the restart it plays do not depend on the platform, and the replica package is close to its 20 minute timeout on slow runners")
	}
	const before, after = 10, 6
	for _, tc := range []plCase{
		{"full", "_pragma=synchronous(FULL)", true, false, true},
		{"normal", "_pragma=synchronous(NORMAL)", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.checkpointFrames = 30
			ctx := context.Background()
			start := &plState{stage: powerloss.Empty(), fresh: powerloss.Empty(), head: powerloss.Empty(), store: map[string]*plObject{}, going: map[*plObject]bool{}, leaving: map[string]int{}, acked: -1, synced: -1}

			// The machine that wrote the replica, and stopped.
			first := &plLog{}
			fcfg, closeFirst := plStore(t, cfg, first)
			fcfg.DSN = tc.pragmas
			src := filepath.Join(t.TempDir(), "p.db")
			outside(t, src,
				`CREATE TABLE t(txn INTEGER, i INTEGER, v BLOB)`,
				`CREATE INDEX ti ON t(txn)`,
				`CREATE TABLE last(n INTEGER)`,
				`INSERT INTO last VALUES (-1)`)
			r, err := New(ctx, src, fcfg)
			if err != nil {
				t.Fatal(err)
			}
			for n := range before {
				if err := plCommit(r.db, n); err != nil {
					t.Fatal(err)
				}
				first.add(plEntry{kind: plAck, n: n})
			}
			if err := r.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			first.add(plEntry{kind: plSynced, n: before - 1})
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			closeFirst()
			for i, e := range first.entries() {
				if err := start.apply(i, e); err != nil {
					t.Fatal(err)
				}
			}

			// The run that is logged: the new machine starts on an empty
			// database, which Start fills, and a program writes.
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(dir, "p.db")
			if start.db, err = powerloss.Start(dir); err != nil {
				t.Fatal(err)
			}
			l, stop := plRecord(t, dir, capture.StageDir(name), capture.NewDir(name), headState(name))
			rcfg, closeStore := plStore(t, cfg, l)
			rcfg.SyncInterval = 2 * time.Millisecond
			rcfg.DSN = tc.pragmas
			if r, err = New(ctx, name, rcfg.with(RestoreIfEmpty())); err != nil {
				t.Fatal(err)
			}
			l.add(plEntry{kind: plStarted})
			if r.Status().Restores != 1 {
				t.Fatalf("%d restores, want the database filled", r.Status().Restores)
			}
			for n := before; n < before+after; n++ {
				if err := plCommit(r.db, n); err != nil {
					t.Fatal(err)
				}
				l.add(plEntry{kind: plAck, n: n})
				if n%2 == 1 {
					if err := r.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					l.add(plEntry{kind: plSynced, n: n})
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			stop()
			closeStore()
			log := l.entries()
			if t.Failed() {
				t.FailNow()
			}
			marks := 0
			for _, e := range log {
				if e.kind == plStage && e.stage.Kind == capture.ChangeCreate && filepath.Base(e.stage.Path) == "fill.tmp" {
					marks++
				}
			}
			if marks == 0 {
				t.Fatal("the log has no mark of the fill")
			}
			plPlay(t, tc, cfg, start, log)
		})
	}
}

// plPlay plays a power loss at many moments of log, from the state start
// on. cfg is the store without the proxy: each power loss gets a replica of
// its own under the one of cfg.
func plPlay(t *testing.T, tc plCase, cfg config, start *plState, log []plEntry) {
	t.Helper()
	seed := rand.Uint64()
	rng := rand.New(rand.NewPCG(seed, 1))
	// A third of the moments are anywhere in the log. The others come
	// shortly after the replicator or the store did something.
	var steps []int
	for i, e := range log {
		if e.kind == plStage || e.kind == plPut || e.kind == plPutDone || e.kind == plDelete || e.kind == plDeleted {
			steps = append(steps, i)
		}
	}
	if len(steps) < 50 && !tc.fill {
		t.Fatalf("the replicator and the store did %d things", len(steps))
	}
	at := map[int]bool{len(log): true}
	if tc.fill {
		// Every moment of the start that fills the database, with -short
		// from the mark of the fill on, and a few after it. Of a run of
		// writes to the database with no sync between them, only the last:
		// a power loss after it can leave any part of the run.
		from := 0
		for k, e := range log {
			if testing.Short() && e.kind == plStage && e.stage.Kind == capture.ChangeCreate && filepath.Base(e.stage.Path) == "fill.tmp" {
				from = k
				break
			}
		}
		write := func(e plEntry) bool { return e.kind == plDB && e.db.Kind == vfs.ChangeWrite }
		for k := from + 1; k <= len(log); k++ {
			if log[k-1].kind == plStarted {
				for j := k; j <= min(k+5, len(log)); j++ {
					at[j] = true
				}
				break
			}
			if !write(log[k-1]) || k == len(log) || !write(log[k]) {
				at[k] = true
			}
		}
	} else {
		for i := range plPoints() {
			k := 1 + rng.IntN(len(log))
			if i%3 != 0 {
				k = min(steps[rng.IntN(len(steps))]+1+rng.IntN(4), len(log))
			}
			at[k] = true
		}
	}
	dir := t.TempDir()
	played, copies := 0, 0
	for k := 1; k <= len(log); k++ {
		if err := start.apply(k-1, log[k-1]); err != nil {
			t.Fatal(err)
		}
		if !at[k] {
			continue
		}
		for kind := range powerloss.Kinds {
			played++
			sub := filepath.Join(dir, strconv.Itoa(played))
			n, err := plLose(t, tc, cfg, start, sub, kind, rng)
			copies += n
			if err != nil {
				for i := max(k-25, 0); i < k; i++ {
					t.Logf("  %d: %v", i, log[i])
				}
				t.Fatalf("power loss after entry %d of %d, %s (seed %d): %v", k-1, len(log), powerloss.KindNames[kind], seed, err)
			}
			os.RemoveAll(sub)
		}
	}
	t.Logf("%d entries, %d power losses played, %d full copies after them", len(log), played, copies)
}

// plLose builds in dir what a power loss of the given kind leaves of s, and
// checks what the replica and the replicator make of it. It gives the
// number of full copies the replicator staged.
func plLose(t *testing.T, tc plCase, cfg config, s *plState, dir string, kind int, rng *rand.Rand) (copies int, err error) {
	t.Helper()
	name := filepath.Join(dir, "p.db")
	stage := capture.StageDir(name)
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	for file, b := range s.db.Crash(kind, true, rng) {
		if err := os.WriteFile(filepath.Join(dir, file), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for file, b := range s.stage.Crash(kind, true, rng) {
		if err := os.WriteFile(filepath.Join(stage, file), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if files := s.fresh.Crash(kind, true, rng); len(files) > 0 {
		fresh := capture.NewDir(name)
		if err := os.MkdirAll(fresh, 0o700); err != nil {
			t.Fatal(err)
		}
		for file, b := range files {
			if err := os.WriteFile(filepath.Join(fresh, file), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The store has what it answered for. An upload or a delete under way
	// arrived or did not.
	arrived := func() bool { return kind == powerloss.All || kind != powerloss.None && rng.IntN(2) == 0 }
	var objs []*plObject
	for _, key := range slices.Sorted(maps.Keys(s.store)) {
		if s.leaving[key] == 0 || !arrived() {
			objs = append(objs, s.store[key])
		}
	}
	going := slices.SortedFunc(maps.Keys(s.going), func(a, b *plObject) int { return strings.Compare(a.key, b.key) })
	for _, o := range going {
		// The head is written over: a write of it under way arrived or
		// did not. Every other key is written once.
		if (s.store[o.key] == nil || o.key == "head") && arrived() {
			objs = append(objs, o)
		}
	}
	u, err := url.Parse(cfg.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path += "/" + filepath.Base(dir)
	cfg.URL = u.String()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objs {
		if _, err := c.PutObject(ctx, path+"/"+o.key, bytes.NewReader(o.body), int64(len(o.body)), s3.PutOptions{Metadata: o.meta}); err != nil {
			t.Fatal(err)
		}
	}
	// The folder of the state file of the head, with the state file of
	// the replica at its new URL.
	head := headState(name)
	var headErr error
	files := s.head.Crash(kind, true, rng)
	for _, file := range slices.Sorted(maps.Keys(files)) {
		at, b := filepath.Join(filepath.Dir(head), file), files[file]
		if at == head {
			headErr = plHeadFile(t, at, b, cfg.URL)
		} else if err := os.WriteFile(at, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// POWERLOSS_KEEP names a directory that gets the files of the power
	// loss that fails, as they were before they were opened.
	if keep := os.Getenv("POWERLOSS_KEEP"); keep != "" {
		os.RemoveAll(keep)
		if err := os.CopyFS(keep, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
	}
	if headErr != nil {
		return 0, headErr
	}

	// The machine is gone: the replica alone restores a database at a
	// commit, with every commit a Sync returned after.
	gone := filepath.Join(dir, "gone.db")
	if _, err := restoreOut(ctx, gone, cfg, restoreAt{}); err == nil {
		last, err := plCheck(gone)
		if err != nil {
			return 0, fmt.Errorf("the replica alone: %w", err)
		}
		if last < s.synced {
			return 0, fmt.Errorf("the replica alone restores transaction %d, and a Sync returned after the commit of %d", last, s.synced)
		}
	} else if !errors.Is(err, ErrNoReplica) || s.synced >= 0 {
		return 0, fmt.Errorf("the replica alone: %w", err)
	}

	// The machine comes back: the replicator goes on from what is there,
	// the program writes, and the replica restores the database.
	var mu sync.Mutex
	var errs []error
	cfg.OnError = func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	cfg.DSN = tc.pragmas
	if tc.fill {
		cfg = cfg.with(RestoreIfEmpty())
	}
	// With synchronous=NORMAL the database can lose commits the staged
	// files hold: it is the truth then, and follows the replica as a full
	// copy after its end.
	r, err := New(ctx, name, cfg)
	if err != nil {
		return 0, fmt.Errorf("Start: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			r.Close()
		}
	}()
	// A mark of a fill, written by this start or left by one the power
	// loss stopped, is done with once Start returned.
	if _, ok, err := capture.ReadFill(name); ok || err != nil {
		return 0, fmt.Errorf("the mark of a fill after Start: %v %v", ok, err)
	}
	last, err := plCheck(name)
	if err != nil {
		return 0, err
	}
	if tc.durable && last < s.acked {
		return 0, fmt.Errorf("the database is at transaction %d, and the commit of %d returned", last, s.acked)
	}
	if err := plCommit(r.db, last+1); err != nil {
		return 0, err
	}
	if err := r.Sync(ctx); err != nil {
		return 0, fmt.Errorf("Sync: %w", err)
	}
	copies = r.c.FullCopies()
	closed = true
	if err := r.Close(); err != nil {
		return 0, fmt.Errorf("Close: %w", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, err := range errs {
		if !errors.Is(err, capture.ErrFullCopy) {
			return 0, fmt.Errorf("the replicator reported: %w", err)
		}
	}
	// A start that filled the database and did not return leaves it filled,
	// with nothing that proves it is the end of the replica: a full copy.
	if tc.durable && copies != 0 && (!tc.fill || s.started) {
		return 0, fmt.Errorf("%d full copies: %v", copies, errs)
	}
	back := filepath.Join(dir, "back.db")
	if _, err := restoreOut(ctx, back, cfg, restoreAt{}); err != nil {
		return 0, fmt.Errorf("Restore: %w", err)
	}
	got, err := plCheck(back)
	if err != nil {
		return 0, fmt.Errorf("the database restored: %w", err)
	}
	if got != last+1 {
		return 0, fmt.Errorf("the replica restores transaction %d, the database is at %d", got, last+1)
	}
	return copies, nil
}

// plHeadFile writes b as the state file of the head at path, and then the
// state it holds for the replica at url: a power loss gets a replica of
// its own, at a path of its own. The state file must read whole: SaveState
// syncs it before it gives it its name.
func plHeadFile(t *testing.T, path string, b []byte, url string) error {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	st, ok, err := headcas.LoadState(path)
	if err != nil {
		return fmt.Errorf("the state file of the head, %d bytes: %w", len(b), err)
	} else if !ok {
		t.Fatal("the state file of the head is not there")
	}
	if st.URL != "" {
		st.URL = url
	}
	if st.Creating != nil {
		st.Creating.URL = url
	}
	if err := headcas.SaveState(path, st); err != nil {
		t.Fatal(err)
	}
	return nil
}

// A power loss with synchronous=NORMAL once staging stopped at the limit:
// the database can lose commits the replica holds, the WAL not synced
// since. The database is the truth: Start puts it after the end of the
// replica as a full copy, as it does without the stop (the loss is the one
// synchronous=NORMAL allows). With nothing lost, Start goes on with a full
// copy, and the replica holds every commit.
func TestPowerLossStagingStopped(t *testing.T) {
	for _, lost := range []bool{true, false} {
		t.Run(map[bool]string{true: "lost", false: "kept"}[lost], func(t *testing.T) {
			cfg, cnt := countingStore(t, testConfig(t))
			cfg.StagingLimit = 1
			cfg.manual = true // only Sync and Close upload
			cfg.DSN = "_pragma=synchronous(NORMAL)"
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(dir, "x.db")
			outside(t, name, "CREATE TABLE t(x)")
			disk, err := powerloss.Start(dir)
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			seq := 0
			vfs.SetTrace(func(c vfs.Change) {
				if filepath.Dir(c.Path) != dir {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if err := disk.Apply(seq, c); err != nil {
					t.Error(err)
				}
				seq++
			})
			t.Cleanup(func() { vfs.SetTrace(nil) })
			ctx := context.Background()
			r, err := startReplica(ctx, name, cfg)
			if err != nil {
				t.Fatal(err)
			}
			run(t, r.db, "INSERT INTO t VALUES (1)")
			syncNow(t, r)
			run(t, r.db, "INSERT INTO t VALUES (2)")
			if err := r.c.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.c.Sync(ctx); !errors.Is(err, capture.ErrStagingFull) {
				t.Fatalf("staging past the limit: %v, want ErrStagingFull", err)
			}
			before := head(t, cfg)

			// The power loss: what the files of the database hold, and the
			// staging folder, all of it synced. The process ends after it,
			// and nothing of it reaches the store.
			vfs.SetTrace(nil)
			kind := powerloss.All
			if lost {
				kind = powerloss.None
			}
			mu.Lock()
			files := disk.Crash(kind, false, rand.New(rand.NewPCG(1, 2)))
			mu.Unlock()
			kept := filepath.Join(t.TempDir(), "replica")
			if err := os.CopyFS(kept, os.DirFS(name+"-replica")); err != nil {
				t.Fatal(err)
			}
			cnt.down.Store(1)
			r.Close()
			capture.LetKeptGo()
			cnt.down.Store(0)
			if err := os.RemoveAll(name + "-replica"); err != nil {
				t.Fatal(err)
			}
			if err := os.CopyFS(name+"-replica", os.DirFS(kept)); err != nil {
				t.Fatal(err)
			}
			// In place: the database file stays the file the mark of the
			// full copy was written for.
			for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
				b, ok := files[filepath.Base(name+suffix)]
				if suffix == "-shm" || !ok {
					if suffix == "" {
						t.Fatal("no database file")
					}
					if err := os.Remove(name + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
						t.Fatal(err)
					}
					continue
				}
				if err := os.WriteFile(name+suffix, b, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			r, err = startReplica(ctx, name, cfg)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer r.Close()
			if lost {
				// The database lost commits the replica holds: it is the
				// truth, and follows the replica as a full copy after the
				// end.
				if r.c.FullCopies() != 1 {
					t.Fatalf("%d full copies, want 1", r.c.FullCopies())
				}
				syncNow(t, r)
				if after := head(t, cfg); after.End.TXID != before.End.TXID+1 {
					t.Fatalf("the head went from TXID %d to %d, want the full copy right after", before.End.TXID, after.End.TXID)
				}
				sameAs(t, cfg, name)
				return
			}
			run(t, r.db, "INSERT INTO t VALUES (3)")
			syncNow(t, r)
			out, _ := rebuild(t, cfg)
			if got, want := dump(t, out), "CREATE TABLE t(x)\nt 31,32,33\n"; got != want {
				t.Fatalf("the replica holds\n%s\nwant\n%s", got, want)
			}
			sameAs(t, cfg, name)
		})
	}
}
