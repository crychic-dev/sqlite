// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/restore"
)

// A Removal is what RemoveLocal did.
type Removal struct {
	// MovedTo is the folder the files were moved into, "" when they were
	// removed or there were none. When the database was removed and the
	// replica folder held files the driver does not write, MovedTo holds
	// them, and Why says so.
	MovedTo string
	// Why says why the files were moved and not removed: the database is
	// not the latest state of the replica, this machine staged writes the
	// replica does not hold, a staged file is damaged or of another
	// replica, or the replica could not be read. Nil when they were
	// removed.
	Why error
	// End is where the replica ends, zero when it could not be read.
	End Point
	// Unsent are the TXIDs of the staged writes of this machine after the
	// end of the replica, which the replica does not hold, 0 and 0 when
	// there are none.
	UnsentFrom, UnsentTo uint64
	// Fork, when the files were moved and this machine wrote the replica,
	// is where its history leaves the replica: the writes after it are
	// only in the files moved (docs/replication.md, "Bringing writes
	// back").
	Fork *ForkPoint
}

// RemoveLocal removes the database name from this machine, with its WAL,
// shared memory and staging folder, so that it can start from the
// replica again. Stop every process that has the database open first:
// RemoveLocal fails while one does, or while one replicates it, and keeps
// both out until it returns.
//
// It restores the latest state of the replica with every check
// RestoreFile makes, and removes the files only when the restored database
// is the local one, page for page, and every staged file, read whole,
// checks, is of the replica and is not after its end. It never uploads or
// stages anything. Otherwise (the database went apart, its last commits
// are only staged, a staged file is damaged or of another replica, the
// replica cannot be restored, or the store cannot be reached), it moves the files
// into a new folder beside the database instead, and says where and why,
// with the fork point when this machine wrote the replica: nothing is
// ever lost. Before it removes or moves anything, it writes the name of
// that folder in name.removing: from then on until it ends, no connection
// of the driver opens the database, in any process (sqlite.Open fails,
// naming RemoveLocal). A connection that opened it a moment before waits
// for its lock, and fails once it gets it: the note is there, or the path
// no longer names the file it opened. Nothing it writes commits. A
// removal or a move that stopped half way, such as when the process was
// killed, goes on into the same folder the next time RemoveLocal runs.
//
// The staging folder goes with the database, and with it what this
// machine knew of the replica: to start here again, run Restore with
// TakeOver, or Start with RestoreIfEmpty.
//
// opts may hold DriverOptions, for the check of the restore. At and AtTXID
// are refused: the latest state is the one compared.
func RemoveLocal(ctx context.Context, name string, store Store, opts ...RestoreOption) (Removal, error) {
	if err := store.check(); err != nil {
		return Removal{}, err
	}
	o, err := restoreOpts(opts)
	if err != nil {
		return Removal{}, err
	}
	if o.n > 0 {
		return Removal{}, errors.New("replica: RemoveLocal compares the latest state: At and AtTXID are refused")
	}
	if o.takeOver {
		return Removal{}, errors.New("replica: RemoveLocal never takes the replica over: TakeOver is for Restore")
	}
	if name, err = resolvedName(name); err != nil {
		return Removal{}, err
	}
	if _, moving, err := readIntent(name); err != nil {
		return Removal{}, err
	} else if !moving && len(localFiles(name)) == 0 {
		return Removal{}, nil
	}
	if intentHook != nil {
		intentHook()
	}
	// No process replicates the database or opens it until the end.
	lk, err := capture.TryLockStaging(name)
	if errors.Is(err, capture.ErrStagedElsewhere) {
		return Removal{}, fmt.Errorf("replica: a process replicates %s: stop it before RemoveLocal", name)
	} else if err != nil {
		return Removal{}, err
	}
	// The note is read under the lock: another RemoveLocal may have ended
	// the move since the look above, and a program made a new database at
	// the path. That one is judged, never moved by the note of the move
	// before.
	dir, moving, err := readIntent(name)
	if err != nil {
		lk.Unlock()
		return Removal{}, err
	}
	if !moving && !hasLocal(name) {
		lk.Unlock()
		return Removal{}, nil
	}
	var db *csqlite.Conn
	if _, err := os.Lstat(name); err == nil {
		// The note of a move that stopped keeps every other open out.
		allow, done := replhook.AllowOpen(name)
		if allowHook != nil {
			allowHook()
		}
		db, err = lockDB(name, allow)
		done()
		if err != nil {
			lk.Unlock()
			return Removal{}, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		lk.Unlock()
		return Removal{}, err
	} else if noDBHook != nil {
		noDBHook()
	}
	if moving {
		return Removal{MovedTo: dir, Why: errors.New("replica: a RemoveLocal that stopped half way moved the files aside")}, moveAside(name, dir, db, lk)
	}
	rm, judged, err := compareLocal(ctx, name, store, db, o)
	if err != nil {
		if db != nil {
			db.Close()
		}
		lk.Unlock()
		return Removal{}, err
	}
	// From the note on, no connection of the driver opens the database, in
	// any process (replhook.OpenGuard): nothing writes to it between the
	// check and the removal, also once db is closed where an open file
	// cannot be removed, and files a removal or a move left half way are
	// never opened as a database of their own.
	dir, err = writeNewIntent(name)
	if err != nil {
		if db != nil {
			db.Close()
		}
		lk.Unlock()
		return Removal{}, err
	}
	if db == nil {
		// No lock kept a program from making the database since the look
		// above: one that opened it before the note may have, and wrote.
		// From the note on no other open comes, so a look now settles it.
		if _, err := os.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
			if err == nil {
				err = fmt.Errorf("replica: %s was made while RemoveLocal ran: stop every process that opens it before RemoveLocal", name)
			}
			// The note goes under the lock: a RemoveLocal that takes the lock
			// next must not go on from it.
			err = errors.Join(err, dropIntent(name, dir))
			lk.Unlock()
			return Removal{}, err
		}
	}
	if rm.Why == nil {
		if removeChecked != nil {
			removeChecked()
		}
		left, err := removeFiles(name, dir, db, lk, judged)
		if left {
			rm.MovedTo = dir
			rm.Why = fmt.Errorf("replica: %s was removed, and the files of %s-replica the driver does not write were moved aside", name, name)
		}
		return rm, err
	}
	// Staged files with no database, or a database the replica does not
	// hold: kept.
	rm.MovedTo = dir
	return rm, moveAside(name, dir, db, lk)
}

// compareLocal restores the latest state of the replica and compares it
// with the database db holds locked, and with the staged files, each read
// whole (design 6.3, the RemoveLocal table): the Removal says why the
// files stay, nil when they go. It fails, touching nothing, when the
// staging folder or new/ cannot be read. It never writes to the store.
func compareLocal(ctx context.Context, name string, store Store, db *csqlite.Conn, o restoreOptions) (rm Removal, judged []string, err error) {
	entries, err := capture.StagedEntries(name)
	if err != nil {
		return Removal{}, nil, fmt.Errorf("replica: reading the staging folder of %s: %w", name, err)
	}
	made, err := newFiles(name)
	if err != nil {
		return Removal{}, nil, fmt.Errorf("replica: reading the folder of the first file of a new replica of %s: %w", name, err)
	}
	if db == nil {
		return Removal{Why: fmt.Errorf("replica: %s has staged files and no database", name)}, nil, nil
	}
	client, path, err := store.open()
	if err != nil {
		return Removal{Why: err}, nil, nil
	}
	named := storeNamedSum(client, path)
	local := restore.Local{DB: db, New: made, Named: func(ctx context.Context, m history.Meta, txids []uint64) ([]restore.Named, error) {
		return namedSums(ctx, m, named, txids)
	}}
	for _, e := range entries {
		local.Staged = append(local.Staged, restore.Staged{Name: e.Name, Header: e.File.Header, SHA256: e.SHA256, Err: e.Err})
		judged = append(judged, e.Name)
	}
	if st, ok, err := headcas.LoadState(headState(name)); err != nil {
		return Removal{Why: err}, nil, nil
	} else if ok {
		local.State = &st
	}
	if err := beginRead(db); err != nil {
		return Removal{Why: err}, nil, nil
	}
	defer db.Exec("ROLLBACK")
	local.PageSize = uint32(db.PageSize())
	c, err := restore.CheckLocal(ctx, restore.Config{Store: client, Path: path, Beside: name, Schema: o.schema}, local)
	if err != nil {
		return Removal{Why: fmt.Errorf("replica: reading the replica: %w", restoreErr(err))}, nil, nil
	}
	rm = Removal{End: point(c.End), UnsentFrom: c.Unsent.From, UnsentTo: c.Unsent.To}
	if c.Fork != nil {
		f := forkPoint(*c.Fork)
		rm.Fork = &f
	}
	switch {
	case c.Remove:
		rm.Fork = nil
	case c.RestoreErr != nil:
		rm.Why = fmt.Errorf("replica: the replica could not be restored to compare it: %w", restoreErr(c.RestoreErr))
	case !c.Same:
		rm.Why = fmt.Errorf("replica: %s is not the latest state of the replica, at TXID %d", name, c.End.TXID)
	case c.Unsent.To > 0:
		rm.Why = fmt.Errorf("replica: this machine staged TXIDs %d to %d, which the replica does not hold", c.Unsent.From, c.Unsent.To)
	case len(c.Foreign) > 0:
		rm.Why = fmt.Errorf("replica: the staging folder holds files of another replica: %s", strings.Join(c.Foreign, ", "))
	case len(c.New) > 0:
		rm.Why = fmt.Errorf("replica: a start of a new replica left its first file, which no head may name: %s", strings.Join(c.New, ", "))
	case len(c.Unproven) > 0:
		rm.Why = fmt.Errorf("replica: staged files are not shown to be what the replica holds: %s", strings.Join(c.Unproven, ", "))
	default:
		rm.Why = fmt.Errorf("replica: staged files do not read: %s", strings.Join(c.Unreadable, ", "))
	}
	return rm, judged, nil
}

// resolvedName is the name SQLite gives the file it opens at name (its
// xFullPathname): the files RemoveLocal removes are those SQLite uses, and
// the name it lets itself open with (replhook.AllowOpen) is the one the
// open of the database is checked with (replhook.OpenGuard). On unix that
// follows each symbolic link as it comes, so that ".." after a link is
// taken from the folder the link points to. Windows follows none.
func resolvedName(name string) (string, error) {
	p, rc := vfs.FullPathname(name)
	if rc != vfs.OK && rc != vfs.OKSymlink {
		return "", fmt.Errorf("replica: %s: SQLite cannot name the file (result code %d)", name, rc)
	}
	return p, nil
}

// localFiles are the files of the database name that are there.
func localFiles(name string) []string {
	var there []string
	for _, f := range []string{name, name + "-wal", name + "-shm", name + "-journal", name + "-replica"} {
		if _, err := os.Lstat(f); err == nil {
			there = append(there, f)
		}
	}
	return there
}

// hasLocal says files of the database name are there, but for a staging
// folder that holds only the locks RemoveLocal itself takes.
func hasLocal(name string) bool {
	for _, f := range localFiles(name) {
		if f != name+"-replica" || !onlyLocks(f) {
			return true
		}
	}
	return false
}

// lockDB opens the database name and holds its exclusive lock until the
// connection closes, so that no connection of any process reads or writes
// it meanwhile. It fails while a connection has the database open: in WAL
// mode an idle connection holds a shared lock. allow, of AllowOpen, lets
// this connection alone open it while the note of RemoveLocal is there.
func lockDB(name string, allow any) (*csqlite.Conn, error) {
	c, err := csqlite.OpenAllowed(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "", allow)
	if err != nil {
		return nil, err
	}
	if err := c.Exec("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE; COMMIT"); err != nil {
		c.Close()
		return nil, fmt.Errorf("replica: %s is open in a process: stop every process that has it open before RemoveLocal (%w)", name, err)
	}
	return c, nil
}

// beginRead opens a read transaction on conn.
func beginRead(conn *csqlite.Conn) error {
	if err := conn.Exec("BEGIN"); err != nil {
		return err
	}
	if err := conn.Exec("SELECT 1 FROM sqlite_schema LIMIT 1"); err != nil {
		conn.Exec("ROLLBACK")
		return err
	}
	return nil
}

// The files of the replica folder the driver writes, which removeFiles
// deletes with the database: the state of the head and of the staging,
// their temporary files, the locks and marks, and the work folders of
// snapshots and merges. aside/ is not among them: it holds files the
// replica may not hold.
var (
	driverFiles   = []string{"head.json", "head.json.tmp", "state", "state.tmp", "lock", "start", "ready", "fill", "fill.tmp"}
	driverFolders = []string{"snapshot", "merge", "merged"}
)

// removeFiles removes the files of the database name, which db holds
// locked, and lk, the lock of its staging, let go at the end, then dir,
// the empty folder writeIntent made, and the note. Its WAL goes into the
// database first, so that the database file alone is the database: a
// removal that stops half way leaves no commit in a WAL alone, and the
// next RemoveLocal moves what is left into dir.
//
// Of the replica folder it deletes only what the driver writes, and of the
// staging folder the files judged (the names compareLocal read) and the
// temporary files of a write that did not finish. Anything else is moved
// into dir with the folder that holds it, and left says so.
func removeFiles(name, dir string, db *csqlite.Conn, lk *capture.StagingLock, judged []string) (left bool, err error) {
	unlocked := false
	defer func() {
		if !unlocked {
			lk.Unlock()
		}
	}()
	if _, _, err := db.Checkpoint(csqlite.CheckpointTruncate); err != nil {
		db.Close()
		return false, err
	}
	if runtime.GOOS == "windows" {
		// An open file cannot be removed there.
		db.Close()
	}
	for _, f := range []string{name, name + "-wal", name + "-shm", name + "-journal"} {
		if err := os.Remove(f); err != nil && !errors.Is(err, fs.ErrNotExist) {
			db.Close()
			return false, err
		}
	}
	db.Close()
	// The lock of the staging is in the replica folder: on unix it goes on
	// as its file goes. Windows removes no file open.
	if runtime.GOOS == "windows" {
		lk.Unlock()
		unlocked = true
	}
	top := name + "-replica"
	stage, made := capture.StageDir(name), capture.NewDir(name)
	var files []string
	for _, f := range judged {
		files = append(files, filepath.Join(stage, f))
	}
	for _, d := range []string{stage, made} {
		if list, err := os.ReadDir(d); err == nil {
			for _, e := range list {
				if strings.HasSuffix(e.Name(), ".tmp") && e.Type().IsRegular() {
					files = append(files, filepath.Join(d, e.Name()))
				}
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	}
	for _, f := range driverFiles {
		files = append(files, filepath.Join(top, f))
	}
	for _, f := range files {
		if err := os.Remove(f); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	}
	for _, f := range driverFolders {
		if err := os.RemoveAll(filepath.Join(top, f)); err != nil {
			return false, err
		}
	}
	for _, d := range []string{stage, made, top} {
		if err := removeEmpty(d); err != nil {
			return false, err
		}
	}
	if _, err := os.Lstat(top); err == nil {
		// What is left is not the driver's: it goes aside, never deleted.
		left = true
		if err := moveFile(top, filepath.Join(dir, filepath.Base(top))); err != nil {
			return true, fmt.Errorf("replica: moving %s aside into %s: %w (RemoveLocal again goes on)", top, dir, err)
		}
		if err := capture.SyncDir(dir); err != nil {
			return true, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	} else if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	if err := capture.SyncDir(filepath.Dir(name)); err != nil {
		return left, err
	}
	return left, os.Remove(intentName(name))
}

// removeEmpty removes the folder dir when it is there and holds nothing.
// newFiles are the files in new/ of the database name (capture.NewDir)
// but the temporary files of a write that did not finish, by name.
func newFiles(name string) ([]string, error) {
	list, err := os.ReadDir(capture.NewDir(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range list {
		if !(strings.HasSuffix(e.Name(), ".tmp") && e.Type().IsRegular()) {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

func removeEmpty(dir string) error {
	list, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if len(list) > 0 {
		return nil
	}
	return os.Remove(dir)
}

// Set by tests: removeChecked runs once RemoveLocal found the replica
// holds the database, before it removes it, and movingHook as it moved
// each file aside, which its error fails.
var (
	removeChecked func()
	movingHook    func(string) error
	// noDBHook runs once RemoveLocal found no database file.
	noDBHook func()
	// intentHook runs before RemoveLocal takes the lock of the staging,
	// and allowHook once it let itself open the database, before it opens
	// it.
	intentHook, allowHook func()
)

// removeNow is the clock the folder of a removal is named after. Tests
// pin it.
var removeNow = time.Now

// intentName is the file that holds the folder a move aside of the
// database name goes into, until the move ended.
func intentName(name string) string { return replhook.RemovingFile(name) }

// readIntent reads the folder of a move aside of the database name that
// did not end, if any.
func readIntent(name string) (dir string, ok bool, err error) {
	b, err := os.ReadFile(intentName(name))
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	} else if err != nil {
		return "", false, err
	}
	base := strings.TrimSpace(string(b))
	if base == "" || strings.ContainsAny(base, `/\`) {
		return "", false, fmt.Errorf("replica: %s is damaged: it names no folder beside %s", intentName(name), name)
	}
	return filepath.Join(filepath.Dir(name), base), true, nil
}

// writeNewIntent names the folder of a new removal of the database name
// after removeNow, and writes it as the one its move aside goes into
// (writeIntent). Two removals within one tick of the clock, as on windows,
// get the same time: a name taken gets a number after it, as a move aside
// of the capturer does. RemoveLocal holds the lock of the staging, so no
// other removal takes a name meanwhile, and no note was there before.
func writeNewIntent(name string) (string, error) {
	base := fmt.Sprintf("%s.removed-%s", name, removeNow().UTC().Format("20060102T150405.000000000Z"))
	for i := 0; ; i++ {
		dir := base
		if i > 0 {
			dir = fmt.Sprintf("%s-%d", base, i)
		}
		_, err := os.Lstat(dir)
		switch {
		case err == nil:
			err = fs.ErrExist
		case errors.Is(err, fs.ErrNotExist):
			err = writeIntent(name, dir)
		}
		if err == nil {
			return dir, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
		if i == 1000 {
			// The note may name a folder of another removal: it goes, and
			// the folders stay.
			if rerr := os.Remove(intentName(name)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				return "", errors.Join(err, rerr)
			}
			return "", errors.Join(err, capture.SyncDir(filepath.Dir(name)))
		}
	}
}

// writeIntent writes the folder dir, beside the database name, as the one
// its move aside goes into, durably, and makes the folder.
func writeIntent(name, dir string) error {
	tmp := intentName(name) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(filepath.Base(dir) + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, intentName(name))
	}
	if err == nil {
		err = os.Mkdir(dir, 0o755)
	}
	if err == nil {
		err = capture.SyncDir(filepath.Dir(name))
	}
	return err
}

// moveAside moves the files of the database name into dir, which
// writeIntent named, and removes the intent once all are there. db, when
// not nil, holds the database locked, and lk the lock of its staging: both
// go. When a move fails, the next RemoveLocal goes on from there.
func moveAside(name, dir string, db *csqlite.Conn, lk *capture.StagingLock) error {
	unlocked := false
	defer func() {
		if !unlocked {
			lk.Unlock()
		}
	}()
	// A RemoveLocal stopped between its note and the folder left no folder:
	// a rename into it would fail as if the file were gone. The folder is
	// on disk before anything moves into it (design 6.7).
	err := os.MkdirAll(dir, 0o755)
	if err == nil {
		err = capture.SyncDir(filepath.Dir(name))
	}
	if err != nil {
		if db != nil {
			db.Close()
		}
		return err
	}
	if db != nil {
		// Every commit goes into the database file before anything moves:
		// a move that stops half way leaves no commit in a WAL alone, apart
		// from its database.
		if _, _, err := db.Checkpoint(csqlite.CheckpointTruncate); err != nil {
			db.Close()
			return err
		}
	}
	if db != nil && runtime.GOOS == "windows" {
		// An open file cannot be moved there.
		db.Close()
		db = nil
	}
	for _, f := range []string{name, name + "-wal", name + "-shm", name + "-journal", name + "-replica"} {
		if f == name+"-replica" {
			if db != nil {
				db.Close()
				db = nil
			}
			if runtime.GOOS == "windows" {
				// Windows moves no folder with a file open in it.
				lk.Unlock()
				unlocked = true
			}
		}
		if err := moveFile(f, filepath.Join(dir, filepath.Base(f))); err != nil {
			if db != nil {
				db.Close()
			}
			return fmt.Errorf("replica: moving %s aside into %s: %w (RemoveLocal again goes on)", f, dir, err)
		}
	}
	if db != nil {
		db.Close()
	}
	// The names the files took in dir, then the names they left, are on
	// disk before the note goes.
	if err := capture.SyncDir(dir); err != nil {
		return err
	}
	if err := capture.SyncDir(filepath.Dir(name)); err != nil {
		return err
	}
	return os.Remove(intentName(name))
}

// moveFile moves the file or folder from to to, which it never writes
// over, and does nothing when there is no from: a move that stopped moved
// it already, or there never was one. A staging folder already moved leaves
// at from only what this RemoveLocal made there, its locks: those go.
func moveFile(from, to string) error {
	if movingHook != nil {
		if err := movingHook(from); err != nil {
			return err
		}
	}
	if _, err := os.Lstat(from); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := os.Lstat(to); err == nil {
		if strings.HasSuffix(from, "-replica") && onlyLocks(from) {
			return os.RemoveAll(from)
		}
		return fmt.Errorf("%s is there already", to)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(from, to)
}

// onlyLocks says the staging folder dir holds the lock files and nothing
// else.
func onlyLocks(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if n := e.Name(); n != "lock" && n != "start" {
			return false
		}
	}
	return true
}

// dropIntent takes back the note of writeIntent and the empty folder dir it
// made, durably: nothing was moved.
func dropIntent(name, dir string) error {
	if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Remove(intentName(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return capture.SyncDir(filepath.Dir(name))
}
