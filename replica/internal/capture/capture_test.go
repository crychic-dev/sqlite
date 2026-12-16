// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// testOptions take no step in the background: the tests call Sync.
func testOptions(t *testing.T) Options {
	return Options{Interval: time.Hour, OnError: func(err error) { t.Logf("capture: %v", err) }}
}

func open(t *testing.T, name string, opt Options) *Capturer {
	t.Helper()
	c, err := Open(context.Background(), name, opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// runOutside runs queries on the database name in WAL mode from outside the
// driver, as a program run before or another process would: a write of
// this process through the driver would keep Open from attaching it.
func runOutside(t *testing.T, name string, queries ...string) {
	t.Helper()
	defer asOutsideProgram(t, name)()
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, q := range append([]string{"PRAGMA journal_mode=WAL"}, queries...) {
		if err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func openApp(t testing.TB, name string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func run(t testing.TB, db *sql.DB, queries ...string) {
	t.Helper()
	for _, q := range queries {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func step(t *testing.T, c *Capturer) {
	t.Helper()
	if err := c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// rebuild applies the staged files of dir, in order, to a new file, checking
// every state on the way, and returns the file's name and the last TXID. A
// full file starts the database over.
func rebuild(t *testing.T, dir string) (string, uint64) {
	t.Helper()
	files, err := stagedFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "rebuilt.db")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var txid uint64
	var state lsr.State
	for i, sf := range files {
		name := filepath.Base(sf.Name)
		r, err := os.Open(sf.Name)
		if err != nil {
			t.Fatal(err)
		}
		dec, err := lsr.NewDecoder(r)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		h := dec.Header()
		switch {
		case h.MinTXID != h.MaxTXID:
			t.Fatalf("%s holds TXIDs %d to %d", name, h.MinTXID, h.MaxTXID)
		case i > 0 && h.MinTXID != txid+1:
			t.Fatalf("%s after TXID %d", name, txid)
		case i == 0 && !h.Full:
			t.Fatalf("%s: the first staged file is not full", name)
		case i > 0 && h.Pre != state:
			t.Fatalf("%s: applies to %v, the database is %v", name, h.Pre, state)
		}
		if h.Full {
			if err := f.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}
		for {
			p, err := dec.Next()
			if errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if _, err := f.WriteAt(p.Data, int64(p.Pgno-1)*int64(h.PageSize)); err != nil {
				t.Fatal(err)
			}
		}
		s, err := dec.Summary()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		r.Close()
		if err := f.Truncate(int64(h.Pages) * int64(h.PageSize)); err != nil {
			t.Fatal(err)
		}
		state = fileState(t, f, h.PageSize)
		if s.Post != state {
			t.Fatalf("%s: state after %v, the database's is %v", name, s.Post, state)
		}
		txid = h.MaxTXID
	}
	return out, txid
}

func fileState(t *testing.T, f *os.File, pageSize uint32) lsr.State {
	t.Helper()
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	lock := lsr.LockPage(pageSize)
	page := make([]byte, pageSize)
	var sum lsr.Hash
	n := uint32(st.Size() / int64(pageSize))
	for p := uint32(1); p <= n; p++ {
		if p == lock {
			continue
		}
		if _, err := f.ReadAt(page, int64(p-1)*int64(pageSize)); err != nil {
			t.Fatal(err)
		}
		sum = sum.Add(lsr.PageHash(p, page))
	}
	return lsr.State{Sum: sum, Pages: n, PageSize: pageSize}
}

// pages are the pages of the database name as a read transaction sees it,
// nil for the lock page.
func pages(t *testing.T, name string) [][]byte {
	t.Helper()
	c, err := csqlite.Open(name, csqlite.OpenReadOnly|csqlite.OpenURI, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Exec("BEGIN; SELECT 1 FROM sqlite_schema LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	defer c.Exec("ROLLBACK")
	n, err := c.PageCount()
	if err != nil {
		t.Fatal(err)
	}
	ps, err := pragma(c, "page_size")
	if err != nil {
		t.Fatal(err)
	}
	size := map[string]int{"4096": 4096, "1024": 1024, "65536": 65536}[ps]
	lock := lsr.LockPage(uint32(size))
	out := make([][]byte, n)
	for p := uint32(1); p <= n; p++ {
		if p == lock {
			continue
		}
		out[p-1] = make([]byte, size)
		if err := c.ReadPage(p, out[p-1]); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// sameAs checks that the database rebuilt from the staging folder of c is
// the database name.
func sameAs(t *testing.T, c *Capturer, name string) {
	t.Helper()
	out, txid := rebuild(t, c.Dir())
	if txid != c.TXID() {
		t.Fatalf("rebuilt to TXID %d, staged %d", txid, c.TXID())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	want := pages(t, name)
	if len(got) != len(want)*len(want[0]) {
		t.Fatalf("rebuilt %d bytes, the database has %d pages", len(got), len(want))
	}
	for i, p := range want {
		if p != nil && !bytes.Equal(got[i*len(p):(i+1)*len(p)], p) {
			t.Fatalf("page %d differs", i+1)
		}
	}
}

func TestScanFrames(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	db := openApp(t, name)
	run(t, db, "PRAGMA journal_mode=WAL", "PRAGMA wal_autocheckpoint=0", "CREATE TABLE t(x)")
	for range 30 {
		run(t, db, "INSERT INTO t VALUES (randomblob(2000))")
	}
	c, err := csqlite.Open(name, csqlite.OpenReadOnly|csqlite.OpenURI, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Exec("BEGIN; SELECT 1 FROM sqlite_schema LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	h, err := c.WALHeader()
	if err != nil {
		t.Fatal(err)
	}
	c.Exec("ROLLBACK")
	wal, err := os.ReadFile(name + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	wh, err := readWALHeader(bytes.NewReader(wal))
	if err != nil || wh.salt != h.Salt {
		t.Fatalf("WAL header %+v %v", wh, err)
	}
	var commits uint32
	end, err := scanFrames(bytes.NewReader(wal), wh, 0, h.MaxFrame, wh.cksum, func(f *frame) error {
		if f.commit != 0 {
			commits++
		}
		return nil
	})
	if err != nil || end != h.Checksum || commits != 31 {
		t.Fatalf("scan: %v, checksum %x, header %x, %d commits", err, end, h.Checksum, commits)
	}
	// From the middle, carrying on from the frame before.
	mid, _ := scanFrames(bytes.NewReader(wal), wh, 0, 7, wh.cksum, func(*frame) error { return nil })
	if end2, err := scanFrames(bytes.NewReader(wal), wh, 7, h.MaxFrame, mid, func(*frame) error { return nil }); err != nil || end2 != end {
		t.Fatalf("from frame 7: %v", err)
	}
	// One byte changed in a page is found.
	bad := bytes.Clone(wal)
	bad[frameOffset(5, wh.pageSize)+frameHeaderSize+100] ^= 1
	if _, err := scanFrames(bytes.NewReader(bad), wh, 0, h.MaxFrame, wh.cksum, func(*frame) error { return nil }); !errors.Is(err, errFrame) {
		t.Fatalf("a changed page: %v", err)
	}
	if _, err := readWALHeader(bytes.NewReader(wal[:10])); !errors.Is(err, errNoWAL) {
		t.Fatalf("a short WAL: %v", err)
	}
}

func TestCapture(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	if c.TXID() != 1 {
		t.Fatalf("TXID %d after open", c.TXID())
	}
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	sameAs(t, c, name)
	for i := range 50 {
		run(t, db, "INSERT INTO t VALUES (randomblob(1000 + 37 * "+strconv.Itoa(i)+"))")
	}
	step(t, c)
	sameAs(t, c, name)
	// Nothing new: no file.
	before := c.TXID()
	step(t, c)
	if c.TXID() != before {
		t.Fatalf("TXID %d after a step with nothing new, was %d", c.TXID(), before)
	}
	// The database gets shorter.
	run(t, db, "DELETE FROM t WHERE rowid % 3 != 0", "VACUUM")
	step(t, c)
	sameAs(t, c, name)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	// The driver's connections cannot checkpoint.
	if _, err := db.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint: %v", err)
	}
}

// With psow=0 and synchronous=FULL, SQLite repeats the last frame of each
// commit up to a sector boundary: the repeats are not commits of their own.
func TestPadding(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db, err := sql.Open("sqlite", "file:"+name+"?psow=0&_pragma=synchronous(FULL)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run(t, db, "CREATE TABLE t(x)")
	for i := range 20 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100 + "+strconv.Itoa(i)+"))")
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// The WAL is checkpointed and starts over, with and without a reader that
// keeps TRUNCATE from emptying it: the frames are followed throughout.
func TestCaptureCheckpoint(t *testing.T) {
	for _, reader := range []bool{false, true} {
		t.Run(map[bool]string{false: "truncate", true: "reader"}[reader], func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			opt := testOptions(t)
			opt.CheckpointFrames = 20
			c := open(t, name, opt)
			db := openApp(t, name)
			run(t, db, "CREATE TABLE t(x)")
			gens := map[[8]byte]bool{}
			for i := range 200 {
				run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
				if reader && i%10 == 0 {
					// A read transaction open across the step.
					tx, err := db.Begin()
					if err != nil {
						t.Fatal(err)
					}
					var n int
					tx.QueryRow("SELECT count(*) FROM t").Scan(&n)
					step(t, c)
					tx.Rollback()
				} else if i%7 == 0 {
					step(t, c)
				}
				gens[genOf(c)] = true
			}
			step(t, c)
			sameAs(t, c, name)
			if len(gens) < 3 {
				t.Fatalf("the WAL started over %d times", len(gens)-1)
			}
			if n := c.FullCopies(); n != 0 {
				t.Fatalf("%d full copies", n)
			}
		})
	}
}

// crashImage copies the files of the database name, its WAL and its staging
// folder, as a crash of the process would leave them: nothing is closed or
// checkpointed. The locks of the staging went with the process: the copy has
// their files, which hold nothing and read as any other while held. It
// returns the name of the copy.
func crashImage(t *testing.T, name string) string {
	t.Helper()
	copy := filepath.Join(t.TempDir(), "crashed.db")
	for _, suffix := range []string{"", "-wal"} {
		b, err := os.ReadFile(name + suffix)
		if suffix != "" && errors.Is(err, os.ErrNotExist) {
			continue // the last connection checkpointed it and deleted it
		} else if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copy+suffix, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	staged := os.DirFS(name + "-replica")
	err := fs.WalkDir(staged, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		to := filepath.Join(copy+"-replica", filepath.FromSlash(p))
		if d.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		b, err := fs.ReadFile(staged, p)
		if err != nil {
			return err
		}
		return os.WriteFile(to, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
	return copy
}

func TestResume(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	db.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	txid := c.TXID()
	c = open(t, name, testOptions(t))
	if c.TXID() != txid || c.FullCopies() != 0 {
		t.Fatalf("after a clean close: TXID %d, was %d, %d full copies", c.TXID(), txid, c.FullCopies())
	}
	db = openApp(t, name)
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	sameAs(t, c, name)
}

// After a crash, the frames written since the last step are staged on
// start: in the same generation of the WAL, and in the next one after a
// checkpoint.
func TestResumeAfterCrash(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		t.Run(map[bool]string{false: "same", true: "next"}[checkpoint], func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			opt := testOptions(t)
			c := open(t, name, opt)
			db := openApp(t, name)
			run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (randomblob(5000))")
			step(t, c)
			if checkpoint {
				err := c.checkpoint(context.Background())
				if err != nil {
					t.Fatal(err)
				}
			}
			run(t, db, "INSERT INTO t VALUES (randomblob(5000))", "UPDATE t SET x = randomblob(100) WHERE rowid = 1")
			txid := c.TXID()
			crashed := crashImage(t, name)

			c = open(t, crashed, testOptions(t))
			if c.FullCopies() != 0 || c.TXID() != txid+1 {
				t.Fatalf("TXID %d after %d, %d full copies", c.TXID(), txid, c.FullCopies())
			}
			sameAs(t, c, crashed)
		})
	}
}

// A database written while the capturer was closed is not where the
// staged files end: a full copy is staged.
func TestResumeElsewhere(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	db.Close()
	c.Close()
	runOutside(t, name, "INSERT INTO t VALUES (2)")
	var reported []error
	opt := testOptions(t)
	opt.OnError = func(err error) { reported = append(reported, err) }
	c = open(t, name, opt)
	if c.FullCopies() != 1 || len(reported) != 1 || !errors.Is(reported[0], ErrFullCopy) {
		t.Fatalf("%d full copies, reported %v", c.FullCopies(), reported)
	}
	sameAs(t, c, name)
}

// Another process writes: frames it appends are staged as any others. Its
// checkpoints cannot start the WAL over while the capturer keeps its read,
// so no full copy follows them.
func TestOtherProcess(t *testing.T) {
	shell := os.Getenv("SQLITE3")
	if shell == "" {
		t.Skip("set SQLITE3 to the sqlite3 shell")
	}
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	step(t, c)
	cli := func(sql string) string {
		t.Helper()
		out, err := exec.Command(shell, name, sql).CombinedOutput()
		if err != nil {
			t.Fatalf("sqlite3: %v: %s", err, out)
		}
		return string(out)
	}
	cli("INSERT INTO t VALUES (randomblob(3000)); INSERT INTO t VALUES (randomblob(3000));")
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	sameAs(t, c, name)
	if c.FullCopies() != 0 {
		t.Fatalf("%d full copies for frames another process appended", c.FullCopies())
	}
	out := cli("INSERT INTO t VALUES (randomblob(3000)); PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (3);")
	if f := strings.Fields(out); len(f) == 0 || !strings.HasPrefix(f[0], "1|") {
		t.Fatalf("the checkpoint of the other process was not refused: %q", out)
	}
	run(t, db, "INSERT INTO t VALUES (4)")
	step(t, c)
	if c.FullCopies() != 0 {
		t.Fatalf("%d full copies after another process checkpointed", c.FullCopies())
	}
	sameAs(t, c, name)
	// And with the default automatic checkpoints of the shell.
	for range 5 {
		cli("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) INSERT INTO t SELECT randomblob(3000) FROM s;")
	}
	step(t, c)
	sameAs(t, c, name)
	t.Logf("%d full copies", c.FullCopies())
}

// A staged file whose folder fails to sync is in place: the next file has
// the next TXID, and no checkpoint runs until the folder syncs.
func TestSyncDirFails(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	salt := func() string {
		wal, err := os.ReadFile(name + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return string(wal[16:24])
	}
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	// The first write stages a file as it commits and fails to sync it, and
	// the next stages nothing until the folder syncs.
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if err := c.Sync(context.Background()); !errors.Is(err, fail) {
		t.Fatalf("Sync: %v", err)
	}
	if c.TXID() != 2 || c.Durable() != 1 {
		t.Fatalf("TXID %d, durable %d after a file whose folder did not sync", c.TXID(), c.Durable())
	}
	before := salt()
	run(t, db, "INSERT INTO t VALUES (2)", "INSERT INTO t VALUES (3)")
	if salt() != before {
		t.Fatal("the WAL started over: it was checkpointed")
	}
	syncDir = syncDirFS
	run(t, db, "INSERT INTO t VALUES (4)", "INSERT INTO t VALUES (5)")
	if salt() == before {
		t.Fatal("the WAL did not start over once the folder synced")
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// A damaged staged file and the files staged after it, a full copy that
// restores alone among them, are never deleted: Damaged moves them aside
// and puts its full copy at the name of the damaged one.
func TestDamagedKeepsRecoverableFull(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	for range 2 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100))")
		step(t, c)
	}
	c.mu.Lock()
	err := c.fullCopy(errors.New("a full copy for the test"))
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	files, err := c.StagedFiles()
	if err != nil {
		t.Fatal(err)
	}
	if !files[len(files)-1].Header.Full {
		t.Fatal("the last staged file is not a full copy")
	}
	prev := files[len(files)-4]
	at := Point{TXID: prev.TXID(), State: prev.Post, Time: prev.Header.Time}
	var after [][]byte
	var names []string
	for _, f := range files[len(files)-3:] {
		b, err := os.ReadFile(f.Name)
		if err != nil {
			t.Fatal(err)
		}
		after, names = append(after, b), append(names, filepath.Base(f.Name))
	}
	if err := c.Damaged(context.Background(), at, errors.New("damaged")); err != nil {
		t.Fatalf("Damaged: %v", err)
	}
	dirs, err := os.ReadDir(AsideDir(c.path))
	if err != nil || len(dirs) != 1 {
		t.Fatalf("the folders aside: %v %v", dirs, err)
	}
	for i, n := range names {
		b, err := os.ReadFile(filepath.Join(AsideDir(c.path), dirs[0].Name(), n))
		if err != nil || !bytes.Equal(b, after[i]) {
			t.Errorf("%s aside: %v, the same bytes %v", n, err, bytes.Equal(b, after[i]))
		}
	}
	if files, err = c.StagedFiles(); err != nil {
		t.Fatal(err)
	}
	if last := files[len(files)-1]; last.TXID() != at.TXID+1 || !last.Header.Full {
		t.Fatalf("the last staged file is %s", last.Name)
	}
	run(t, db, "INSERT INTO t VALUES (randomblob(100))")
	step(t, c)
	sameAs(t, c, name)
}

// A full copy in place of a damaged staged file goes on even when its
// folder then fails to sync: the files staged after the damaged one went
// aside, and the staged files rebuild the database. A sync of the folders
// aside that fails before any file moved changes nothing.
func TestDamagedSyncDirFails(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	for range 2 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100))")
		step(t, c)
	}
	files, err := c.StagedFiles()
	if err != nil {
		t.Fatal(err)
	}
	prev := files[len(files)-3]
	at := Point{TXID: prev.TXID(), State: prev.Post, Time: prev.Header.Time}
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	if err := c.Damaged(context.Background(), at, errors.New("damaged")); !errors.Is(err, fail) || c.TXID() != files[len(files)-1].TXID() {
		t.Fatalf("Damaged with no sync at all: %v, at TXID %d", err, c.TXID())
	}
	syncDir = func(dir string) error {
		if dir == c.Dir() {
			return fail
		}
		return syncDirFS(dir)
	}
	if err := c.Damaged(context.Background(), at, errors.New("damaged")); !errors.Is(err, fail) {
		t.Fatalf("Damaged: %v", err)
	}
	syncDir = syncDirFS
	if c.TXID() != at.TXID+1 {
		t.Fatalf("TXID %d after the full copy of TXID %d", c.TXID(), at.TXID+1)
	}
	if files, err = c.StagedFiles(); err != nil {
		t.Fatal(err)
	}
	if last := files[len(files)-1]; last.TXID() != at.TXID+1 || !last.Header.Full {
		t.Fatalf("the last staged file is %s", last.Name)
	}
	// The name of the copy is not synced: Durable does not reach it, nor
	// stays at the files moved aside, until the folder is synced.
	if d := c.Durable(); d > at.TXID {
		t.Fatalf("Durable %d with the name of TXID %d not synced", d, at.TXID+1)
	}
	c.mu.Lock()
	err = c.syncNames()
	c.mu.Unlock()
	if err != nil || c.Durable() != at.TXID+1 {
		t.Fatalf("Durable %d after the folder synced (%v), want %d", c.Durable(), err, at.TXID+1)
	}
	run(t, db, "INSERT INTO t VALUES (randomblob(100))")
	step(t, c)
	sameAs(t, c, name)
}

// A move aside whose folder aside did not sync is not durable: Damaged
// puts no copy in the place of the damaged file, OnMoved is not told, and
// the error says so (design 6.7). The next start decides on what it finds.
func TestDamagedAsideSyncFails(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	var moved []Moved
	opt.OnMoved = func(m Moved) { moved = append(moved, m) }
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	for range 2 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100))")
		step(t, c)
	}
	files, err := c.StagedFiles()
	if err != nil {
		t.Fatal(err)
	}
	prev := files[len(files)-3]
	at := Point{TXID: prev.TXID(), State: prev.Post, Time: prev.Header.Time}
	before := c.TXID()
	fail := errors.New("no sync")
	asideDir := AsideDir(c.path)
	syncDir = func(dir string) error {
		if filepath.Dir(dir) == asideDir {
			return fail
		}
		return syncDirFS(dir)
	}
	t.Cleanup(func() { syncDir = syncDirFS })
	if err := c.Damaged(context.Background(), at, errors.New("damaged")); !errors.Is(err, fail) {
		t.Fatalf("Damaged: %v", err)
	}
	syncDir = syncDirFS
	if c.TXID() != before {
		t.Fatalf("TXID %d after a move aside that did not sync, want %d", c.TXID(), before)
	}
	if _, err := os.Stat(filepath.Join(c.Dir(), FileName(at.TXID+1, at.TXID+1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a file at TXID %d: %v", at.TXID+1, err)
	}
	if len(moved) != 0 {
		t.Fatalf("OnMoved told %+v", moved)
	}
}

// A checkpoint that finds the WAL lost stages a full copy, and the next
// one checkpoints. The connection that writes and checkpoints behind the
// capturer's back is not the driver's, so nothing guards it but the read
// the capturer keeps, which it lets go here.
func TestCheckpointLost(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	raw, err := csqlite.Open(c.path, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	letGo(c)
	if err := raw.Exec("INSERT INTO t VALUES (1); PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err = c.checkpoint(context.Background())
		if err != nil {
			t.Fatal(err)
		}
	}
	if c.FullCopies() != 1 {
		t.Fatalf("%d full copies", c.FullCopies())
	}
	// Checkpointed: the database file alone holds both rows.
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	alone := filepath.Join(t.TempDir(), "alone.db")
	if err := os.WriteFile(alone, data, 0o600); err != nil {
		t.Fatal(err)
	}
	ro, err := csqlite.Open(alone, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	s, _, err := ro.Prepare("SELECT count(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Finalize()
	if row, err := s.Step(); err != nil || !row || s.ColumnInt64(0) != 2 {
		t.Fatalf("the WAL was not checkpointed: %v %v", row, err)
	}
	sameAs(t, c, name)
}

// Close does not wait long for a write transaction: it leaves the WAL as
// it is, staged.
func TestCloseBusy(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c, err := Open(context.Background(), name, testOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	wait := closeWait
	closeWait = 50 * time.Millisecond
	t.Cleanup(func() { closeWait = wait })
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		tx.Rollback()
		t.Fatal("Close waits for the write transaction")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// A temporary file left by a write that failed does not stop the next one.
func TestStaleTemp(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	tmp := filepath.Join(c.Dir(), FileName(c.TXID()+1, c.TXID()+1)+".tmp")
	if err := os.WriteFile(tmp, []byte("left"), 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	sameAs(t, c, name)
}

// Durable is the last TXID whose name is synced, and Staged signals it.
func TestDurable(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	if c.Durable() != 1 {
		t.Fatalf("Durable %d after open", c.Durable())
	}
	<-c.Staged()
	db := openApp(t, name)
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	run(t, db, "CREATE TABLE t(x)")
	if err := c.Sync(context.Background()); !errors.Is(err, fail) {
		t.Fatalf("Sync: %v", err)
	}
	if c.TXID() != 2 || c.Durable() != 1 {
		t.Fatalf("TXID %d, Durable %d", c.TXID(), c.Durable())
	}
	select {
	case <-c.Staged():
		t.Fatal("signaled a file whose name is not synced")
	default:
	}
	syncDir = syncDirFS
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	if c.Durable() != 3 {
		t.Fatalf("Durable %d, want 3", c.Durable())
	}
	<-c.Staged()
}

// Start sees the staged files and where the database is, and the plans go
// on as they say: GoOn from the staged files, Full after a state with a full
// copy, At from a state where the database is, FromSnapshot from a new
// snapshot of the replica given. The files staged after are of the replica
// of the plan.
func TestStartPlans(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	for i := range 3 {
		run(t, db, "CREATE TABLE t"+strconv.Itoa(i)+"(x)")
		step(t, c)
	}
	_, state := c.Base()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	db.Close()

	replica := [16]byte{1, 2, 3}
	var seen Local
	opt := testOptions(t)
	opt.Start = func(l Local) (Plan, error) {
		seen = l
		return Plan{How: GoOn, From: l.Staged[len(l.Staged)-1].Name}, nil
	}
	c = open(t, name, opt)
	if len(seen.Staged) != 4 || !seen.GoesOn || seen.Empty || seen.State != state {
		t.Fatalf("Start saw %d files, goes on %v, empty %v, state %v (want %v)", len(seen.Staged), seen.GoesOn, seen.Empty, seen.State, state)
	}
	for i, f := range seen.Staged {
		if f.TXID() != uint64(i+1) || (i > 0 && f.Header.Pre != seen.Staged[i-1].Post) {
			t.Fatalf("file %d: %+v", i, f)
		}
	}
	if seen.Staged[3].Post != state {
		t.Fatalf("the last state %v, want %v", seen.Staged[3].Post, state)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	stop := errors.New("refused")
	opt.Start = func(Local) (Plan, error) { return Plan{}, stop }
	if _, err := Open(context.Background(), name, opt); !errors.Is(err, stop) {
		t.Fatalf("Open with a Start that fails: %v", err)
	}

	// At a state the database is not in.
	other := lsr.State{Sum: lsr.Hash{Lo: 12345}, Pages: 3, PageSize: 4096}
	opt.Start = func(Local) (Plan, error) {
		return Plan{How: At, Replica: replica, At: Point{TXID: 10, State: other}}, nil
	}
	if _, err := Open(context.Background(), name, opt); !errors.Is(err, ErrNotAt) {
		t.Fatalf("Open at another state: %v", err)
	}

	// A full copy after it.
	opt.Start = func(l Local) (Plan, error) {
		return Plan{How: Full, Replica: replica, At: Point{TXID: 10, State: other}, Drop: names(l)}, nil
	}
	c = open(t, name, opt)
	files, err := stagedFiles(c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].TXID() != 11 || !files[0].Header.Full || files[0].Header.Pre != other ||
		files[0].Header.Replica != replica || files[0].Post != state {
		t.Fatalf("staged after a full copy: %+v", files)
	}
	if c.TXID() != 11 || c.FullCopies() != 0 {
		t.Fatalf("TXID %d, %d full copies", c.TXID(), c.FullCopies())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// At the state the database is in: a file of no page says where.
	opt.Start = func(l Local) (Plan, error) {
		return Plan{How: At, Replica: replica, At: Point{TXID: 20, State: state}, Drop: names(l)}, nil
	}
	c = open(t, name, opt)
	if files, err = stagedFiles(c.Dir()); err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].TXID() != 21 || files[0].Header.Full || files[0].Header.Pre != state || files[0].Post != state {
		t.Fatalf("staged at a state: %+v", files)
	}
	db = openApp(t, name)
	run(t, db, "CREATE TABLE u(x)")
	step(t, c)
	if c.TXID() != 22 {
		t.Fatalf("TXID %d after a write", c.TXID())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// A new snapshot of the replica.
	fresh := [16]byte{9}
	opt.Start = func(l Local) (Plan, error) {
		f, err := l.Snapshot(fresh)
		if err != nil || f.TXID() != 1 || !f.Header.Full || f.Header.Replica != fresh {
			return Plan{}, fmt.Errorf("snapshot %+v: %v", f, err)
		}
		return Plan{How: FromSnapshot, Replica: fresh}, nil
	}
	c = open(t, name, opt)
	run(t, db, "CREATE TABLE v(x)")
	step(t, c)
	if files, err = stagedFiles(c.Dir()); err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || files[1].Header.Replica != fresh {
		t.Fatalf("staged after a snapshot: %+v", files)
	}
	sameAs(t, c, name)
}

// A snapshot taken while the program writes holds the database where the
// staged files of its TXID leave it, and the writes go on staged after it.
func TestSnapshot(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 8
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t SELECT randomblob(3000) FROM (WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) SELECT i FROM s)")
	step(t, c)
	stop := make(chan struct{})
	errs := make(chan error, 1)
	wrote := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				errs <- nil
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t VALUES (randomblob(500))"); err != nil {
				errs <- err
				return
			}
			if err := c.Sync(context.Background()); err != nil {
				errs <- err
				return
			}
			if i == 0 {
				close(wrote)
			}
		}
	}()
	// The snapshot starts once the program writes, and the program may stop
	// before it writes again: one more write follows the snapshot.
	select {
	case <-wrote:
	case err := <-errs:
		t.Fatal(err)
	}
	s, err := c.Snapshot(context.Background())
	snap, txid := s.Name, s.TXID
	close(stop)
	if werr := <-errs; werr != nil {
		t.Fatal(werr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if snap != filepath.Join(SnapshotDir(c.path), FileName(1, txid)) {
		t.Fatalf("snapshot %s of TXID %d", snap, txid)
	}
	f, err := os.Open(snap)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, sum, err := lsr.Verify(f)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := readStaged(filepath.Join(c.Dir(), FileName(txid, txid)))
	if err != nil {
		t.Fatal(err)
	}
	if sum.Post != staged.Post {
		t.Fatalf("the snapshot of TXID %d is in state %v, the staged file %v", txid, sum.Post, staged.Post)
	}
	run(t, db, "INSERT INTO t VALUES (randomblob(500))")
	step(t, c)
	if c.TXID() <= txid {
		t.Fatalf("nothing staged after the snapshot of TXID %d", txid)
	}
	sameAs(t, c, name)
}

// uploadAll copies the staged files to remote, as an uploader would, and
// tells c they are uploaded.
func uploadAll(t *testing.T, c *Capturer, remote string) {
	t.Helper()
	entries, err := os.ReadDir(c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if _, _, ok := parseName(e.Name()); !ok {
			continue
		}
		b, err := os.ReadFile(filepath.Join(c.Dir(), e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(remote, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	if n := c.Pending(); n != 0 {
		t.Fatalf("%d bytes pending after all went up", n)
	}
}

// At the limit, staging stops and keeps what it has, checkpoints go on, and
// once all of it is uploaded a full copy goes on from it.
func TestStagingLimit(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	remote := t.TempDir()
	opt := testOptions(t)
	opt.CheckpointFrames = 20
	opt.Limit = 64 << 10
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	uploadAll(t, c, remote)
	var stopped uint64
	for i := range 300 {
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
		err := c.Sync(context.Background())
		switch {
		case err == nil:
			if stopped != 0 {
				t.Fatalf("step %d staged after staging stopped", i)
			}
		case errors.Is(err, ErrStagingFull):
			if stopped == 0 {
				stopped = c.Durable()
			}
			if c.Durable() != stopped {
				t.Fatalf("step %d: staged TXID %d after stopping at %d", i, c.Durable(), stopped)
			}
		default:
			t.Fatal(err)
		}
		if n := c.Pending(); n > opt.Limit+32<<10 {
			t.Fatalf("step %d: %d bytes pending, the limit is %d", i, n, opt.Limit)
		}
		if st, err := os.Stat(name + "-wal"); err != nil {
			t.Fatal(err)
		} else if st.Size() > 30*(4096+24)+32 {
			t.Fatalf("step %d: the WAL has %d bytes", i, st.Size())
		}
	}
	if n := noted(c, ErrStagingFull); stopped == 0 || n != 1 {
		t.Fatalf("stopped at TXID %d, %d errors of a full staging", stopped, n)
	}
	if _, err := c.Snapshot(context.Background()); err == nil {
		t.Fatal("a snapshot while staging is stopped")
	}
	// S3 is back: what is staged goes up, then a full copy follows it.
	uploadAll(t, c, remote)
	step(t, c)
	if c.Durable() != stopped+1 || c.FullCopies() != 1 {
		t.Fatalf("staged TXID %d with %d full copies after the upload, want a full copy as %d", c.Durable(), c.FullCopies(), stopped+1)
	}
	for range 20 {
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))", "DELETE FROM t WHERE rowid % 5 = 0")
		// The writes stage as they commit: up before the step, which would
		// stop at the limit.
		uploadAll(t, c, remote)
		step(t, c)
		uploadAll(t, c, remote)
	}
	out, txid := rebuild(t, remote)
	if txid != c.TXID() {
		t.Fatalf("rebuilt TXID %d, staged %d", txid, c.TXID())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	want := pages(t, name)
	for i, p := range want {
		if p != nil && !bytes.Equal(got[i*len(p):(i+1)*len(p)], p) {
			t.Fatalf("page %d differs", i+1)
		}
	}
}

// A database larger than the limit: its full copy does not stop staging,
// also after a restart, nothing uploaded.
func TestStagingLimitLarge(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)", "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 50) INSERT INTO t SELECT randomblob(3000) FROM s")
	opt := testOptions(t)
	opt.Limit = 64 << 10
	for range 2 {
		c := open(t, name, opt)
		db := openApp(t, name)
		for i := range 5 {
			run(t, db, "INSERT INTO t VALUES (1)")
			if err := c.Sync(context.Background()); err != nil {
				t.Fatalf("step %d: %v", i, err)
			}
		}
		if c.FullCopies() != 0 {
			t.Fatalf("%d full copies", c.FullCopies())
		}
		db.Close()
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Another process copied its commit into the database, and a step reads
// it: SQLite reads it from the database (WAL_READ_LOCK(0)), so the read
// keeps no frame of the WAL. The other process truncates the WAL as the
// step stages its frames: the WAL is lost, and the step stages a full copy
// with no error. The capturer lets go of the read it keeps first, which
// would keep the WAL from starting over, as it never does while it stages.
func TestOtherProcessTruncatesAsStaged(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)")
	var reported []error
	opt := testOptions(t)
	opt.OnError = func(err error) { reported = append(reported, err) }
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	letGo(c)
	if err := raw.Exec("INSERT INTO t VALUES (randomblob(3000)); INSERT INTO t VALUES (randomblob(3000))"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raw.Checkpoint(csqlite.CheckpointPassive); err != nil {
		t.Fatal(err)
	}
	truncated := false
	scannedHook = func() {
		scannedHook = nil
		n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate)
		truncated = err == nil && n == 0
	}
	defer func() { scannedHook = nil }()
	if err := c.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if !truncated {
		t.Fatal("the other process did not truncate the WAL as the step staged")
	}
	sameAs(t, c, name)
	// Close gives OnError what the step noted.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.FullCopies() != 1 || len(reported) != 1 || !errors.Is(reported[0], ErrFullCopy) {
		t.Fatalf("%d full copies, reported %v", c.FullCopies(), reported)
	}
}

// Another process checkpoints after each change, with the read the capturer
// keeps let go, so that each step stages a full copy: past the limit staging
// stops all the same, the copies count.
func TestStagingLimitLost(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)", "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 50) INSERT INTO t SELECT randomblob(3000) FROM s")
	opt := testOptions(t)
	opt.Limit = 64 << 10
	c := open(t, name, opt)
	raw, err := csqlite.Open(c.path, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	st, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		letGo(c)
		if err := raw.Exec("INSERT INTO t VALUES (1); PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			t.Fatal(err)
		}
		if err := c.Sync(context.Background()); err != nil && !errors.Is(err, ErrStagingFull) {
			t.Fatal(err)
		}
		// One database more than the limit: the copy staging goes on from.
		if n := c.Pending(); n > opt.Limit+st.Size()+8<<10 {
			t.Fatalf("step %d: %d bytes pending, the limit is %d", i, n, opt.Limit)
		}
	}
}

// The staged file whose folder did not sync when staging stopped is
// uploaded all the same, so that staging goes on after.
func TestStagingLimitSyncDir(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.Limit = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	run(t, db, "INSERT INTO t VALUES (1)")
	if err := c.Sync(context.Background()); !errors.Is(err, fail) {
		t.Fatalf("Sync: %v", err)
	}
	syncDir = syncDirFS
	if err := c.Sync(context.Background()); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Sync: %v, want ErrStagingFull", err)
	}
	if c.Durable() != c.TXID() {
		t.Fatalf("durable TXID %d after stopping at %d", c.Durable(), c.TXID())
	}
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	step(t, c)
	if c.FullCopies() != 1 {
		t.Fatalf("%d full copies after the upload", c.FullCopies())
	}
}

// A staged file whose folder did not sync is made durable by the next step,
// also when nothing was committed since.
func TestSyncDirIdle(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	run(t, db, "CREATE TABLE t(x)")
	if err := c.Sync(context.Background()); !errors.Is(err, fail) {
		t.Fatalf("Sync: %v", err)
	}
	syncDir = syncDirFS
	step(t, c)
	if c.Durable() != c.TXID() {
		t.Fatalf("durable TXID %d, staged %d", c.Durable(), c.TXID())
	}
}

// A step that passes the limit stages no more: it does not catch up with
// the writers, nor checkpoint, whether its first read of the WAL passed it
// or a read as it caught up.
func TestStagingLimitStep(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before int // rows before the step
		files  uint64
	}{
		{"first read", 30, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			opt := testOptions(t)
			opt.CheckpointFrames = 1 << 20 // the writes stage nothing
			opt.Limit = 64 << 10
			c := open(t, name, opt)
			db := openApp(t, name)
			run(t, db, "CREATE TABLE t(x)")
			step(t, c)
			if err := done(c, c.Durable(), c.Durable()); err != nil {
				t.Fatal(err)
			}
			insert := func(n int) {
				for range n {
					run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
				}
			}
			insert(tc.before)
			before := c.TXID()
			step(t, c)
			if c.TXID() != before+tc.files {
				t.Fatalf("the step staged TXIDs %d to %d past the limit", before+1, c.TXID())
			}
		})
	}
}

// Writers go on through every step and checkpoint: no frame is checkpointed
// away before it is staged, so the WAL is followed throughout and the staged
// files rebuild the database.
func TestCheckpointUnderWrites(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 50
	c := open(t, name, opt)
	db := openApp(t, name)
	db.SetMaxOpenConns(8)
	run(t, db, "CREATE TABLE t(x)")
	stop := make(chan struct{})
	errc := make(chan error, 4)
	for range 4 {
		go func() {
			for {
				select {
				case <-stop:
					errc <- nil
					return
				default:
				}
				if _, err := db.Exec("INSERT INTO t VALUES (randomblob(500))"); err != nil {
					errc <- err
					return
				}
			}
		}()
	}
	// At least 2 seconds, and until the WAL started over twice: on a loaded
	// machine, with the race detector, 2 seconds may hold fewer than 50
	// writes, and so no checkpoint.
	gens := map[[8]byte]bool{}
	for start := time.Now(); time.Since(start) < 2*time.Second || len(gens) < 3 && time.Since(start) < 30*time.Second; {
		step(t, c)
		gens[genOf(c)] = true
	}
	close(stop)
	for range 4 {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies: the WAL was lost", n)
	}
	if len(gens) < 3 {
		t.Fatalf("the WAL started over %d times", len(gens)-1)
	}
	sameAs(t, c, name)
}

// The writes of the driver checkpoint the WAL once it holds CheckpointFrames
// frames, staging it first, with no step: the WAL stays short. While the
// staging folder fails to sync, nothing is checkpointed.
func TestCheckpointAtCommit(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 20
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	walFrames := func() int64 {
		st, err := os.Stat(name + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return max(st.Size()-32, 0) / (4096 + 24)
	}
	for range 200 {
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
		if n := walFrames(); n > 25 {
			t.Fatalf("%d frames in the WAL, it is checkpointed at 20", n)
		}
	}
	if c.Durable() < 10 {
		t.Fatalf("staged TXID %d after 200 writes", c.Durable())
	}

	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	for range 40 {
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
	}
	if n := walFrames(); n < 40 {
		t.Fatalf("%d frames in the WAL: checkpointed while staging failed", n)
	}
	c.mu.Lock()
	later := len(c.later)
	c.mu.Unlock()
	if later == 0 {
		t.Fatal("the failures are not kept for the next step to report")
	}
	syncDir = syncDirFS
	run(t, db, "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)")
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies: the WAL was lost", n)
	}
	sameAs(t, c, name)
}

// walChecksumRef is the WAL checksum as SQLite's walChecksumBytes writes it.
func walChecksumRef(bigEndian bool, s [2]uint32, b []byte) [2]uint32 {
	var order binary.ByteOrder = binary.LittleEndian
	if bigEndian {
		order = binary.BigEndian
	}
	s1, s2 := s[0], s[1]
	for i := 0; i+8 <= len(b); i += 8 {
		s1 += order.Uint32(b[i:]) + s2
		s2 += order.Uint32(b[i+4:]) + s1
	}
	return [2]uint32{s1, s2}
}

func TestWALChecksum(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{0, 8, 24, 4096, 65536} {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		for _, big := range []bool{false, true} {
			s := [2]uint32{rng.Uint32(), rng.Uint32()}
			if got, want := walChecksum(big, s, b), walChecksumRef(big, s, b); got != want {
				t.Fatalf("%d bytes, big endian %t: %x, want %x", n, big, got, want)
			}
		}
	}
}

func BenchmarkWALChecksum(b *testing.B) {
	page := make([]byte, 4096)
	b.SetBytes(int64(len(page)))
	var s [2]uint32
	for b.Loop() {
		s = walChecksum(false, s, page)
	}
}

// Staging stops at the limit as a write commits, while the folder of the
// last staged file has not synced: the WAL must not start over before it
// does.
func TestStagingLimitAtCommitSyncDir(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 1
	opt.Limit = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	fail := errors.New("no sync")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	salt := func() string {
		b, err := os.ReadFile(name + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return string(b[16:24])
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	if c.Durable() >= c.TXID() {
		t.Fatal("no staged file whose folder did not sync")
	}
	before := salt()
	run(t, db, "INSERT INTO t VALUES (2)", "INSERT INTO t VALUES (3)")
	if salt() != before {
		t.Fatalf("the WAL started over with TXID %d staged and %d durable", c.TXID(), c.Durable())
	}
}

// A commit that finds staging past the limit adds no sync to the commit:
// the full copy that follows is kept in memory, never marked on disk with a
// write and two syncs (item 48). The only folder a commit syncs is the
// staging folder, for the names of the files staged before.
func TestStagingLimitAddsNoSyncOnCommit(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 1
	opt.Limit = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	// Staged, not uploaded: past the limit.
	run(t, db, "INSERT INTO t VALUES (1)")
	var mu sync.Mutex
	var synced []string
	SetTrace(func(e Change) {
		if e.Kind == ChangeDirSync && strings.Contains(string(debug.Stack()), ").committed(") {
			mu.Lock()
			synced = append(synced, e.Path)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { SetTrace(nil) })
	// The commit that finds staging past the limit, and one after.
	run(t, db, "INSERT INTO t VALUES (2)", "INSERT INTO t VALUES (3)")
	SetTrace(nil)
	if err := c.Stopped(); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("staging past the limit: %v, want ErrStagingFull", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, dir := range synced {
		if dir != c.Dir() {
			t.Errorf("a commit past the limit synced %s", dir)
		}
	}
}

// The errors of the writes, kept for the next step, are reported by Close
// when no step comes, with no lock held: OnError may call the capturer.
func TestCloseReportsLater(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 1
	fail := errors.New("no sync")
	var c *Capturer
	var reports atomic.Int64
	opt.OnError = func(err error) {
		if errors.Is(err, fail) {
			reports.Add(1)
		}
		c.Sync(context.Background())
	}
	c = open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	syncDir = func(string) error { return fail }
	t.Cleanup(func() { syncDir = syncDirFS })
	run(t, db, "INSERT INTO t VALUES (1)")
	syncDir = syncDirFS
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}
	if reports.Load() == 0 {
		t.Fatal("Close dropped the errors of the writes")
	}
}

// A reader that keeps an old snapshot across the checkpoints of the writes:
// it sees its snapshot, and nothing is lost.
func TestCheckpointAtCommitOldReader(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 20
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (0)")
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	for range 60 {
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
	}
	if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("the old reader sees %d rows (%v)", n, err)
	}
	step(t, c)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)")
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// While a reader keeps the WAL from starting over, the writes of the driver
// stage and checkpoint it once each CheckpointFrames frames, not at each
// commit. Once the reader has ended, the WAL starts over.
func TestCheckpointAtCommitEvery(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 20
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (0)")
	walFrames := func() int64 {
		st, err := os.Stat(name + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return max(st.Size()-32, 0) / (4096 + 24)
	}
	staged := func() uint64 {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.txid
	}
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	first, before := staged(), walFrames()
	for range 200 {
		run(t, db, "INSERT INTO t VALUES (1)")
	}
	frames := walFrames()
	if frames-before < 200 {
		t.Fatalf("the WAL went from %d to %d frames in 200 writes beside a reader", before, frames)
	}
	files := int64(staged() - first)
	if least, most := frames/20/2, frames/20+1; files < least || files > most {
		t.Fatalf("%d files staged while the WAL grew to %d frames, want %d to %d", files, frames, least, most)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for range 60 {
		run(t, db, "INSERT INTO t VALUES (2)")
	}
	if n := walFrames(); n > frames+25 {
		t.Fatalf("the WAL grew from %d to %d frames after the reader ended", frames, n)
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// A WAL that started over and grew past its length at the last checkpoint
// in one transaction is told from the one before: the writers checkpoint it
// once it holds CheckpointFrames frames, not that many later.
func TestCheckpointAtCommitStartOver(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 20
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	for k := 0; c.ckptAt.Load() == 0; k++ {
		if k == 100 {
			t.Fatal("no checkpoint in 100 writes")
		}
		run(t, db, "INSERT INTO t VALUES (randomblob(3000))")
	}
	at := c.ckptAt.Load()
	c.mu.Lock()
	staged := c.txid
	c.mu.Unlock()
	// The next writer starts the WAL over. One transaction of a page a
	// row, and a few more: at frames or a little more, under at plus 20.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for range at {
		if _, err := tx.Exec("INSERT INTO t VALUES (randomblob(3000))"); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	now := c.txid
	var frames uint32
	if err = c.beginRead(); err == nil {
		var h csqlite.WALHeader
		h, err = c.conn.WALHeader()
		c.endRead()
		frames = h.MaxFrame
	}
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if frames < at || frames >= at+20 {
		t.Fatalf("the transaction left %d frames, want %d to %d", frames, at, at+19)
	}
	if now == staged {
		t.Fatalf("a WAL of %d frames is not checkpointed: the one before was, at %d", frames, at)
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// A WAL shorter than it was at the last checkpoint has started over, also
// when its salt is the one of the WAL before.
func TestDueShorterWAL(t *testing.T) {
	// A writer that commits before Open has read the page size.
	if (&Capturer{opt: Options{CheckpointFrames: 20}}).due(5, 7, 1<<20) {
		t.Fatal("due at 5 frames with a limit and no page size yet")
	}
	c := &Capturer{opt: Options{CheckpointFrames: 20}}
	if !c.due(21, 7, 0) {
		t.Fatal("not due at 21 frames of a new WAL")
	}
	c.ckptAt.Store(21)
	for _, frames := range []uint32{22, 40} {
		if c.due(frames, 7, 0) {
			t.Fatalf("due at %d frames, 21 at the last checkpoint", frames)
		}
	}
	if !c.due(41, 7, 0) {
		t.Fatal("not due at 41 frames, 21 at the last checkpoint")
	}
	if c.due(2, 7, 0) {
		t.Fatal("due at 2 frames")
	}
	if !c.due(25, 7, 0) {
		t.Fatal("not due at 25 frames of a WAL that started over")
	}
}

// Close waits for a write inside the capturer, and the writes go on after.
func TestCloseDuringCommitted(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.CheckpointFrames = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	entered, proceed := make(chan struct{}), make(chan struct{})
	var blocked atomic.Bool
	syncDir = func(dir string) error {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-proceed
		}
		return syncDirFS(dir)
	}
	t.Cleanup(func() { syncDir = syncDirFS })
	written := make(chan error, 1)
	go func() {
		_, err := db.Exec("INSERT INTO t VALUES (1)")
		written <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the write did not reach the capturer")
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		close(proceed)
		<-written
		t.Fatalf("Close returned while a write was inside the capturer: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(proceed)
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (2)")
}

// genOf is the generation of the WAL the capturer staged last: the writes
// move it as they commit.
func genOf(c *Capturer) [8]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// What a step reports, a full copy here, goes to OnError with no lock held:
// OnError may call the capturer.
func TestReportUnlocked(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.Interval = 10 * time.Millisecond
	var c *Capturer
	copies := make(chan struct{}, 10)
	opt.OnError = func(err error) {
		if errors.Is(err, ErrFullCopy) {
			c.Sync(context.Background())
			copies <- struct{}{}
		}
	}
	c = open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	raw, err := csqlite.Open(c.path, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	// No step in between, which would stage the first insert before the
	// WAL starts over and need no full copy, nor the read the capturer
	// keeps, which would keep the WAL from starting over.
	c.mu.Lock()
	c.letGo()
	err = raw.Exec("INSERT INTO t VALUES (1); PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (2)")
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Sync(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Sync did not return")
	}
	select {
	case <-copies:
	case <-time.After(10 * time.Second):
		t.Fatal("the full copy was not reported")
	}
	sameAs(t, c, name)
}

// noted counts the errors under target that c keeps for OnError.
func noted(c *Capturer, target error) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, err := range c.later {
		if errors.Is(err, target) {
			n++
		}
	}
	return n
}

// lsr.Verify gives an error, not a panic, for a staged file cut anywhere.
func TestVerifyTruncated(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (randomblob(3000))")
	step(t, c)
	dir := StageDir(name)
	ents, err := os.ReadDir(dir)
	if err != nil || len(ents) == 0 {
		t.Fatalf("no staged file (%v)", err)
	}
	b, err := os.ReadFile(filepath.Join(dir, ents[len(ents)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := lsr.Verify(bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	for n := range len(b) {
		if _, _, err := lsr.Verify(bytes.NewReader(b[:n])); err == nil {
			t.Fatalf("cut at %d of %d bytes: no error", n, len(b))
		}
	}
}

// The first Open makes the staging folder: before a staged file counts as
// durable, every folder it made is synced, up to the database's.
func TestOpenSyncsFolders(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	var mu sync.Mutex
	synced := map[string]bool{}
	syncDir = func(dir string) error {
		mu.Lock()
		synced[dir] = true
		mu.Unlock()
		return syncDirFS(dir)
	}
	t.Cleanup(func() { syncDir = syncDirFS })
	c := open(t, name, testOptions(t))
	mu.Lock()
	defer mu.Unlock()
	for d := StageDir(c.path); ; d = filepath.Dir(d) {
		if !synced[d] {
			t.Errorf("%s not synced", d)
		}
		if d == filepath.Dir(c.path) {
			break
		}
	}
}

// waitingSync has a Sync wait for the capturer, which the test holds as a
// long step would. It returns the result of that Sync, and release, which
// gives the capturer back, at the end of the test if not before.
func waitingSync(t *testing.T) (c *Capturer, synced chan error, release func()) {
	name := filepath.Join(t.TempDir(), "x.db")
	c = open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	c.mu.Lock()
	release = sync.OnceFunc(c.mu.Unlock)
	t.Cleanup(release)
	synced = make(chan error, 1)
	go func() { synced <- c.Sync(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-synced:
		t.Fatalf("Sync did not wait for the capturer: %v", err)
	default:
	}
	return c, synced, release
}

// Close stops a Sync that waits for the capturer.
func TestCloseDuringSync(t *testing.T) {
	c, synced, release := waitingSync(t)
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-synced:
		if err == nil {
			t.Fatal("the Sync that Close stopped gave no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close does not stop the Sync")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A Sync waits for the capturer no longer than its context lets it.
func TestSyncWaitsBounded(t *testing.T) {
	c, _, _ := waitingSync(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Sync(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Sync: %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Sync waits past its deadline")
	}
}

// Staging stopped at the limit stays stopped across Close and Open, also
// when the database moved on from the staged files: Open stages no full
// copy until what is staged is uploaded.
func TestStagingLimitReopen(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)", "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 50) INSERT INTO t SELECT randomblob(3000) FROM s")
	st, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	opt := testOptions(t)
	opt.Limit = 64 << 10
	staged := func() int64 {
		entries, err := os.ReadDir(StageDir(name))
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		for _, e := range entries {
			info, err := e.Info()
			if err != nil {
				t.Fatal(err)
			}
			n += info.Size()
		}
		return n
	}
	var c *Capturer
	for i := range 5 {
		c, err = Open(context.Background(), name, opt)
		if err != nil {
			t.Fatal(err)
		}
		// The last full copy does not count: one more database.
		if n := staged(); n > opt.Limit+2*st.Size()+16<<10 {
			t.Fatalf("open %d: %d bytes staged, the limit is %d", i, n, opt.Limit)
		}
		// Staging is stopped: Close says what is committed is not staged.
		if err := c.Close(); err != nil && !errors.Is(err, ErrStagingFull) {
			t.Fatal(err)
		}
		// The WAL starts over, as another program starts it over: the
		// staged files cannot go on.
		restore := asOutsideProgram(t, name)
		raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := raw.Exec("INSERT INTO t VALUES (randomblob(3000)); PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			t.Fatal(err)
		}
		raw.Close()
		restore()
	}
	// The database is not where the staged files end: a full copy
	// follows, and restores it.
	c = open(t, name, opt)
	remote := t.TempDir()
	uploadAll(t, c, remote)
	step(t, c)
	if c.FullCopies() == 0 {
		t.Fatal("no full copy after the upload")
	}
	uploadAll(t, c, remote)
	out, txid := rebuild(t, remote)
	if txid != c.TXID() {
		t.Fatalf("rebuilt TXID %d, staged %d", txid, c.TXID())
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range pages(t, name) {
		if p != nil && !bytes.Equal(got[i*len(p):(i+1)*len(p)], p) {
			t.Fatalf("page %d differs", i+1)
		}
	}
}

// Another process stages the database: Open fails, and touches nothing of
// its staging.
func TestOpenStagedElsewhere(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)")
	unlock, _, err := lockStaging(name)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	snap := SnapshotDir(name)
	if err := os.MkdirAll(snap, 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := Open(context.Background(), name, testOptions(t))
	if err == nil {
		c.Close()
		t.Fatal("Open while another process stages")
	}
	t.Logf("Open: %v", err)
	if _, err := os.Stat(snap); err != nil {
		t.Fatalf("Open touched the staging of the other process: %v", err)
	}
	unlock()
	c = open(t, name, testOptions(t))
	c.Close()
}

// With Hold, the staging folder stays locked after Close until Unlock.
func TestCloseHolds(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.Hold = true
	c := open(t, name, opt)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err := Open(context.Background(), name, testOptions(t)); err == nil {
		d.Close()
		t.Fatal("Open while the staging folder is held")
	} else if !errors.Is(err, errStagedElsewhere) {
		t.Fatal(err)
	}
	c.Unlock()
	c.Unlock()
	c = open(t, name, testOptions(t))
	c.Close()
}

// Close with staging stopped at the limit leaves what was committed since
// unstaged: it says so, so that a caller does not take the staging for whole.
// It does also when a write transaction keeps it from checkpointing.
func TestCloseStagingStopped(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "busy"}[busy], func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			opt := testOptions(t)
			opt.Limit = 1
			c := open(t, name, opt)
			db := openApp(t, name)
			run(t, db, "CREATE TABLE t(x)")
			for i := 0; ; i++ {
				run(t, db, "INSERT INTO t VALUES (1)")
				err := c.Sync(context.Background())
				if errors.Is(err, ErrStagingFull) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if i == 10 {
					t.Fatal("staging did not stop")
				}
			}
			run(t, db, "INSERT INTO t VALUES (2)")
			if busy {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := tx.Exec("INSERT INTO t VALUES (3)"); err != nil {
					t.Fatal(err)
				}
				wait := closeWait
				closeWait = 50 * time.Millisecond
				t.Cleanup(func() { closeWait = wait })
			}
			if err := c.Close(); !errors.Is(err, ErrStagingFull) {
				t.Fatalf("Close with staging stopped: %v, want ErrStagingFull", err)
			}
		})
	}
}

// A commit of another process that comes as Close ends, after its last
// capture and before its connections close, stays in the WAL: the last
// connection of the capturer does not checkpoint it as it closes, and the
// next capturer stages it from there.
func TestCloseLeavesCommitInWAL(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)")
	opt := testOptions(t)
	c := open(t, name, opt)
	step(t, c)
	closeWindow = func() { runOutside(t, name, "INSERT INTO t VALUES (1)") }
	err := c.Close()
	closeWindow = nil
	if err != nil {
		t.Fatal(err)
	}
	c = open(t, name, opt)
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies: the commit was checkpointed unstaged as the capturer closed", n)
	}
	sameAs(t, c, name)
}

// Staging stopped at the limit, a checkpoint drops frames the staged files
// never held. A start after the process ended finds that the database does
// not go on from the last staged file, and stages a full copy after it, not
// the WAL from a database the staged files do not reach.
func TestStagingStoppedFullCopyAfterRestart(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	opt.Limit = 1
	opt.CheckpointFrames = 1
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	if err := c.Sync(context.Background()); err != nil && !errors.Is(err, ErrStagingFull) {
		t.Fatal(err)
	}
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	// Staged past the limit: staging stops at the next step.
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := c.Sync(context.Background()); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Sync: %v, want ErrStagingFull", err)
	}
	// Committed while staging is stopped, and checkpointed.
	run(t, db, "INSERT INTO t VALUES (3)")
	if err := c.Sync(context.Background()); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Sync: %v, want ErrStagingFull", err)
	}
	if err := c.Close(); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("Close: %v, want ErrStagingFull", err)
	}
	db.Close()

	var seen Local
	opt = testOptions(t)
	opt.Start = func(l Local) (Plan, error) {
		seen = l
		return standalone(l)
	}
	c = open(t, name, opt)
	if seen.GoesOn {
		t.Fatalf("Start took the database for one that goes on from the staged files: %+v", seen)
	}
	if c.FullCopies() != 1 {
		t.Fatalf("%d full copies, want 1", c.FullCopies())
	}
}

// Close that gives up on a write transaction leaves the WAL as it is, and
// so does the last connection as it closes, while the staging folder is
// there: what that transaction commits after replication ended stays in
// the WAL, and a start after goes on from the staged files and stages it.
func TestCloseBusyGoesOnAfterRestart(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	wait := closeWait
	closeWait = 50 * time.Millisecond
	t.Cleanup(func() { closeWait = wait })
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	// This process wrote after replication ended: only another starts it
	// again, here on a copy of its disk.
	copy := crashImage(t, name)
	var seen Local
	opt := testOptions(t)
	opt.Start = func(l Local) (Plan, error) {
		seen = l
		return standalone(l)
	}
	c = open(t, copy, opt)
	if !seen.GoesOn {
		t.Fatal("Start found that the database does not go on from the staged files")
	}
	if c.FullCopies() != 0 {
		t.Fatalf("%d full copies, want none", c.FullCopies())
	}
	sameAs(t, c, copy)
}

// The time in a staged file never goes back along the files: with a clock
// that went back, it holds at the last time stamped until the clock passes
// it, and a start does not stamp before Plan.Since, the time of the end of
// the replica, nor before the last file it goes on from.
func TestTimesNeverGoBack(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	var mu sync.Mutex
	t0 := time.UnixMilli(1_700_000_000_000)
	now := t0
	set := func(d time.Duration) {
		mu.Lock()
		now = t0.Add(d)
		mu.Unlock()
	}
	opt := testOptions(t)
	opt.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	c := open(t, name, opt)
	db := openApp(t, name)
	for i, d := range []time.Duration{1, 3, 2, 4} {
		set(d * time.Millisecond)
		run(t, db, "CREATE TABLE t"+strconv.Itoa(i)+"(x)")
		step(t, c)
	}
	db.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// A start after the clock went back an hour goes on from the last file.
	set(-time.Hour)
	c = open(t, name, opt)
	db = openApp(t, name)
	run(t, db, "CREATE TABLE u(x)")
	step(t, c)
	db.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// One whose replica ends later than this clock says.
	opt.Start = func(l Local) (Plan, error) {
		return Plan{How: GoOn, From: l.Staged[len(l.Staged)-1].Name, Since: t0.Add(time.Minute).UnixMilli()}, nil
	}
	c = open(t, name, opt)
	db = openApp(t, name)
	run(t, db, "CREATE TABLE v(x)")
	step(t, c)
	files, err := stagedFiles(c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, f := range files {
		got = append(got, f.Header.Time-t0.UnixMilli())
	}
	if want := []int64{0, 1, 3, 3, 4, 4, 60000}; !slices.Equal(got, want) {
		t.Fatalf("the times staged, in ms after the first: %v, want %v", got, want)
	}
}

// Staging stopped at the limit, then the WAL lost the frames staged (a cut
// after a failed sync, or a power loss) and the process crashed, and
// another program wrote to the database before the next start: SQLite went
// on in the same generation of the WAL over the frames lost, so the WAL
// reaches as far as staging did, with other frames. The next start does
// not take the database for one that goes on from the staged files.
func TestStagingStoppedWALRewritten(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	c := open(t, name, opt)
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	// The WAL starts over: SQLite keeps its salts in the WAL header from
	// then on, when its frames are gone.
	if err := c.checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100))")
		step(t, c)
	}
	c.mu.Lock()
	c.opt.Limit = 1
	c.mu.Unlock()
	if err := c.Sync(context.Background()); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("staging past the limit: %v", err)
	}
	staged, err := stagedFiles(c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	last := staged[len(staged)-1]
	copy := crashImage(t, name)
	// The WAL cut after its first commit, which staging went past.
	wal, err := os.ReadFile(copy + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	size := int64(frameSize(4096))
	kept := int64(1)
	for binary.BigEndian.Uint32(wal[32+(kept-1)*size+4:]) == 0 {
		kept++
	}
	if kept >= int64(last.Header.FrameTo) {
		t.Fatalf("the first commit is frame %d, staging went to frame %d", kept, last.Header.FrameTo)
	}
	if err := os.Truncate(copy+"-wal", 32+kept*size); err != nil {
		t.Fatal(err)
	}
	// Open while the start runs, as another program: the last connection
	// to close would checkpoint the WAL and delete it.
	raw, err := csqlite.Open(copy, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for range 2 * last.Header.FrameTo {
		if err := raw.Exec("INSERT INTO t VALUES (randomblob(100))"); err != nil {
			t.Fatal(err)
		}
	}
	if wal, err := os.ReadFile(copy + "-wal"); err != nil || !bytes.Equal(wal[16:24], last.Header.WALSalt[:]) {
		t.Fatalf("the WAL went on in another generation (%v)", err)
	}
	var got Local
	stop := errors.New("stop")
	opt.Start = func(l Local) (Plan, error) {
		got = l
		return Plan{}, stop
	}
	if _, err := Open(context.Background(), copy, opt); !errors.Is(err, stop) {
		t.Fatalf("Open: %v", err)
	}
	if got.GoesOn {
		t.Fatal("the start takes the database for one that goes on from the staged files")
	}
}

// A staged file kept after its upload was confirmed, only for a merge to
// read, is not needed by a start: damaged, it does not stop the next one.
func TestKeptDamagedStart(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	first := c.Durable()
	for i := range 3 {
		run(t, db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		step(t, c)
	}
	// All confirmed, all kept from first on.
	if err := done(c, c.Durable(), first-1); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	var kept string
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), FileName(first, first)) {
			kept = filepath.Join(c.dir, e.Name())
		}
	}
	if kept == "" {
		t.Fatalf("the file of TXID %d is not kept", first)
	}
	if err := os.Truncate(kept, 10); err != nil {
		t.Fatal(err)
	}
	txid := c.TXID()
	c = open(t, name, testOptions(t))
	if c.TXID() != txid {
		t.Fatalf("TXID %d after the start, was %d", c.TXID(), txid)
	}
	// The start of a capturer alone decides nothing of the kept file: the
	// replicator does (a damaged one goes aside).
	if _, err := os.Stat(kept); err != nil {
		t.Fatalf("the kept file after the start: %v", err)
	}
}

// names are the base names of the files of the staging folder l found.
func names(l Local) []string {
	var n []string
	for _, e := range l.Entries {
		n = append(n, e.Name)
	}
	return n
}

// damagedWithCut stages files after a point at, notes a cut of staged
// commits that took some after at, and calls Damaged at at: it gives the
// full copy Damaged told, and the cut noted.
func damagedWithCut(t *testing.T) (*Capturer, *FullCopyError, CutError) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "x.db")
	var mu sync.Mutex
	var told []error
	opt := testOptions(t)
	opt.OnError = func(err error) {
		mu.Lock()
		told = append(told, err)
		mu.Unlock()
	}
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	for range 3 {
		run(t, db, "INSERT INTO t VALUES (randomblob(100))")
		step(t, c)
	}
	files, err := c.StagedFiles()
	if err != nil {
		t.Fatal(err)
	}
	prev, last := files[len(files)-3], files[len(files)-1]
	at := Point{TXID: prev.TXID(), State: prev.Post, Time: prev.Header.Time}
	cut := CutError{Staged: LossCut, From: Point{TXID: at.TXID}, To: Point{TXID: last.TXID()}, Replica: c.replica}
	held := cut
	c.mu.Lock()
	c.cutLost = &held
	c.mu.Unlock()
	if err := c.Damaged(context.Background(), at, errors.New("damaged")); err != nil {
		t.Fatalf("Damaged: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, e := range told {
		var full *FullCopyError
		if errors.As(e, &full) {
			return c, full, cut
		}
	}
	t.Fatalf("no full copy told: %v", told)
	return nil, nil, cut
}

// A cut of staged commits across the damaged file is told with the full
// copy of Damaged, not dropped: the part up to the file before it in the
// report of the cut, which the replica holds, and the part after it, which
// only the files moved aside hold, in why (design 6.7, item 17).
func TestDamagedKeepsCutReport(t *testing.T) {
	_, full, cut := damagedWithCut(t)
	at := cut.From.TXID // the cut starts at the last file before the damaged one
	if full.Cut == nil || full.Cut.Staged != LossCut || full.Cut.From.TXID != at || full.Cut.To.TXID != at {
		t.Fatalf("the full copy of Damaged: %v, cut %+v, want the cut of TXID %d", full, full.Cut, at)
	}
	if want := fmt.Sprintf("TXID %d to %d (numbering 0)", at+1, cut.To.TXID); !strings.Contains(full.Why.Error(), want) {
		t.Fatalf("why: %v, want it to name %s", full.Why, want)
	}
}

// Damaged gives the TXIDs after the damaged file out again: a report of a
// cut says the numbering it is of, the one before for a cut told with
// Damaged, the next for one after (design 6.7, item 10).
func TestDamagedReportsGeneration(t *testing.T) {
	c, full, _ := damagedWithCut(t)
	if full.Cut == nil || full.Cut.Generation != 0 {
		t.Fatalf("the cut told with Damaged: %+v", full.Cut)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkCut(vfs.WALCut{}); err != nil {
		t.Fatal(err)
	}
	if c.cutLost == nil || c.cutLost.Generation != 1 || c.cutLost.Replica != c.replica {
		t.Fatalf("a cut after Damaged: %+v, want generation 1 of replica %x", c.cutLost, c.replica)
	}
}

// A full copy read while a writer commits all along is a state the
// database had: it is read in one read transaction. The copy restored
// alone passes integrity_check and holds what one commit left: rows 1 to
// 300+v, each of version v.
func TestFullCopyIsSnapshot(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(i INTEGER PRIMARY KEY, v INTEGER, b BLOB)")
	// The rows spread over some hundred pages, and each commit changes
	// every one: version v of each row, and one row more.
	run(t, db, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) "+
		"INSERT INTO t SELECT i, 0, printf('%0900d', i) FROM n")
	step(t, c)
	stop := make(chan struct{})
	var commits atomic.Int64
	done := make(chan error, 1)
	go func() {
		for v := 1; ; v++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := commitVersion(db, v); err != nil {
				done <- err
				return
			}
			commits.Add(1)
		}
	}()
	for range 10 {
		was := commits.Load()
		c.mu.Lock()
		err := c.fullCopy(errors.New("a full copy for the test"))
		c.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		if commits.Load() == was {
			t.Log("no commit during the copy")
		}
		files, err := c.StagedFiles()
		if err != nil {
			t.Fatal(err)
		}
		full := files[len(files)-1]
		if !full.Header.Full {
			t.Fatal("the last staged file is not a full copy")
		}
		checkCopy(t, full)
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("%d commits", commits.Load())
	step(t, c)
	sameAs(t, c, name)
}

// commitVersion sets every row of t to version v and adds row 300+v, in
// one commit.
func commitVersion(db *sql.DB, v int) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE t SET v = ?", v); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (?, ?, printf('%0900d', ?))", 300+v, v, 300+v); err != nil {
		return err
	}
	return tx.Commit()
}

// checkCopy restores the full file f alone, and checks it is a database
// the writer of TestFullCopyIsSnapshot left.
func checkCopy(t *testing.T, f StagedFile) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "copy.db")
	o, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	r, err := os.Open(f.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	dec, err := lsr.NewDecoder(r)
	if err != nil {
		t.Fatal(err)
	}
	for {
		p, err := dec.Next()
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if _, err := o.WriteAt(p.Data, int64(p.Pgno-1)*int64(f.Header.PageSize)); err != nil {
			t.Fatal(err)
		}
	}
	if err := o.Truncate(int64(f.Header.Pages) * int64(f.Header.PageSize)); err != nil {
		t.Fatal(err)
	}
	if got := fileState(t, o, f.Header.PageSize); got != f.Post {
		t.Fatalf("TXID %d: the copy restores to %v, its header says %v", f.TXID(), got, f.Post)
	}
	o.Close()
	conn, err := csqlite.Open(out, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, q := range []struct{ sql, want string }{
		{"PRAGMA integrity_check", "ok"},
		{"SELECT count(*) = max(i) AND min(i) = 1 AND count(DISTINCT v) = 1 AND max(i) = 300 + max(v) FROM t", "1"},
		{"SELECT count(*) FROM t WHERE b != printf('%0900d', i)", "0"},
	} {
		s, _, err := conn.Prepare(q.sql)
		if err != nil {
			t.Fatalf("TXID %d: %s: %v", f.TXID(), q.sql, err)
		}
		row, err := s.Step()
		var got string
		if err == nil && row {
			got, err = s.ColumnText(0)
		}
		s.Finalize()
		if err != nil || got != q.want {
			t.Fatalf("TXID %d: %s gives %q (%v), want %q", f.TXID(), q.sql, got, err, q.want)
		}
	}
}

// The folder aside a start or Damaged moves staged files into is made and
// synced in the folder above it before the first file moves, and the files
// moved are on disk, synced with the folders they left, before the move is
// told (Options.OnMoved): a power loss never leaves a moved file under no
// name. A move at the same time and for the same reason as one before
// takes a folder of its own, never the one told before.
func TestAsideEventDirNeverReused(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	opt := testOptions(t)
	fixed := time.UnixMilli(1_700_000_000_000)
	opt.Now = func() time.Time { return fixed }
	var mu sync.Mutex
	var moves []Moved
	var ops []string
	opt.OnMoved = func(m Moved) {
		mu.Lock()
		moves = append(moves, m)
		ops = append(ops, "told "+m.Dir)
		mu.Unlock()
	}
	SetTrace(func(c Change) {
		mu.Lock()
		defer mu.Unlock()
		switch c.Kind {
		case ChangeDirSync:
			ops = append(ops, "sync "+c.Path)
		case ChangeRename:
			ops = append(ops, "move "+c.To)
		}
	})
	defer SetTrace(nil)
	// Every start moves every staged file aside, and copies the database
	// whole.
	asideAll := func(l Local) (Plan, error) {
		last := l.Staged[len(l.Staged)-1]
		p := Plan{How: Full, Replica: last.Header.Replica, At: Point{TXID: last.TXID(), State: last.Post}, Why: errors.New("a full copy for the test")}
		for _, e := range l.Entries {
			p.Aside = append(p.Aside, Aside{Name: e.Name, Why: "for the test"})
		}
		return p, nil
	}
	c := open(t, name, opt)
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	stageAndClose := func() {
		run(t, db, "INSERT INTO t VALUES (1)")
		step(t, c)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	stageAndClose()
	opt.Start = asideAll
	for range 2 {
		c = open(t, name, opt)
		stageAndClose()
	}
	c = open(t, name, opt)
	for range 2 {
		for range 3 {
			run(t, db, "INSERT INTO t VALUES (2)")
			step(t, c)
		}
		files, err := c.StagedFiles()
		if err != nil {
			t.Fatal(err)
		}
		prev := files[len(files)-3]
		if err := c.Damaged(context.Background(), Point{TXID: prev.TXID(), State: prev.Post, Time: prev.Header.Time}, errors.New("damaged")); err != nil {
			t.Fatalf("Damaged: %v", err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(moves) != 5 {
		t.Fatalf("%d moves told, want 3 by starts and 2 by Damaged: %v", len(moves), moves)
	}
	aside, top := AsideDir(c.path), c.path+"-replica"
	seen := map[string]bool{}
	for _, m := range moves {
		if seen[m.Dir] {
			t.Errorf("the folder %s is told twice", m.Dir)
		}
		seen[m.Dir] = true
		// The files told are still there.
		for _, f := range m.Files {
			if _, err := os.Stat(filepath.Join(m.Dir, f.Name)); err != nil {
				t.Errorf("a file moved aside: %v", err)
			}
		}
		first, last := -1, -1
		for i, op := range ops {
			if strings.HasPrefix(op, "move "+m.Dir+string(filepath.Separator)) {
				if first < 0 {
					first = i
				}
				last = i
			}
		}
		told := slices.Index(ops, "told "+m.Dir)
		if first < 0 || told < last {
			t.Fatalf("%s: moves %d to %d, told at %d: %v", m.Dir, first, last, told, ops)
		}
		if !slices.Contains(ops[:first], "sync "+aside) {
			t.Errorf("%s: no sync of %s before the first move", m.Dir, aside)
		}
		for _, d := range []string{m.Dir, top, c.dir} {
			if !slices.Contains(ops[last:told], "sync "+d) {
				t.Errorf("%s: no sync of %s between the last move and the move told: %v", m.Dir, d, ops[last:told])
			}
		}
	}
}

// asOutsideProgram makes the connections of this process, until restore,
// checkpoint the database name as a program outside the driver does while
// no process replicates it, which does not look at the staging folder: its
// lock file goes aside meanwhile, when no process holds it. While one does,
// nothing changes.
func asOutsideProgram(t testing.TB, name string) (restore func()) {
	t.Helper()
	lock := replhook.LockFile(name)
	if _, err := os.Stat(lock); err != nil || replhook.Held(name) {
		return func() {}
	}
	if err := os.Rename(lock, lock+".outside"); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.Rename(lock+".outside", lock); err != nil {
			t.Fatal(err)
		}
	}
}
