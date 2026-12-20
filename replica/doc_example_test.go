// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/s3test"
)

// The examples of docs/backup/replication.md, each run by a test below.
// TestDocExamples checks that each Go block of the doc is in this file as
// it is.

// docStore is the test store as the docs reach theirs: a URL of a path of
// its own, and the credentials in the environment. The test runs in a
// folder of its own, the "machine", where app.db is.
func docStore(t *testing.T) (url string, store replica.Store) {
	t.Helper()
	cfg, prefix := s3test.Store(t)
	c, err := cfg.Credentials.Credentials(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", c.AccessKeyID)
	t.Setenv("AWS_SECRET_ACCESS_KEY", c.SecretAccessKey)
	t.Setenv("AWS_SESSION_TOKEN", c.SessionToken)
	url = fmt.Sprintf("s3://%s/%sapp.db?endpoint=%s&region=%s", cfg.Bucket, prefix, queryEscape(cfg.Endpoint), cfg.Region)
	if !strings.HasPrefix(cfg.Endpoint, "http://127.0.0.1") {
		t.Skip("the examples run against a store on this machine")
	}
	machine(t)
	// The locks a replication that stopped keeps until the process ends go
	// before the folders of the test are removed: windows removes no open
	// file.
	t.Cleanup(capture.LetKeptGo)
	return url, replica.Store{URL: url}
}

func queryEscape(s string) string { return url.QueryEscape(s) }

// machine moves the test to a folder of its own, a machine with no
// database yet.
func machine(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
}

// runApp is the start of the docs, then work.
func runApp(ctx context.Context, url string, work func(db *sql.DB) error) error {
	db, err := sqlite.Open("app.db")
	if err != nil {
		return err
	}
	defer db.Close()
	if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
		return err
	}
	return work(db)
}

// runSQLApp is the start of the docs with database/sql, then work.
func runSQLApp(ctx context.Context, url string, work func(db *sql.DB) error) error {
	db, err := sql.Open("sqlite", "app.db")
	if err != nil {
		return err
	}
	defer db.Close()
	if err := sqlite.OptimizePool(db); err != nil { // optional: the pool of sqlite.Open
		return err
	}
	if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
		return err
	}
	return work(db)
}

// write inserts into t and waits for the store, as a request whose write
// must not be lost would.
func write(ctx context.Context, db *sql.DB, x string) (replica.Point, error) {
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS t(x); INSERT INTO t VALUES (?)", x); err != nil {
		return replica.Point{}, err
	}
	p, err := replica.SyncNow(ctx, db)
	return p, err
}

// rowsOf is the x of the rows of t in the database name, in order, "" when
// it has no table t.
func rowsOf(t *testing.T, name string) string {
	t.Helper()
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var s string
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name = 't'").Scan(&n); err != nil {
		t.Fatal(err)
	} else if n == 0 {
		return ""
	}
	if err := db.QueryRow("SELECT coalesce(group_concat(x, ','), '') FROM (SELECT x FROM t ORDER BY rowid)").Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

// restoreTakeOver is the Restore of the docs that takes the replica over
// on a new machine.
func restoreTakeOver(ctx context.Context, store replica.Store) (replica.Point, error) {
	p, err := replica.Restore(ctx, "app.db", store, replica.TakeOver())
	return p, err
}

// moveAside moves the database at name with its -wal and -shm to name+to,
// as a person does before Restore. The files that are not there are left
// out.
func moveAside(t *testing.T, name, to string) {
	t.Helper()
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Rename(name+s, name+to+s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}

// startAlways is the start of the docs on a machine with no disk that
// lasts.
func startAlways(ctx context.Context, db *sql.DB, store replica.Store) error {
	err := replica.Start(ctx, db, store, replica.RestoreIfEmpty())
	return err
}

// The start, its sql.Open twin, and a new machine, which takes the replica
// over with Restore and TakeOver after its first start was refused.
func TestDocStart(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	err := runApp(ctx, url, func(db *sql.DB) error {
		p, err := write(ctx, db, "a")
		if err == nil && p.TXID == 0 {
			err = errors.New("no TXID")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	machine(t)
	err = runSQLApp(ctx, url, func(*sql.DB) error { return nil })
	var ow *replica.OtherWriterError
	if !errors.As(err, &ow) {
		t.Fatalf("Start on a new machine: %v, want ErrOtherWriter", err)
	}
	// The refused start left the empty database sqlite.Open made.
	if _, err := restoreTakeOver(ctx, store); err == nil {
		t.Fatal("Restore over the empty database of the refused start")
	}
	moveAside(t, "app.db", ".empty")
	if _, err := restoreTakeOver(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := runApp(ctx, url, func(db *sql.DB) error { _, err := write(ctx, db, "b"); return err }); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "app.db"); got != "a,b" {
		t.Fatalf("the new machine has %q", got)
	}
}

// A machine with no disk that lasts restores at each start.
// One that kept its disk goes on as it is, and a database written by hand
// goes after the replica as a full copy.
func TestDocAlwaysByHand(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	if err := runApp(ctx, url, func(db *sql.DB) error { _, err := write(ctx, db, "a"); return err }); err != nil {
		t.Fatal(err)
	}
	machine(t)
	db, err := sqlite.Open("app.db")
	if err != nil {
		t.Fatal(err)
	}
	if err := startAlways(ctx, db, store); err != nil {
		t.Fatal(err)
	}
	if _, err := write(ctx, db, "b"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	// Written by hand while the program was stopped.
	byHand, err := csqlite.Open("app.db", csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := byHand.Exec("INSERT INTO t VALUES ('by hand')"); err != nil {
		t.Fatal(err)
	}
	byHand.Close()
	err = runApp(ctx, url, func(db *sql.DB) error {
		_, err := replica.SyncNow(ctx, db)
		return err
	})
	if err != nil {
		t.Fatalf("Start after a write by hand: %v", err)
	}
	if _, err := replica.RestoreFile(ctx, "copy.db", store); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "copy.db"); got != "a,b,by hand" {
		t.Fatalf("the replica holds %q", got)
	}
}

// restoreFork is the copy of the docs of the replica at the fork point of
// a machine taken over, and of its latest state.
func restoreFork(ctx context.Context, store replica.Store, fork replica.ForkPoint) error {
	if _, err := replica.RestoreFile(ctx, "base.db", store, replica.AtTXID(fork.TXID)); err != nil {
		return err
	}
	if _, err := replica.RestoreFile(ctx, "latest.db", store); err != nil {
		return err
	}
	return nil
}

// A machine taken over while it ran: its writes after the fork stay on its
// disk, its writes stop, RemoveLocal moves its database aside with the fork
// point, and the replica restores at the fork and at its end.
func TestDocBringBack(t *testing.T) {
	ctx := t.Context()
	_, store := docStore(t)
	old, err := filepath.Abs("app.db")
	if err != nil {
		t.Fatal(err)
	}
	dbOld, err := sqlite.Open(old)
	if err != nil {
		t.Fatal(err)
	}
	defer dbOld.Close()
	if err := replica.Start(ctx, dbOld, store); err != nil {
		t.Fatal(err)
	}
	if _, err := write(ctx, dbOld, "a"); err != nil {
		t.Fatal(err)
	}
	// The new machine takes over while the old one runs.
	machine(t)
	if _, err := restoreTakeOver(ctx, store); err != nil {
		t.Fatal(err)
	}
	dbNew, err := sqlite.Open("app.db")
	if err != nil {
		t.Fatal(err)
	}
	defer dbNew.Close()
	if err := replica.Start(ctx, dbNew, store); err != nil {
		t.Fatal(err)
	}
	if _, err := write(ctx, dbNew, "b"); err != nil {
		t.Fatal(err)
	}
	// The old machine writes, finds it was taken over, and stops writing.
	if _, err := write(ctx, dbOld, "c"); !errors.Is(err, replica.ErrTakenOver) {
		t.Fatalf("a write of the old machine: %v, want ErrTakenOver", err)
	}
	if _, err := dbOld.ExecContext(ctx, "INSERT INTO t VALUES ('d')"); !errors.Is(err, replica.ErrStopped) {
		t.Fatalf("a write after: %v, want ErrStopped", err)
	}
	dbOld.Close()
	// On the old machine, once its program stopped. The lock of the staging
	// folder of a replicator taken over stays until its process ends: a
	// copy of the files stands for what a new process finds.
	stopped := t.TempDir()
	if err := os.CopyFS(stopped, os.DirFS(filepath.Dir(old))); err != nil {
		t.Fatal(err)
	}
	t.Chdir(stopped)
	rm, err := removeLocal(ctx, store)
	if err != nil || rm.MovedTo == "" || rm.Fork == nil {
		t.Fatalf("RemoveLocal: %+v %v, want the database moved aside with the fork", rm, err)
	}
	if err := restoreFork(ctx, store, *rm.Fork); err != nil {
		t.Fatal(err)
	}
	// The old machine stopped before a write of the head named "a": the
	// fork point it left on its disk is a lower bound, before "a".
	base := "a"
	if rm.Fork.LowerBound {
		base = ""
	}
	for name, want := range map[string]string{"base.db": base, "latest.db": "a,b", filepath.Join(rm.MovedTo, "app.db"): "a,c"} {
		if got := rowsOf(t, name); got != want {
			t.Errorf("%s holds %q, want %q", name, got, want)
		}
	}
}

// Status gives a replica.State.
var _ func(*sql.DB) (replica.State, error) = replica.Status

// health is the health check of the docs.
func health(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s, err := replica.Status(db)
		if err != nil || s.Err != nil || s.Lag > time.Minute {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
}

// The health check answers 200 while replication keeps up, and the
// shutdown uploads the last write.
func TestDocHealthShutdown(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	err := runApp(ctx, url, func(db *sql.DB) error {
		rec := httptest.NewRecorder()
		health(db)(rec, httptest.NewRequest("GET", "/health", nil))
		if rec.Code != http.StatusOK {
			return fmt.Errorf("health: %d", rec.Code)
		}
		srv := &http.Server{}
		if _, err := db.ExecContext(ctx, "CREATE TABLE t(x); INSERT INTO t VALUES ('last')"); err != nil {
			return err
		}
		srv.Shutdown(ctx) // stop taking requests first
		db.Close()        // replication ends with it, uploading what is left
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replica.RestoreFile(ctx, "copy.db", store); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "copy.db"); got != "last" {
		t.Fatalf("the replica holds %q", got)
	}
}

// before is the look at an earlier state of the docs.
func before(ctx context.Context, store replica.Store, t time.Time) (replica.Point, error) {
	p, err := replica.RestoreFile(ctx, "before.db", store, replica.At(t))
	return p, err
}

// A copy of the state before a bad write, which a Start refuses: the
// database only goes forward.
func TestDocBefore(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	var at time.Time
	err := runApp(ctx, url, func(db *sql.DB) error {
		if _, err := write(ctx, db, "good"); err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond)
		at = time.Now()
		time.Sleep(5 * time.Millisecond)
		_, err := write(ctx, db, "bad")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := before(ctx, store, at); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "before.db"); got != "good" {
		t.Fatalf("the copy holds %q", got)
	}
	if got := rowsOf(t, "app.db"); got != "good,bad" {
		t.Fatalf("the database holds %q", got)
	}
}

// fold is the collation of the docs: case-blind.
func fold(a, b string) int { return strings.Compare(strings.ToLower(a), strings.ToLower(b)) }

// copyFolded is the copy of the docs of a database whose index uses fold.
func copyFolded(ctx context.Context, store replica.Store) (replica.Point, error) {
	p, err := replica.RestoreFile(ctx, "copy.db", store, replica.DriverOptions(sqlite.WithCollation("fold", fold)))
	return p, err
}

// An index on a collation of the program restores with DriverOptions.
func TestDocDriverOptions(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	db, err := sqlite.Open("app.db", sqlite.WithCollation("fold", fold))
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Start(ctx, db, store); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE t(x); CREATE INDEX t_x ON t(x COLLATE fold); INSERT INTO t VALUES ('B'), ('a')"); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.SyncNow(ctx, db); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, err := replica.RestoreFile(ctx, "plain.db", replica.Store{URL: url}); err == nil {
		t.Fatal("RestoreFile without the collation")
	}
	if _, err := copyFolded(ctx, store); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "copy.db"); got != "B,a" {
		t.Fatalf("the copy holds %q", got)
	}
}

// verify is the check of the docs.
func verify(ctx context.Context, store replica.Store) (replica.Point, error) {
	p, err := replica.Verify(ctx, store)
	return p, err
}

// removeLocal is the replacing of the local database of the docs.
func removeLocal(ctx context.Context, store replica.Store) (replica.Removal, error) {
	rm, err := replica.RemoveLocal(ctx, "app.db", store)
	return rm, err
}

// Verify restores the latest state. A database put in place by hand is
// refused by Start, and RemoveLocal moves it aside, as the replica does not
// hold it: Restore with TakeOver puts the replica in its place.
func TestDocVerifyRemoveLocal(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	var last replica.Point
	err := runApp(ctx, url, func(db *sql.DB) error {
		var err error
		last, err = write(ctx, db, "a")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if p, err := verify(ctx, store); err != nil || p.TXID != last.TXID {
		t.Fatalf("Verify: %+v %v, want TXID %d", p, err, last.TXID)
	}
	machine(t)
	// Put in place by hand: by another program, as a write of this one
	// through the driver would make Start fail.
	byHand, err := csqlite.Open("app.db", csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := byHand.Exec("PRAGMA journal_mode=WAL; CREATE TABLE t(x); INSERT INTO t VALUES ('by hand')"); err != nil {
		t.Fatal(err)
	}
	byHand.Close()
	// A new machine with a database of its own: refused, as another writer.
	if err := runApp(ctx, url, func(*sql.DB) error { return nil }); !errors.Is(err, replica.ErrOtherWriter) {
		t.Fatalf("Start: %v, want ErrOtherWriter", err)
	}
	rm, err := removeLocal(ctx, store)
	if err != nil || rm.MovedTo == "" {
		t.Fatalf("RemoveLocal: %+v %v", rm, err)
	}
	if got := rowsOf(t, filepath.Join(rm.MovedTo, "app.db")); got != "by hand" {
		t.Fatalf("moved aside: %q", got)
	}
	// Its staging folder went with it: Restore takes the replica over.
	if _, err := restoreTakeOver(ctx, store); err != nil {
		t.Fatal(err)
	}
	if err := runApp(ctx, url, func(*sql.DB) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "app.db"); got != "a" {
		t.Fatalf("restored %q", got)
	}
}

// several is the example of several databases.
func several(ctx context.Context, urlOf func(name string) string) error {
	for _, name := range []string{"app.db", "events.db"} {
		db, err := sqlite.Open(name)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := replica.Start(ctx, db, replica.Store{URL: urlOf(name)}); err != nil {
			return err
		}
	}
	return nil
}

// Several databases, each with a replica of its own.
func TestDocSeveral(t *testing.T) {
	ctx := t.Context()
	url, _ := docStore(t)
	// Each file at a path of its own beside app.db.
	urlOf := func(name string) string { return strings.Replace(url, "/app.db?", "/"+name+"?", 1) }
	if err := several(ctx, urlOf); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"app.db", "events.db"} {
		if _, err := replica.Verify(ctx, replica.Store{URL: urlOf(name)}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// goBlocks are the Go blocks of the markdown file path, each a list of its
// lines trimmed, without the empty ones.
func goBlocks(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var blocks [][]string
	var block []string
	in := false
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		switch {
		case !in && line == "```go":
			in, block = true, nil
		case in && line == "```":
			in = false
			blocks = append(blocks, block)
		case in && line != "":
			block = append(block, line)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return blocks
}

// code is line without its comment, or "" for a line that is a comment.
func code(line string) string {
	if strings.HasPrefix(line, "//") {
		return ""
	}
	if i := strings.Index(line, " //"); i >= 0 {
		return line[:i]
	}
	return line
}

// Each Go block of docs/backup/replication.md is in this file as it is, with its
// comments, so that each example of the doc is one that a test runs. The
// blocks of the Chinese doc are the same code, with their comments
// translated.
func TestDocExamples(t *testing.T) {
	blocks := goBlocks(t, filepath.Join("..", "docs", "backup", "replication.md"))
	if len(blocks) == 0 {
		t.Fatal("docs/backup/replication.md has no Go block")
	}
	src, err := os.ReadFile("doc_example_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, l := range strings.Split(string(src), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	for _, b := range blocks {
		found := false
		for i := range lines {
			if i+len(b) <= len(lines) && slices.Equal(lines[i:i+len(b)], b) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("this block of docs/backup/replication.md is not in doc_example_test.go as it is:\n%s", strings.Join(b, "\n"))
		}
	}
	zh := goBlocks(t, filepath.Join("..", "docs", "backup", "replication.zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/backup/replication.zh-CN.md has %d Go blocks, docs/backup/replication.md %d", len(zh), len(blocks))
	}
	for i := range blocks {
		var en, cn []string
		for _, l := range blocks[i] {
			if c := code(l); c != "" {
				en = append(en, c)
			}
		}
		for _, l := range zh[i] {
			if c := code(l); c != "" {
				cn = append(cn, c)
			}
		}
		if !slices.Equal(en, cn) {
			t.Errorf("Go block %d of docs/backup/replication.zh-CN.md is not the code of docs/backup/replication.md:\n%s", i+1, strings.Join(cn, "\n"))
		}
	}
}

// The events of replication go to the log of the program in one line.
func TestDocOnEvent(t *testing.T) {
	ctx := t.Context()
	_, store := docStore(t)
	var b bytes.Buffer
	was := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, nil)))
	defer slog.SetDefault(was)
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	replica.Start(ctx, db, store, replica.OnEvent(func(e replica.Event) {
		slog.Info("replica", "event", e)
	}))
	if s, err := replica.Status(db); err != nil || s.Phase != replica.PhaseReplicating {
		t.Fatalf("Status: %+v %v", s, err)
	}
}

// A machine with a database of its own is refused, and keeps it as the
// docs say: moved aside, Restore with TakeOver, put back. The next Start
// puts it after the replica as a full copy.
func TestDocAccept(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	if err := runApp(ctx, url, func(db *sql.DB) error { _, err := write(ctx, db, "a"); return err }); err != nil {
		t.Fatal(err)
	}
	machine(t)
	mine, err := csqlite.Open("app.db", csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := mine.Exec("PRAGMA journal_mode=wal; CREATE TABLE t(x); INSERT INTO t VALUES ('mine')"); err != nil {
		t.Fatal(err)
	}
	mine.Close()
	err = runApp(ctx, url, func(*sql.DB) error { return nil })
	var ow *replica.OtherWriterError
	if !errors.As(err, &ow) {
		t.Fatalf("Start on a machine with its own database: %v, want ErrOtherWriter", err)
	}
	moveAside(t, "app.db", ".mine")
	if _, err := restoreTakeOver(ctx, store); err != nil {
		t.Fatal(err)
	}
	moveAside(t, "app.db", ".restored")
	if err := os.Rename("app.db.mine", "app.db"); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"-wal", "-shm"} {
		if err := os.Rename("app.db.mine"+s, "app.db"+s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	err = runApp(ctx, url, func(db *sql.DB) error {
		_, err := replica.SyncNow(ctx, db)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replica.RestoreFile(ctx, "copy.db", store); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "copy.db"); got != "mine" {
		t.Fatalf("the replica holds %q", got)
	}
}

// startSyncCommit is the start of the docs that makes each write wait
// until it is in the store.
func startSyncCommit(ctx context.Context, db *sql.DB, url string) error {
	err := replica.Start(ctx, db, replica.Store{URL: url}, replica.SyncCommit())
	return err
}

// With SyncCommit, a write that returned is in the store: a copy made right
// after, with the program still running, holds it.
func TestDocSyncCommit(t *testing.T) {
	ctx := t.Context()
	url, store := docStore(t)
	db, err := sqlite.Open("app.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := startSyncCommit(ctx, db, url); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE t(x); INSERT INTO t VALUES ('a')"); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.RestoreFile(ctx, "copy.db", store); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(t, "copy.db"); got != "a" {
		t.Fatalf("the copy holds %q", got)
	}
}
