// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The kill helper stages the changes of the database named in its
// environment while it writes to it, until it is killed.
const killEnv = "CAPTURE_TEST_KILL_DB"

// killSlowEnv, when set, is how long each sync of the staging folder of the
// kill helper waits first, as on a disk that syncs slowly.
const killSlowEnv = "CAPTURE_TEST_KILL_SLOW"

// Writers 0 to 3 commit transactions of rowsPerTx rows, all with the same
// k, and delete those of k-50: every k of a writer has rowsPerTx rows or
// none. Writer 9 inserts one row at a time, merged by group commit. The
// spiller writes a transaction too large for the page cache, which spills
// to the WAL, and rolls it back.
const rowsPerTx = 5

func TestMain(m *testing.M) {
	if name := os.Getenv(killEnv); name != "" {
		os.Exit(killHelper(name))
	}
	os.Exit(m.Run())
}

func killHelper(name string) int {
	fail := func(err error) int {
		fmt.Println("error:", err)
		return 1
	}
	// When the capturer reads the WAL and names a file, in order with the
	// commits (killEvent), once the helper said it is ready.
	var said atomic.Bool
	captureHook = func(start bool) {
		switch {
		case !said.Load():
		case start:
			fmt.Println("read")
		default:
			fmt.Println("done")
		}
	}
	if d, err := time.ParseDuration(os.Getenv(killSlowEnv)); err == nil && d > 0 {
		syncDir = func(dir string) error {
			time.Sleep(d)
			return syncDirFS(dir)
		}
	}
	c, err := Open(context.Background(), name, Options{
		Interval:         5 * time.Millisecond,
		CheckpointFrames: 64,
		OnError: func(err error) {
			// Only this process writes: the WAL is always followed.
			if errors.Is(err, ErrFullCopy) {
				fmt.Println("error:", err)
				os.Exit(1)
			}
			fmt.Fprintln(os.Stderr, "capture:", err)
		},
	})
	if err != nil {
		return fail(err)
	}
	db, err := sql.Open("sqlite", "file:"+name+"?_pragma=cache_size(-64)")
	if err != nil {
		return fail(err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS t(w INTEGER, k INTEGER, pad BLOB);
		CREATE INDEX IF NOT EXISTS tk ON t(w, k);
		CREATE TABLE IF NOT EXISTS u(pad BLOB)`); err != nil {
		return fail(err)
	}
	// The tables are staged before the kill, however soon it comes: check
	// reads them.
	if err := c.Sync(context.Background()); err != nil {
		return fail(err)
	}
	fmt.Println("ready", c.FullCopies())
	said.Store(true)
	SetTrace(func(ch Change) {
		if ch.Kind != ChangeRename {
			return
		}
		if _, txid, ok := parseName(filepath.Base(ch.To)); ok {
			fmt.Println("placed", int(txid))
		}
	})
	// The clock of the helper: a line each tick it runs, none while the
	// machine does not run it.
	go func() {
		for {
			time.Sleep(tick)
			fmt.Println("tick")
		}
	}()
	errs := make(chan error)
	for w := range 4 {
		go func() {
			var k int
			db.QueryRow(`SELECT coalesce(max(k), 0) FROM t WHERE w = ?`, w).Scan(&k)
			for k++; ; k++ {
				tx, err := db.Begin()
				if err != nil {
					errs <- err
					return
				}
				for range rowsPerTx {
					if _, err := tx.Exec(`INSERT INTO t VALUES (?, ?, randomblob(300))`, w, k); err != nil {
						errs <- err
						return
					}
				}
				if _, err := tx.Exec(`DELETE FROM t WHERE w = ? AND k = ?`, w, k-50); err != nil {
					errs <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errs <- err
					return
				}
				if w == 0 {
					fmt.Println("committed", k)
				}
			}
		}()
	}
	go func() {
		var k int
		db.QueryRow(`SELECT coalesce(max(k), 0) FROM t WHERE w = 9`).Scan(&k)
		for k++; ; k++ {
			if _, err := db.Exec(`INSERT INTO t VALUES (9, ?, randomblob(50))`, k); err != nil {
				errs <- err
				return
			}
		}
	}()
	go func() {
		for {
			tx, err := db.Begin()
			if err != nil {
				errs <- err
				return
			}
			if _, err := tx.Exec(`WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 100) INSERT INTO u SELECT randomblob(4000) FROM s`); err != nil {
				errs <- err
				return
			}
			time.Sleep(time.Millisecond)
			tx.Rollback()
		}
	}()
	return fail(<-errs)
}

// TestKill kills a process that writes and stages, many times. After each
// kill the staged files rebuild a database at a commit: whole, with every
// transaction there entirely or not at all, never a transaction that did
// not commit, and with each commit made before a step read the WAL, as
// checkKill checks. The next process goes on from the staged files without
// a full copy. At the end the staged files rebuild the database exactly.
func TestKill(t *testing.T) { testKill(t, 12, 0) }

// TestKillSlowDisk is TestKill on a disk where each sync of the staging
// folder takes 500 ms: a commit is staged later, by the step after it, but
// no less.
func TestKillSlowDisk(t *testing.T) { testKill(t, 4, 500*time.Millisecond) }

// testKill kills the helper rounds times, its folder syncs slowed by slow.
func testKill(t *testing.T, rounds int, slow time.Duration) {
	if testing.Short() {
		t.Skip("kills processes")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(t.TempDir(), "kill.db")
	for round := range rounds {
		cmd := exec.Command(exe, "-test.run=^$")
		cmd.Env = append(os.Environ(), killEnv+"="+name, killSlowEnv+"="+slow.String())
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := make(chan string)
		go func() {
			defer close(lines)
			r := bufio.NewScanner(stdout)
			for r.Scan() {
				lines <- r.Text()
			}
		}()
		if line := <-lines; line != "ready 0" {
			cmd.Process.Kill()
			cmd.Wait()
			t.Fatalf("round %d: the helper said %q, want ready with no full copy", round, line)
		}
		// Kill at a random time after the first commit.
		wait := time.Duration(50+rand.IntN(400)) * time.Millisecond
		if slow > 0 {
			// As late as can be: the commits of the first step wait longest.
			wait = 450 * time.Millisecond
		}
		killAt := time.Now().Add(wait)
		var events []killEvent
	read:
		for {
			select {
			case line, ok := <-lines:
				if !ok {
					cmd.Wait()
					t.Fatalf("round %d: the helper stopped", round)
				}
				e, ok := parseKillEvent(line)
				if !ok {
					cmd.Process.Kill()
					cmd.Wait()
					t.Fatalf("round %d: the helper said %q", round, line)
				}
				events = append(events, e)
			case <-time.After(time.Until(killAt)):
				break read
			}
		}
		cmd.Process.Kill()
		cmd.Wait()
		// What the helper said before it died, read after the kill.
		for line := range lines {
			if e, ok := parseKillEvent(line); ok {
				events = append(events, e)
			}
		}

		out, txid := rebuild(t, StageDir(realPath(t, name)))
		k := check(t, out)
		if err := checkKill(events, txid, k); err != nil {
			t.Fatalf("round %d: the staged files end at TXID %d, writer 0 at k=%d: %v", round, txid, k, err)
		}
		t.Logf("round %d: TXID %d, writer 0 at k=%d, %d events", round, txid, k, len(events))
	}
	c := open(t, name, testOptions(t))
	if c.FullCopies() != 0 {
		t.Fatalf("%d full copies at the end", c.FullCopies())
	}
	step(t, c)
	sameAs(t, c, name)
	check(t, name)
}

// realPath is name as SQLite names it, its folder's symbolic links
// resolved.
func realPath(t *testing.T, name string) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(filepath.Dir(name))
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, filepath.Base(name))
}

// check opens the database name and checks that it is whole, holds every
// transaction entirely or not at all, and nothing of the transactions
// rolled back. It returns the last k of writer 0.
func check(t *testing.T, name string) int {
	t.Helper()
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check: %q %v", ok, err)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM u`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d rows of transactions rolled back (%v)", n, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM (SELECT w, k FROM t WHERE w < 9 GROUP BY w, k HAVING count(*) != ?)`, rowsPerTx).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d transactions not whole (%v)", n, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM (SELECT k FROM t WHERE w = 9 GROUP BY k HAVING count(*) != 1)`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d single-row commits not whole (%v)", n, err)
	}
	var k int
	if err := db.QueryRow(`SELECT coalesce(max(k), 0) FROM t WHERE w = 0`).Scan(&k); err != nil {
		t.Fatal(err)
	}
	return k
}

// A killEvent is a line of the kill helper: a commit of writer 0 (n is its
// k), a capture that starts to read the WAL or ends, a staged file placed
// under its name (n is its TXID), or a tick of the helper's clock. The
// helper prints them in the order they happen.
type killEvent struct {
	what string // "committed", "read", "done", "placed", "tick"
	n    int
}

func parseKillEvent(line string) (killEvent, bool) {
	what, n, _ := strings.Cut(line, " ")
	e := killEvent{what: what}
	switch what {
	case "read", "done", "tick":
		return e, n == ""
	case "committed", "placed":
		var err error
		e.n, err = strconv.Atoi(n)
		return e, err == nil
	}
	return e, false
}

// tick is the time between two ticks of the helper, and idleTicks the most
// ticks the capturer may spend out of a capture while a commit waits: 300 ms
// of the helper's running, for Interval and the step's lock.
const (
	tick      = 10 * time.Millisecond
	idleTicks = 30
)

// checkKill checks the staged files of a killed helper, which end at TXID
// txid and hold writer 0 up to k, against what the helper said (events)
// from ready to its kill.
//
// A capture reads the WAL after the file before it was placed: a commit
// said before the file txid-1 was placed is in the files up to txid. How
// long a capture takes is the disk's (it creates, writes, syncs and renames
// a file and syncs its folder), and is not bounded here. While a commit not
// staged waits, the capturer must not stay out of a capture for idleTicks
// ticks. The time the machine does not run the helper has no ticks.
func checkKill(events []killEvent, txid uint64, k int) error {
	placed := -1
	for i, e := range events {
		if e.what == "placed" && uint64(e.n) < txid {
			placed = i
		}
	}
	for _, e := range events[:placed+1] {
		if e.what == "committed" && e.n > k {
			return fmt.Errorf("k=%d was committed before TXID %d was placed, and is not staged", e.n, uint64(events[placed].n))
		}
	}
	// Whether the capturer is out of a capture: a capture that started
	// before ready ends first.
	idle := true
	for _, e := range events {
		if e.what == "read" || e.what == "done" {
			idle = e.what == "read"
			break
		}
	}
	waiting, ticks := false, 0
	for _, e := range events {
		switch {
		case e.what == "read":
			idle, ticks = false, 0
		case e.what == "done":
			idle, ticks = true, 0
		case e.what == "committed" && e.n > k:
			waiting = true
		case e.what == "tick" && idle && waiting:
			if ticks++; ticks >= idleTicks {
				return fmt.Errorf("the capturer was out of a capture for %d ticks of %v while k=%d waited", ticks, tick, k+1)
			}
		}
	}
	return nil
}

// TestCheckKill checks checkKill on made-up helpers: a slow capture passes,
// and so does a helper the machine stops, but a capturer idle while a
// commit waits fails, and so does a file placed after a commit it should
// hold.
func TestCheckKill(t *testing.T) {
	parse := func(s string) []killEvent {
		var events []killEvent
		for _, f := range strings.Split(s, ",") {
			f = strings.TrimSpace(f)
			if n, err := strconv.Atoi(f); err == nil {
				// A number alone is that many ticks.
				for range n {
					events = append(events, killEvent{what: "tick"})
				}
				continue
			}
			e, ok := parseKillEvent(f)
			if !ok {
				t.Fatalf("event %q", f)
			}
			events = append(events, e)
		}
		return events
	}
	for _, c := range []struct {
		name   string
		events string
		txid   uint64
		k      int
		ok     bool
	}{
		{"slow capture", "read, committed 1, placed 2, 100, done", 2, 0, true},
		{"never idle long", "committed 1, read, placed 2, done, 29, read, 100", 2, 0, true},
		{"capture under way at ready", "committed 1, 50, done, read", 1, 0, true},
		{"stopped by the machine", "committed 1, read, placed 2, done, 5", 2, 0, true},
		{"idle", "committed 1, read, placed 2, done, 30", 2, 0, false},
		{"idle since ready", "committed 1, 30", 1, 0, false},
		{"idle before the commit", "read, placed 2, done, 29, committed 1, 29", 2, 0, true},
		{"idle, nothing waits", "committed 1, read, placed 2, done, 30", 2, 1, true},
		{"missed", "committed 1, read, placed 2, done, read, placed 3, done", 3, 0, false},
		{"in the next", "read, committed 1, placed 2, done, read, placed 3", 3, 1, true},
	} {
		err := checkKill(parse(c.events), c.txid, c.k)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
