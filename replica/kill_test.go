// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// The kill helper replicates the database named in its environment to the
// URL there while it writes to it, until it is killed.
const (
	killEnvDB  = "REPLICA_TEST_KILL_DB"
	killEnvURL = "REPLICA_TEST_KILL_URL"
	// killEnvStall, when set, is how long each sync of the WAL waits after
	// the helper is ready, as a disk shared with busy programs can.
	killEnvStall = "REPLICA_TEST_KILL_STALL"
)

// Writers 0 to 3 commit transactions of rowsPerTx rows, all with the same
// k, and delete those of k-50: every k of a writer has rowsPerTx rows or
// none. Writer 9 inserts one row at a time, merged by group commit. The
// spiller writes a transaction too large for the page cache, which spills
// to the WAL, and rolls it back.
const rowsPerTx = 5

func killHelper(name, url string) int {
	fail := func(err error) int {
		fmt.Println("error:", err)
		return 1
	}
	// What held the helper goes to the test as it happens, so that it is
	// there after the kill: the calls on the files of the database, the WAL
	// and the staging that took over 5ms or are under way, those of SQLite
	// and those of the capturer, the stalls of the process and the pauses of
	// the collector (testrecord), and the requests to the store that took
	// over 20ms.
	var rec testrecord.Record
	vfs.SetIOWatch(rec.IOWatch(filepath.Dir(name)))
	capture.SetIOWatch(rec.IOWatch(filepath.Dir(name)))
	rec.StartBeat()
	rec.Send(os.Stdout)
	api, _, err := Store{URL: url, AllowHTTP: true}.open()
	if err != nil {
		return fail(fmt.Errorf("the store: %w", err))
	}
	r, err := New(context.Background(), name, config{
		URL:          url,
		AllowHTTP:    true,
		SyncInterval: 20 * time.Millisecond,
		OnError: func(err error) {
			// Only this process writes: the WAL is always followed.
			if errors.Is(err, capture.ErrFullCopy) {
				fmt.Println("error:", err)
				os.Exit(1)
			}
			fmt.Fprintln(os.Stderr, "replica:", err)
		},
		api: timedStore{api, &rec},
	})
	if err != nil {
		return fail(fmt.Errorf("start: %w", err))
	}
	defer r.Close()
	db, err := sql.Open("sqlite", "file:"+name+"?_pragma=cache_size(-64)")
	if err != nil {
		return fail(err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS t(w INTEGER, k INTEGER, pad BLOB);
		CREATE INDEX IF NOT EXISTS tk ON t(w, k);
		CREATE TABLE IF NOT EXISTS u(pad BLOB)`); err != nil {
		return fail(fmt.Errorf("making the tables: %w", err))
	}
	// The tables are in the replica before the first kill.
	if err := r.Sync(context.Background()); err != nil {
		return fail(fmt.Errorf("first sync: %w", err))
	}
	if stall, err := time.ParseDuration(os.Getenv(killEnvStall)); err == nil {
		until := time.Now().Add(stall)
		vfs.SetFault(func(path string, op vfs.Op) int {
			if op == vfs.OpSync && filepath.Base(path) == filepath.Base(name)+"-wal" {
				time.Sleep(time.Until(until))
			}
			return vfs.OK
		})
	}
	fmt.Println("ready")
	// Each TXID as it is confirmed: the head of the replica holds it.
	go func() {
		var last uint64
		for {
			if txid := r.Status().Latest.TXID; txid > last {
				fmt.Println("confirmed", txid)
				last = txid
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	errs := make(chan error)
	for w := range 4 {
		go func() {
			var k int
			if err := db.QueryRow(`SELECT coalesce(max(k), 0) FROM t WHERE w = ?`, w).Scan(&k); err != nil {
				errs <- err
				return
			}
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
		if err := db.QueryRow(`SELECT coalesce(max(k), 0) FROM t WHERE w = 9`).Scan(&k); err != nil {
			errs <- err
			return
		}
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

// timedStore records in rec the requests to the store that took over 20ms:
// the puts of the staged files and of the head, and the reads of the head.
type timedStore struct {
	storeAPI
	rec *testrecord.Record
}

func (s timedStore) took(start time.Time, what, key string, err error) {
	if d := time.Since(start); d > 20*time.Millisecond {
		s.rec.Add(start, start.Add(d), "a %s of %s to the store took %s (%v)", what, path.Base(key), testrecord.MS(d), err)
	}
}

func (s timedStore) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	start := time.Now()
	etag, err := s.storeAPI.PutObject(ctx, key, body, size, opt)
	s.took(start, "PUT", key, err)
	return etag, err
}

func (s timedStore) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	start := time.Now()
	etag, err := s.storeAPI.PutBytes(ctx, key, b, opt)
	s.took(start, "PUT", key, err)
	return etag, err
}

func (s timedStore) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	start := time.Now()
	b, etag, err := s.storeAPI.GetObject(ctx, key, limit)
	s.took(start, "GET", key, err)
	return b, etag, err
}

// TestKill kills a process that writes and replicates, many times. After
// each kill the replica restores a database at a commit: whole, with every
// transaction there entirely or not at all, never a transaction that did
// not commit, with every TXID the process saw confirmed, and with the
// commits made well before the kill. The next process goes on from the
// replica without a full copy. At the end the replica restores the database
// exactly.
func TestKill(t *testing.T) {
	if testing.Short() {
		t.Skip("kills processes")
	}
	cfg := testConfig(t)
	otherProcess(t, cfg)
	cr, err := cfg.Credentials.Credentials(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(t.TempDir(), "kill.db")
	// A store far away (S3_TEST_ENDPOINT) may fall behind the files staged
	// each 20 ms, which go up one at a time: the lag is logged, not checked.
	remote := os.Getenv("S3_TEST_ENDPOINT") != ""
	// What held the helpers, as they sent it (killHelper), and what held
	// this process: its stalls and the pauses of its collector.
	var helper, here testrecord.Record
	here.Beat(t)
	for round := range 10 {
		began := time.Now()
		cmd := exec.Command(exe, "-test.run=^$")
		cmd.Env = append(os.Environ(), killEnvDB+"="+name, killEnvURL+"="+cfg.URL,
			"AWS_ACCESS_KEY_ID="+cr.AccessKeyID, "AWS_SECRET_ACCESS_KEY="+cr.SecretAccessKey, "AWS_SESSION_TOKEN=")
		// In round 1 the commits wait for the disk the first 2.5 seconds.
		if round == 1 {
			cmd.Env = append(cmd.Env, killEnvStall+"=2.5s")
		}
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
				if !helper.Receive(r.Text()) {
					lines <- r.Text()
				}
			}
		}()
		if line := <-lines; line != "ready" {
			cmd.Process.Kill()
			cmd.Wait()
			for range lines {
			}
			t.Fatalf("round %d: the helper said %q before it was ready, %v after it started. What held it:\n%s", round, line, time.Since(began), helper.During(began, time.Now()))
		}
		// Kill at a random time 2.5 to 4 seconds after the first commit
		// reported, so that some commits must be in the replica: those
		// reported more than safe before the kill, SyncInterval and an
		// upload ago. Not counted from ready: each commit syncs the WAL, and
		// on a disk shared with busy programs the first one can take seconds.
		const safe = 2 * time.Second
		var killAt <-chan time.Time
		first := time.After(time.Minute)
		var commits []int
		var times []time.Time
		var confirmed uint64 // the last TXID the helper saw confirmed
	read:
		for {
			select {
			case line, ok := <-lines:
				if !ok {
					cmd.Wait()
					t.Fatalf("round %d: the helper stopped", round)
				}
				if s, ok := strings.CutPrefix(line, "confirmed "); ok {
					if confirmed, err = strconv.ParseUint(s, 10, 64); err != nil {
						cmd.Process.Kill()
						cmd.Wait()
						t.Fatalf("round %d: the helper said %q", round, line)
					}
					continue
				}
				k, err := strconv.Atoi(strings.TrimPrefix(line, "committed "))
				if err != nil {
					cmd.Process.Kill()
					cmd.Wait()
					t.Fatalf("round %d: the helper said %q", round, line)
				}
				commits, times = append(commits, k), append(times, time.Now())
				if killAt == nil {
					killAt = time.After(safe + time.Duration(500+rand.IntN(1500))*time.Millisecond)
					first = nil
				}
			case <-killAt:
				break read
			case <-first:
				cmd.Process.Kill()
				cmd.Wait()
				t.Fatalf("round %d: no commit reported in a minute", round)
			}
		}
		cmd.Process.Kill()
		killed := time.Now()
		cmd.Wait()
		for range lines {
		}

		out, txid := restoreTo(t, cfg, restoreAt{})
		k := checkKill(t, out)
		// Confirmed is confirmed, however slow the disk or the store.
		if txid < confirmed {
			t.Fatalf("round %d: the replica restores TXID %d, the helper saw TXID %d confirmed before the kill", round, txid, confirmed)
		}
		// A commit reported safe before the kill is in the replica, and one
		// reported earlier by the time the disk held the helper since: the
		// time its reads, writes and syncs over 5ms of the database, the WAL
		// and the staged files were under way, which held its commits, its
		// staging and its uploads alike. Nothing else gives time.
		bound, uploaded := 0, 0
		var upAt time.Time
		for i, at := range times {
			if killed.Sub(at) > safe {
				bound = commits[i]
			}
			if io := helper.IODuring(at, killed); killed.Sub(at) > safe+io {
				uploaded, upAt = commits[i], at
			}
		}
		if k < bound && !remote {
			// From the first commit the replica does not hold.
			from := times[slices.IndexFunc(commits, func(c int) bool { return c > k })]
			here.Pauses(began)
			what := fmt.Sprintf("The reads, writes and syncs of the helper over 5ms ran for %v of the %v from the first commit the replica does not hold to the kill. What held the helper then:\n%s\nAnd this process:\n%s",
				helper.IODuring(from, killed), killed.Sub(from), helper.During(from, killed), here.During(from, killed))
			if k < uploaded {
				t.Fatalf("round %d: the replica holds writer 0 to k=%d, k=%d was committed %v before the kill, and the disk held the helper %v of that time. %s", round, k, uploaded, killed.Sub(upAt), helper.IODuring(upAt, killed), what)
			}
			t.Logf("round %d: the disk held the helper: the replica holds writer 0 to k=%d, k=%d was committed %v before the kill. %s", round, k, bound, safe, what)
		}
		t.Logf("round %d: TXID %d, %d confirmed, writer 0 at k=%d, %d commits reported, k=%d reported %v before the kill", round, txid, confirmed, k, len(commits), bound, safe)
	}
	r := newReplica(t, name, cfg)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies at the end", n)
	}
	// What the last round staged goes up first: Close tries for 10 seconds
	// only, which a store far away may not be enough for.
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// Close checkpointed: the file is the database.
	out, _ := restoreTo(t, cfg, restoreAt{})
	sameFile(t, out, name)
	checkKill(t, name)
}

// checkKill opens the database name and checks that it is whole, holds
// every transaction entirely or not at all, and nothing of the
// transactions rolled back. It returns the last k of writer 0.
func checkKill(t *testing.T, name string) int {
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
