// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// trackEnv, set to 1, runs the whole suite with TrackSQL on (TestMain), to
// show that counting changes no result.
const trackEnv = "SQLITE_TEST_TRACKSQL"

// trackOn turns TrackSQL on for a test, with the counts from zero, and puts
// the switch back as the suite runs at its end.
func trackOn(t *testing.T) {
	t.Helper()
	TrackSQL(true)
	ResetSQLStats()
	t.Cleanup(func() {
		TrackSQL(os.Getenv(trackEnv) == "1")
		ResetSQLStats()
	})
}

// findSQL is the entry of text on the file at path, if any.
func findSQL(r SQLReport, path, text string) (SQLStat, bool) {
	for _, s := range r.Statements {
		if s.Path == path && s.SQL == text {
			return s, true
		}
	}
	return SQLStat{}, false
}

// sqlStat is the entry of text on the file at path now, which must be there.
func sqlStat(t *testing.T, path, text string) SQLStat {
	t.Helper()
	s, ok := findSQL(SQLStats(), path, text)
	if !ok {
		t.Fatalf("no entry for %q on %q", text, path)
	}
	return s
}

// coarse says the clock moves in steps of up to 15.6 ms, as on windows: a
// short call can take 0 (docs/reference/stats.md).
var coarse = runtime.GOOS == "windows"

// timed checks that s timed its calls: no part longer than the whole, and
// time spent where the clock can see it.
func timed(t *testing.T, s SQLStat) {
	t.Helper()
	if s.Time < s.LockWaitTime+s.BatchTime || s.MaxTime > s.Time || s.Calls > 0 && s.MaxTime < s.Time/time.Duration(s.Calls) {
		t.Errorf("times do not add up: %+v", s)
	}
	if !coarse && s.Calls > 0 && s.Time <= 0 {
		t.Errorf("no time: %+v", s)
	}
}

// trackDB opens a database file with a table q of the numbers 1 to 10, and
// gives the path the counts name it by.
func trackDB(t *testing.T, dsn string) (*sql.DB, string) {
	t.Helper()
	db := mOpen(t, dsn)
	mExec(t, db, "CREATE TABLE q(x)")
	mExec(t, db, "WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 10) INSERT INTO q SELECT v FROM n")
	return db, statsOf(t, db).path
}

// Queries of conn.QueryContext count each call, kept or prepared, the rows
// the program read, and what SQLite did.
func TestTrackSQLQuery(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	ResetSQLStats()
	const scan = "SELECT x FROM q WHERE x > 4"
	for range 3 {
		rows, err := db.Query(scan)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := rows.Close(); err != nil || n != 6 {
			t.Fatalf("%d rows, %v", n, err)
		}
	}
	s := sqlStat(t, path, scan)
	// 10 rows: 9 steps forward past the first, on each of 3 calls.
	if s.Calls != 3 || s.Errors != 0 || s.RowsReturned != 18 || s.RowsChanged != 0 || s.FullScanSteps != 27 ||
		s.Sorts != 0 || s.VMSteps == 0 || s.LockWaitTime != 0 || s.BatchTime != 0 || s.Reprepares != 0 {
		t.Errorf("scan: %+v", s)
	}
	timed(t, s)

	// QueryRow reads one row and closes the rest. A sort is counted.
	const sorted = "SELECT x FROM q ORDER BY x DESC"
	for range 2 {
		var x int
		if err := db.QueryRow(sorted).Scan(&x); err != nil || x != 10 {
			t.Fatal(x, err)
		}
	}
	if s := sqlStat(t, path, sorted); s.Calls != 2 || s.RowsReturned != 2 || s.Sorts != 2 {
		t.Errorf("sorted: %+v", s)
	}
	// The first call prepared, the others found the statement kept.
	if st := fileStats(t, path); st.Statements.Hits < 3 {
		t.Errorf("no query found its statement kept: %+v", st.Statements)
	}
	r := SQLStats()
	if !r.On || r.Since.IsZero() || r.Evicted != 0 {
		t.Errorf("report: on %v, since %v, evicted %d", r.On, r.Since, r.Evicted)
	}
	for i := 1; i < len(r.Statements); i++ {
		if r.Statements[i].Time > r.Statements[i-1].Time {
			t.Fatalf("not the most time first: %+v", r.Statements)
		}
	}
}

// A *sql.Stmt counts its queries and writes.
func TestTrackSQLStmt(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	const ins, sel = "INSERT INTO q(x) VALUES (?)", "SELECT x FROM q WHERE x = ?"
	is, err := db.Prepare(ins)
	if err != nil {
		t.Fatal(err)
	}
	defer is.Close()
	qs, err := db.Prepare(sel)
	if err != nil {
		t.Fatal(err)
	}
	defer qs.Close()
	for i := range 5 {
		if _, err := is.Exec(100 + i); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 4 {
		var x int
		if err := qs.QueryRow(1 + i).Scan(&x); err != nil {
			t.Fatal(err)
		}
	}
	if s := sqlStat(t, path, ins); s.Calls != 5 || s.RowsChanged != 5 || s.RowsReturned != 0 || s.VMSteps == 0 {
		t.Errorf("insert: %+v", s)
	}
	s := sqlStat(t, path, sel)
	if s.Calls != 4 || s.RowsReturned != 4 || s.FullScanSteps != 0+1+2+3 {
		t.Errorf("select: %+v", s)
	}
	timed(t, s)
}

// Writes of Exec count each call, kept or prepared, and each statement of
// an Exec of several under its own text.
func TestTrackSQLExec(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	const ins = "INSERT INTO q(x) VALUES (?)"
	for i := range 20 {
		if _, err := db.Exec(ins, i); err != nil {
			t.Fatal(err)
		}
	}
	s := sqlStat(t, path, ins)
	if s.Calls != 20 || s.RowsChanged != 20 || s.VMSteps == 0 || s.VMSteps%20 != 0 || s.LockWaitTime != 0 || s.BatchTime != 0 {
		t.Errorf("insert: %+v", s)
	}
	timed(t, s)
	if st := fileStats(t, path); st.Statements.Hits < 19 {
		t.Errorf("the write was not kept: %+v", st.Statements)
	}

	const two = "INSERT INTO q(x) VALUES (1); UPDATE q SET x = x + 100 WHERE x = 1"
	if _, err := db.Exec(two); err != nil {
		t.Fatal(err)
	}
	if s := sqlStat(t, path, "INSERT INTO q(x) VALUES (1);"); s.Calls != 1 || s.RowsChanged != 1 {
		t.Errorf("first of two: %+v", s)
	}
	if s := sqlStat(t, path, " UPDATE q SET x = x + 100 WHERE x = 1"); s.Calls != 1 || s.RowsChanged != 3 {
		t.Errorf("second of two: %+v", s)
	}
	if _, ok := findSQL(SQLStats(), path, two); ok {
		t.Error("an Exec of two statements counted under its whole text")
	}
}

// A write merged by group commit counts once for its caller, with its wait
// in the queue and the time of the batch that ran it, and SQLite's work for
// it as alone.
func TestTrackSQLMerged(t *testing.T) {
	trackOn(t)
	const n = 16
	db := mOpen(t, mPath(t))
	mExec(t, db, "CREATE TABLE t(x)")
	mExec(t, db, schemaH)
	db.SetMaxIdleConns(n + 1)
	openAll(t, db, n+1)
	path := statsOf(t, db).path
	merged := fileStats(t, path).Writes.Merged
	ResetSQLStats()
	const ins = "INSERT INTO t(x) VALUES (?)"
	queue(t, db, n, func(i int) error {
		_, err := db.Exec(ins, i)
		return err
	})
	if m := fileStats(t, path).Writes.Merged - merged; m != n {
		t.Fatalf("%d writes merged, want %d", m, n)
	}
	s := sqlStat(t, path, ins)
	if s.Calls != n || s.Errors != 0 || s.RowsChanged != n || s.VMSteps == 0 {
		t.Errorf("merged: %+v", s)
	}
	if s.LockWaitTime <= 0 || !coarse && s.BatchTime <= 0 {
		t.Errorf("merged, no wait or batch: %+v", s)
	}
	timed(t, s)

	ResetSQLStats()
	for i := range n {
		mExec(t, db, ins, i)
	}
	alone := sqlStat(t, path, ins)
	if alone.Calls != n || alone.RowsChanged != n || alone.LockWaitTime != 0 || alone.BatchTime != 0 {
		t.Errorf("alone: %+v", alone)
	}
	if alone.VMSteps != s.VMSteps || alone.FullScanSteps != s.FullScanSteps {
		t.Errorf("SQLite's work merged %+v, alone %+v", s, alone)
	}
}

// An INSERT ... RETURNING run with Query counts the rows it returned and
// those it changed, also when the program reads only some.
func TestTrackSQLReturning(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	const ret = "INSERT INTO q(x) VALUES (1), (2), (3) RETURNING x"
	rows, err := db.Query(ret)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	rows.Close()
	var x int
	if err := db.QueryRow(ret).Scan(&x); err != nil {
		t.Fatal(err)
	}
	if s := sqlStat(t, path, ret); s.Calls != 2 || s.RowsReturned != 4 || s.RowsChanged != 6 || s.Errors != 0 {
		t.Errorf("returning: %+v", s)
	}
	// A query that changes the schema changed no row.
	const ddl = "CREATE TABLE z(x)"
	rows, err = db.Query(ddl)
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if s := sqlStat(t, path, ddl); s.Calls != 1 || s.RowsChanged != 0 {
		t.Errorf("ddl: %+v", s)
	}
}

// Calls that fail count as calls and errors: a constraint, a context that
// ends in the queue, and the busy timeout.
func TestTrackSQLErrors(t *testing.T) {
	trackOn(t)
	p := mPath(t)
	db, path := trackDB(t, p+"?_pragma=busy_timeout(100)")
	mExec(t, db, "CREATE TABLE u(id INTEGER PRIMARY KEY)")
	mExec(t, db, schemaH)
	const one = "INSERT INTO u(id) VALUES (1)"
	mExec(t, db, one)
	if _, err := db.Exec(one); err == nil {
		t.Fatal("no constraint error")
	}
	if s := sqlStat(t, path, one); s.Calls != 2 || s.Errors != 1 || s.RowsChanged != 1 {
		t.Errorf("constraint: %+v", s)
	}

	const two = "INSERT INTO u(id) VALUES (2)"
	ctx, cancel := context.WithCancel(context.Background())
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, "INSERT INTO h VALUES (1)")
	done := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, two)
		done <- err
	}()
	for waiting() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	cancel()
	err = <-done
	if cerr := tx.Commit(); cerr != nil {
		t.Fatal(cerr)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the context's error", err)
	}
	if s := sqlStat(t, path, two); s.Calls != 1 || s.Errors != 1 || s.LockWaitTime <= 0 || s.BatchTime != 0 {
		t.Errorf("context ended in the queue: %+v", s)
	}

	const three = "INSERT INTO u(id) VALUES (3)"
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(three)
	tx.Rollback()
	if err == nil || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("got %v, want database is locked", err)
	}
	if s := sqlStat(t, path, three); s.Calls != 1 || s.Errors != 1 || s.LockWaitTime < 50*time.Millisecond {
		t.Errorf("busy timeout: %+v", s)
	}
}

// A database in memory has no path.
func TestTrackSQLMemory(t *testing.T) {
	trackOn(t)
	db := mOpen(t, ":memory:")
	db.SetMaxOpenConns(1)
	const sel = "SELECT 1 + 1"
	var x int
	if err := db.QueryRow(sel).Scan(&x); err != nil {
		t.Fatal(err)
	}
	if s := sqlStat(t, "", sel); s.Calls != 1 || s.RowsReturned != 1 {
		t.Errorf("memory: %+v", s)
	}
}

// Reprepares counts the times SQLite prepared a statement again, and an
// EXPLAIN the driver prepares anew before each run counts none below zero.
func TestTrackSQLReprepares(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	db.SetMaxOpenConns(1)
	const sel, plan = "SELECT x FROM q", "EXPLAIN SELECT x FROM q"
	qs, err := db.Prepare(sel)
	if err != nil {
		t.Fatal(err)
	}
	defer qs.Close()
	ps, err := db.Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	run := func(st *sql.Stmt) {
		rows, err := st.Query()
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		run(qs)
		run(ps)
		mExec(t, db, fmt.Sprintf("ALTER TABLE q ADD COLUMN c%d", i))
	}
	if s := sqlStat(t, path, sel); s.Calls != 3 || s.Reprepares != 2 {
		t.Errorf("select: %+v", s)
	}
	if s := sqlStat(t, path, plan); s.Calls != 3 || s.Reprepares < 0 || s.RowsReturned == 0 {
		t.Errorf("explain: %+v", s)
	}
}

// Off counts nothing, on after off starts over, and a call that started on
// is counted to its end.
func TestTrackSQLSwitch(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	const sel = "SELECT x FROM q"
	read := func() {
		rows, err := db.Query(sel)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
		}
		rows.Close()
	}
	TrackSQL(false)
	ResetSQLStats()
	read()
	r := SQLStats()
	if r.On || len(r.Statements) != 0 {
		t.Errorf("off counted: %+v", r)
	}

	TrackSQL(true)
	since := SQLStats().Since
	read()
	if s := sqlStat(t, path, sel); s.Calls != 1 {
		t.Errorf("on: %+v", s)
	}
	TrackSQL(false)
	read()
	if s := sqlStat(t, path, sel); s.Calls != 1 || SQLStats().On {
		t.Errorf("off kept counting, or lost the counts: %+v", s)
	}
	time.Sleep(time.Millisecond)
	TrackSQL(true)
	if r := SQLStats(); len(r.Statements) != 0 || !r.Since.After(since) {
		t.Errorf("on after off did not start over: %+v", r)
	}

	// Rows opened while on are counted as they close, after it went off.
	rows, err := db.Query(sel)
	if err != nil {
		t.Fatal(err)
	}
	TrackSQL(false)
	n := 0
	for rows.Next() {
		n++
	}
	rows.Close()
	if s := sqlStat(t, path, sel); s.Calls != 1 || s.RowsReturned != int64(n) || n != 10 {
		t.Errorf("rows of a call started on: %d rows, %+v", n, s)
	}
}

// ResetSQLStats while calls run loses no count of the calls that start
// after it.
func TestTrackSQLResetWhileRunning(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	ctx, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer stop()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for ctx.Err() == nil {
				var x int
				if err := db.QueryRow("SELECT count(*) FROM q").Scan(&x); err != nil {
					t.Error(err)
					return
				}
				if _, err := db.Exec("INSERT INTO q(x) VALUES (?)", g); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for ctx.Err() == nil {
		ResetSQLStats()
		SQLStats()
		time.Sleep(time.Millisecond)
	}
	wg.Wait()
	ResetSQLStats()
	const sel = "SELECT count(*) FROM q"
	var x int
	if err := db.QueryRow(sel).Scan(&x); err != nil {
		t.Fatal(err)
	}
	if s := sqlStat(t, path, sel); s.Calls != 1 || s.RowsReturned != 1 {
		t.Errorf("after the resets: %+v", s)
	}
}

// The counts stay under 5000 texts and 4 MiB of text: the texts with the
// fewest calls go to make room.
//
// The statements the query cache lets go start a fold in a goroutine of its
// own (foldLater), and a text that needs room while that fold holds the
// reader's mutex counts under "(other)" (TestTrackSQLNoWaitOnReader). Each
// call here waits for that fold, so that every text either keeps its entry
// or is let go.
func TestTrackSQLBound(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	ResetSQLStats()
	calls := map[string]int{}
	total := 0
	for i := range 12000 {
		q := fmt.Sprintf("SELECT %d", i)
		k := 1
		if i%1000 == 0 {
			k = 3 // called more than the others: it stays
		}
		for range k {
			var x int
			if err := db.QueryRow(q).Scan(&x); err != nil {
				t.Fatal(err)
			}
			waitFold(t)
		}
		calls[q] = k
		total += k
	}
	r := SQLStats()
	if len(r.Statements) > maxSQLEntries || r.Evicted == 0 || int(r.Evicted)+len(r.Statements) != 12000 {
		t.Fatalf("%d texts, %d evicted", len(r.Statements), r.Evicted)
	}
	// The texts let go are called once: with them, every call is counted.
	sum := r.Evicted
	for _, s := range r.Statements {
		sum += s.Calls
	}
	if sum != int64(total) {
		t.Fatalf("%d calls counted with the texts let go, %d made", sum, total)
	}
	for _, s := range r.Statements {
		if s.Calls != int64(calls[s.SQL]) {
			t.Fatalf("%+v: %d calls", s, calls[s.SQL])
		}
	}
	for i := 0; i < 12000; i += 1000 {
		if _, ok := findSQL(r, path, fmt.Sprintf("SELECT %d", i)); !ok {
			t.Errorf("SELECT %d, called most, was let go", i)
		}
	}

	// Texts of a kilobyte fill 4 MiB before 5000 texts.
	ResetSQLStats()
	pad := strings.Repeat("x", 1000)
	for i := range 6000 {
		var x int
		if err := db.QueryRow(fmt.Sprintf("SELECT %d -- %s", i, pad)).Scan(&x); err != nil {
			t.Fatal(err)
		}
		waitFold(t)
	}
	r = SQLStats()
	size := 0
	for _, s := range r.Statements {
		size += len(s.SQL)
	}
	if size > maxSQLBytes || r.Evicted == 0 {
		t.Errorf("%d bytes of text in %d texts, %d evicted", size, len(r.Statements), r.Evicted)
	}
}

// A text longer than 4 KiB is kept by its start, its length and a hash: two
// that differ only at the end are two entries.
func TestTrackSQLLongText(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	// é is two bytes: the cut at 4 KiB falls inside one.
	long := "SELECT 1 --- " + strings.Repeat("é", 3000)
	for _, end := range []string{"a", "b", "b"} {
		var x int
		if err := db.QueryRow(long + end).Scan(&x); err != nil {
			t.Fatal(err)
		}
	}
	var got []SQLStat
	for _, s := range SQLStats().Statements {
		if s.Path == path && strings.HasPrefix(s.SQL, "SELECT 1 --- ") {
			got = append(got, s)
		}
	}
	if len(got) != 2 || got[0].Calls+got[1].Calls != 3 {
		t.Fatalf("%d entries: %+v", len(got), got)
	}
	for _, s := range got {
		if len(s.SQL) > maxSQLText+100 || !utf8.ValidString(s.SQL) || !strings.HasPrefix(long, s.SQL[:maxSQLText-1]) ||
			!strings.Contains(s.SQL, fmt.Sprint(len(long)+1, " bytes")) {
			t.Errorf("long text kept as %q", s.SQL[maxSQLText-10:])
		}
	}
}

// When every text has a statement that counts into it, a new text is
// counted under "(other)": no count is lost, and the bound holds.
func TestTrackSQLOther(t *testing.T) {
	trackOn(t)
	db, path := trackDB(t, mPath(t))
	db.SetMaxOpenConns(1)
	ResetSQLStats()
	var stmts []*sql.Stmt
	defer func() {
		for _, st := range stmts {
			st.Close()
		}
	}()
	for i := range maxSQLEntries {
		st, err := db.Prepare(fmt.Sprintf("SELECT %d", i))
		if err != nil {
			t.Fatal(err)
		}
		stmts = append(stmts, st)
		var x int
		if err := st.QueryRow().Scan(&x); err != nil {
			t.Fatal(err)
		}
	}
	const sel = "SELECT 'new'"
	var x string
	for range 2 {
		if err := db.QueryRow(sel).Scan(&x); err != nil {
			t.Fatal(err)
		}
	}
	r := SQLStats()
	if _, ok := findSQL(r, path, sel); ok || len(r.Statements) > maxSQLEntries+1 {
		t.Fatalf("a new text found room: %d texts", len(r.Statements))
	}
	if s, ok := findSQL(r, path, otherSQL); !ok || s.Calls != 2 || s.RowsReturned != 2 {
		t.Fatalf("other: %+v", s)
	}
	// Once those statements are gone, their texts can go.
	for _, st := range stmts {
		st.Close()
	}
	stmts = nil
	// Closing them started a fold, which holds the reader's mutex: a text
	// that comes meanwhile counts under otherSQL.
	waitFold(t)
	const sel2 = "SELECT 'newer'"
	if err := db.QueryRow(sel2).Scan(&x); err != nil {
		t.Fatal(err)
	}
	r = SQLStats()
	if s, ok := findSQL(r, path, sel2); !ok || s.Calls != 1 || r.Evicted == 0 {
		t.Errorf("no room made: %+v, %d evicted", s, r.Evicted)
	}
}

// Many writers and readers while the counts are read, started over and
// turned on and off: for the race detector, and every write is there.
func TestTrackSQLRace(t *testing.T) {
	trackOn(t)
	db, _ := trackDB(t, mPath(t))
	ctx, stop := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer stop()
	var wrote atomic.Int64
	var wg sync.WaitGroup
	for g := range 64 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				q := "INSERT INTO q(x) VALUES (?)"
				if i%8 == 0 {
					q = fmt.Sprintf("INSERT INTO q(x) VALUES (?) -- %d %d", g, i)
				}
				if _, err := db.Exec(q, g); err != nil {
					t.Error(err)
					return
				}
				wrote.Add(1)
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for ctx.Err() == nil {
				rows, err := db.Query("SELECT x FROM q LIMIT 50")
				if err != nil {
					t.Error(err)
					return
				}
				for rows.Next() {
				}
				rows.Close()
			}
		})
	}
	wg.Go(func() {
		for ctx.Err() == nil {
			SQLStats()
		}
	})
	wg.Go(func() {
		for ctx.Err() == nil {
			ResetSQLStats()
			time.Sleep(5 * time.Millisecond)
		}
	})
	wg.Go(func() {
		for i := 0; ctx.Err() == nil; i++ {
			TrackSQL(i%2 == 0)
			time.Sleep(3 * time.Millisecond)
		}
		TrackSQL(true)
	})
	wg.Wait()
	if n := mCount(t, db, "SELECT count(*) FROM q"); int64(n) != 10+wrote.Load() {
		t.Errorf("%d rows, want %d", n, 10+wrote.Load())
	}
}

// fileStats is what Stats reports of the file at path.
func fileStats(t *testing.T, path string) FileStats {
	t.Helper()
	for _, f := range Stats().Files {
		if f.Path == path {
			return f
		}
	}
	t.Fatalf("no file %q in Stats", path)
	return FileStats{}
}

// The rows of an INSERT ... RETURNING give the write lock back as they
// close, and their connection then runs the writes that queued meanwhile as
// a batch: RowsChanged stays that of the RETURNING, and its Time takes in
// that batch, as for a write that gives the lock back.
func TestTrackSQLReturningThenBatch(t *testing.T) {
	trackOn(t)
	const n = 4
	db := mOpen(t, mPath(t))
	mExec(t, db, "CREATE TABLE t(x)")
	db.SetMaxIdleConns(n + 2)
	openAll(t, db, n+2)
	path := statsOf(t, db).path
	merged := fileStats(t, path).Writes.Merged
	ResetSQLStats()
	const ret = "INSERT INTO t(x) VALUES (1), (2), (3), (4), (5) RETURNING x"
	rows, err := db.Query(ret)
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, n)
	for i := range n {
		go func() {
			_, err := db.Exec("INSERT INTO t(x) VALUES (?)", i)
			errs <- err
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for waiting() < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d wait", waiting(), n)
		}
		time.Sleep(time.Millisecond)
	}
	for rows.Next() {
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if m := fileStats(t, path).Writes.Merged - merged; m != n {
		t.Fatalf("%d writes merged, want %d", m, n)
	}
	if s := sqlStat(t, path, ret); s.Calls != 1 || s.RowsReturned != 5 || s.RowsChanged != 5 {
		t.Errorf("returning: %+v", s)
	}
	if s := sqlStat(t, path, "INSERT INTO t(x) VALUES (?)"); s.Calls != n || s.RowsChanged != n {
		t.Errorf("merged: %+v", s)
	}
}

// waitFold waits for the fold that untrack may have started.
func waitFold(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for sqlReg.Load().folding.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the fold never ended")
		}
		time.Sleep(time.Millisecond)
	}
}
