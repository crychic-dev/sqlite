// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// Last, then a read of the program's own table, then Follow from the
// position Last gave: what the writers committed is in the read or handed
// over by Follow, while they write all along, each row and its message in
// one transaction. A round for each of a few starts of the reader.
func TestFollowLastThenRead(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "items", Retain(time.Hour))
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	write := func(ctx context.Context) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		res, err := tx.ExecContext(ctx, `INSERT INTO items DEFAULT VALUES`)
		if err != nil {
			return err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		if err := q.PublishTx(ctx, tx, []byte(strconv.FormatInt(id, 10))); err != nil {
			return err
		}
		return tx.Commit()
	}
	followed := 0
	for round := range 8 {
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for range 4 {
			wg.Go(func() {
				for ctx.Err() == nil {
					if err := write(ctx); err != nil && ctx.Err() == nil {
						errs <- err
						return
					}
				}
			})
		}
		time.Sleep(time.Duration(rand.IntN(30)) * time.Millisecond)
		pos := last(t, q)
		seen := map[int64]bool{}
		rows, err := db.Query(`SELECT id FROM items`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			seen[id] = true
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Duration(rand.IntN(30)) * time.Millisecond)
		cancel()
		wg.Wait()
		select {
		case err := <-errs:
			t.Fatal(err)
		default:
		}
		var top int64
		if err := db.QueryRow(`SELECT max(id) FROM items`).Scan(&top); err != nil {
			t.Fatal(err)
		}
		complete := func() bool {
			for id := int64(1); id <= top; id++ {
				if !seen[id] {
					return false
				}
			}
			return true
		}
		if !complete() {
			fctx, fcancel := context.WithTimeout(t.Context(), 10*time.Second)
			err := q.Follow(fctx, pos, func(ms []*Message, _ Pos) error {
				for _, m := range ms {
					id, err := strconv.ParseInt(string(m.Body), 10, 64)
					if err != nil {
						return err
					}
					seen[id] = true
					followed++
				}
				if complete() {
					return errEnough
				}
				return nil
			})
			fcancel()
			if !errors.Is(err, errEnough) {
				var missing []int64
				for id := int64(1); id <= top && len(missing) < 10; id++ {
					if !seen[id] {
						missing = append(missing, id)
					}
				}
				t.Fatalf("round %d: Follow: %v, rows in neither the read nor Follow: %v", round, err, missing)
			}
		}
	}
	if followed == 0 {
		t.Fatal("no row came by Follow: the writers wrote nothing after the reads")
	}
}

// auditLogged records in table audit every message ever logged, with its
// queue, in the transaction that published it: as its INSERT logged it,
// as Publish does, or as the trigger _logged did.
func auditLogged(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, s := range []string{
		`CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY, queue TEXT NOT NULL)`,
		`CREATE TRIGGER IF NOT EXISTS audit_logged AFTER UPDATE OF logged ON ` + defaultTable + `
			WHEN NEW.logged BEGIN INSERT OR IGNORE INTO audit VALUES (NEW.id, NEW.queue); END`,
		`CREATE TRIGGER IF NOT EXISTS audit_inserted AFTER INSERT ON ` + defaultTable + `
			WHEN NEW.logged BEGIN INSERT OR IGNORE INTO audit VALUES (NEW.id, NEW.queue); END`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
}

// audited gives the IDs of the messages of queue ever logged above from and
// up to to.
func audited(t *testing.T, db *sql.DB, queue string, from, to int64) []int64 {
	t.Helper()
	var out []int64
	for _, s := range column(t, db, `SELECT id FROM audit WHERE queue = ? AND id > ? AND id <= ? ORDER BY id`, queue, from, to) {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}

// churn runs, until ctx ends, what changes a queue that keeps messages:
// publishers in two processes, also in long transactions, handlers that
// take messages at random, rounds of cleanup that run all the time, and a
// subscription removed and made again. It also runs extra, when not nil,
// in a loop of each process. It gives the first error of each.
func churn(ctx context.Context, wg *sync.WaitGroup, qs []*Queue, extra func(q *Queue) error) *sync.Map {
	var errs sync.Map
	fail := func(where string, err error) {
		if err != nil && ctx.Err() == nil {
			errs.LoadOrStore(where, err)
		}
	}
	name := qs[0].name
	for i, q := range qs {
		wg.Go(func() {
			for ctx.Err() == nil {
				fail(fmt.Sprint("publish", i), q.Publish(ctx, []byte("x")))
				time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
			}
		})
		wg.Go(func() {
			for ctx.Err() == nil {
				tx, err := q.db.BeginTx(ctx, nil)
				if err != nil {
					fail("begin", err)
					continue
				}
				for range 3 {
					fail("publishtx", q.PublishTx(ctx, tx, []byte("tx")))
				}
				time.Sleep(time.Duration(rand.IntN(60)) * time.Millisecond)
				fail("commit", tx.Commit())
				time.Sleep(20 * time.Millisecond)
			}
		})
		wg.Go(func() {
			for ctx.Err() == nil {
				_, err := q.db.ExecContext(ctx, `DELETE FROM `+deliveries+` WHERE (msg, sub) IN (
					SELECT msg, sub FROM `+deliveries+` WHERE queue = ? AND (abs(random()) % 3) = 0 LIMIT 5)`, name)
				fail("ack", err)
				time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
			}
		})
		wg.Go(func() {
			for ctx.Err() == nil {
				fail(fmt.Sprint("clean", i), q.clean(ctx))
				time.Sleep(time.Duration(rand.IntN(15)) * time.Millisecond)
			}
		})
		if extra != nil {
			wg.Go(func() {
				for ctx.Err() == nil {
					fail(fmt.Sprint("extra", i), extra(q))
				}
			})
		}
	}
	wg.Go(func() {
		q := qs[len(qs)-1]
		for ctx.Err() == nil {
			time.Sleep(300 * time.Millisecond)
			if s, err := q.Subscription(ctx, "b"); err == nil {
				fail("unsubscribe", s.Unsubscribe(ctx))
			}
			time.Sleep(100 * time.Millisecond)
			_, err := q.Subscribe(ctx, "b")
			fail("subscribe", err)
		}
	})
	return &errs
}

// A reader that keeps up within the retain never gets ErrGap, while
// messages are published, handled and cleaned up at random in two
// processes, and gets every message logged after its position once, in
// order: a fast reader, and one that takes a while with each batch.
func TestFollowKeepsUp(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(fmt.Sprint("slow ", slow), func(t *testing.T) {
			d := 300 * time.Millisecond
			nap := 2
			if slow {
				d, nap = time.Second, 40
			}
			path := filepath.Join(t.TempDir(), "q.db")
			db1 := openPath(t, path)
			db2 := openPath(t, path)
			q1 := newQueue(t, db1, "kept", Retain(d))
			q2 := newQueue(t, db2, "kept", Retain(d))
			auditLogged(t, db1)
			subscribe(t, q1, "a", "b")
			start := last(t, q2)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			errs := churn(ctx, &wg, []*Queue{q1, q2}, nil)
			var read []int64
			at := start
			err := q2.Follow(ctx, start, func(ms []*Message, p Pos) error {
				for _, m := range ms {
					read = append(read, m.ID)
				}
				at = p
				time.Sleep(time.Duration(rand.IntN(nap)) * time.Millisecond)
				return nil
			})
			wg.Wait()
			errs.Range(func(k, v any) bool {
				t.Errorf("%v: %v", k, v)
				return true
			})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Follow: %v, after %d messages", err, len(read))
			}
			// Nothing writes now: read up to the end.
			end := last(t, q2)
			if end.w > at.w {
				_, at = followTo(t, end, at, &read, q2)
			}
			if !slices.IsSorted(read) || len(slices.Compact(slices.Clone(read))) != len(read) {
				t.Fatalf("the IDs read are not increasing")
			}
			want := audited(t, db1, "kept", start.w, at.w)
			if !slices.Equal(read, want) {
				t.Fatalf("read %d messages, %d were logged after the position", len(read), len(want))
			}
			t.Logf("read %d messages", len(read))
			if !slow {
				retainFinalCheck(t, db1, q1, d)
			}
		})
	}
}

// followTo reads qs from pos until its watermark reaches end.w, adding the
// IDs to read, and gives the last batch's position.
func followTo(t *testing.T, end, pos Pos, read *[]int64, qs ...*Queue) ([]int64, Pos) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := Follow(ctx, pos, func(ms []*Message, p Pos) error {
		for _, m := range ms {
			*read = append(*read, m.ID)
		}
		pos = p
		if p.w >= end.w {
			return errEnough
		}
		return nil
	}, qs...)
	if !errors.Is(err, errEnough) {
		t.Fatalf("Follow to the end: %v", err)
	}
	return *read, pos
}

// retainFinalCheck checks no message is kept by mistake: none below
// trim_from without a delivery, and once every delivery is gone and a last
// message is past its retain, only that one is left, which Retain(0) then
// deletes.
func retainFinalCheck(t *testing.T, db *sql.DB, q *Queue, d time.Duration) {
	t.Helper()
	waitRounds()
	_, _, from := queueRow(t, db, q.name)
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+` AS m WHERE queue = ? AND logged AND id < ?
		AND NOT EXISTS (SELECT 1 FROM `+deliveries+` WHERE msg = m.id)`, q.name, from); n != 0 {
		t.Errorf("%d logged messages with no delivery below trim_from %d", n, from)
	}
	if _, err := db.Exec(`DELETE FROM `+deliveries+` WHERE queue = ?`, q.name); err != nil {
		t.Fatal(err)
	}
	q = newQueue(t, db, q.name, Retain(d))
	publish(t, q, "last")
	if _, err := db.Exec(`DELETE FROM `+deliveries+` WHERE queue = ?`, q.name); err != nil {
		t.Fatal(err)
	}
	clean(t, q)
	pastRetain(d)
	clean(t, q)
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+` WHERE queue = ?`, q.name); n != 1 {
		r, to, f := queueRow(t, db, q.name)
		t.Errorf("after the last message passed its retain, %d messages left, want 1 (retain %d trimmed_to %d trim_from %d)", n, r, to, f)
	}
	q = newQueue(t, db, q.name, Retain(0))
	clean(t, q)
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+` WHERE queue = ?`, q.name); n != 0 {
		t.Errorf("after Retain(0), %d messages left", n)
	}
}

// While both processes set Retain on, off and to other values at random, a
// reader never misses a message without knowing: each run of Follow hands
// over every message logged after the position it started from, up to the
// last position it gave, and a run that cannot goes on returns ErrGap, or
// fails as the queue keeps none. The reader then starts again from Last.
func TestFollowRetainFlips(t *testing.T) {
	const d = 40 * time.Millisecond
	path := filepath.Join(t.TempDir(), "q.db")
	db1 := openPath(t, path)
	db2 := openPath(t, path)
	q1 := newQueue(t, db1, "kept", Retain(d))
	q2 := newQueue(t, db2, "kept", Retain(d))
	auditLogged(t, db1)
	subscribe(t, q1, "a")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := churn(ctx, &wg, []*Queue{q1, q2}, func(q *Queue) error {
		v := []time.Duration{0, d, 2 * d, time.Hour}[rand.IntN(4)]
		_, err := New(ctx, q.db, "kept", Retain(v))
		time.Sleep(time.Duration(rand.IntN(80)) * time.Millisecond)
		return err
	})
	type run struct {
		from, to Pos
		read     []int64
	}
	var runs []run
	gaps, off := 0, 0
	for ctx.Err() == nil {
		start, err := q2.Last(ctx)
		if err != nil {
			if ctx.Err() == nil && err.Error() != errNotKept("kept").Error() {
				t.Fatalf("Last: %v", err)
			}
			off++
			time.Sleep(5 * time.Millisecond)
			continue
		}
		r := run{from: start, to: start}
		err = q2.Follow(ctx, start, func(ms []*Message, p Pos) error {
			for _, m := range ms {
				r.read = append(r.read, m.ID)
			}
			r.to = p
			time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
			return nil
		})
		switch {
		case errors.Is(err, ErrGap):
			gaps++
		case ctx.Err() != nil:
		case err.Error() == errNotKept("kept").Error():
			off++
		default:
			t.Fatalf("Follow: %v", err)
		}
		runs = append(runs, r)
	}
	wg.Wait()
	errs.Range(func(k, v any) bool {
		t.Errorf("%v: %v", k, v)
		return true
	})
	total := 0
	for i, r := range runs {
		want := audited(t, db1, "kept", r.from.w, r.to.w)
		if !slices.Equal(r.read, want) {
			missing := []int64{}
			for _, id := range want {
				if !slices.Contains(r.read, id) && len(missing) < 10 {
					missing = append(missing, id)
				}
			}
			t.Fatalf("run %d from %d to %d: read %d messages, %d were logged, missing %v", i, r.from.w, r.to.w, len(r.read), len(want), missing)
		}
		total += len(r.read)
	}
	t.Logf("%d runs, %d messages, %d ErrGap, %d while the queue kept none", len(runs), total, gaps, off)
	retainFinalCheck(t, db1, q1, d)
}
