// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/liustack/sqlite"
)

// openDB opens a new database file. params are more parameters of the DSN,
// such as "_pragma=busy_timeout(200)".
func openDB(t *testing.T, params ...string) *sql.DB {
	t.Helper()
	return openPath(t, filepath.Join(t.TempDir(), "q.db"), params...)
}

func openPath(t *testing.T, path string, params ...string) *sql.DB {
	t.Helper()
	dsn := "file:" + filepath.ToSlash(path)
	if len(params) > 0 {
		dsn += "?" + strings.Join(params, "&")
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// waitRounds waits for the rounds of cleanup that run to end, for a test that
// looks at what is there once none writes.
func waitRounds() {
	cleaners.Range(func(_, c any) bool {
		c.(*cleaner).wait()
		return true
	})
}

func newQueue(t *testing.T, db *sql.DB, name string, opts ...Option) *Queue {
	t.Helper()
	q, err := New(t.Context(), db, name, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func publish(t *testing.T, q *Queue, body string, opts ...PublishOption) {
	t.Helper()
	if err := q.Publish(t.Context(), []byte(body), opts...); err != nil {
		t.Fatal(err)
	}
}

// The tables of the queues of defaultTable, but for the messages: the
// deliveries and the keys kept after their messages.
const (
	deliveries = defaultTable + "_deliveries"
	keysTable  = defaultTable + "_keys"
)

// view is the deliveries of the queues of table, the table of messages,
// each with its message: a row as the tests read it, by the ID of the
// message (id).
func view(table string) string {
	return `(SELECT d.msg AS id, d.queue, d.sub, d.state, d.attempt, d.run_at, d.token, d.error, d.dead_at, d.dead_attempt,
		m.published_at, m.body, m.dedup_key
		FROM ` + table + `_deliveries AS d JOIN ` + table + ` AS m ON m.id = d.msg)`
}

// row is a delivery of the table of deliveries, with its message.
type row struct {
	id                 int64
	queue, sub         string
	state, attempt     int
	runAt, publishedAt int64
	body               []byte
	key, err           sql.NullString
}

// rowsOf gives the deliveries of the queues of table, the table of
// messages, where cond holds, with their messages, by id and then sub.
func rowsOf(t *testing.T, db *sql.DB, table, cond string, args ...any) []row {
	t.Helper()
	rs, err := db.Query(`SELECT id, queue, sub, state, attempt, run_at, published_at, body, dedup_key, error FROM `+view(table)+
		` WHERE `+cond+` ORDER BY id, sub`, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []row
	for rs.Next() {
		var r row
		if err := rs.Scan(&r.id, &r.queue, &r.sub, &r.state, &r.attempt, &r.runAt, &r.publishedAt, &r.body, &r.key, &r.err); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// delivery is a message with its one delivery, as a test adds it. A nil
// key, err or deadAt is NULL.
type delivery struct {
	queue, sub                  string
	state, attempt, deadAttempt int
	runAt, publishedAt, token   int64
	body                        []byte
	key, err, deadAt            any
}

// add adds the message of d to the table of messages, with the delivery d
// as its only one, as a process may leave them, and gives the ID of the
// message.
func add(t *testing.T, db *sql.DB, d delivery) int64 {
	t.Helper()
	if d.body == nil {
		d.body = []byte{}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	res, err := tx.Exec(`INSERT INTO `+defaultTable+` (queue, dedup_key, published_at, run_at, body) VALUES (?, ?, ?, ?, ?)`,
		d.queue, d.key, d.publishedAt, d.runAt, d.body)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	// The trigger gave it the deliveries of the subscriptions of its queue:
	// it keeps the one of d only.
	if _, err := tx.Exec(`INSERT INTO `+deliveries+` (msg, sub, queue, state, run_at, attempt, token, error, dead_at, dead_attempt)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
		ON CONFLICT (msg, sub) DO UPDATE SET state = excluded.state, run_at = excluded.run_at, attempt = excluded.attempt,
			token = excluded.token, error = excluded.error, dead_at = excluded.dead_at, dead_attempt = excluded.dead_attempt`,
		id, d.sub, d.queue, d.state, d.runAt, d.attempt, d.token, d.err, d.deadAt, d.deadAttempt); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DELETE FROM `+deliveries+` WHERE msg = ? AND sub <> ?`, id, d.sub); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return id
}

// freeKey adds key of queue to the keys kept after their messages, as freed
// at freed.
func freeKey(t *testing.T, db *sql.DB, queue, key string, freed time.Time) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO `+keysTable+` (queue, dedup_key, freed_at) VALUES (?, ?, ?)`, queue, key, ms(freed)); err != nil {
		t.Fatal(err)
	}
}

// freedAt gives when key of queue was freed, as the table of keys has it,
// and whether it has it.
func freedAt(t *testing.T, db *sql.DB, queue, key string) (int64, bool) {
	t.Helper()
	var at int64
	err := db.QueryRow(`SELECT freed_at FROM `+keysTable+` WHERE queue = ? AND dedup_key = ?`, queue, key).Scan(&at)
	if err == sql.ErrNoRows {
		return 0, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return at, true
}

func count(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// subsOf gives the subscriptions of a queue as the table has them, by name.
func subsOf(t *testing.T, db *sql.DB, table, queue string) []string {
	t.Helper()
	rs, err := db.Query(`SELECT sub FROM `+table+`_subs WHERE queue = ? ORDER BY sub`, queue)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []string
	for rs.Next() {
		var s string
		if err := rs.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// ms is t in the milliseconds the table keeps.
func ms(t time.Time) int64 { return t.UnixMilli() }

// subscriber is what a Queue and a Subscription both have: the methods on
// the messages of one subscription, the default one or a named one.
type subscriber interface {
	Consume(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error
	ConsumeDead(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error
	Dead(ctx context.Context, n int, opts ...DeadOption) ([]Message, error)
	Requeue(ctx context.Context, ids []int64) (int, error)
	Delete(ctx context.Context, ids []int64) (int, error)
}

// subscribe makes the named subscriptions names of q, one after the other.
func subscribe(t *testing.T, q *Queue, names ...string) {
	t.Helper()
	for _, n := range names {
		if _, err := q.Subscribe(t.Context(), n); err != nil {
			t.Fatal(err)
		}
	}
}

// subOf gives the subscription name of q: the default one for "".
func subOf(t *testing.T, q *Queue, name string) subscriber {
	t.Helper()
	if name == "" {
		return q
	}
	s, err := q.Subscription(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// unsubscribe removes the subscription name of q, which q must have.
func unsubscribe(ctx context.Context, q *Queue, name string) error {
	s, err := q.Subscription(ctx, name)
	if err != nil {
		return err
	}
	return s.Unsubscribe(ctx)
}
