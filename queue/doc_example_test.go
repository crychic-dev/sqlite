// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/queue"
)

// The examples of docs/queue-and-changes/queue.md, each run by a test below. TestDocExamples
// checks that each Go block of the doc is in this file as it is.

// openApp opens a new database as the docs do, with sqlite.Open.
func openApp(t *testing.T) *sql.DB {
	t.Helper()
	return openAt(t, filepath.Join(t.TempDir(), "app.db"))
}

func openAt(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newApp(t *testing.T, db *sql.DB, name string, opts ...queue.Option) *queue.Queue {
	t.Helper()
	q, err := queue.New(t.Context(), db, name, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// statsOf gives the stats of the default subscription of q.
func statsOf(t *testing.T, q *queue.Queue) queue.SubStats {
	t.Helper()
	stats, err := q.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 1 || stats[0].Sub != "" {
		t.Fatalf("stats %+v, want the default subscription alone", stats)
	}
	return stats[0]
}

// within gives the next value of ch, failing the test if none comes within
// 10 seconds.
func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("not within 10s: %s", what)
		var zero T
		return zero
	}
}

// until fails the test unless cond holds within 10 seconds.
func until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("not within 10s: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// consumer is a Queue or a Subscription: either has Consume.
type consumer interface {
	Consume(ctx context.Context, h func(context.Context, *queue.Message) error, opts ...queue.ConsumeOption) error
}

// consumeUntil runs q.Consume with h and opts until cond holds, and then
// stops it.
func consumeUntil(t *testing.T, q consumer, h func(context.Context, *queue.Message) error, what string, cond func() bool, opts ...queue.ConsumeOption) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- q.Consume(ctx, h, opts...) }()
	until(t, what, cond)
	cancel()
	if err := within(t, done, "Consume returns"); err != context.Canceled {
		t.Fatal(err)
	}
}

// kill makes each message of q dead with a handler that returns NoRetry.
func kill(t *testing.T, q *queue.Queue, n int) {
	t.Helper()
	consumeUntil(t, q, func(context.Context, *queue.Message) error {
		return queue.NoRetry(errors.New("bounced"))
	}, fmt.Sprintf("%d dead messages", n), func() bool { return statsOf(t, q).Dead == n }, queue.Workers(50))
}

// Use.
func TestDocUse(t *testing.T) {
	db := openApp(t)
	sent := make(chan string, 1)
	send := func(ctx context.Context, to string) error {
		sent <- to
		return nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			q, err := queue.New(ctx, db, "emails")
			if err != nil {
				return err
			}

			// In a request:
			if err := q.Publish(ctx, []byte("ada@example.com")); err != nil {
				return err
			}

			// For the life of the program, in a goroutine of its own:
			err = q.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
				return send(ctx, string(m.Body)) // nil: handled. An error or a panic: again later
			})
			return err
		}()
	}()
	if to := within(t, sent, "the email is sent"); to != "ada@example.com" {
		t.Fatalf("sent to %q", to)
	}
	cancel()
	if err := within(t, done, "Consume returns"); err != context.Canceled {
		t.Fatal(err)
	}
	if s := statsOf(t, newApp(t, db, "emails")); s != (queue.SubStats{}) {
		t.Fatalf("stats %+v once the message is handled, want nothing left", s)
	}
}

// run handles the messages of q with h until ctx ends, as when the program
// is told to stop (signal.NotifyContext).
func run(ctx context.Context, q *queue.Queue, h func(context.Context, *queue.Message) error) error {
	consumed := make(chan error, 1)
	go func() {
		consumed <- q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
	}()

	// The rest of the program, such as an HTTP server that publishes,
	// runs in goroutines of its own.

	select {
	case err := <-consumed:
		return err // Consume cannot go on: the database was closed, or the subscription removed
	case <-ctx.Done():
		<-consumed // the handlers had their time
		return nil
	}
}

// Run Consume with the program: run returns nil once ctx ended, and the
// error of Consume when the database is closed under it.
func TestDocRun(t *testing.T) {
	db := openApp(t)
	q := newApp(t, db, "emails")
	handled := make(chan string, 1)
	h := func(ctx context.Context, m *queue.Message) error {
		handled <- string(m.Body)
		return nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, q, h) }()
	if err := q.Publish(t.Context(), []byte("ada@example.com")); err != nil {
		t.Fatal(err)
	}
	within(t, handled, "the message is handled")
	cancel()
	if err := within(t, done, "run returns once ctx ended"); err != nil {
		t.Fatalf("run once ctx ended: %v", err)
	}

	closing := openApp(t)
	q = newApp(t, closing, "emails")
	go func() { done <- run(t.Context(), q, h) }()
	closing.Close()
	if err := within(t, done, "run returns once the database is closed"); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("run once the database is closed: %v", err)
	}
}

// slogRecords is a slog.Handler that sends each record on a channel, unless
// it is full.
type slogRecords chan slog.Record

func (h slogRecords) Enabled(context.Context, slog.Level) bool { return true }
func (h slogRecords) Handle(_ context.Context, r slog.Record) error {
	select {
	case h <- r:
	default:
	}
	return nil
}
func (h slogRecords) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h slogRecords) WithGroup(string) slog.Handler      { return h }

// Errors: OnError logs the failure of a handler with slog.
func TestDocOnError(t *testing.T) {
	records := make(slogRecords, 4)
	old := slog.Default()
	slog.SetDefault(slog.New(records))
	defer slog.SetDefault(old)
	db := openApp(t)
	q := newApp(t, db, "emails")
	if err := q.Publish(t.Context(), []byte("ada@example.com")); err != nil {
		t.Fatal(err)
	}
	h := func(ctx context.Context, m *queue.Message) error { return errors.New("mail server down") }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			var err error
			err = q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
			return err
		}()
	}()
	r := within(t, records, "the failure is logged")
	var got error
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "err" {
			got, _ = a.Value.Any().(error)
		}
		return true
	})
	var m *queue.MessageError
	if r.Message != "queue" || !errors.As(got, &m) || m.Attempt != 1 || m.Err.Error() != "mail server down" {
		t.Fatalf("logged %q with %v, want the failure of the handler", r.Message, got)
	}
	cancel()
	if err := within(t, done, "Consume returns"); err != context.Canceled {
		t.Fatal(err)
	}
}

// signUp saves a user and the welcome email to send, both or neither.
func signUp(ctx context.Context, db *sql.DB, q *queue.Queue, email string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() // does nothing after Commit
	if _, err := tx.ExecContext(ctx, `INSERT INTO users(email) VALUES (?)`, email); err != nil {
		return err
	}
	if err := q.PublishTx(ctx, tx, []byte(email)); err != nil {
		return err
	}
	return tx.Commit()
}

// Publish with your own write: a user saved has its message, and a user
// refused has none.
func TestDocSignUp(t *testing.T) {
	db := openApp(t)
	if _, err := db.Exec(`CREATE TABLE users(email TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	q := newApp(t, db, "emails")
	if err := signUp(t.Context(), db, q, "ada@example.com"); err != nil {
		t.Fatal(err)
	}
	if err := signUp(t.Context(), db, q, "ada@example.com"); err == nil {
		t.Fatal("the same user saved twice")
	}
	if s := statsOf(t, q); s.Waiting != 1 {
		t.Fatalf("stats %+v, want one message waiting", s)
	}
}

// Options of Publish: the request comes twice, and one reminder waits.
func TestDocPublishOptions(t *testing.T) {
	db := openApp(t)
	q := newApp(t, db, "reminders")
	ctx := t.Context()
	orderID := "1042"
	for range 2 {
		err := func() error {
			var err error
			// A reminder in a day, one for each order however often the request comes:
			err = q.Publish(ctx, []byte(orderID), queue.Delay(24*time.Hour), queue.Dedup("remind "+orderID))
			return err
		}()
		if err != nil {
			t.Fatal(err)
		}
	}
	if s := statsOf(t, q); s.Delayed != 1 || s.Waiting != 0 {
		t.Fatalf("stats %+v, want one message delayed", s)
	}
}

// notify posts the webhook of m.
func notify(ctx context.Context, m *queue.Message) error {
	var hook struct{ URL, Body string }
	if err := json.Unmarshal(m.Body, &hook); err != nil {
		return queue.NoRetry(err) // never parses: dead now
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, strings.NewReader(hook.Body))
	if err != nil {
		return queue.NoRetry(err)
	}
	req.Header.Set("Idempotency-Key", m.Sub+"/"+strconv.FormatInt(m.ID, 10)) // the same each time m comes
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err // again after a wait
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		return queue.RetryIn(time.Minute) // asked to wait: this take does not count
	case resp.StatusCode >= 500:
		return errors.New(resp.Status) // again after a wait
	case resp.StatusCode >= 400:
		return queue.NoRetry(errors.New(resp.Status)) // the same request fails the same way
	}
	return nil
}

// What happens to a message: each result of the handler of the docs.
func TestDocNotify(t *testing.T) {
	var mu sync.Mutex
	keys := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys[r.URL.Path] = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		switch r.URL.Path {
		case "/busy":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/down":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/gone":
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	db := openApp(t)
	q := newApp(t, db, "webhooks")
	for _, path := range []string{"/ok", "/busy", "/down", "/gone"} {
		body, err := json.Marshal(map[string]string{"URL": srv.URL + path, "Body": "{}"})
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Publish(t.Context(), body); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Publish(t.Context(), []byte("not json")); err != nil {
		t.Fatal(err)
	}
	consumeUntil(t, q, notify, "two dead, two delayed, one handled", func() bool {
		s := statsOf(t, q)
		return s.Dead == 2 && s.Delayed == 2 && s.Waiting == 0 && s.Held == 0
	})
	dead, err := q.Dead(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	var why []string
	for _, m := range dead {
		why = append(why, m.Error)
	}
	if len(why) != 2 || !strings.Contains(why[0], "404 Not Found") || !strings.Contains(why[1], "invalid character") {
		t.Fatalf("dead messages died of %q, want 404 Not Found and the JSON", why)
	}
	mu.Lock()
	defer mu.Unlock()
	if _, err := strconv.ParseInt(strings.TrimPrefix(keys["/ok"], "/"), 10, 64); err != nil {
		t.Errorf("Idempotency-Key %q, want the subscription and the ID of the message", keys["/ok"])
	}
}

// requeueAll gives every dead message of q back to be handled again, a page
// at a time: once the bug that killed them is fixed, say.
func requeueAll(ctx context.Context, q *queue.Queue) (int, error) {
	var total int
	var after int64
	for {
		dead, err := q.Dead(ctx, 100, queue.After(after))
		if err != nil || len(dead) == 0 {
			return total, err
		}
		ids := make([]int64, len(dead))
		for i, m := range dead {
			ids[i] = m.ID
		}
		n, err := q.Requeue(ctx, ids)
		total += n
		if err != nil {
			return total, err
		}
		after = dead[len(dead)-1].ID
	}
}

// Dead messages: three pages of them are given back.
func TestDocRequeueAll(t *testing.T) {
	db := openApp(t)
	q := newApp(t, db, "emails")
	for i := range 250 {
		if err := q.Publish(t.Context(), []byte(strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
	}
	kill(t, q, 250)
	n, err := requeueAll(t.Context(), q)
	if err != nil || n != 250 {
		t.Fatalf("requeueAll: %d, %v, want 250", n, err)
	}
	if s := statsOf(t, q); s.Waiting != 250 || s.Dead != 0 {
		t.Fatalf("stats %+v, want 250 waiting and none dead", s)
	}
}

// Handling dead messages with a program: they are kept in a table of the
// program, and deleted from the queue.
func TestDocConsumeDead(t *testing.T) {
	db := openApp(t)
	if _, err := db.Exec(`CREATE TABLE failed_emails(id INTEGER PRIMARY KEY, body BLOB, error TEXT, died_at TEXT)`); err != nil {
		t.Fatal(err)
	}
	q := newApp(t, db, "emails")
	for _, b := range []string{"ada@example.com", "bob@example.com"} {
		if err := q.Publish(t.Context(), []byte(b)); err != nil {
			t.Fatal(err)
		}
	}
	kill(t, q, 2)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			var err error
			// Keep each dead message in a table of the program, where people look at
			// them, and let the queue delete it.
			err = q.ConsumeDead(ctx, func(ctx context.Context, m *queue.Message) error {
				_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO failed_emails(id, body, error, died_at) VALUES (?, ?, ?, ?)`,
					m.ID, m.Body, m.Error, m.DeadAt)
				return err
			})
			return err
		}()
	}()
	until(t, "the dead messages are moved", func() bool {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM failed_emails WHERE error = 'bounced' AND died_at != ''`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 2 && statsOf(t, q).Dead == 0
	})
	cancel()
	if err := within(t, done, "Consume returns"); err != context.Canceled {
		t.Fatal(err)
	}
}

// Subscriptions: an order goes to both, and Unsubscribe removes one.
func TestDocSubscriptions(t *testing.T) {
	db := openApp(t)
	receipts, stocks := make(chan string, 1), make(chan string, 1)
	sendReceipt := func(ctx context.Context, m *queue.Message) error {
		receipts <- string(m.Body)
		return nil
	}
	updateStock := func(ctx context.Context, m *queue.Message) error {
		stocks <- string(m.Body)
		return nil
	}
	order := []byte("order 1042")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var orders *queue.Queue
	var stockSub *queue.Subscription
	var consumed chan error
	err := func() error {
		q, err := queue.New(ctx, db, "orders")
		if err != nil {
			return err
		}
		receipt, err := q.Subscribe(ctx, "receipt")
		if err != nil {
			return err
		}
		stock, err := q.Subscribe(ctx, "stock")
		if err != nil {
			return err
		}
		errs := make(chan error, 2)
		go func() { errs <- receipt.Consume(ctx, sendReceipt) }()
		go func() { errs <- stock.Consume(ctx, updateStock) }()

		// Each order goes to both: a receipt is sent, and the stock is updated.
		err = q.Publish(ctx, order)
		orders, stockSub, consumed = q, stock, errs
		return err
	}()
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range []string{within(t, receipts, "the receipt"), within(t, stocks, "the stock")} {
		if got != string(order) {
			t.Fatalf("handled %q, want %q", got, order)
		}
	}
	if err := stockSub.Unsubscribe(t.Context()); err != nil {
		t.Fatal(err)
	}
	stats, err := orders.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 1 || stats[0].Sub != "receipt" {
		t.Fatalf("stats %+v once stock is removed, want receipt alone", stats)
	}
	// The Consume of stock returns the next time it looks for messages, with
	// an error that says the subscription was removed. The one of receipt
	// runs until ctx ends.
	if err := within(t, consumed, "the Consume of stock returns"); err == nil || !strings.Contains(err.Error(), `subscription "stock"`) {
		t.Fatalf("the Consume of stock returned %v, want the error of its subscription removed", err)
	}
	cancel()
	if err := within(t, consumed, "the Consume of receipt returns"); err != context.Canceled {
		t.Fatal(err)
	}
}

// check fails when a message has waited more than 10 minutes to be taken,
// or some died: for a health check, or an alert.
func check(ctx context.Context, q *queue.Queue) error {
	stats, err := q.Stats(ctx)
	if err != nil {
		return err
	}
	for _, s := range stats {
		switch {
		case s.OldestWait > 10*time.Minute:
			return fmt.Errorf("queue: subscription %q: a message has waited %v", s.Sub, s.OldestWait)
		case s.Dead > 0:
			return fmt.Errorf("queue: subscription %q: %d dead messages", s.Sub, s.Dead)
		}
	}
	return nil
}

// Stats: check passes, then tells of a dead message.
func TestDocCheck(t *testing.T) {
	db := openApp(t)
	q := newApp(t, db, "emails")
	if err := check(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if err := q.Publish(t.Context(), []byte("ada@example.com")); err != nil {
		t.Fatal(err)
	}
	kill(t, q, 1)
	if err := check(t.Context(), q); err == nil || !strings.Contains(err.Error(), "1 dead messages") {
		t.Fatalf("check with a dead message: %v", err)
	}
}

// publishEvery publishes a message to q once in each period of the clock,
// such as each hour, from every process that runs it. It looks 60 times
// a period. The body is when the period started.
func publishEvery(ctx context.Context, q *queue.Queue, name string, period time.Duration) {
	tick := time.NewTicker(period / 60)
	defer tick.Stop()
	for {
		start := time.Now().UTC().Truncate(period).Format(time.RFC3339Nano)
		err := q.Publish(ctx, []byte(start), queue.Dedup(name+" "+start))
		if err != nil && ctx.Err() == nil {
			log.Printf("%s at %s: %v", name, start, err) // the next tick tries again
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Retain: a message handled is still in the table, and Last and Follow read
// it.
func TestDocRetain(t *testing.T) {
	db := openApp(t)
	ctx := t.Context()
	q, err := queue.New(ctx, db, "orders", queue.Retain(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Publish(ctx, []byte("order 1")); err != nil {
		t.Fatal(err)
	}
	consumeUntil(t, q, func(context.Context, *queue.Message) error { return nil }, "the message is handled",
		func() bool { s := statsOf(t, q); return s.Waiting+s.Held+s.Delayed == 0 })
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM _liustack_queue WHERE queue = 'orders'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d messages kept, %v, want the one handled", n, err)
	}
	got := make(chan string, 1)
	fctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go q.Follow(fctx, pos, func(ms []*queue.Message, _ queue.Pos) error {
		got <- string(ms[0].Body)
		return nil
	})
	if g := within(t, got, "Follow reads the handled message"); g != "order 1" {
		t.Fatalf("Follow read %q", g)
	}
}

// keepInStep keeps a copy of your data in step with the messages of q until
// ctx ends. load reads the data from your tables, and apply applies one
// message to the copy, by the key of its row.
func keepInStep(ctx context.Context, q *queue.Queue, load func(context.Context) error, apply func(*queue.Message)) error {
	for {
		pos, err := q.Last(ctx) // 1. the position
		if err != nil {
			return err
		}
		if err := load(ctx); err != nil { // 2. your data
			return err
		}
		err = q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error { // 3. the messages after the position
			for _, m := range ms {
				apply(m)
			}
			return nil
		})
		if !errors.Is(err, queue.ErrGap) {
			return err // ctx ended, or an error that starting again does not mend
		}
	}
}

// Last, then the data, then Follow: a message committed while the data is
// read is applied, one after is too, and ResetPositions makes it start
// again from Last.
func TestDocKeepInStep(t *testing.T) {
	db := openApp(t)
	q := newApp(t, db, "orders", queue.Retain(time.Hour))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	var loads int
	var applied []string
	load := func(ctx context.Context) error {
		mu.Lock()
		loads++
		first := loads == 1
		mu.Unlock()
		if first {
			// Committed after Last and before the read of the data ends.
			return q.Publish(ctx, []byte("during load"))
		}
		return nil
	}
	apply := func(m *queue.Message) {
		mu.Lock()
		applied = append(applied, string(m.Body))
		mu.Unlock()
	}
	count := func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		return loads, len(applied)
	}
	done := make(chan error, 1)
	go func() { done <- keepInStep(ctx, q, load, apply) }()
	until(t, "the message of the load is applied", func() bool { _, n := count(); return n == 1 })
	if err := q.Publish(ctx, []byte("after")); err != nil {
		t.Fatal(err)
	}
	until(t, "the next message is applied", func() bool { _, n := count(); return n == 2 })
	if err := queue.ResetPositions(ctx, db); err != nil {
		t.Fatal(err)
	}
	until(t, "the data is loaded again", func() bool { l, _ := count(); return l == 2 })
	cancel()
	if err := within(t, done, "keepInStep returns"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if applied[0] != "during load" || applied[1] != "after" {
		t.Fatalf("applied %q", applied)
	}
}

// A job on a schedule: three databases opened on one file, as three
// processes would, publish one message for each period, with none left
// out.
func TestDocPublishEvery(t *testing.T) {
	const period = 600 * time.Millisecond
	path := filepath.Join(t.TempDir(), "app.db")
	// A period with no message means all three publishers were held from
	// before it began to after it ended: the record tells by what.
	var rec testrecord.Record
	rec.IO(t, filepath.Dir(path))
	rec.Beat(t)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	apps := make([]*queue.Queue, 3)
	for i := range apps {
		apps[i] = newApp(t, openAt(t, path), "jobs")
	}
	// The publishers start 5ms into a period, so that the first Publish of
	// each runs in it, and that period is the first with a message. The 5ms
	// keep a sleep that ends a little early by the wall clock out of the
	// period before.
	first := time.Now().UTC().Truncate(period).Add(period)
	time.Sleep(time.Until(first) + 5*time.Millisecond)
	for _, q := range apps {
		wg.Go(func() { publishEvery(ctx, q, "report", period) })
	}
	time.Sleep(4 * period)
	cancel()
	wg.Wait()
	last := time.Now().UTC().Truncate(period)

	q := newApp(t, openAt(t, path), "jobs")
	n := statsOf(t, q).Waiting
	var mu sync.Mutex
	var starts []time.Time
	consumeUntil(t, q, func(ctx context.Context, m *queue.Message) error {
		at, err := time.Parse(time.RFC3339Nano, string(m.Body))
		if err != nil {
			return queue.NoRetry(err)
		}
		mu.Lock()
		starts = append(starts, at)
		mu.Unlock()
		return nil
	}, "every message is handled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(starts) == n
	})
	if n == 0 {
		t.Fatal("no message published")
	}
	slices.SortFunc(starts, time.Time.Compare)
	for i, at := range starts {
		if want := first.Add(time.Duration(i) * period); !at.Equal(want) {
			rec.Pauses(first)
			t.Fatalf("periods %v, want one for each period from %v on. What happened from the period before the first missing one (%v) to its end:\n%s",
				starts, first, want, rec.During(want.Add(-period), want.Add(period)))
		}
	}
	// The ticker looks 60 times a period: the last period may have begun
	// after the last look.
	if want := int(last.Sub(first)/period) + 1; n != want && n != want-1 {
		t.Fatalf("%d messages from %v to %v, want one for each period", n, first, last)
	}
}

// goBlocks gives the lines of each Go block of the Markdown file path,
// without the leading spaces and tabs, and without the blank lines.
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

// Each Go block of docs/queue-and-changes/queue.md is in this file as it is, with its
// comments, so that each example of the doc is one that a test runs. The
// blocks of the Chinese doc are the same code, with their comments
// translated.
func TestDocExamples(t *testing.T) {
	blocks := goBlocks(t, filepath.Join("..", "docs", "queue-and-changes", "queue.md"))
	if len(blocks) == 0 {
		t.Fatal("docs/queue-and-changes/queue.md has no Go block")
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
			t.Errorf("this block of docs/queue-and-changes/queue.md is not in doc_example_test.go as it is:\n%s", strings.Join(b, "\n"))
		}
	}
	zh := goBlocks(t, filepath.Join("..", "docs", "queue-and-changes", "queue.zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/queue-and-changes/queue.zh-CN.md has %d Go blocks, docs/queue-and-changes/queue.md %d", len(zh), len(blocks))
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
			t.Errorf("Go block %d of docs/queue-and-changes/queue.zh-CN.md is not the code of docs/queue-and-changes/queue.md:\n%s", i+1, strings.Join(cn, "\n"))
		}
	}
}
