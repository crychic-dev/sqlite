// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/queue"
)

// A follower is a Follow in a goroutine of its own, which records each
// message it gets.
type follower struct {
	cancel context.CancelFunc
	done   chan error
	mu     sync.Mutex
	ms     []*queue.Message
}

// follow follows q from pos.
func follow(t *testing.T, q *queue.Queue, pos queue.Pos) *follower {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &follower{cancel: cancel, done: make(chan error, 1)}
	go func() {
		f.done <- q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error {
			f.mu.Lock()
			f.ms = append(f.ms, ms...)
			f.mu.Unlock()
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-f.done:
		case <-time.After(30 * time.Second):
			t.Error("Follow did not return within 30 s of the end of its context")
		}
	})
	return f
}

// messages gives the messages the Follow got.
func (f *follower) messages() []*queue.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ms)
}

// wait waits until the Follow got n messages, and gives them.
func (f *follower) wait(t *testing.T, n int) []*queue.Message {
	t.Helper()
	eventually(t, 20*time.Second, "messages of Follow", func() bool { return len(f.messages()) >= n })
	return f.messages()
}

// returned waits for the Follow to return by itself, and gives what it
// returned.
func (f *follower) returned(t *testing.T) error {
	t.Helper()
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("Follow did not return within 20 s")
	}
	return nil
}

// collect consumes s until it got n changes, and gives the ids of their
// rows.
func collect(t *testing.T, s *queue.Subscription, n int) []int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	var got []*change
	err := s.Consume(ctx, func(_ context.Context, m *queue.Message) error {
		c, err := Decode(m)
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, &change{Change: c, ID: m.ID})
		if len(got) == n {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Consume: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	slices.SortFunc(got, func(a, b *change) int { return int(a.ID - b.ID) })
	return ids(t, got)
}

// Watch gives the queue of the table, which has no default subscription:
// Consume of the queue itself fails and points to Subscribe, and each
// subscription gets every change.
func TestWatchQueue(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = q.Consume(ctx, func(context.Context, *queue.Message) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "Subscribe") {
		t.Fatalf("Consume of the queue: %v, want an error that points to Subscribe", err)
	}
	a, err := q.Subscribe(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := q.Subscribe(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1), (2), (3)`)
	for _, s := range []*queue.Subscription{a, b} {
		if got := collect(t, s, 3); !slices.Equal(got, []int64{1, 2, 3}) {
			t.Fatalf("a subscription got the changes of rows %v", got)
		}
	}
}

// Watch takes the options of the package only: a queue option has no
// meaning for the queue of a table, whose settings are its own.
func TestWatchOptions(t *testing.T) {
	typ := reflect.TypeOf(Watch)
	if !typ.IsVariadic() || typ.In(typ.NumIn()-1).Elem() != reflect.TypeOf(Option(nil)) {
		t.Fatalf("Watch is %v, want its options to be of type Option", typ)
	}
	if reflect.TypeOf(queue.Option(nil)).AssignableTo(reflect.TypeOf(Option(nil))) {
		t.Fatal("a queue.Option is an Option")
	}
}

// A program does not publish to the queue of a table: its triggers do.
func TestNoPublish(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	if err := q.Publish(t.Context(), []byte(`{"op":"INSERT"}`)); err == nil {
		t.Fatal("Publish to the queue of a table")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := q.PublishTx(t.Context(), tx, []byte(`{"op":"INSERT"}`)); err == nil {
		t.Fatal("PublishTx to the queue of a table")
	}
	if _, err := queue.New(t.Context(), db, queueName("orders")); err == nil {
		t.Fatal("queue.New of the queue of a table")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n := kept(t, db, "orders"); n != 0 {
		t.Fatalf("%d messages", n)
	}
}

// With no subscription, a change goes to no one: the queue keeps it for
// 10 minutes from its commit, for Follow, and then deletes it.
func TestNoSubscription(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, `SELECT retain FROM _liustack_queue_queues WHERE queue = ?`, queueName("orders")); n != 600000 {
		t.Fatalf("the queue keeps its messages %d ms, want 10 minutes", n)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1), (2)`)
	if n, p := kept(t, db, "orders"), pending(t, db, "orders"); n != 2 || p != 0 {
		t.Fatalf("%d changes, %d for a subscription: want 2 and 0", n, p)
	}

	old := retain
	retain = 100 * time.Millisecond
	defer func() { retain = old }()
	if q, err = Watch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	follow(t, q, pos) // cleans the queue up as it runs
	mustExec(t, db, `INSERT INTO orders (id) VALUES (3)`)
	// The cleanup keeps the newest change it may delete until a newer one
	// may be deleted too.
	eventually(t, 20*time.Second, "the changes deleted", func() bool { return kept(t, db, "orders") == 1 })
}

// Decode gives what a write did to a row, and ErrChangesLost for a Missed
// message. A message of another queue is no change.
func TestDecode(t *testing.T) {
	c, err := Decode(&queue.Message{Queue: queueName("orders"), Body: []byte(`{"op":"UPDATE","new":{"id":1,"s":"b"},"old":{"id":1,"s":"a"}}`)})
	if err != nil || c.Op != Update || string(c.New) != `{"id":1,"s":"b"}` || string(c.Old) != `{"id":1,"s":"a"}` {
		t.Fatalf("Decode: %+v, %v", c, err)
	}
	c, err = Decode(&queue.Message{Queue: queueName("orders"), Body: []byte(`{"op":"DELETE","old":{"id":1}}`)})
	if err != nil || c.Op != Delete || c.New != nil || string(c.Old) != `{"id":1}` {
		t.Fatalf("Decode: %+v, %v", c, err)
	}
	_, err = Decode(&queue.Message{Queue: queueName("orders"), Body: []byte(missedBody), PublishedAt: time.Now()})
	if !errors.Is(err, ErrChangesLost) || !strings.Contains(err.Error(), `"orders"`) {
		t.Fatalf("Decode of a Missed message: %v", err)
	}
	if _, err := Decode(&queue.Message{Queue: "emails", Body: []byte(`{"op":"INSERT","new":{"id":1}}`)}); err == nil || errors.Is(err, ErrChangesLost) {
		t.Fatalf("Decode of a message of another queue: %v", err)
	}
}

// Triggers dropped while the table is watched, as by a migration, are made
// again by a Consume of the queue at its next check, which writes a Missed
// message before them: each subscription gets it, and so does each Follow,
// between the changes before and after.
func TestMissed(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	if _, err := q.Subscribe(t.Context(), "other"); err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, q, pos)
	r := start(t, q, nil)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	r.wait(t, 1)
	migrate(t, db)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (100)`) // no trigger: no change
	if err := r.waitLost(t, 1); !strings.Contains(err.Error(), `"orders"`) {
		t.Fatalf("Decode of the Missed message: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 3 {
		t.Fatalf("%d triggers after Consume made them again", n)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (2)`)
	if got := ids(t, r.wait(t, 2)); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("changes of rows %v", got)
	}
	ms := f.wait(t, 3)
	var lost []bool
	for _, m := range ms {
		_, err := Decode(m)
		if err != nil && !errors.Is(err, ErrChangesLost) {
			t.Fatal(err)
		}
		lost = append(lost, err != nil)
	}
	if !slices.Equal(lost, []bool{false, true, false}) {
		t.Fatalf("Follow got Missed at %v, want between the two changes", lost)
	}
	if n := count(t, db, `SELECT count(*) FROM _liustack_queue_deliveries WHERE queue = ? AND sub = 'other'`, queueName("orders")); n != 3 {
		t.Fatalf("the subscription no one consumes has %d messages, want 3", n)
	}
	if n := len(r.losts()); n != 1 {
		t.Fatalf("%d Missed messages", n)
	}
}

// A Follow of the queue, with no Consume, makes the triggers again too.
func TestMissedFollow(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, q, pos)
	migrate(t, db)
	ms := f.wait(t, 1)
	if _, err := Decode(ms[0]); !errors.Is(err, ErrChangesLost) {
		t.Fatalf("Decode of the message Follow got: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 3 {
		t.Fatalf("%d triggers after Follow made them again", n)
	}
}

// After Unwatch, here of another *sql.DB of the file as in another process,
// Consume, Follow and Last of the queue return queue.ErrStopped, and the
// subscriptions are gone. Watch again gives another queue: the queue and
// the positions of before still give ErrStopped.
func TestUnwatch(t *testing.T) {
	db, path := openDB(t)
	q := watch(t, db, "orders")
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r := start(t, q, nil)
	f := follow(t, q, pos)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	r.wait(t, 1)
	f.wait(t, 1)
	other := openPath(t, path)
	if err := Unwatch(t.Context(), other, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := r.returned(t); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Consume after Unwatch: %v, want ErrStopped", err)
	}
	if err := f.returned(t); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Follow after Unwatch: %v, want ErrStopped", err)
	}
	if _, err := q.Last(t.Context()); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Last after Unwatch: %v, want ErrStopped", err)
	}
	if n := count(t, db, `SELECT count(*) FROM _liustack_queue_subs WHERE queue = ?`, queueName("orders")); n != 0 {
		t.Fatalf("%d subscriptions after Unwatch", n)
	}
	if _, err := q.Subscribe(t.Context(), "s"); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Subscribe after Unwatch: %v, want ErrStopped", err)
	}

	q2 := watch(t, db, "orders")
	if _, err := q.Subscribe(t.Context(), "s"); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Subscribe of the old queue, of a name the new one has: %v, want ErrStopped", err)
	}
	nop := func([]*queue.Message, queue.Pos) error { return nil }
	if err := q2.Follow(t.Context(), pos, nop); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Follow of the new queue from a position of before: %v, want ErrStopped", err)
	}
	if err := q.Follow(t.Context(), pos, nop); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Follow of the old queue: %v, want ErrStopped", err)
	}
	if _, err := q.Last(t.Context()); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Last of the old queue: %v, want ErrStopped", err)
	}
	pos2, err := q2.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f2 := follow(t, q2, pos2)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (2)`)
	if ms := f2.wait(t, 1); len(ms) != 1 {
		t.Fatalf("Follow of the new queue got %d messages", len(ms))
	}
	if got := ids(t, start(t, q2, nil).wait(t, 1)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("changes of rows %v after Watch again", got)
	}
}

// Dead changes that expire are told to the OnError of a Consume of their
// subscription, as ErrChangesLost, once, and to no other subscription.
func TestExpired(t *testing.T) {
	db, path := openDB(t)
	q := watch(t, db, "orders")
	b, err := q.Subscribe(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	r := start(t, q, func(context.Context, *change) error { return queue.NoRetry(errors.New("bad row")) })
	s, err := q.Subscription(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "a dead change", func() bool {
		d, err := s.Dead(t.Context(), 10)
		return err == nil && len(d) == 1
	})
	if err := r.stop(t); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	deadFor = 50 * time.Millisecond
	defer func() { deadFor = 0 }()
	time.Sleep(100 * time.Millisecond)
	// A new *sql.DB, as a process that starts: a process cleans each queue
	// up at most once a minute.
	other := openPath(t, path)
	q = watch(t, other, "orders")
	r = start(t, q, nil)
	if err := r.waitErr(t, ErrChangesLost); !strings.Contains(err.Error(), "1 dead changes expired") || !strings.Contains(err.Error(), `"s"`) {
		t.Fatalf("OnError got %v", err)
	}
	var bErrs []error
	var mu sync.Mutex
	ctx, cancel := context.WithTimeout(t.Context(), 5*checkEvery)
	defer cancel()
	b, err = q.Subscription(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	b.Consume(ctx, func(context.Context, *queue.Message) error { return nil }, queue.OnError(func(err error) {
		mu.Lock()
		bErrs = append(bErrs, err)
		mu.Unlock()
	}))
	time.Sleep(3 * checkEvery)
	n := 0
	for _, err := range r.errors() {
		if errors.Is(err, ErrChangesLost) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("OnError of the subscription got %d ErrChangesLost: %v", n, r.errors())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bErrs) != 0 {
		t.Fatalf("OnError of another subscription got %v", bErrs)
	}
}

// A Follow of the queue of a table renamed ends with the error that says
// so, as Consume does.
func TestRenameFollow(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, q, pos)
	mustExec(t, db, `ALTER TABLE orders RENAME TO archive`)
	if err := f.returned(t); err == nil || !strings.Contains(err.Error(), "renamed") {
		t.Fatalf("Follow of a table renamed: %v", err)
	}
}

// After Unwatch, Consume and Follow of the queue return queue.ErrStopped
// also when a table of the name is there and cannot be watched: that the
// watch stopped comes before what the table is now.
func TestUnwatchThenTableNoKey(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `DROP TABLE orders`)
	mustExec(t, db, `CREATE TABLE orders (status TEXT)`)
	nop := func([]*queue.Message, queue.Pos) error { return nil }
	if err := q.Follow(t.Context(), pos, nop); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Follow after Unwatch: %v, want ErrStopped", err)
	}
	if err := s.Consume(t.Context(), func(context.Context, *queue.Message) error { return nil }); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Consume after Unwatch: %v, want ErrStopped", err)
	}
}
