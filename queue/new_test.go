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
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func names(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%02d", prefix, i)
	}
	return out
}

func TestNew(t *testing.T) {
	db := openDB(t)
	ctx := t.Context()
	newQueue(t, db, "first") // the tables
	for _, c := range []struct {
		name string
		opts []Option
	}{
		{"", nil},
		{"q", []Option{Table("")}},
		{"q", []Option{Table("my queue")}},
		{"q", []Option{Table(`x"; DROP TABLE y; --`)}},
		{"q", []Option{Table("1abc")}},
		{"q", []Option{Table("sqlite_q")}},
	} {
		if _, err := New(ctx, db, c.name, c.opts...); err == nil {
			t.Errorf("New(%q) with bad options: no error", c.name)
		}
	}
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+`_subs`); n != 0 {
		t.Fatalf("New with bad options declared %d subscriptions", n)
	}
	// Tables of those names that are something else.
	for _, s := range []string{
		`CREATE TABLE other (id INTEGER PRIMARY KEY, body BLOB)`,
		`CREATE TABLE mine2_subs (queue TEXT, name TEXT)`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"other", "mine2"} {
		if _, err := New(ctx, db, "q", Table(table)); err == nil {
			t.Errorf("New on table %s, which is not a queue's: no error", table)
		}
	}
	// A database with no file.
	mem, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	if _, err := New(ctx, mem, "q"); err == nil {
		t.Error("New on a memory database: no error")
	}
	// New twice is fine, and a queue of a table of its own keeps its
	// messages and subscriptions there.
	newQueue(t, db, "a")
	a := newQueue(t, db, "a")
	m := newQueue(t, db, "a", Table("mine"))
	subscribe(t, m, "x")
	publish(t, a, "for a")
	publish(t, m, "for mine")
	if rs := rowsOf(t, db, defaultTable, "1"); len(rs) != 1 || string(rs[0].body) != "for a" || rs[0].sub != "" {
		t.Fatalf("the rows of the default table: %+v", rs)
	}
	if rs := rowsOf(t, db, "mine", "1"); len(rs) != 1 || string(rs[0].body) != "for mine" || rs[0].sub != "x" {
		t.Fatalf("the rows of table mine: %+v", rs)
	}
	if s := subsOf(t, db, defaultTable, "a"); len(s) != 0 {
		t.Fatalf("the subscriptions of a in the default table: %q", s)
	}
}

// A message goes to each subscription declared when it is published: a
// subscription declared later does not get the messages before it. The
// declarations stay in the database.
func TestSubscriptions(t *testing.T) {
	db := openDB(t)
	before := time.Now()
	q := newQueue(t, db, "orders")
	subscribe(t, q, "email", "billing")
	after := time.Now()
	if s := subsOf(t, db, defaultTable, "orders"); !slices.Equal(s, []string{"billing", "email"}) {
		t.Fatalf("subscriptions: %q", s)
	}
	declared := func(sub string) int64 {
		t.Helper()
		var at int64
		if err := db.QueryRow(`SELECT declared_at FROM `+defaultTable+`_subs WHERE queue = 'orders' AND sub = ?`, sub).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	at := declared("email")
	if at < ms(before) || at > ms(after) {
		t.Fatalf("declared at %d, want between %d and %d", at, ms(before), ms(after))
	}
	publish(t, q, "first")
	rs := rowsOf(t, db, defaultTable, "queue = 'orders'")
	if len(rs) != 2 || rs[0].sub != "billing" || rs[1].sub != "email" || rs[0].id != rs[1].id ||
		string(rs[0].body) != "first" || string(rs[1].body) != "first" || rs[0].publishedAt != rs[1].publishedAt {
		t.Fatalf("the rows of the first message: %+v", rs)
	}
	// A process that only publishes declares nothing, and its messages go
	// to the subscriptions in the database.
	publish(t, newQueue(t, db, "orders"), "second")
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE CAST(body AS TEXT) = 'second' AND sub IN ('email', 'billing')`); n != 2 {
		t.Fatalf("the second message has %d rows, want 2", n)
	}
	// Declared again, a subscription stays as it was.
	time.Sleep(2 * time.Millisecond)
	subscribe(t, newQueue(t, db, "orders"), "email")
	if declared("email") != at {
		t.Fatal("declared again, the subscription was declared anew")
	}
	// A subscription declared later gets what is published after.
	subscribe(t, newQueue(t, db, "orders"), "audit")
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'audit'`); n != 0 {
		t.Fatalf("audit has %d messages from before it was declared", n)
	}
	publish(t, q, "third")
	if rs := rowsOf(t, db, defaultTable, "CAST(body AS TEXT) = 'third'"); len(rs) != 3 || rs[0].sub != "audit" {
		t.Fatalf("the rows of the third message: %+v", rs)
	}
	// Another queue of the table has none.
	publish(t, newQueue(t, db, "jobs"), "job")
	if rs := rowsOf(t, db, defaultTable, "queue = 'jobs'"); len(rs) != 1 || rs[0].sub != "" {
		t.Fatalf("the rows of a queue with no subscriptions: %+v", rs)
	}
}

// Unsubscribe removes a subscription and its messages at once, those dead
// too. A message with a key keeps it for 24 hours.
func TestUnsubscribe(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 2 }))
	subscribe(t, q, "a", "b")
	for i := range 5 {
		publish(t, q, fmt.Sprint(i))
	}
	publish(t, q, "keyed", Dedup("k"))
	put(t, db, "orders", "a", stateDead, time.Now(), "")
	put(t, db, "orders", "a", stateDead, time.Now(), "dead and keyed")
	a := subOf(t, q, "a").(*Subscription)
	start := time.Now()
	if err := a.Unsubscribe(t.Context()); err != nil {
		t.Fatal(err)
	}
	if subs := subsOf(t, db, defaultTable, "orders"); fmt.Sprint(subs) != "[b]" {
		t.Fatalf("subscriptions %v, want [b]", subs)
	}
	if rs := rowsOf(t, db, defaultTable, "sub = 'a'"); len(rs) != 0 {
		t.Fatalf("a has %+v, want nothing", rs)
	}
	// The key of a message only a had is kept, and that of one b has
	// still is b's.
	kept(t, db, "orders", start, "dead and keyed")
	if rs := rowsOf(t, db, defaultTable, "dedup_key = 'k'"); len(rs) != 1 || rs[0].sub != "b" {
		t.Fatalf("deliveries with the key k: %+v, want b's", rs)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'b' AND state = 0`); n != 6 {
		t.Fatalf("b has %d messages waiting, want 6", n)
	}
	publish(t, q, "after")
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'a'`); n != 0 {
		t.Fatalf("a got a message once removed: %d rows", n)
	}
	if err := a.Consume(t.Context(), func(context.Context, *Message) error { return nil }); err == nil || !strings.Contains(err.Error(), `"a"`) {
		t.Fatalf("Consume of a removed subscription: %v", err)
	}
	// Unsubscribe again leaves the queue as it is.
	if err := a.Unsubscribe(t.Context()); err != nil {
		t.Errorf("Unsubscribe of a subscription removed: %v", err)
	}
	if subs := subsOf(t, db, defaultTable, "orders"); fmt.Sprint(subs) != "[b]" {
		t.Fatalf("subscriptions %v, want [b]", subs)
	}
}

// A Consume of a subscription that runs as Unsubscribe removes it ends,
// with ConsumeDead too, and says why: the subscription has nothing to hand out,
// and gets nothing. A Consume of another subscription goes on.
func TestUnsubscribeEndsConsume(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a", "b")
	fast := timed(func(t *timing) { t.poll = 10 * time.Millisecond })
	got := make(chan string, 10)
	h := func(sub string) func(context.Context, *Message) error {
		return func(_ context.Context, m *Message) error {
			got <- sub + " " + string(m.Body)
			return nil
		}
	}
	// Each runs once it handled a message.
	publish(t, q, "first")
	put(t, db, "orders", "a", stateDead, time.Now(), "")
	live := consume(t, subOf(t, q, "a"), h("a"), fast)
	dead := consumeDead(t, subOf(t, q, "a"), h("dead a"), fast)
	other := consume(t, subOf(t, q, "b"), h("b"), fast)
	want := map[string]bool{"a first": true, "dead a *": true, "b first": true}
	for range want {
		if s := recv(t, got, "a message"); !want[s] {
			t.Fatalf("handled %q", s)
		}
	}
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	for name, r := range map[string]*running{"Consume": live, "ConsumeDead": dead} {
		if err := r.wait(t, 5*time.Second); err == nil || !strings.Contains(err.Error(), `subscription "a"`) || !strings.Contains(err.Error(), "removed") {
			t.Errorf("%s of a subscription removed: %v, want why", name, err)
		}
	}
	publish(t, q, "second")
	if s := recv(t, got, "a message"); s != "b second" {
		t.Fatalf("handled %q, want b second", s)
	}
	if err := other.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

// A subscription removed and declared again while a Consume of it runs is
// another one: the Consume ends as for one removed, and hands out none of
// its messages, also when it was busy as it happened.
func TestRedeclareEndsConsume(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a")
	fast := timed(func(t *timing) { t.poll = 10 * time.Millisecond })
	got := make(chan string, 10)
	running, release := make(chan struct{}), make(chan struct{})
	r := consume(t, subOf(t, q, "a"), func(_ context.Context, m *Message) error {
		got <- string(m.Body)
		if string(m.Body) == "first" {
			close(running)
			<-release
		}
		return nil
	}, Workers(1), fast)
	publish(t, q, "first")
	<-running
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	q = newQueue(t, db, "orders")
	subscribe(t, q, "a")
	publish(t, q, "second")
	close(release)
	if err := r.wait(t, 5*time.Second); err == nil || !strings.Contains(err.Error(), `subscription "a"`) || !strings.Contains(err.Error(), "removed") {
		t.Fatalf("Consume of a subscription removed and declared again: %v, want why", err)
	}
	if s := recv(t, got, "the first message"); s != "first" {
		t.Fatalf("handled %q, want first", s)
	}
	select {
	case s := <-got:
		t.Fatalf("the Consume of the subscription removed handled %q", s)
	default:
	}
	if rs := rowsOf(t, db, defaultTable, "sub = 'a' AND state = 0"); len(rs) != 1 || string(rs[0].body) != "second" {
		t.Fatalf("rows %+v, want second waiting", rs)
	}
}

// An Unsubscribe that stops before its end leaves the subscription
// declared, with the messages it did not remove, so that its key is kept
// and Consume goes on with them. Unsubscribe again ends the work.
func TestUnsubscribeStops(t *testing.T) {
	for _, c := range []struct {
		name, trigger string
	}{
		{"in a batch", `BEFORE DELETE ON ` + deliveries},
		{"as the declaration goes", `BEFORE DELETE ON ` + defaultTable + `_subs`},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			subscribe(t, q, "a")
			publish(t, q, "keyed", Dedup("k"))
			publish(t, q, "plain")
			if _, err := db.Exec(`CREATE TRIGGER stop ` + c.trigger + ` BEGIN SELECT RAISE(ABORT, 'stopped'); END`); err != nil {
				t.Fatal(err)
			}
			if err := unsubscribe(t.Context(), q, "a"); err == nil || !strings.Contains(err.Error(), "stopped") {
				t.Fatalf("Unsubscribe that stops: %v", err)
			}
			if subs := subsOf(t, db, defaultTable, "orders"); fmt.Sprint(subs) != "[a]" {
				t.Fatalf("subscriptions %v once Unsubscribe stopped, want [a]", subs)
			}
			if _, err := db.Exec(`DROP TRIGGER stop`); err != nil {
				t.Fatal(err)
			}
			if err := unsubscribe(t.Context(), q, "a"); err != nil {
				t.Fatal(err)
			}
			if subs := subsOf(t, db, defaultTable, "orders"); len(subs) != 0 {
				t.Fatalf("subscriptions %v, want none", subs)
			}
			if rs := rowsOf(t, db, defaultTable, "1"); len(rs) != 0 {
				t.Fatalf("rows %+v, want none", rs)
			}
			kept(t, db, "orders", time.Now(), "k")
		})
	}
}

// Messages published as Unsubscribe removes the subscription are removed
// too: the last of them go with the declaration, a batch at most in one
// transaction.
func TestUnsubscribePublished(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 2 }))
	subscribe(t, q, "a", "b")
	publish(t, q, "x")
	var calls int
	undeclareHook = func() {
		calls++
		n := 2 // a batch: more may be left, so the declaration stays
		if calls == 3 {
			n = 1 // less: they go with it
		}
		for range n {
			publish(t, q, "during")
		}
	}
	t.Cleanup(func() { undeclareHook = nil })
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("the declaration was removed on try %d, want 3", calls)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'a'`); n != 0 {
		t.Fatalf("a has %d rows left", n)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'b'`); n != 6 {
		t.Fatalf("b has %d messages, want 6", n)
	}
}

// Two Unsubscribes of a subscription at once, and the subscription declared
// again once one of them ended: the other leaves the new declaration and
// its messages alone.
func TestUnsubscribeTwice(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a", "b")
	publish(t, q, "old")
	var calls atomic.Int32
	paused, goOn := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(goOn) })
	undeclareHook = func() {
		if calls.Add(1) == 1 {
			close(paused)
			<-goOn
		}
	}
	t.Cleanup(func() { undeclareHook = nil })
	t.Cleanup(resume)
	a := subOf(t, q, "a").(*Subscription)
	first := make(chan error, 1)
	go func() { first <- a.Unsubscribe(t.Context()) }()
	recv(t, paused, "the first Unsubscribe removes the messages")
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	subscribe(t, newQueue(t, db, "orders"), "a")
	publish(t, q, "new", Dedup("k"))
	resume()
	if err := recv(t, first, "the first Unsubscribe ends"); err != nil {
		t.Fatal(err)
	}
	if subs := subsOf(t, db, defaultTable, "orders"); fmt.Sprint(subs) != "[a b]" {
		t.Fatalf("subscriptions %v, want [a b]", subs)
	}
	if rs := rowsOf(t, db, defaultTable, "sub = 'a'"); len(rs) != 1 || string(rs[0].body) != "new" || rs[0].state != stateWaiting {
		t.Fatalf("a has %+v, want the new message waiting", rs)
	}
}

// Unsubscribe of a subscription removed already writes nothing: it does
// not wait for the write lock.
func TestUnsubscribeRemoved(t *testing.T) {
	db := openDB(t, "_pragma=busy_timeout(50)")
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a", "b")
	a := subOf(t, q, "a").(*Subscription)
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	q.cl.wait()
	freeKey(t, db, "orders", "k", time.Now())
	holdLock(t, db, time.Second)
	if err := a.Unsubscribe(t.Context()); err != nil {
		t.Fatalf("Unsubscribe of a subscription removed: %v", err)
	}
}

// A declaration is removed only once the millisecond it was made in has
// passed: the subscription declared again then has a declared_at of its
// own, which tells an Unsubscribe that read the first one that it is not
// the one to remove.
func TestUnsubscribeAfterDeclared(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	for range 20 {
		subscribe(t, newQueue(t, db, "orders"), "a")
		var at int64
		if err := db.QueryRow(`UPDATE ` + defaultTable + `_subs SET declared_at = ` + nowMS + ` RETURNING declared_at`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		if err := unsubscribe(t.Context(), q, "a"); err != nil {
			t.Fatal(err)
		}
		if now := time.Now().UnixMilli(); now <= at {
			t.Fatalf("Unsubscribe ended at %d, in the millisecond the subscription was declared", now)
		}
	}
}

// A subscription removed and declared again does not get what was
// published before.
func TestRedeclare(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a", "b")
	publish(t, q, "old")
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	subscribe(t, newQueue(t, db, "orders"), "a")
	publish(t, q, "new")
	got := make(chan string, 2)
	consume(t, subOf(t, q, "a"), func(ctx context.Context, m *Message) error {
		got <- string(m.Body)
		return nil
	})
	if b := recv(t, got, "a message of a"); b != "new" {
		t.Fatalf("a got %q, want new", b)
	}
	select {
	case b := <-got:
		t.Fatalf("a got %q too", b)
	case <-time.After(100 * time.Millisecond):
	}
}

// Messages of a subscription the queue does not have, which only a write
// from outside the queue leaves, keep Subscribe from making it: it would
// hand them out.
func TestDeclareLeftRows(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	left := put(t, db, "orders", "a", stateWaiting, time.Now(), "")
	if _, err := q.Subscribe(t.Context(), "a"); err == nil || !strings.Contains(err.Error(), "outside the queue") {
		t.Fatalf("Subscribe with messages left of a: %v", err)
	}
	if subs := subsOf(t, db, defaultTable, "orders"); len(subs) != 0 {
		t.Fatalf("subscriptions %v, want none", subs)
	}
	if _, err := db.Exec(`DELETE FROM ` + deliveries + ` WHERE sub = 'a'`); err != nil {
		t.Fatal(err)
	}
	gone(t, db, left)
	subscribe(t, q, "a")
}

func TestSubscriptionLimit(t *testing.T) {
	db := openDB(t)
	subscribe(t, newQueue(t, db, "full"), names("s", 64)...)
	if _, err := newQueue(t, db, "full").Subscribe(t.Context(), "one more"); err == nil || !strings.Contains(err.Error(), "64") {
		t.Fatalf("the 65th subscription: %v", err)
	}
	if s := subsOf(t, db, defaultTable, "full"); len(s) != 64 || slices.Contains(s, "one more") {
		t.Fatalf("%d subscriptions after the 65th was refused", len(s))
	}
	// Those that are there already count once.
	subscribe(t, newQueue(t, db, "full"), names("s", 64)...)

	subscribe(t, newQueue(t, db, "some"), names("s", 60)...)
	some := newQueue(t, db, "some")
	subscribe(t, some, names("t", 4)...)
	if s := subsOf(t, db, defaultTable, "some"); len(s) != 64 {
		t.Fatalf("%d subscriptions, want 64", len(s))
	}
	if _, err := some.Subscribe(t.Context(), "t4"); err == nil {
		t.Fatal("the 65th subscription: no error")
	}
}

// Processes that make subscriptions of one queue at once keep to the
// limit.
func TestSubscriptionLimitConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	newQueue(t, openPath(t, path), "q") // the tables
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		db := openPath(t, path)
		wg.Go(func() {
			q, err := New(t.Context(), db, "q")
			for _, n := range names(fmt.Sprint("g", i, "-"), 10) {
				if err != nil {
					break
				}
				_, err = q.Subscribe(t.Context(), n)
			}
			errs[i] = err
		})
	}
	wg.Wait()
	db := openPath(t, path)
	subs := subsOf(t, db, defaultTable, "q")
	for i, err := range errs {
		mine := 0
		for _, s := range subs {
			if strings.HasPrefix(s, fmt.Sprint("g", i, "-")) {
				mine++
			}
		}
		switch {
		case err == nil && mine == 10:
		case err != nil && mine < 10 && strings.Contains(err.Error(), "64"):
		default:
			t.Errorf("process %d: %v, with %d of its subscriptions made", i, err, mine)
		}
	}
	if len(subs) != 64 {
		t.Fatalf("%d subscriptions, want 64", len(subs))
	}
}

// The first time a queue gets a named subscription, the messages of its
// default subscription that are not handled yet go to it, the dead ones
// too: a process that only publishes may start before the one that makes
// it. Each keeps its ID: the message is the same. A subscription made after
// gets none of them.
func TestSubscriptionsTakeOver(t *testing.T) {
	db := openDB(t)
	p := newQueue(t, db, "orders")
	publish(t, p, "a")
	publish(t, p, "b", Delay(time.Hour))
	publish(t, p, "c", Dedup("k"))
	// As a handler of the default subscription would leave them: one
	// taken and tried before, one dead and tried twice by a handler of
	// dead messages, one dead and held for one, which stays held. And a key kept after its
	// message was handled.
	add(t, db, delivery{queue: "orders", state: stateTaken, runAt: 9999999999999, attempt: 3, token: 42, body: []byte("taken"), err: "failed", publishedAt: 1})
	freeKey(t, db, "orders", "done", time.Now())
	add(t, db, delivery{queue: "orders", state: stateDead, runAt: 5000, attempt: 20, token: 43, body: []byte("dead"), err: "boom", publishedAt: 1, deadAt: 4000, deadAttempt: 2})
	add(t, db, delivery{queue: "orders", state: stateDeadHeld, runAt: 9999999999999, attempt: 20, token: 44, body: []byte("held"), err: "bad", publishedAt: 1, deadAt: 3000, deadAttempt: 1})
	before := rowsOf(t, db, defaultTable, "sub = '' AND state IN (0, 1)")
	dead := rowsOf(t, db, defaultTable, "sub = '' AND state IN (3, 4)")
	deadRows := map[int64]deadRow{}
	for _, r := range dead {
		deadRows[r.id] = deadRowOf(t, db, r.id)
	}
	subscribe(t, newQueue(t, db, "orders"), "email", "billing")
	if rs := rowsOf(t, db, defaultTable, "sub = 'billing'"); len(rs) != 0 {
		t.Fatalf("billing, made after the first subscription, has %+v", rs)
	}
	if rs := rowsOf(t, db, defaultTable, "sub = ''"); len(rs) != 0 {
		t.Fatalf("left in the default subscription: %+v", rs)
	}
	// The delivery of a subscription of a message of before, by its ID.
	from := func(sub string, rs []row, b row) row {
		t.Helper()
		i := slices.IndexFunc(rs, func(r row) bool { return r.id == b.id })
		if i < 0 {
			t.Fatalf("%s has no delivery of %+v: %+v", sub, b, rs)
		}
		return rs[i]
	}
	for _, sub := range []string{"email"} {
		rs := rowsOf(t, db, defaultTable, "sub = ? AND state = 0", sub)
		if len(rs) != len(before) {
			t.Fatalf("%s has %d rows waiting, want %d", sub, len(rs), len(before))
		}
		for _, b := range before {
			r := from(sub, rs, b)
			if r.queue != "orders" || r.state != stateWaiting || r.attempt != 0 || r.err.Valid ||
				!slices.Equal(r.body, b.body) || r.key != b.key || r.publishedAt != b.publishedAt {
				t.Fatalf("%s: %+v, from %+v", sub, r, b)
			}
			// One held comes due as its hold ends: not while a handler
			// of the default subscription may still run it.
			if r.runAt != b.runAt {
				t.Fatalf("%s: %q runs at %d, it was %d", sub, r.body, r.runAt, b.runAt)
			}
		}
		rs = rowsOf(t, db, defaultTable, "sub = ? AND state <> 0", sub)
		if len(rs) != len(dead) {
			t.Fatalf("%s has %+v, want %d dead", sub, rs, len(dead))
		}
		for _, b := range dead {
			r := from(sub, rs, b)
			if r.state != b.state || r.attempt != b.attempt || r.err != b.err || !slices.Equal(r.body, b.body) || r.publishedAt != b.publishedAt {
				t.Fatalf("%s: %+v, from %+v", sub, r, b)
			}
			// It keeps when it died and its takes as a dead message, and
			// one held stays held until its hold ends.
			var d deadRow
			if err := db.QueryRow(`SELECT state, attempt, dead_attempt, run_at, dead_at, coalesce(error, '') FROM `+deliveries+` WHERE msg = ? AND sub = ?`, r.id, sub).
				Scan(&d.state, &d.attempt, &d.deadAttempt, &d.runAt, &d.deadAt, &d.err); err != nil {
				t.Fatal(err)
			}
			if bd := deadRows[b.id]; d.deadAt != bd.deadAt || d.deadAttempt != bd.deadAttempt {
				t.Fatalf("%s: %+v, from %+v", sub, d, bd)
			}
			if r.runAt != b.runAt {
				t.Fatalf("%s: %q runs at %d, it was %d", sub, r.body, r.runAt, b.runAt)
			}
		}
	}
	// The key goes with the message, and the one kept stays kept.
	publish(t, p, "c again", Dedup("k"))
	publish(t, p, "done again", Dedup("done"))
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE dedup_key IN ('k', 'done')`); n != 1 {
		t.Fatalf("%d deliveries with the keys, want that of c", n)
	}
	// Only the first time: a subscription declared later gets nothing of
	// before, and the default subscription gets nothing new.
	subscribe(t, newQueue(t, db, "orders"), "audit")
	publish(t, p, "d")
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'audit'`); n != 1 {
		t.Fatalf("audit has %d rows, want 1", n)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = ''`); n != 0 {
		t.Fatalf("the default subscription has %d rows, want none", n)
	}
}

// A message that a handler of the default subscription runs as the queue
// gets its first subscriptions is not run by them while that handler runs.
func TestSubscriptionsTakeOverHeld(t *testing.T) {
	for _, dead := range []bool{false, true} {
		t.Run(fmt.Sprint("dead=", dead), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			run := consume
			if dead {
				insertDead(t, db, "orders", "", time.Now(), "x", "")
				run = consumeDead
			} else {
				publish(t, q, "x")
			}
			started, end := make(chan int64, 2), make(chan struct{})
			free := sync.OnceFunc(func() { close(end) })
			h := func(ctx context.Context, m *Message) error {
				started <- m.ID
				<-end
				return nil
			}
			run(t, q, h)
			t.Cleanup(free) // before Consume is stopped
			recv(t, started, "the handler of the default subscription runs")
			subscribe(t, newQueue(t, db, "orders"), "a")
			run(t, subOf(t, q, "a"), h)
			t.Cleanup(free)
			select {
			case id := <-started:
				t.Fatalf("a runs message %d while the default subscription runs it", id)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

// A dead message that a ConsumeDead of the default subscription runs as
// the queue gets its first subscription stays held there until its hold
// ends: Requeue of that subscription skips it, so that no Consume runs it
// while the handler of the default subscription may still run it.
func TestSubscriptionsTakeOverDeadHeldRequeue(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	id := insertDead(t, db, "orders", "", time.Now(), "x", "")
	started, end := make(chan int64, 2), make(chan struct{})
	free := sync.OnceFunc(func() { close(end) })
	h := func(ctx context.Context, m *Message) error {
		started <- m.ID
		<-end
		return nil
	}
	consumeDead(t, q, h)
	t.Cleanup(free) // before Consume is stopped
	recv(t, started, "the handler of the default subscription runs")
	subscribe(t, newQueue(t, db, "orders"), "a")
	a := subOf(t, q, "a")
	if n, err := a.Requeue(t.Context(), []int64{id}); err != nil || n != 0 {
		t.Fatalf("Requeue of a: %d, %v, want 0: the message is held for the handler of the default subscription", n, err)
	}
	consume(t, a, h)
	t.Cleanup(free)
	select {
	case id := <-started:
		t.Fatalf("a runs message %d while the default subscription runs it", id)
	case <-time.After(200 * time.Millisecond):
	}
}

// onHandOver has f called before each batch of the handovers of the
// messages of a default subscription to the first named ones, until the
// test ends.
func onHandOver(t *testing.T, f func()) {
	handOverHook.Store(&f)
	t.Cleanup(func() { handOverHook.Store(nil) })
}

// leftToHandOver counts the messages of the default subscription of queue
// orders that are not handled.
func leftToHandOver(t *testing.T, db *sql.DB) int {
	t.Helper()
	return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE queue = 'orders' AND sub = '' AND state IN (0, 1, 3, 4)`)
}

// bodiesOf gives the bodies of the messages of a subscription of queue
// orders, sorted.
func bodiesOf(t *testing.T, db *sql.DB, sub string) []string {
	t.Helper()
	var out []string
	for _, r := range rowsOf(t, db, defaultTable, "queue = 'orders' AND sub = ?", sub) {
		out = append(out, string(r.body))
	}
	slices.Sort(out)
	return out
}

// The first subscriptions get the messages of the default subscription a
// batch at a time, each batch a write of its own, after the declaration,
// which hands over none of them when no handler holds one. They come in the
// order they would have, the dead ones too.
func TestSubscriptionsHandOverBatches(t *testing.T) {
	db := openDB(t)
	p := newQueue(t, db, "orders")
	var live, dead []string
	for i := range 3 {
		b := fmt.Sprint("dead ", i)
		insertDead(t, db, "orders", "", time.Now(), b, "")
		dead = append(dead, b)
	}
	for i := range 9 {
		b := fmt.Sprint("live ", i)
		publish(t, p, b)
		live = append(live, b)
	}
	named := func() int { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub <> ''`) }
	var writes []int
	onHandOver(t, func() { writes = append(writes, named()) })
	subscribe(t, newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 4 })), "a", "b")
	handOverHook.Store(nil)
	writes = append(writes, named())
	if writes[0] != 0 {
		t.Fatalf("the declaration handed over %d rows, want none", writes[0])
	}
	for i := 1; i < len(writes); i++ {
		if d := writes[i] - writes[i-1]; d > 4 {
			t.Fatalf("a write handed over %d rows, more than a batch of 4: %v", d, writes)
		}
	}
	if n, want := writes[len(writes)-1], len(live)+len(dead); n != want {
		t.Fatalf("handed over %d rows, want %d", n, want)
	}
	if n := leftToHandOver(t, db); n != 0 {
		t.Fatalf("%d left in the default subscription", n)
	}
	if rs := rowsOf(t, db, defaultTable, "sub = 'b'"); len(rs) != 0 {
		t.Fatalf("b, made after the first subscription, has %+v", rs)
	}
	for _, sub := range []string{"a"} {
		var gotLive, gotDead []string
		for _, r := range rowsOf(t, db, defaultTable, "sub = ?", sub) {
			if r.state == stateDead {
				gotDead = append(gotDead, string(r.body))
			} else {
				gotLive = append(gotLive, string(r.body))
			}
		}
		if !slices.Equal(gotLive, live) || !slices.Equal(gotDead, dead) {
			t.Fatalf("%s has %q and dead %q, want %q and %q", sub, gotLive, gotDead, live, dead)
		}
	}
}

// A handover that stopped in the middle, as when the process died, is ended
// by the next round of cleanup, and each message goes to each subscription
// once. The default subscription cannot be consumed meanwhile.
func TestSubscriptionsHandOverStopped(t *testing.T) {
	db := openDB(t)
	p := newQueue(t, db, "orders")
	var want []string
	for i := range 9 {
		b := fmt.Sprint(i)
		publish(t, p, b)
		want = append(want, b)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	onHandOver(t, func() {
		if count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub <> ''`) > 0 {
			cancel()
		}
	})
	if _, err := newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 4 })).Subscribe(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe: %v, want it stopped", err)
	}
	handOverHook.Store(nil)
	if n := leftToHandOver(t, db); n == 0 || n == len(want) {
		t.Fatalf("%d of %d messages left in the default subscription, want some", n, len(want))
	}
	cctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := p.Consume(cctx, func(context.Context, *Message) error { return nil }); err == nil || cctx.Err() != nil {
		t.Fatalf("Consume of the default subscription: %v, want it refused", err)
	}
	publish(t, p, "after")
	want = append(want, "after")
	slices.Sort(want)
	clean(t, p)
	if n := leftToHandOver(t, db); n != 0 {
		t.Fatalf("%d left in the default subscription after a round", n)
	}
	if got := bodiesOf(t, db, "a"); !slices.Equal(got, want) {
		t.Fatalf("a has %q, want %q", got, want)
	}
}

// The messages of the default subscription go to the first named
// subscription only, also when another is made while the handover is not
// done: the later one gets what is published after it, none of them.
func TestLaterSubscriptionGetsNoHandOver(t *testing.T) {
	db := openDB(t)
	p := newQueue(t, db, "orders")
	var want []string
	for i := range 9 {
		b := fmt.Sprint(i)
		publish(t, p, b)
		want = append(want, b)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	onHandOver(t, func() {
		if count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub <> ''`) > 0 {
			cancel()
		}
	})
	q := newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 4 }))
	if _, err := q.Subscribe(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe: %v, want it stopped", err)
	}
	handOverHook.Store(nil)
	if n := leftToHandOver(t, db); n == 0 || n == len(want) {
		t.Fatalf("%d of %d messages left in the default subscription, want some", n, len(want))
	}
	subscribe(t, q, "b")
	publish(t, p, "after")
	want = append(want, "after")
	slices.Sort(want)
	if n := leftToHandOver(t, db); n != 0 {
		t.Fatalf("%d left in the default subscription", n)
	}
	if got := bodiesOf(t, db, "a"); !slices.Equal(got, want) {
		t.Fatalf("a has %q, want %q", got, want)
	}
	if got := bodiesOf(t, db, "b"); !slices.Equal(got, []string{"after"}) {
		t.Fatalf("b has %q, want only what was published after it", got)
	}
}

// What is published while the messages of the default subscription are
// handed over goes to each subscription once, as each of those does.
func TestSubscriptionsHandOverPublish(t *testing.T) {
	db := openDB(t)
	p := newQueue(t, db, "orders")
	var want []string
	for i := range 9 {
		b := fmt.Sprint("before ", i)
		publish(t, p, b)
		want = append(want, b)
	}
	n := 0
	onHandOver(t, func() {
		b := fmt.Sprint("during ", n)
		n++
		publish(t, p, b)
		want = append(want, b)
	})
	subscribe(t, newQueue(t, db, "orders", limited(func(l *limits) { l.batch = 4 })), "a")
	handOverHook.Store(nil)
	if n < 3 {
		t.Fatalf("published during %d batches, want more", n)
	}
	if n := leftToHandOver(t, db); n != 0 {
		t.Fatalf("%d left in the default subscription", n)
	}
	slices.Sort(want)
	if got := bodiesOf(t, db, "a"); !slices.Equal(got, want) {
		t.Fatalf("a has %q, want %q", got, want)
	}
}

// A Consume of the default subscription that runs as the queue gets its
// first subscriptions takes no message from then on: the subscriptions
// would not get one it took and handled. The one it runs then goes to them,
// due as its hold ends, and what its handler writes finds no row.
func TestSubscriptionsHandOverConsume(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	var want []string
	for i := range 5 {
		b := fmt.Sprint(i)
		publish(t, q, b)
		want = append(want, b)
	}
	ran, end := make(chan string, len(want)), make(chan struct{})
	free := sync.OnceFunc(func() { close(end) })
	consume(t, q, func(ctx context.Context, m *Message) error {
		ran <- string(m.Body)
		<-end
		return nil
	}, Workers(1))
	t.Cleanup(free) // before Consume is stopped
	first := recv(t, ran, "the handler of the default subscription runs")
	var once sync.Once
	onHandOver(t, func() {
		once.Do(func() {
			// The handler returns, and its Consume looks for another
			// message, as the handover begins.
			free()
			time.Sleep(300 * time.Millisecond)
		})
	})
	subscribe(t, newQueue(t, db, "orders"), "a")
	select {
	case b := <-ran:
		t.Fatalf("the default subscription ran %q once the queue had subscriptions", b)
	case <-time.After(200 * time.Millisecond):
	}
	if n := leftToHandOver(t, db); n != 0 {
		t.Fatalf("%d left in the default subscription", n)
	}
	if got := bodiesOf(t, db, "a"); !slices.Equal(got, want) {
		t.Fatalf("a has %q, want %q", got, want)
	}
	if rs := rowsOf(t, db, defaultTable, "sub = 'a' AND body = CAST(? AS BLOB)", first); len(rs) != 1 || rs[0].runAt <= time.Now().UnixMilli() {
		t.Fatalf("a has %+v from the message the default subscription ran, want it due as the hold ends", rs)
	}
}

// Once the queue has named subscriptions, a Consume of the default
// subscription that runs sees that it ends, and its take takes none, also
// while messages of the default subscription are left to hand over.
func TestDefaultTakesNothingWithSubscriptions(t *testing.T) {
	for _, dead := range []bool{false, true} {
		t.Run(fmt.Sprint("dead=", dead), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			if dead {
				insertDead(t, db, "orders", "", time.Now().Add(-time.Second), "x", "")
			} else {
				publish(t, q, "x")
			}
			c := &consumer{q: q, s: q.def, cfg: consumeConfig{dead: dead, maxAttempts: defaultMaxAttempts, t: defaultTiming()}, sql: q.consumeSQL(dead), notes: newNotifier(nil, errorEvery)}
			if until, err := c.next(t.Context()); err != nil || !until.IsZero() {
				t.Fatalf("next: %v, %v, want a message due", until, err)
			}
			// Declared, as by a New that stopped before it handed the
			// messages over.
			if _, err := db.Exec(`INSERT INTO ` + defaultTable + `_subs (queue, sub, declared_at) VALUES ('orders', 'a', 1)`); err != nil {
				t.Fatal(err)
			}
			if _, err := c.next(t.Context()); !errors.Is(err, errRemoved) {
				t.Fatalf("next: %v, want %v", err, errRemoved)
			}
			if n, err := changed(db.Exec(c.sql.take, append(c.errArgs(leaseEnded, "orders", "", 1, 1000, 10, defaultMaxAttempts), c.mine()...)...)); err != nil || n != 0 {
				t.Fatalf("took %d: %v, want none", n, err)
			}
		})
	}
}

// A Consume of the default subscription that runs as another process gives
// the queue its first named subscriptions returns the error that a Consume
// started then gets, once its handlers had their time, as when its
// subscription is removed: what they run went to the subscriptions.
func TestDefaultConsumeEndsWithSubscriptions(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(fmt.Sprint("busy=", busy), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			b := newBlocking()
			h := func(ctx context.Context, m *Message) error {
				if string(m.Body) == "first" {
					return nil
				}
				return b.h(ctx, m)
			}
			r := consume(t, q, h, Workers(1), shortHold)
			// The Consume runs, past the checks a Consume makes as it
			// starts: one that starts once the subscriptions are there
			// returns the error of its start, not that of its end.
			publish(t, q, "first")
			eventually(t, 5*time.Second, "the first message is handled", func() bool {
				return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
			})
			if busy {
				publish(t, q, "m")
				recv(t, b.started, "the handler runs")
			}
			subscribe(t, newQueue(t, db, "orders"), "a")
			err := r.wait(t, 5*time.Second)
			if b.running.Load() {
				t.Fatal("Consume returned while its handler ran")
			}
			if busy {
				if c := recv(t, b.cause, "the handler ends"); !errors.Is(c, errNotHeld) {
					t.Fatalf("the context of the handler ended with %v, want %v", c, errNotHeld)
				}
			}
			fresh := q.Consume(t.Context(), b.h)
			if fresh == nil || !errors.Is(err, errRemoved) || !strings.Contains(err.Error(), fresh.Error()) {
				t.Fatalf("Consume returned %v, want what one started now returns: %v", err, fresh)
			}
		})
	}
}

// A Consume whose every worker waits to write a result that keeps failing
// still sees its subscription removed, and returns.
func TestUnsubscribeEndsConsumeWritingResult(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a")
	publish(t, q, "m")
	started, release := make(chan struct{}), make(chan struct{})
	r := consume(t, subOf(t, q, "a"), func(context.Context, *Message) error {
		close(started)
		<-release
		return RetryIn(time.Hour)
	}, Workers(1), timed(func(t *timing) {
		t.poll, t.shutdown, t.cancelled = 20*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond
		shortRetry(t)
	}))
	recv(t, started, "the handler runs")
	// The result of RetryIn gives the take back, and changes attempt: this
	// makes that write fail as long as it is tried, and no other.
	if _, err := db.Exec(`CREATE TRIGGER no_again BEFORE UPDATE OF attempt ON ` + deliveries + ` BEGIN SELECT * FROM missing; END`); err != nil {
		t.Fatal(err)
	}
	close(release)
	time.Sleep(100 * time.Millisecond) // the result fails
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	if err := r.wait(t, 5*time.Second); !errors.Is(err, errRemoved) {
		t.Fatalf("Consume returned %v, want the error of its subscription removed", err)
	}
}
