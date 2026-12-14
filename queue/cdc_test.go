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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
)

// cdcOpt is the option of package cdc, with c.
func cdcOpt(c *queuecdc.Config) Option { return queuecdc.Option(c).(Option) }

// The names of the queues of package cdc are its own: New refuses them,
// unless given its option.
func TestCDCPrefix(t *testing.T) {
	db := openDB(t)
	for _, name := range []string{"cdc:orders", "cdc:"} {
		_, err := New(t.Context(), db, name)
		if err == nil || !strings.Contains(err.Error(), "cdc:") {
			t.Fatalf("New(%q): %v, want an error that says the names are kept for package cdc", name, err)
		}
	}
	if _, err := New(t.Context(), db, "CDC:orders"); err != nil {
		t.Fatalf("New of another case: %v", err)
	}
	if _, err := New(t.Context(), db, "cdc:orders", cdcOpt(&queuecdc.Config{Retain: time.Hour})); err != nil {
		t.Fatalf("New with the option of package cdc: %v", err)
	}
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+`_queues WHERE queue = 'cdc:orders' AND no_default AND retain = 3600000`); n != 1 {
		t.Fatal("the queue of package cdc has a default subscription, or does not keep its messages")
	}
}

// The cleanup of a queue of package cdc keeps a message that waits,
// however long, and every dead message until it expires. It counts those
// that expire for their subscription, in the transaction that drops them.
func TestCDCClean(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "cdc:orders", cdcOpt(&queuecdc.Config{Retain: time.Hour}),
		limited(func(l *limits) { l.stale, l.maxDead, l.batch = time.Hour, 2, 2 }))
	for _, s := range []string{"s", "t"} {
		if _, err := q.Subscribe(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	waits := put(t, db, q.name, "s", stateWaiting, now.Add(-8*24*time.Hour), "")
	held := put(t, db, q.name, "s", stateTaken, now.Add(-8*24*time.Hour), "")
	var dead, old []int64
	for i := range 4 {
		dead = append(dead, put(t, db, q.name, "s", stateDead, now.Add(-time.Duration(i+1)*time.Hour), ""))
	}
	for i := range 3 {
		old = append(old, put(t, db, q.name, "s", stateDead, now.Add(-31*24*time.Hour-time.Duration(i)*time.Hour), ""))
	}
	old = append(old, put(t, db, q.name, "t", stateDead, now.Add(-31*24*time.Hour), ""))

	clean(t, q)
	in(t, db, stateWaiting, waits)
	in(t, db, stateTaken, held)
	in(t, db, stateDead, dead...)
	for _, id := range old {
		if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = ?`, id); n != 0 {
			t.Fatalf("dead message %d, expired, is still there", id)
		}
	}
	for sub, want := range map[string]int{"s": 3, "t": 1} {
		if n := count(t, db, `SELECT expired FROM `+defaultTable+`_subs WHERE queue = ? AND sub = ?`, q.name, sub); n != want {
			t.Fatalf("subscription %s counted %d expired, want %d", sub, n, want)
		}
	}
}

// lostTest is a subscription of a queue of package cdc, with OnError
// called on the consumers it makes.
type lostTest struct {
	t   *testing.T
	db  *sql.DB
	q   *Queue
	s   *Subscription
	mu  sync.Mutex
	got []error
	// block, when set, is where OnError waits, in its next call.
	block chan struct{}
}

func newLostTest(t *testing.T) *lostTest {
	db := openDB(t)
	q := newQueue(t, db, "cdc:orders", cdcOpt(&queuecdc.Config{Retain: time.Hour}))
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	return &lostTest{t: t, db: db, q: q, s: s}
}

func (l *lostTest) onError(err error) {
	l.mu.Lock()
	l.got = append(l.got, err)
	block := l.block
	l.block = nil
	l.mu.Unlock()
	if block != nil {
		<-block
	}
}

func (l *lostTest) consumer() *consumer {
	return &consumer{q: l.q, s: l.s, cfg: consumeConfig{onError: l.onError}, notes: newNotifier(l.onError, time.Second)}
}

// set makes n the count of expired dead changes of the subscription.
func (l *lostTest) set(n int) {
	l.t.Helper()
	if _, err := l.db.Exec(`UPDATE `+defaultTable+`_subs SET expired = ? WHERE queue = ? AND sub = 's'`, n, l.q.name); err != nil {
		l.t.Fatal(err)
	}
}

// left is the count of expired dead changes not told yet.
func (l *lostTest) left() int {
	return count(l.t, l.db, `SELECT expired FROM `+defaultTable+`_subs WHERE queue = ? AND sub = 's'`, l.q.name)
}

// told is what OnError got, each error checked to say n dead changes of
// the n given expired.
func (l *lostTest) told(n ...int) {
	l.t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	ok := len(l.got) == len(n)
	for i := 0; ok && i < len(n); i++ {
		ok = errors.Is(l.got[i], queuecdc.ErrChangesLost) && strings.Contains(l.got[i].Error(), fmt.Sprintf(" %d dead changes expired", n[i]))
	}
	if !ok {
		l.t.Fatalf("OnError got %v, want errors for %v dead changes", l.got, n)
	}
}

// lost runs c.lost in a goroutine, and gives a channel closed as it returns.
func (l *lostTest) lost(ctx context.Context, c *consumer) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := c.lost(ctx); err != nil {
			l.t.Error(err)
		}
	}()
	return done
}

// Of two Consumes that see the count of the subscription at once, one
// tells it, and the other leaves it held by none.
func TestCDCLostOnce(t *testing.T) {
	l := newLostTest(t)
	consumers := []*consumer{l.consumer(), l.consumer()}
	// between has the second run between the read and the hold of the
	// first, and returns once it called OnError.
	between := func(block chan struct{}) chan struct{} {
		done := make(chan struct{})
		h := func() {
			lostHook.Store(nil)
			l.mu.Lock()
			l.block = block
			want := len(l.got) + 1
			l.mu.Unlock()
			go func() {
				defer close(done)
				if err := consumers[1].lost(t.Context()); err != nil {
					t.Error(err)
				}
			}()
			eventually(t, 5*time.Second, "OnError called", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.got) == want })
			if block == nil {
				<-done
			}
		}
		lostHook.Store(&h)
		return done
	}
	defer lostHook.Store(nil)

	// The second holds the count as OnError tells it.
	l.set(2)
	release := make(chan struct{})
	done := between(release)
	if err := consumers[0].lost(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-done
	l.told(2)

	// The second told it all.
	l.set(3)
	between(nil)
	if err := consumers[0].lost(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.told(2, 3)

	// Neither holds what is left.
	l.set(4)
	if err := consumers[1].lost(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.told(2, 3, 4)
	if n := l.left(); n != 0 {
		t.Fatalf("%d expired left to tell", n)
	}
}

// The count comes off only once OnError returned: a Consume that ends
// while OnError is busy loses none of it.
func TestCDCLostKept(t *testing.T) {
	l := newLostTest(t)
	release := make(chan struct{})
	l.block = release // OnError is slow, as one that logs over the network
	c := l.consumer()
	l.set(2)
	ctx, cancel := context.WithCancel(t.Context())
	first := l.lost(ctx, c)
	eventually(t, 5*time.Second, "OnError called", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.got) == 1 })
	l.set(5) // 3 more expired meanwhile
	<-l.lost(t.Context(), c)
	// Consume ends now.
	cancel()
	ended := make(chan struct{})
	go func() { c.notes.end(); close(ended) }()
	time.Sleep(50 * time.Millisecond)
	close(release)
	<-ended
	<-first
	l.told(2)
	if n := l.left(); n != 3 {
		t.Fatalf("%d expired left to tell, want the 3 OnError did not hear of", n)
	}
	// The next Consume tells them.
	c = l.consumer()
	<-l.lost(t.Context(), c)
	eventually(t, 5*time.Second, "OnError called", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.got) == 2 })
	c.notes.end()
	l.told(2, 3)
	if n := l.left(); n != 0 {
		t.Fatalf("%d expired left to tell", n)
	}
}

// A Consume whose hold on the count ended, as one that died or whose
// OnError did not return in time, leaves the count to another, which tells
// it again: once each, and the first takes nothing off.
func TestCDCLostRetold(t *testing.T) {
	l := newLostTest(t)
	l.set(2)
	until := func(d time.Duration) {
		if _, err := l.db.Exec(`UPDATE `+defaultTable+`_subs SET telling_until = ? WHERE queue = ? AND sub = 's'`,
			time.Now().Add(d).UnixMilli(), l.q.name); err != nil {
			t.Fatal(err)
		}
	}
	// Held by a Consume that died.
	until(time.Hour)
	<-l.lost(t.Context(), l.consumer())
	l.told()
	until(-time.Second)

	defer func(d time.Duration) { lostHold = d }(lostHold)
	lostHold = 200 * time.Millisecond
	release := make(chan struct{})
	l.block = release
	first := l.lost(t.Context(), l.consumer())
	eventually(t, 5*time.Second, "OnError called", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.got) == 1 })
	time.Sleep(2 * lostHold)
	<-l.lost(t.Context(), l.consumer())
	l.told(2, 2)
	close(release)
	<-first
	if n := l.left(); n != 0 {
		t.Fatalf("%d expired left to tell, want 0", n)
	}
}

// A Consume tells OnError of the dead changes that expired as it starts,
// and of those its rounds of cleanup delete as each ends, not a check
// later: one that runs less than a minute tells them too.
func TestCDCLostAtStart(t *testing.T) {
	for _, before := range []bool{true, false} {
		t.Run(fmt.Sprintf("counted before %v", before), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "cdc:orders", cdcOpt(&queuecdc.Config{Retain: time.Hour, Every: time.Hour,
				Check: func(context.Context) error { return nil }}))
			s, err := q.Subscribe(t.Context(), "s")
			if err != nil {
				t.Fatal(err)
			}
			if before {
				// No round of cleanup runs as Consume starts: one ran.
				done, ok := q.cl.claim(time.Hour, true)
				if !ok {
					t.Fatal("a round runs")
				}
				q.cl.end(done)
				if _, err := db.Exec(`UPDATE `+defaultTable+`_subs SET expired = 2 WHERE queue = ? AND sub = 's'`, q.name); err != nil {
					t.Fatal(err)
				}
			} else {
				for range 2 {
					put(t, db, q.name, "s", stateDead, time.Now().Add(-31*24*time.Hour), "")
				}
			}
			told := make(chan error, 1)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- s.Consume(ctx, func(context.Context, *Message) error { return nil }, OnError(func(err error) {
					select {
					case told <- err:
					default:
					}
				}))
			}()
			defer func() {
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("Consume: %v", err)
				}
			}()
			select {
			case err := <-told:
				if !errors.Is(err, queuecdc.ErrChangesLost) || !strings.Contains(err.Error(), " 2 dead changes expired") {
					t.Fatalf("OnError got %v, want the 2 dead changes that expired", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("OnError heard of no dead change that expired within 5s")
			}
		})
	}
}

// A Consume of a queue of package cdc watched again between its read and
// its take takes nothing: the take checks, in its own statement, that the
// queue is of the watch Consume was started on, also while the
// subscription is still there, as Unwatch leaves it until its end.
func TestCDCTakeOfAnotherWatch(t *testing.T) {
	for _, prefetch := range []int{0, 4} {
		t.Run(fmt.Sprintf("prefetch %d", prefetch), func(t *testing.T) { testCDCTakeOfAnotherWatch(t, prefetch) })
	}
}

func testCDCTakeOfAnotherWatch(t *testing.T, prefetch int) {
	db := openDB(t)
	q := newQueue(t, db, "cdc:orders", cdcOpt(&queuecdc.Config{Gen: 5, Retain: time.Hour, Every: time.Hour,
		Check: func(context.Context) error { return nil }}))
	gen := func(n int) {
		if _, err := db.Exec(`UPDATE `+defaultTable+`_queues SET gen = ? WHERE queue = ?`, n, q.name); err != nil {
			t.Fatal(err)
		}
	}
	gen(5)
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	id := put(t, db, q.name, "s", stateWaiting, time.Now().Add(-time.Second), "")
	onTake(t, func() { gen(6) })
	var got atomic.Int64
	r := consume(t, s, func(context.Context, *Message) error { got.Add(1); return nil }, Prefetch(prefetch))
	if err := r.wait(t, 10*time.Second); !errors.Is(err, ErrStopped) {
		t.Fatalf("Consume: %v, want ErrStopped", err)
	}
	if n := got.Load(); n != 0 {
		t.Fatalf("the Consume of the watch before handled %d changes", n)
	}
	in(t, db, stateWaiting, id)
}

// A Consume that starts as Unwatch of package cdc runs returns ErrStopped,
// also when Unwatch ends while Consume checks its subscription: Unwatch
// stops the watch and, in a later transaction, removes the subscriptions,
// so a check that saw the watch on before and the subscription gone after
// would say the subscription was removed by Unsubscribe.
func TestCDCConsumeAsUnwatchEnds(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "cdc:orders", cdcOpt(&queuecdc.Config{Gen: 5, Retain: time.Hour, Every: time.Hour,
		Check: func(context.Context) error { return nil }}))
	if _, err := db.Exec(`UPDATE `+defaultTable+`_queues SET gen = 5 WHERE queue = ?`, q.name); err != nil {
		t.Fatal(err)
	}
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	h := func() {
		once.Do(func() {
			// As Unwatch does it, each in a transaction of its own.
			for _, query := range []string{
				`UPDATE ` + defaultTable + `_queues SET gen = 0 WHERE queue = ?`,
				`DELETE FROM ` + defaultTable + `_subs WHERE queue = ?`,
			} {
				if _, err := db.Exec(query, q.name); err != nil {
					t.Error(err)
				}
			}
		})
	}
	checkHook.Store(&h)
	t.Cleanup(func() { checkHook.Store(nil) })
	r := consume(t, s, func(context.Context, *Message) error { return nil })
	if err := r.wait(t, 10*time.Second); !errors.Is(err, ErrStopped) {
		t.Fatalf("Consume as Unwatch ends: %v, want ErrStopped", err)
	}
}
