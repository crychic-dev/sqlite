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
	"sync/atomic"
	"time"
)

// Subscription is a named subscription of a queue, as Subscribe and
// Subscription give it. Each message published while the subscription is
// there goes to it, and is handled on its own: the processes that handle
// one subscription share its messages. It is safe for use by many
// goroutines.
//
// A Subscription is the subscription that was there as it was given: once
// Unsubscribe removed that one, its methods fail, also when a subscription
// of the same name was made again since. Subscribe or Subscription then
// gives the new one.
type Subscription struct {
	q    *Queue
	name string
	// declared is when the subscription was made (declared_at), later
	// than any subscription of the queue made before (declare), which
	// tells it from one of the same name made again after it was removed.
	// 0 for the default subscription.
	declared int64
}

// at is the declared_at of the subscription in a statement, NULL for the
// default one.
func (s *Subscription) at() any {
	if s.name == "" {
		return nil
	}
	return s.declared
}

// Subscribe gives the named subscription name of the queue, and makes it
// when the queue does not have it: each message published from then on
// goes to it. It is kept in the database, so a process that only publishes
// need not make it, and the processes that handle it call Subscribe or
// Subscription with the same name. A queue has at most 64 named
// subscriptions.
//
// The first time a queue gets a named subscription, the messages of its
// default subscription that are not handled yet go to it, and to it only,
// the dead ones too, so that what a process published before is not left
// behind. A message that a handler of the default subscription holds goes
// once the hold ends, and the context of the handler is cancelled before
// (Subscription.Consume): the message may then be handled twice, but not
// at once by a handler that stops when its context is cancelled, as at
// MaxRun. From then on the default subscription gets no message, and a
// Consume of it that runs takes none and returns the error a Consume of it
// started then gets. Subscribe hands the messages over a batch at a time,
// so that other writes go on in between, and returns once it is done. A
// Subscribe that stops before, as when its ctx ends, leaves the rest to the
// next Subscribe, New or round of cleanup of the queue. A subscription made
// later gets only what is published after it, also while the messages are
// not all handed over, so what it gets does not depend on when it was made.
// Unsubscribe of the first removes those it was not handed yet with it.
//
// Processes that call Subscribe at once make the subscription once, and
// hand over each message once. On the queue of a table that package cdc no
// longer watches, Subscribe fails with ErrStopped.
func (q *Queue) Subscribe(ctx context.Context, name string) (*Subscription, error) {
	if name == "" {
		return nil, errors.New("queue: Subscribe with no name: the methods of Queue handle the default subscription")
	}
	at, err := q.declare(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := q.handOver(ctx); err != nil {
		return nil, err
	}
	return &Subscription{q: q, name: name, declared: at}, nil
}

// Subscription gives the named subscription name of the queue, and fails
// when the queue does not have it: for a program that looks at a
// subscription, so that a name mistyped does not make one that nobody
// handles. It writes nothing.
func (q *Queue) Subscription(ctx context.Context, name string) (*Subscription, error) {
	if name == "" {
		return nil, errors.New("queue: Subscription with no name: the methods of Queue handle the default subscription")
	}
	var at sql.NullInt64
	var have sql.NullString
	if err := q.db.QueryRowContext(ctx, `SELECT (SELECT declared_at FROM `+q.subs+` WHERE queue = ?1 AND sub = ?2),
		(SELECT group_concat(sub, ', ' ORDER BY sub) FROM `+q.subs+` WHERE queue = ?1)`, q.name, name).Scan(&at, &have); err != nil {
		return nil, err
	}
	if !at.Valid {
		if !have.Valid {
			have.String = "none"
		}
		return nil, fmt.Errorf("queue: queue %q has no subscription %q, Subscribe makes it: it has %s", q.name, name, have.String)
	}
	return &Subscription{q: q, name: name, declared: at.Int64}, nil
}

// check says whether the subscription may be used: gone is the error to
// give when it may not, and err the error of the database. A named
// subscription may be used while the queue has it as it was given. The
// default one may while the queue has no named subscription and is not
// one without a default subscription. Neither may on the queue of a table
// that package cdc no longer watches (ErrStopped).
//
// One statement reads the generation of the queue and its subscriptions,
// so that both are of one state of the database. Unwatch of package cdc
// stops the watch in one transaction and removes the subscriptions in a
// later one: read apart, the watch could look on and the subscription
// removed, and check would blame Unsubscribe.
func (s *Subscription) check(ctx context.Context) (gone, err error) {
	q := s.q
	var gen int64
	var there bool
	var named sql.NullString
	var noDefault int
	if s.name != "" {
		err = q.db.QueryRowContext(ctx, `SELECT `+q.genSQL()+`,
			EXISTS (SELECT 1 FROM `+q.subs+` WHERE queue = ?1 AND sub = ?2 AND declared_at = ?3)`,
			q.name, s.name, s.declared).Scan(&gen, &there)
	} else {
		err = q.db.QueryRowContext(ctx, `SELECT `+q.genSQL()+`,
			(SELECT group_concat(sub, ', ' ORDER BY sub) FROM `+q.subs+` WHERE queue = ?1),
			coalesce((SELECT no_default FROM `+q.queues+` WHERE queue = ?1), 0)`,
			q.name).Scan(&gen, &named, &noDefault)
	}
	if err != nil {
		return nil, err
	}
	if h := checkHook.Load(); h != nil {
		(*h)()
	}
	switch {
	case q.cdc != nil && gen != q.cdc.Gen:
		return q.stoppedError(), nil
	case s.name != "" && !there:
		return fmt.Errorf("queue: subscription %q of queue %q was removed (Unsubscribe)", s.name, q.name), nil
	case s.name != "":
		return nil, nil
	case noDefault != 0:
		return fmt.Errorf("queue: queue %q has no default subscription: Subscribe gives a subscription to handle", q.name), nil
	case named.Valid:
		return fmt.Errorf("queue: queue %q has named subscriptions, and its messages go to them: Subscribe or Subscription gives one to handle, of %s", q.name, named.String), nil
	}
	return nil, nil
}

// checkHook, when set by a test, is called by check after its statement.
var checkHook atomic.Pointer[func()]

// usable fails when the subscription may not be used (check).
func (s *Subscription) usable(ctx context.Context) error {
	gone, err := s.check(ctx)
	if err != nil {
		return err
	}
	return gone
}

// declare makes the named subscription name of the queue unless it has it,
// and gives when it was made. When it is the first of the queue, the
// messages of the default subscription that its handlers hold go to it in
// the same transaction, and handOver hands over the others after. The
// transaction writes before it reads, so it reads with the write lock held:
// of processes that declare at once, one makes the subscription, and the
// others find it.
func (q *Queue) declare(ctx context.Context, name string) (int64, error) {
	read := `SELECT (SELECT declared_at FROM ` + q.subs + ` WHERE queue = ?1 AND sub = ?2)`
	var at sql.NullInt64
	if err := q.db.QueryRowContext(ctx, read, q.name, name).Scan(&at); err != nil {
		return 0, err
	}
	if at.Valid {
		// Nothing to write, on a queue still watched.
		return at.Int64, q.stopped(ctx, q.db)
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// declared_at is when it is made, unless that is not after the last
	// subscription made: then a millisecond after it.
	n, err := changed(tx.ExecContext(ctx, `INSERT INTO `+q.subs+` (queue, sub, declared_at, inherits)
		VALUES (?1, ?2, max(`+nowMS+`, (SELECT declared FROM `+q.queues+` WHERE queue = ?1) + 1),
			NOT EXISTS (SELECT 1 FROM `+q.subs+` WHERE queue = ?1)) ON CONFLICT DO NOTHING`, q.name, name))
	if err != nil {
		return 0, err
	}
	// With the write lock held: an Unwatch that stopped the watch of the
	// table, and deletes its subscriptions, committed before or waits.
	if err := q.stopped(ctx, tx); err != nil {
		return 0, err
	}
	if n > 0 {
		if err := q.declared(ctx, tx, name); err != nil {
			return 0, err
		}
	}
	if err := tx.QueryRowContext(ctx, read, q.name, name).Scan(&at); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return at.Int64, nil
}

// declared notes, in tx, when the subscription name it just made was
// made, checks it, and when it is the first of the queue hands over the
// messages of the default subscription that its handlers hold.
func (q *Queue) declared(ctx context.Context, tx *sql.Tx, name string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE `+q.queues+` SET declared = (SELECT declared_at FROM `+q.subs+` WHERE queue = ?1 AND sub = ?2)
		WHERE queue = ?1`, q.name, name); err != nil {
		return err
	}
	// Unsubscribe removes the messages of a subscription with it, so only
	// a write from outside the queue leaves some: the subscription would
	// hand out what was published before it was made.
	var left bool
	if err := tx.QueryRowContext(ctx, q.cleanSQL().left, q.name, name).Scan(&left); err != nil {
		return err
	}
	if left {
		return fmt.Errorf("queue: queue %q has messages of subscription %q, which it does not have: a write from outside the queue left them in %s, and Subscribe would hand them out", q.name, name, q.deliveries)
	}
	var total int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM `+q.subs+` WHERE queue = ?1`, q.name).Scan(&total); err != nil {
		return err
	}
	if total > maxSubscriptions {
		return fmt.Errorf("queue: queue %q would have %d subscriptions, and a queue has at most %d", q.name, total, maxSubscriptions)
	}
	if total == 1 {
		// The first: from now on a Consume of the default subscription
		// takes no message, and those its handlers hold go now, so that
		// what the handlers write then finds no row. Were one left to a
		// later batch, its handler could confirm it before, and the
		// subscription would never get it. They are as many as the
		// handlers held, not the messages that wait.
		s := q.handOverSQL()
		for _, state := range []int{stateTaken, stateDeadHeld} {
			if _, err := s.run(ctx, tx, q.name, state, -1); err != nil {
				return err
			}
		}
	}
	return nil
}

// Unsubscribe removes the subscription, and its messages at once, those
// dead too, and when it is the one the messages of the default
// subscription went to (Subscribe) those not handed over to it yet. A
// message with a key keeps it for 24 hours (Dedup). A message
// published from then on does not go to the subscription. A Consume of it
// fails, and one that runs returns an error that says so the next time it
// looks for messages, also when the subscription is made again by then.
// The contexts of its handlers that run are cancelled at the next renewal
// of their holds, and what they write then finds no message. Once a queue
// has no named subscription left, its messages go to the default
// subscription again.
//
// The messages are removed a batch at a time while the subscription is
// still there, so that other writes go on in between, and the last of them
// with the subscription. If Unsubscribe stops before that, as when ctx
// ends, the subscription is still there, with the messages not removed
// yet: Unsubscribe again ends the work. While messages are published
// faster than it removes them, it goes on until ctx ends. A subscription
// removed already, as by Unsubscribe of another Subscription, is left as
// it is, and Unsubscribe returns nil: so is one of the same name made again
// since, which is not this one.
func (s *Subscription) Unsubscribe(ctx context.Context) error {
	q := s.q
	// When the subscription is gone there is nothing to write, and
	// Unsubscribe does not wait for the write lock.
	gone, err := s.check(ctx)
	if err != nil || gone != nil {
		return err
	}
	c := q.cleanSQL()
	for {
		for _, drop := range []string{c.drop, c.inherited} {
			if err := q.batches(ctx, drop, q.name, s.name, q.lim.batch, s.declared); err != nil {
				return q.unsubscribeError(ctx, err)
			}
		}
		done, err := q.undeclare(ctx, s.name, s.declared)
		if err != nil {
			return q.unsubscribeError(ctx, err)
		}
		if done {
			return nil
		}
	}
}

// unsubscribeError is err, the error of a step of Unsubscribe, unless the wait
// of the queue ran out: a step waits up to q.wait and the caller's context ends
// it too, so a deadline error while ctx is still live is the wait of the
// queue, and gets the error of waitedError.
func (q *Queue) unsubscribeError(ctx context.Context, err error) error {
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return q.waitedError("Unsubscribe")
	}
	return err
}

// undeclareHook, when set by a test, is called before each transaction of
// Unsubscribe that removes the subscription.
var undeclareHook func()

// undeclare removes the subscription name made at at, with its messages
// left, in one transaction: unless a batch or more are left, as when they
// are published faster than Unsubscribe removes them. Then it changes
// nothing and says it is not done, so that no transaction changes many
// rows: the writes of others would wait for it. It is done, and changes
// nothing, when the queue has no subscription name made at at any more.
//
// The transaction ends once the millisecond the subscription was made in
// has passed, and declare reads the time once it has the write lock: so the
// subscription made again after it has a later declared_at.
func (q *Queue) undeclare(ctx context.Context, name string, at int64) (done bool, err error) {
	if undeclareHook != nil {
		undeclareHook()
	}
	// The clock may also have gone back since: then it is not waited for.
	if d := time.UnixMilli(at + 1).Sub(time.Now()); d > 0 && d <= time.Millisecond {
		time.Sleep(d)
	}
	wctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	tx, err := q.db.BeginTx(wctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// The first statement writes: a deferred transaction takes the write
	// lock with it, and reads what is there then.
	c := q.cleanSQL()
	for _, drop := range []string{c.drop, c.inherited} {
		n, err := changed(tx.ExecContext(wctx, drop, q.name, name, q.lim.batch, at))
		if err != nil || n >= int64(q.lim.batch) {
			return false, err
		}
	}
	m, err := changed(tx.ExecContext(wctx, `DELETE FROM `+q.subs+` WHERE queue = ?1 AND sub = ?2 AND declared_at = ?3`, q.name, name, at))
	if err != nil || m == 0 {
		// Not made at at any more: the drop above changed nothing.
		return err == nil, err
	}
	if err := tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) && wctx.Err() != nil {
			// database/sql rolled the transaction back as wctx ended, and
			// says only that it is done.
			return false, fmt.Errorf("%w: %w", wctx.Err(), err)
		}
		return false, err
	}
	return true, nil
}
