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
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
)

func init() {
	queuecdc.Option = func(c *queuecdc.Config) any {
		return Option(func(cfg *config) { cfg.cdc = c })
	}
	queuecdc.Ready = func(ctx context.Context, db *sql.DB) error {
		return (&Queue{db: db}).signal(ctx)
	}
	queuecdc.SetUp = setUpCDC
}

// setUpCDC is queuecdc.SetUp: what New makes of the queue name of package
// cdc with c, in tx.
func setUpCDC(ctx context.Context, tx *sql.Tx, name string, c *queuecdc.Config) error {
	there, err := tablesThere(ctx, tx, defaultTable)
	if err != nil {
		return err
	}
	if !there {
		if err := makeTables(ctx, tx, defaultTable); err != nil {
			return err
		}
	}
	q := &Queue{name: name, queues: "main." + defaultTable + "_queues", cdc: c}
	if err := q.addQueue(ctx, tx, defaultTable); err != nil {
		return err
	}
	return q.setRetain(ctx, tx, defaultTable, c.Retain)
}

// ErrStopped is under the error of Consume, Follow, Last and Subscribe of
// the queue of a table that package cdc no longer watches: cdc.Unwatch
// stopped watching it, or it was watched again since cdc.Watch gave the
// queue, which is another queue then. It is also under the error of Follow
// from a position read before the table was watched again.
var ErrStopped = errors.New("queue: the table of the queue is no longer watched (cdc.Unwatch), or watched again since cdc.Watch gave the queue")

// cdcLimits makes lim those of a queue of package cdc, as c says. Its
// messages are changes of a table, which a program reads to keep something
// else in step: a change dropped is lost without a word. So a message that
// came due waits however long no Consume takes it, and a dead one is kept
// until it expires, however many there are.
func cdcLimits(lim *limits, c *queuecdc.Config) {
	lim.stale = 0
	lim.maxDead = 0
	if c.DeadFor > 0 {
		lim.deadFor = c.DeadFor
	}
	if c.Every > 0 {
		lim.every = c.Every
	}
}

// gen is the generation of the watch the queue is of, 0 for a queue that is
// not of package cdc, as the column gen of the table of queues has it while
// the queue is watched.
func (q *Queue) gen() int64 {
	if q.cdc == nil {
		return 0
	}
	return q.cdc.Gen
}

// genSQL is the expression of a statement that gives the generation of the
// queue ?1 in the table of queues, 0 when it has no row.
func (q *Queue) genSQL() string {
	return `coalesce((SELECT gen FROM ` + q.queues + ` WHERE queue = ?1), 0)`
}

// stoppedError is the error of a queue of package cdc no longer watched
// with the generation it was given.
func (q *Queue) stoppedError() error {
	return fmt.Errorf("%w (queue %q)", ErrStopped, q.name)
}

// stopped gives the error of a queue of package cdc no longer watched with
// the generation it was given, nil for one still watched and for the other
// queues, read with db, the database or a transaction.
func (q *Queue) stopped(ctx context.Context, db interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}) error {
	if q.cdc == nil {
		return nil
	}
	var gen int64
	err := db.QueryRowContext(ctx, `SELECT `+q.genSQL(), q.name).Scan(&gen)
	switch {
	case err != nil:
		return err
	case gen != q.cdc.Gen:
		return q.stoppedError()
	}
	return nil
}

// check runs the Check of a queue of package cdc. It gives the error that
// ends Consume or Follow as fatal, and the others as err.
func (q *Queue) check(ctx context.Context) (fatal, err error) {
	err = q.cdc.Check(ctx)
	var f *queuecdc.Fatal
	if errors.As(err, &f) {
		return f.Err, nil
	}
	return nil, err
}

// expire deletes the dead messages of sub that died by before, up to a
// batch with each statement. For a queue of package cdc, each runs in a
// transaction of its own that counts them in the row of sub, for a Consume
// of sub to give to OnError (cdcLoop).
func (q *Queue) expire(ctx context.Context, query, sub string, before int64) error {
	if q.cdc == nil {
		return q.batches(ctx, query, q.name, sub, before, q.lim.batch)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := q.expireBatch(ctx, query, sub, before)
		if err != nil {
			return err
		}
		if n < int64(q.lim.batch) {
			return nil
		}
	}
}

// expireBatch deletes up to a batch of expired dead messages of sub and
// counts them, in one transaction, and says how many.
func (q *Queue) expireBatch(ctx context.Context, query, sub string, before int64) (int64, error) {
	wctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	tx, err := q.db.BeginTx(wctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	n, err := changed(tx.ExecContext(wctx, query, q.name, sub, before, q.lim.batch))
	if err != nil || n == 0 {
		return 0, err
	}
	if _, err := tx.ExecContext(wctx, `UPDATE `+q.subs+` SET expired = expired + ?3 WHERE queue = ?1 AND sub = ?2`, q.name, sub, n); err != nil {
		return 0, fmt.Errorf("queue: counting %d dead messages that expired: %w", n, err)
	}
	if err := tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) && wctx.Err() != nil {
			return 0, fmt.Errorf("%w: %w", wctx.Err(), err)
		}
		return 0, err
	}
	return n, nil
}

// cdcLoop runs the Check of a queue of package cdc each every, until ctx
// ends or Consume returns. An error that ends Consume ends it with stop,
// the others go to OnError. It tells OnError of the dead messages of the
// subscription that expired (lost) as it starts, after each check, and as
// each round of cleanup of Consume ends, which counts those it deletes.
func (c *consumer) cdcLoop(ctx context.Context, stop context.CancelCauseFunc) {
	t := time.NewTicker(c.q.lim.every)
	defer t.Stop()
	for first := true; ; first = false {
		check := false
		if !first {
			select {
			case <-ctx.Done():
				return
			case <-c.quit:
				return
			case <-t.C:
				check = true
			case <-c.cleaned:
			}
		}
		if check {
			fatal, err := c.q.check(ctx)
			switch {
			case fatal != nil:
				stop(fatal)
				return
			case err != nil && ctx.Err() == nil:
				c.failed(err, cleanStmt)
			}
		}
		if err := c.lost(ctx); err != nil && ctx.Err() == nil {
			c.failed(err, cleanStmt)
		}
	}
}

// lostHook, when set by a test, is called by lost between its read of the
// count and the statement that holds it.
var lostHook atomic.Pointer[func()]

// lostHold is how long a Consume that tells OnError of the dead messages
// that expired holds the count of its subscription: other Consumes of the
// subscription tell it only once the hold ended. A Consume that died, or
// whose OnError did not return in time, leaves the count to them.
var lostHold = 5 * time.Minute

// lost tells OnError of the dead messages of the subscription that expired
// since it was last told, under queuecdc.ErrChangesLost, and takes them off
// the count of the subscription once OnError returned: when Consume dies
// before, another tells them again. It holds the count meanwhile, so that
// of the Consumes of the subscription that see it at once, one tells it.
// Without OnError, the count stays for one that has it. OnError is called
// in the goroutine of lost.
func (c *consumer) lost(ctx context.Context) error {
	s := c.s
	if c.cfg.onError == nil || s.name == "" {
		return nil
	}
	where := ` WHERE queue = ?1 AND sub = ?2 AND declared_at = ?3`
	free := where + ` AND telling_until <= ` + nowMS
	rctx, cancel := context.WithTimeout(ctx, c.q.wait)
	defer cancel()
	var n int64
	err := c.q.db.QueryRowContext(rctx, `SELECT coalesce((SELECT expired FROM `+c.q.subs+free+`), 0)`, c.q.name, s.name, s.declared).Scan(&n)
	if err != nil || n == 0 {
		return err
	}
	if h := lostHook.Load(); h != nil {
		(*h)()
	}
	// The hold has a token, chosen at random, so that a Consume whose hold
	// ended and was taken by another takes nothing off.
	token := rand.Int64N(math.MaxInt64) + 1
	n, err = c.holdLost(ctx, `UPDATE `+c.q.subs+` SET telling_until = `+nowMS+` + ?4, telling = ?5`+free+`
		AND expired > 0 RETURNING expired`, c.q.name, s.name, s.declared, lostHold.Milliseconds(), token)
	if err != nil || n == 0 {
		return err
	}
	c.cfg.onError(fmt.Errorf("%w: queue %q subscription %q: %d dead changes expired %s after they died, and were deleted",
		queuecdc.ErrChangesLost, c.q.name, s.name, n, span(c.q.lim.deadFor)))
	// OnError heard of them: they come off, also when Consume ends now,
	// unless the hold ended and another Consume holds them, which tells
	// them again.
	_, err = c.q.write(context.WithoutCancel(ctx), `UPDATE `+c.q.subs+` SET expired = expired - ?4, telling_until = 0, telling = 0`+where+`
		AND telling = ?5`, c.q.name, s.name, s.declared, n, token)
	return err
}

// holdLost runs query, which holds the count of expired dead messages of
// the subscription where no Consume holds it, and gives the count, 0 when
// it held nothing.
func (c *consumer) holdLost(ctx context.Context, query string, args ...any) (n int64, err error) {
	sctx, cancel := c.q.stmtCtx(ctx)
	defer cancel()
	rows, err := c.q.db.QueryContext(sctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	return n, rows.Err()
}
