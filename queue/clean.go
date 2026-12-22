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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/liustack/sqlite/internal/queuehook"
)

// cleanSQL is the statements of cleanup, on the deliveries of subscription
// ?2 of queue ?1. Those that change rows change up to a batch of them. A
// delivery deleted is no more for its subscription to handle: the triggers
// delete its message once no subscription has it to handle, and keep its
// key.
type cleanSQL struct {
	subs, stale, expired, over, drop, inherited, left, keys string
}

func (q *Queue) cleanSQL() cleanSQL {
	d := q.deliveries
	in := ` FROM ` + d + ` WHERE queue = ?1 AND sub = ?2`
	return cleanSQL{
		// The subscriptions with deliveries in the queue, each found in the
		// index after the one before it, so that the rows are not read.
		subs: `WITH RECURSIVE s(sub) AS (
				SELECT (SELECT min(sub) FROM ` + d + ` WHERE queue = ?1)
				UNION ALL
				SELECT (SELECT min(sub) FROM ` + d + ` WHERE queue = ?1 AND sub > s.sub) FROM s WHERE s.sub IS NOT NULL)
			SELECT sub FROM s WHERE sub IS NOT NULL`,
		// Makes dead at ?4, with error ?5, the messages in state ?3 (0, or
		// 1 for a hold that ended) that came due by ?6. Up to ?7.
		stale: `UPDATE ` + d + ` SET state = 3, run_at = ?4, dead_at = ?4, token = 0, error = ?5
			WHERE sub = ?2 AND msg IN (SELECT msg` + in + ` AND state = ?3 AND run_at <= ?6 ORDER BY run_at, msg LIMIT ?7)`,
		// Deletes the dead messages that died by ?3. Up to ?4 (expire).
		expired: `DELETE FROM ` + d + `
			WHERE sub = ?2 AND msg IN (SELECT msg` + in + ` AND dead_at <= ?3 LIMIT ?4)`,
		// Deletes the dead messages past the newest ?3 of them, the oldest
		// first, by when they died and then by ID. Up to ?4. The ?3th
		// newest is found first, and those older than it are deleted: a run
		// reads up to ?3 and ?4 entries of the index, however many dead
		// messages there are, and keeps the newest ?3 that are there as it
		// runs.
		over: `DELETE FROM ` + d + `
			WHERE sub = ?2 AND msg IN (SELECT msg` + in + ` AND dead_at IS NOT NULL
				AND (dead_at, msg) < (SELECT dead_at, msg` + in + ` AND dead_at IS NOT NULL ORDER BY dead_at DESC, msg DESC LIMIT 1 OFFSET ?3 - 1)
				ORDER BY dead_at, msg LIMIT ?4)`,
		// Deletes the messages of the subscription, for Unsubscribe, while
		// it is the one made at ?4.
		// Up to ?3.
		drop: `DELETE FROM ` + d + `
			WHERE sub = ?2 AND msg IN (SELECT msg` + in + `
				AND (SELECT declared_at FROM ` + q.subs + ` WHERE queue = ?1 AND sub = ?2) IS ?4 LIMIT ?3)`,
		// Deletes the messages of the default subscription not handed over
		// yet, for Unsubscribe, while subscription ?2 made at ?4 is the one
		// they go to: they are its messages, and no other subscription gets
		// them. Up to ?3.
		inherited: `DELETE FROM ` + d + `
			WHERE sub = '' AND msg IN (SELECT msg FROM ` + d + ` WHERE queue = ?1 AND sub = '' LIMIT ?3)
				AND EXISTS (SELECT 1 FROM ` + q.subs + ` WHERE queue = ?1 AND sub = ?2 AND declared_at = ?4 AND inherits <> 0)`,
		// Whether the subscription has messages to handle, dead or not.
		left: `SELECT EXISTS (SELECT 1` + in + `)`,
		// Deletes the keys of queue ?1 freed by ?2, no longer kept. Up to ?3.
		keys: `DELETE FROM ` + q.keys + ` WHERE queue = ?1 AND dedup_key IN (
			SELECT dedup_key FROM ` + q.keys + ` WHERE queue = ?1 AND freed_at <= ?2 LIMIT ?3)`,
	}
}

// A cleaner starts the rounds of cleanup of a queue of a database, as the
// program opened it with sql.Open: one at a time, and at most one each
// every.
type cleaner struct {
	// next is when the next round may start, in Unix nanoseconds, but for
	// the first of a Consume: every after the last round started, and
	// after the first use of the queue. Read with no lock by each Publish.
	next atomic.Int64
	mu   sync.Mutex
	// last is when the last round started, in Unix nanoseconds, 0 before
	// the first.
	last int64
	// done is closed when the round that runs ends, nil when none runs.
	done chan struct{}
}

// cleanerKey is a queue of a database: table is the name of its table in
// lower case. It does not keep the database from being freed.
type cleanerKey struct {
	db           weak.Pointer[sql.DB]
	table, queue string
}

// cleaners has the cleaner of each queue of each database the program has,
// by cleanerKey. A database opened again is new to it, as in a new
// process, also when its file is new and has the inode of one deleted.
var cleaners sync.Map

// cleanerOf gives the cleaner of the queue named queue in table of db. The
// first round may start every after the first use of the queue with db.
// The cleaner goes once db is freed.
func cleanerOf(db *sql.DB, table, queue string, every time.Duration) *cleaner {
	k := cleanerKey{weak.Make(db), table, queue}
	if c, ok := cleaners.Load(k); ok {
		return c.(*cleaner)
	}
	c := &cleaner{}
	c.next.Store(time.Now().Add(every).UnixNano())
	have, loaded := cleaners.LoadOrStore(k, c)
	if !loaded {
		runtime.AddCleanup(db, func(k cleanerKey) { cleaners.Delete(k) }, k)
	}
	return have.(*cleaner)
}

// claim says whether a round may start now: none runs, none started within
// every and, unless it is the first of a Consume, the queue was first used
// before. Then it gives the channel to give end as the round ends.
func (c *cleaner) claim(every time.Duration, first bool) (chan struct{}, bool) {
	now := time.Now().UnixNano()
	if !first && now < c.next.Load() {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done != nil || c.last != 0 && now < c.last+int64(every) || !first && now < c.next.Load() {
		return nil, false
	}
	c.last = now
	c.next.Store(now + int64(every))
	c.done = make(chan struct{})
	return c.done, true
}

// end says that the round claim gave done to ended.
func (c *cleaner) end(done chan struct{}) {
	c.mu.Lock()
	c.done = nil
	c.mu.Unlock()
	close(done)
}

// running says whether a round runs.
func (c *cleaner) running() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.done != nil
}

// wait waits for the round that runs, if one does, to end.
func (c *cleaner) wait() {
	c.mu.Lock()
	done := c.done
	c.mu.Unlock()
	if done != nil {
		<-done
	}
}

// startClean starts a round of cleanup of the queue in a goroutine of its
// own, unless one runs, or one started within every with the database of
// q, or the queue was first used with it within every. It does not wait
// for it, and the round writes outside any transaction of the caller. A
// round that fails stops: the next one tries again. As the program closes
// the database, the round ends, and the close waits for it: a statement
// that runs ends first, and one that waits for the write lock does not run.
// database/sql may still be closing the connection of a transaction that this
// ended.
func (q *Queue) startClean() {
	done, ok := q.cl.claim(q.lim.every, false)
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	remove, ok := q.reg.OnClose(func() error {
		cancel()
		<-done
		return nil
	})
	if !ok {
		cancel()
		q.cl.end(done)
		return
	}
	go func() {
		defer remove()
		defer q.cl.end(done)
		defer cancel()
		q.round(ctx, "publish")
	}()
}

// round runs a round of cleanup that by started, telling q.hook.
func (q *Queue) round(ctx context.Context, by string) error {
	h := q.hook
	if h != nil && h.begin != nil {
		h.begin(by)
	}
	err := q.clean(ctx)
	// Also after a round that failed: the numbers still tell how the
	// messages stand.
	if cerr := q.count(ctx); err == nil {
		err = cerr
	}
	if h != nil && h.end != nil {
		h.end(by, err)
	}
	return err
}

// count counts the messages of each subscription, as Stats does, for
// sqlite.Stats to report.
func (q *Queue) count(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	at := time.Now()
	subs, err := q.Stats(ctx)
	if err != nil {
		return err
	}
	counted := make([]queuehook.Backlog, len(subs))
	for i, s := range subs {
		counted[i] = queuehook.Backlog(s)
	}
	q.reg.Count(at, counted)
	return nil
}

// clean runs a round of cleanup of the queue. On each subscription with
// deliveries: a message that came due and is not taken for a while is
// dead, and a dead message is deleted once it is old or its subscription
// has too many. Then the messages the queue kept once handled that are
// past its retain are deleted (trim), and the keys of the queue no longer
// kept. A message deleted with a key keeps it for keepKey (the
// triggers). Each statement changes up to a batch of rows, so that other
// writes go on in between.
func (q *Queue) clean(ctx context.Context) error {
	if err := q.handOver(ctx); err != nil {
		return err
	}
	s := q.cleanSQL()
	rctx, cancel := context.WithTimeout(ctx, q.wait)
	have, err := q.strings(rctx, s.subs, q.name)
	cancel()
	if err != nil {
		return err
	}
	now := time.Now()
	batch := q.lim.batch
	why := fmt.Sprintf("queue: due for %s and not taken: no Consume handles the subscription, or not as fast as messages come", span(q.lim.stale))
	due := now.Add(-q.lim.stale).UnixMilli()
	for _, sub := range have {
		for _, state := range []int{stateWaiting, stateTaken} {
			if q.lim.stale == 0 {
				break // a queue of package cdc
			}
			if err := q.batches(ctx, s.stale, q.name, sub, state, now.UnixMilli(), why, due, batch, queuehook.Wake{}); err != nil {
				return err
			}
		}
		if err := q.expire(ctx, s.expired, sub, now.Add(-q.lim.deadFor).UnixMilli()); err != nil {
			return err
		}
		if q.lim.maxDead > 0 {
			if err := q.batches(ctx, s.over, q.name, sub, q.lim.maxDead, batch); err != nil {
				return err
			}
		}
	}
	if err := q.trim(ctx); err != nil {
		return err
	}
	return q.batches(ctx, s.keys, q.name, now.Add(-q.lim.keepKey).UnixMilli(), batch)
}

// batches runs a statement of cleanup again until it changes less than a
// batch of rows. Each run is a write of its own (q.write), which waits for
// a connection and the write lock as Publish does. It stops once ctx
// ended: a run that waits then does not run. But nothing interrupts a run
// that started: the driver may run it in one transaction with the writes
// of other callers (group commit), and an interrupt would roll back the
// whole transaction, the others failing with SQLITE_ABORT_ROLLBACK. A run
// changes up to a batch of rows, so the round ends little later for that.
func (q *Queue) batches(ctx context.Context, query string, args ...any) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := time.Now()
		res, err := q.write(ctx, query, args...)
		var n int64
		if err == nil {
			n, err = res.RowsAffected()
		}
		if h := q.hook; h != nil && h.run != nil {
			h.run(query, start, time.Since(start), n)
		}
		if err != nil {
			return err
		}
		if n < int64(q.lim.batch) {
			return nil
		}
	}
}

// strings gives the first column of the rows of a query.
func (q *Queue) strings(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := q.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// span says d in days when it is whole days, as the limits are.
func span(d time.Duration) string {
	const day = 24 * time.Hour
	switch {
	case d == day:
		return "1 day"
	case d > 0 && d%day == 0:
		return fmt.Sprintf("%d days", d/day)
	}
	return d.String()
}

// trimSQL is the statements of the cleanup of the messages queue ?1 keeps
// once handled (Retain), which deletes them in the order they were
// committed.
//
// The table of marks says by when the table of messages had given which
// IDs: each mark has the largest ID the table ever gave (seq) at a time
// (at), written by one statement under the write lock, so that at is when
// it got the lock, not when it began to wait for it, and in a transaction
// of its own (writeMark). A message with an ID up to the seq of a mark was
// committed by the at of the mark, also one a long transaction published.
// So a message is past its retain once a mark that has it is older than
// the retain.
//
// A round deletes the logged messages of the queue from trim_from on with
// an ID below the anchor, the newest message past its retain, which it
// keeps: a reader by position that read up to it keeps its place for a
// retain more after a newer message comes. A message a subscription still
// has to handle is not deleted. Each batch moves trim_from to where it
// read up to, and the last to the anchor: a message below trim_from is
// past its retain, so _done deletes it once its last delivery goes, and
// cleanup never reads below trim_from again. So messages kept by a
// subscription no Consume handles cost each round no more than the
// messages that came since the round before.
type trimSQL struct {
	state, logged, mark, prune, horizon, anchor, now, bound, delete, trim string
}

func (q *Queue) trimSQL() trimSQL {
	m := q.table
	// The largest ID the table of messages, named in parameter p, ever
	// gave.
	seq := func(p string) string {
		return `coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = ` + p + ` COLLATE NOCASE), 0)`
	}
	return trimSQL{
		// How long queue ?1 keeps messages, where cleanup is, and the
		// largest ID the table of messages, named ?2, ever gave.
		state: `SELECT retain, trim_from, ` + seq("?2") + ` FROM ` + q.queues + ` WHERE queue = ?1`,
		// Whether queue ?1 has a logged message from ID ?2 on.
		logged: `SELECT EXISTS (SELECT 1 FROM ` + m + ` WHERE queue = ?1 AND logged AND id >= ?2)`,
		// A mark of now and the largest ID the table of messages, named
		// ?1, ever gave. A mark is later than the one before it, also when
		// the clock went back.
		mark: `INSERT INTO ` + q.marks + ` (at, seq)
			SELECT max(` + nowMS + `, coalesce((SELECT max(at) FROM ` + q.marks + `), 0) + 1), ` + seq("?1"),
		// Deletes the marks older than the newest one past the longest
		// retain of the queues of the table: none needs them.
		prune: `DELETE FROM ` + q.marks + ` WHERE at < (
			SELECT at FROM ` + q.marks + ` WHERE at <= ` + nowMS + ` - (SELECT max(retain) FROM ` + q.queues + `)
			ORDER BY at DESC LIMIT 1)`,
		// The seq of the newest mark at least ?1 ms old.
		horizon: `SELECT seq FROM ` + q.marks + ` WHERE at <= ` + nowMS + ` - ?1 ORDER BY at DESC LIMIT 1`,
		// The newest logged message of queue ?1 with an ID up to ?2.
		anchor: `SELECT id FROM ` + m + ` WHERE queue = ?1 AND logged AND id <= ?2 ORDER BY id DESC LIMIT 1`,
		// How long queue ?1 keeps messages, and where cleanup is, read in
		// the transaction of a batch.
		now: `SELECT retain, trim_from FROM ` + q.queues + ` WHERE queue = ?1`,
		// The ID of the ?4th logged message of queue ?1 from ID ?2 on and
		// below ?3, in the order of their IDs.
		bound: `SELECT id FROM ` + m + ` WHERE queue = ?1 AND logged AND id >= ?2 AND id < ?3 ORDER BY id LIMIT 1 OFFSET ?4 - 1`,
		// Deletes the logged messages of queue ?1 from ID ?2 on and below
		// ?3 that no subscription has to handle.
		delete: `DELETE FROM ` + m + ` WHERE queue = ?1 AND logged AND id >= ?2 AND id < ?3
			AND NOT EXISTS (SELECT 1 FROM ` + q.deliveries + ` WHERE msg = ` + m + `.id)`,
		// Moves trim_from of queue ?1 to ?2, never back.
		trim: `UPDATE ` + q.queues + ` SET trim_from = max(trim_from, ?2) WHERE queue = ?1`,
	}
}

// trim deletes the messages the queue kept once handled that are past its
// retain, as trimSQL says. With retain 0, as after Retain(0), it deletes
// all those it kept, and the messages of a queue with no default
// subscription that no subscription had: nothing reads them. Each batch is
// a transaction of its own, so that other writes go on in between.
func (q *Queue) trim(ctx context.Context) error {
	s := q.trimSQL()
	table := strings.TrimPrefix(q.table, "main.")
	var retain, from, seq int64
	rctx, cancel := context.WithTimeout(ctx, q.wait)
	err := q.db.QueryRowContext(rctx, s.state, q.name, table).Scan(&retain, &from, &seq)
	cancel()
	if err != nil {
		return err
	}
	// The messages below upto may be deleted.
	var upto int64
	if retain > 0 {
		if err := q.writeMark(ctx, s); err != nil {
			return err
		}
		if _, err := q.write(ctx, s.prune); err != nil {
			return err
		}
		rctx, cancel := context.WithTimeout(ctx, q.wait)
		defer cancel()
		var horizon int64
		err := q.db.QueryRowContext(rctx, s.horizon, retain).Scan(&horizon)
		if err == nil {
			err = q.db.QueryRowContext(rctx, s.anchor, q.name, horizon).Scan(&upto)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return nil // none past its retain yet
		}
		if err != nil {
			return err
		}
	} else {
		rctx, cancel := context.WithTimeout(ctx, q.wait)
		var has bool
		err := q.db.QueryRowContext(rctx, s.logged, q.name, from).Scan(&has)
		cancel()
		if err != nil || !has {
			return err
		}
		upto = seq + 1
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := q.trimBatch(ctx, s, retain, upto)
		if err != nil || done {
			return err
		}
	}
}

// trimBatch deletes, in one transaction, the messages below upto that may
// go among the next batch of logged messages from trim_from on, and moves
// trim_from past that batch. It says whether it is done: it reached upto,
// or the retain of the queue is no longer retain, which the next round then
// goes by.
func (q *Queue) trimBatch(ctx context.Context, s trimSQL, retain, upto int64) (bool, error) {
	wctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	start := time.Now()
	tx, err := q.db.BeginTx(wctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var now, from int64
	if err := tx.QueryRowContext(wctx, s.now, q.name).Scan(&now, &from); err != nil {
		return false, err
	}
	if now != retain || from >= upto {
		return true, nil
	}
	end, last := upto, true
	var b int64
	switch err := tx.QueryRowContext(wctx, s.bound, q.name, from, upto, q.lim.batch).Scan(&b); {
	case err == nil:
		end, last = b+1, b+1 >= upto
	case !errors.Is(err, sql.ErrNoRows):
		return false, err
	}
	n, err := changed(tx.ExecContext(wctx, s.delete, q.name, from, end))
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(wctx, s.trim, q.name, end); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) && wctx.Err() != nil {
			// database/sql rolled the transaction back as wctx ended, and
			// says only that it is done.
			return false, fmt.Errorf("%w: %w", wctx.Err(), err)
		}
		return false, err
	}
	if h := q.hook; h != nil && h.run != nil {
		h.run(s.delete, start, time.Since(start), n)
	}
	return last, nil
}

// writeMark writes a mark (trimSQL) in a transaction of its own, which
// group commit never merges. Merged, the mark would run in one transaction
// after the writes of other callers that waited for the write lock before
// it, and those writes would commit with it, once the rest of the batch
// ran: messages with IDs up to the seq of the mark would be committed
// after its at, and deleted that much before their retain passed. A
// transaction of its own gets the write lock once every write before it
// committed, so each ID up to the seq it reads was committed before the at
// it reads.
func (q *Queue) writeMark(ctx context.Context, s trimSQL) error {
	wctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	tx, err := q.db.BeginTx(wctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(wctx, s.mark, strings.TrimPrefix(q.table, "main.")); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) && wctx.Err() != nil {
			// database/sql rolled the transaction back as wctx ended, and
			// says only that it is done.
			return fmt.Errorf("%w: %w", wctx.Err(), err)
		}
		return err
	}
	return nil
}
