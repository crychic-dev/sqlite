// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
	"github.com/liustack/sqlite/internal/queuehook"
)

// A reader is the queues that Last and Follow read together: of one
// database, and of one table of messages. Each is read only once.
type reader struct {
	qs []*Queue
	// q is the first queue: its database, tables, signal and limits are
	// those of the reader.
	q *Queue
	// table is the name of the table of messages, as sqlite_sequence has
	// it, and names the names of the queues as a JSON array.
	table, names string
	group        uint64
	// The statements, each run in the read transaction of a batch:
	//
	//   - state gives, for each queue in JSON array ?4, how long it keeps
	//     messages, trimmed_to and trim_nonce, the largest ID the table of
	//     messages, named ?1, ever gave, its gen, and whether it has a
	//     logged message with an ID above ?2 and up to ?3.
	//   - anchor gives the queue, nonce and logged of message ?1.
	//   - last gives, for each queue in JSON array ?2, how long it keeps
	//     messages, trimmed_to and trim_nonce, the largest ID the table of
	//     messages, named ?1, ever gave, its gen, and the ID and nonce of
	//     its newest logged message.
	//   - messages gives the logged messages of the queues, ?3 and after,
	//     with IDs above ?1, up to ?2 of them, by ID. Each queue is read
	//     in its index in the order of IDs, and SQLite merges them as it
	//     reads: it sorts nothing, and reads about ?2 messages of each
	//     queue at most, however many there are after ?1.
	state, anchor, last, messages string
}

// readerOf gives the reader of qs, or why they may not be read together.
func readerOf(qs []*Queue) (*reader, error) {
	if len(qs) == 0 {
		return nil, errors.New("queue: Last or Follow with no queue")
	}
	for _, q := range qs {
		if q == nil {
			return nil, errors.New("queue: Last or Follow of a nil *Queue")
		}
	}
	q := qs[0]
	table := strings.TrimPrefix(q.table, "main.")
	var names []string
	for _, o := range qs {
		switch {
		case o.db != q.db:
			return nil, fmt.Errorf("queue: queues %q and %q are of different *sql.DB: queues read together are of one database, as one New opened them", q.name, o.name)
		case !strings.EqualFold(o.table, q.table):
			return nil, fmt.Errorf("queue: queues %q and %q are in different tables, %s and %s: queues read together are of one Table", q.name, o.name, table, strings.TrimPrefix(o.table, "main."))
		}
		for _, n := range names {
			if n == o.name {
				return nil, fmt.Errorf("queue: queue %q given twice to Last or Follow", n)
			}
		}
		names = append(names, o.name)
	}
	list, err := json.Marshal(names)
	if err != nil {
		return nil, err
	}
	m := q.table
	seq := `coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE), 0)`
	in := ` FROM ` + q.queues + ` AS s WHERE s.queue IN (SELECT value FROM json_each(`
	arms := make([]string, len(names))
	for i := range names {
		arms[i] = `SELECT id, queue, nonce, published_at, body FROM ` + m + ` WHERE queue = ?` + strconv.Itoa(i+3) + ` AND logged AND id > ?1`
	}
	return &reader{
		qs: qs, q: q, table: table, names: string(list), group: groupOf(strings.ToLower(table), names),
		state: `SELECT s.queue, s.retain, s.trimmed_to, s.trim_nonce, ` + seq + `, s.gen,
			EXISTS (SELECT 1 FROM ` + m + ` WHERE queue = s.queue AND logged AND id > ?2 AND id <= ?3)` + in + `?4))`,
		anchor: `SELECT queue, nonce, logged FROM ` + m + ` WHERE id = ?1`,
		last: `SELECT s.queue, s.retain, s.trimmed_to, s.trim_nonce, ` + seq + `, s.gen,
			(SELECT id FROM ` + m + ` WHERE queue = s.queue AND logged ORDER BY id DESC LIMIT 1),
			(SELECT nonce FROM ` + m + ` WHERE queue = s.queue AND logged ORDER BY id DESC LIMIT 1)` + in + `?2))`,
		messages: strings.Join(arms, ` UNION ALL `) + ` ORDER BY id LIMIT ?2`,
	}, nil
}

// errNotKept is the error of Last and Follow on a queue that keeps no
// message once handled.
func errNotKept(name string) error {
	return fmt.Errorf("queue: queue %q keeps no message once handled, and cannot be read by position: New with Retain makes it keep them", name)
}

// queueState is how a queue stands in the read of a batch.
type queueState struct {
	retain, trimmedTo, trimNonce, seq int64
	// gen is the generation of the watch of the table of a queue of
	// package cdc, 0 for the others.
	gen int64
	// below says the queue has a logged message after the message of the
	// position and up to its watermark (state).
	below bool
	// id and nonce are of the newest logged message of the queue, 0 when
	// it has none (last).
	id, nonce int64
}

// states runs query, state or last, in tx, and gives how each queue
// stands, by name. It fails when a queue keeps no message or has no row,
// and with ErrStopped when a queue of package cdc is no longer watched
// with the generation it was given.
func (r *reader) states(ctx context.Context, tx *sql.Tx, query string, args ...any) (map[string]queueState, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]queueState{}
	for rows.Next() {
		var name string
		var s queueState
		var id, nonce sql.NullInt64
		dest := []any{&name, &s.retain, &s.trimmedTo, &s.trimNonce, &s.seq, &s.gen}
		if query == r.state {
			dest = append(dest, &s.below)
		} else {
			dest = append(dest, &id, &nonce)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		s.id, s.nonce = id.Int64, nonce.Int64
		out[name] = s
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, q := range r.qs {
		s, ok := out[q.name]
		switch {
		case !ok:
			return nil, fmt.Errorf("queue: queue %q has no row in %s", q.name, q.queues)
		case s.gen != q.gen():
			return nil, q.stoppedError()
		case s.retain <= 0:
			return nil, errNotKept(q.name)
		}
	}
	return out, nil
}

// readTx begins the read transaction of a batch. Its snapshot is taken
// with its first read.
func (r *reader) readTx(ctx context.Context) (*sql.Tx, error) {
	return r.q.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
}

// Last gives the position of the queue now, the end of its messages, for
// Follow to hand over the messages published after it. It is Last of the
// queue alone.
func (q *Queue) Last(ctx context.Context) (Pos, error) { return Last(ctx, q) }

// Last gives the position of the queues qs now, read together: the end of
// their messages, for Follow of the same queues to hand over the messages
// published after it. The queues are of one database and one Table, and
// keep their messages once handled (Retain): a queue that keeps none
// deletes a message as it is handled, and a reader by position would miss
// it.
//
// To keep something in step with a queue, such as a cache or a search
// index, from the state of the program's tables and the messages published
// after it: Last first, then read the tables, then Follow from the
// position Last gave. A message committed between Last and the read is
// then in both, and handed over again: apply each by its key, and it does
// no harm. The other way round, a message committed between the read and
// Last would be missing. The read must begin after Last returned: a read
// transaction of SQLite takes its snapshot with its first read, so a
// transaction that read anything before Last reads the state before it.
//
// On the queue of a table of package cdc, Last fails with ErrStopped once
// the table is no longer watched as it was when cdc.Watch gave the queue.
func Last(ctx context.Context, qs ...*Queue) (Pos, error) {
	r, err := readerOf(qs)
	if err != nil {
		return Pos{}, err
	}
	tx, err := r.readTx(ctx)
	if err != nil {
		return Pos{}, err
	}
	defer tx.Rollback()
	states, err := r.states(ctx, tx, r.last, r.table, r.names)
	if err != nil {
		return Pos{}, err
	}
	p := Pos{group: r.group}
	for name, s := range states {
		p.w = s.seq
		if s.trimmedTo > s.seq {
			return Pos{}, fmt.Errorf("queue: queue %q has deleted messages up to ID %d, past the largest ID the table gave, %d: a program changed sqlite_sequence", name, s.trimmedTo, s.seq)
		}
		// What the position saw last of the queue: its newest message, or
		// where it last dropped messages, when that is after it.
		id, nonce := s.id, s.nonce
		if s.trimmedTo > id {
			id, nonce = s.trimmedTo, s.trimNonce
		}
		if id > p.id {
			p.id, p.nonce = id, nonce
		}
	}
	return p, tx.Commit()
}

// Follow hands the messages of the queue after pos to fn: it is Follow of
// the queue alone.
func (q *Queue) Follow(ctx context.Context, pos Pos, fn func(ms []*Message, pos Pos) error) error {
	return Follow(ctx, pos, fn, q)
}

// Follow hands the messages of the queues qs after pos to fn, by ID, in
// batches, each with the position after it, until ctx ends or fn fails: it
// returns ctx.Err() or the error of fn as it is. Each message has its own
// position too (Message.Pos). pos is a position of the same queues, in any
// order, as Last or Follow gave it. Follow waits for messages published
// after, and is woken as one is published in the process: a message from
// another process is read in about 0.1 seconds.
//
// Every process that follows gets every message: Follow does not take
// messages from the subscriptions of the queue, and none of them waits for
// it. It reads the messages the queues keep (Retain), whatever their
// subscriptions did with them, in the order of their IDs, which is the
// order of their commits. A message published with Delay or At is handed
// over as it is committed.
//
// When it cannot hand over every message after pos, it returns ErrGap: a
// reader that falls behind a queue by more than its Retain, or a database
// that went back to an earlier state (see ErrGap). A reader that keeps up
// within the Retain of each queue never gets it. Follow calls fn with no
// read of the database open: fn may take as long as it needs, and the WAL
// still checkpoints meanwhile.
//
// While it runs, Follow cleans the queues up as Publish does, which writes:
// a database opened with mode=ro cannot be followed. Follow fails with an
// error that is not ErrGap when the queues may not be read together (Last),
// when one of them keeps no message, and with the zero Pos or a position of
// other queues.
//
// On the queue of a table of package cdc, Follow checks the table as it
// starts and each minute, as Consume does. It returns ErrStopped once the
// table is no longer watched as it was when cdc.Watch gave the queue, and
// for a position read before the table was watched again.
func Follow(ctx context.Context, pos Pos, fn func(ms []*Message, pos Pos) error, qs ...*Queue) error {
	r, err := readerOf(qs)
	if err != nil {
		return err
	}
	switch {
	case fn == nil:
		return errors.New("queue: Follow with no fn")
	case pos == (Pos{}):
		return errors.New("queue: Follow from the zero Pos: Last gives the first position")
	case !pos.valid():
		return fmt.Errorf("queue: Follow from %+v, which no Last or Follow gave", pos)
	case pos.group != r.group:
		return errors.New("queue: Follow from a position of other queues: a position is good for the queues it was read from only")
	}
	poll := time.NewTimer(r.q.lim.poll)
	defer poll.Stop()
	// When each queue of package cdc last had its table checked.
	checked := make([]time.Time, len(r.qs))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i, q := range r.qs {
			q.startClean()
			if q.cdc == nil || time.Since(checked[i]) < q.lim.every {
				continue
			}
			fatal, err := q.check(ctx)
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case fatal != nil:
				return fatal
			case errors.As(err, new(*queuecdc.Absent)):
				// The table is not there for now: checked again after
				// every.
			case err != nil:
				return err
			}
			checked[i] = time.Now()
		}
		// The signal is read before the table, so that a commit after the
		// read ends the wait.
		_, fired := r.q.sig.Wait()
		ms, next, full, err := r.batch(ctx, pos)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		pos = next
		if len(ms) > 0 {
			if err := fn(ms, pos); err != nil {
				return err
			}
		}
		if full {
			continue
		}
		poll.Reset(r.q.lim.poll)
		// While it waits, the driver also fires the signal for commits of
		// other processes.
		watched := r.q.sig.Watch()
		select {
		case <-ctx.Done():
			watched()
			return ctx.Err()
		case <-fired:
		case <-poll.C:
		}
		watched()
	}
}

// batch reads the messages after pos, up to a batch of them, in one read
// transaction, which it ends before it returns. It checks first that pos
// is a position of the database as it is: else it fails with ErrGap. It
// gives the messages, the position after them, and whether it cut the
// batch short, so that more may follow at once.
func (r *reader) batch(ctx context.Context, pos Pos) (ms []*Message, next Pos, full bool, err error) {
	tx, err := r.readTx(ctx)
	if err != nil {
		return nil, Pos{}, false, err
	}
	defer tx.Rollback()
	states, err := r.states(ctx, tx, r.state, r.table, pos.id, pos.w, r.names)
	if err != nil {
		return nil, Pos{}, false, err
	}
	var seq int64
	for name, s := range states {
		seq = s.seq
		switch {
		case pos.w < s.gen:
			// Read before the table of the queue was watched again: the
			// writes made while it was not have no change.
			return nil, Pos{}, false, fmt.Errorf("%w: the position of queue %q was read before the table was watched again", ErrStopped, name)
		case s.trimmedTo > pos.w:
			return nil, Pos{}, false, fmt.Errorf("%w: messages of queue %q up to ID %d were deleted, and the position is at %d", ErrGap, name, s.trimmedTo, pos.w)
		case pos.w > s.seq:
			return nil, Pos{}, false, fmt.Errorf("%w: the position is at ID %d, and the table of messages gave IDs up to %d: the database went back to an earlier state", ErrGap, pos.w, s.seq)
		case s.below:
			return nil, Pos{}, false, fmt.Errorf("%w: queue %q has a message with an ID up to %d that the position did not see: the database is not the one it was read from", ErrGap, name, pos.w)
		case s.trimmedTo > pos.id:
			// The position saw no message of the queue after pos.id up to
			// its watermark, and no drop: one gave such an ID to a message
			// of the queue that is gone or never kept.
			return nil, Pos{}, false, fmt.Errorf("%w: queue %q dropped messages up to ID %d, which the position did not see: the database is not the one it was read from", ErrGap, name, s.trimmedTo)
		}
	}
	if pos.id > 0 {
		var queue string
		var nonce int64
		var logged bool
		err := tx.QueryRowContext(ctx, r.anchor, pos.id).Scan(&queue, &nonce, &logged)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, Pos{}, false, err
		}
		if err != nil || !logged || nonce != pos.nonce || !r.has(queue) {
			// Not the message: the drop of a queue, or nothing.
			drop := false
			for _, s := range states {
				drop = drop || s.trimmedTo == pos.id && s.trimNonce == pos.nonce
			}
			if !drop {
				return nil, Pos{}, false, fmt.Errorf("%w: message %d, the last the position saw, is gone or another", ErrGap, pos.id)
			}
		}
	}
	args := []any{pos.w, r.q.lim.batch}
	for _, q := range r.qs {
		args = append(args, q.name)
	}
	rows, err := tx.QueryContext(ctx, r.messages, args...)
	if err != nil {
		return nil, Pos{}, false, err
	}
	defer rows.Close()
	bytes := 0
	for rows.Next() {
		if bytes >= r.q.lim.followBytes {
			full = true
			break
		}
		m := &Message{}
		var published int64
		if err := rows.Scan(&m.ID, &m.Queue, &m.Pos.nonce, &published, &m.Body); err != nil {
			return nil, Pos{}, false, err
		}
		m.PublishedAt = time.UnixMilli(published)
		m.Pos.w, m.Pos.id, m.Pos.group = m.ID, m.ID, r.group
		bytes += len(m.Body)
		ms = append(ms, m)
	}
	if err := rows.Err(); err != nil {
		return nil, Pos{}, false, err
	}
	if err := rows.Close(); err != nil {
		return nil, Pos{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, Pos{}, false, err
	}
	full = full || len(ms) == r.q.lim.batch
	switch {
	case full:
		// The messages after the last are not read yet.
		next = ms[len(ms)-1].Pos
	case len(ms) > 0:
		// Every message up to the last ID given is read.
		next = ms[len(ms)-1].Pos
		next.w = seq
	default:
		next = pos
		next.w = seq
	}
	return ms, next, full, nil
}

// has says whether the reader reads the queue name.
func (r *reader) has(name string) bool {
	for _, q := range r.qs {
		if q.name == name {
			return true
		}
	}
	return false
}

// ResetPositions makes every position of the queues of a table give
// ErrGap, and Last then gives good ones: for after the messages changed
// in a way Follow cannot tell, such as a database mended with the .recover
// of the sqlite3 shell, or messages imported or copied from another
// database. Readers then read what they keep in step again from the start.
// opts may have Table, to name the table: if not given, _liustack_queue.
// A table that is not there has no position, and nothing to reset.
//
// It moves the largest ID the table of messages gave on by one, with no
// message, and marks the messages of each queue deleted up to it, with a
// new trim_nonce, in one transaction. A Follow that waits in the process
// is woken, and returns ErrGap.
func ResetPositions(ctx context.Context, db *sql.DB, opts ...Option) error {
	c := config{table: defaultTable}
	for _, o := range opts {
		o(&c)
	}
	switch {
	case c.retain != nil || c.cdc != nil:
		return errors.New("queue: ResetPositions takes no option but Table")
	case !validTable(c.table):
		return fmt.Errorf("queue: table %q: want letters, digits and underscores, not starting with a digit or with sqlite_", c.table)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var there bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = ?1 COLLATE NOCASE)`,
		c.table+"_queues").Scan(&there); err != nil || !there {
		return err
	}
	// A table of messages that never had one has no row in
	// sqlite_sequence yet, and its positions are at 0: the row is made at
	// 0, so that they too are below the ID it moves to.
	if _, err := tx.ExecContext(ctx, `INSERT INTO main.sqlite_sequence (name, seq) SELECT ?1, 0
		WHERE NOT EXISTS (SELECT 1 FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE)`, c.table); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE main.sqlite_sequence SET seq = seq + 1 WHERE name = ?1 COLLATE NOCASE`, c.table); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE main.`+c.table+`_queues
		SET trimmed_to = max(trimmed_to, coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE), 0)), trim_nonce = random()`,
		c.table, queuehook.Wake{}); err != nil {
		return err
	}
	return tx.Commit()
}
