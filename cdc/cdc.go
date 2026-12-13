// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package cdc captures the changes of a table of a SQLite database opened
// with github.com/liustack/sqlite (change data capture): each row inserted,
// updated or deleted, by any writer, this process, another one or the
// sqlite3 shell, is a message of a queue of package queue.
//
//	q, err := cdc.Watch(ctx, db, "orders")
//	s, err := q.Subscribe(ctx, "index")
//	err = s.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
//		c, err := cdc.Decode(m)
//		if err != nil {
//			return err // ErrChangesLost: build the index again from the table
//		}
//		return index(ctx, c.Op, c.New, c.Old) // nil: handled, an error: again later
//	})
//
// Watch puts triggers on the table, which write each change in the same
// statement as the row: a change is there once its write commits, and
// never when it does not. Each subscription of the queue gets every change
// written after it was made, also those of writes made while no Consume
// runs, and Follow of the queue reads them in the order of their commits.
package cdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
	"github.com/liustack/sqlite/queue"
)

// ErrChangesLost is under the error of Decode for a message that says
// changes of the table may be lost: its triggers were gone for a while, as
// when a migration dropped the table and made it again. Each subscription
// gets that message once, in the place of the changes, and Follow reads it
// there. It is also under the error OnError of a Consume gets when dead
// changes of its subscription expired 30 days after they died. What keeps
// a copy of the table in step should build it again from the table.
var ErrChangesLost = queuecdc.ErrChangesLost

// retain is how long the queue of a table keeps a change from its commit,
// deadFor how long a dead change is kept, 30 days when 0, and checkEvery
// how often a Consume or a Follow of the queue checks the triggers of the
// table, and a process cleans the queue up. Tests make them short.
var (
	retain     = 10 * time.Minute
	deadFor    time.Duration
	checkEvery = time.Minute
)

// A watcher is the watch of a table, as Watch found or made it.
type watcher struct {
	db    *sql.DB
	table string // as Watch was given it
	low   string
	// gen is that of the record Watch found or made: another is a record
	// made after an Unwatch, and the table is no longer watched for this
	// watcher.
	gen int64
}

// Watch watches the table of the database db, which must be a database
// file opened with github.com/liustack/sqlite, and gives its queue: it puts
// triggers on the table, and returns once they are in place, so that each
// write that commits after Watch returned has its change.
//
// The queue has no default subscription: Subscribe makes one, and each
// subscription gets the changes written after it was made, one message
// each, which Decode reads. Several processes may Consume one subscription:
// each change goes to one of them at a time. With no subscription, a change
// goes to no one. The queue keeps each change for 10 minutes after its
// commit, for Follow, whatever its subscriptions did with it. A change that
// waits for a subscription waits however long, and a dead one is kept for
// 30 days. A program does not publish to the queue: Publish fails.
//
// A Consume or a Follow of the queue checks the triggers as it starts and
// each minute: when they are gone while the table is watched, as after a
// migration that dropped the table and made it again, it makes them again
// with a message before them that says changes may be lost (Decode gives
// ErrChangesLost), and so does Watch. A Consume, a Follow and Last of the
// queue return queue.ErrStopped once Unwatch stopped watching the table,
// also when Watch watched it again since: that is another queue. They
// return an error once the table is not there, or may have been renamed.
//
// The table must be a table of the main database with a declared primary
// key, which each change carries. Watch with other options changes the
// triggers in place, and the last Watch of the table wins: give all
// processes the same options, from the same code. Watch with the options
// the triggers have writes nothing.
func Watch(ctx context.Context, db *sql.DB, table string, opts ...Option) (*queue.Queue, error) {
	var cfg config
	for _, o := range opts {
		o(&cfg)
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if table == "" {
		return nil, errors.New("cdc: Watch with no table")
	}
	w := &watcher{db: db, table: table, low: lower(table)}
	for try := 0; ; try++ {
		q, err := w.install(ctx, cfg)
		var st *stoppingError
		switch {
		case err == nil:
			return q, nil
		case !errors.As(err, &st) || try == 1:
			return nil, err
		}
		// What an Unwatch left: its changes are not this Watch's.
		if err := finishStop(ctx, db, w.low, st.last); err != nil {
			return nil, fmt.Errorf("cdc: Watch(%q): ending an Unwatch: %w", table, err)
		}
	}
}

// stoppingError is the error of a table Unwatch did not end.
type stoppingError struct{ last int64 }

func (e *stoppingError) Error() string { return "cdc: the table is stopping" }

// install does the work of Watch with cfg.
func (w *watcher) install(ctx context.Context, cfg config) (*queue.Queue, error) {
	db := w.db
	s, err := w.load(ctx)
	if err != nil {
		return nil, err
	}
	if s.rec != nil && s.rec.stopping.Valid {
		return nil, &stoppingError{s.rec.stopping.Int64}
	}
	if s.bad != nil {
		return nil, s.bad
	}
	if s.tbl == nil {
		return nil, w.gone(s)
	}
	want, err := wanted(w.low, s.tbl, &cfg)
	if err != nil {
		return nil, err
	}
	qc := &queuecdc.Config{Check: w.check, Retain: retain, DeadFor: deadFor, Every: checkEvery}
	if s.matches(want, &cfg) {
		w.gen = s.rec.gen
	} else if err := w.make(ctx, cfg, qc); err != nil {
		return nil, err
	}
	qc.Gen = w.gen
	// The tables and the row of the queue are there: New writes nothing.
	q, err := queue.New(ctx, db, queueName(w.low), queuecdc.Option(qc).(queue.Option))
	if err != nil {
		return nil, fmt.Errorf("cdc: %w", err)
	}
	return q, nil
}

// make makes the triggers of cfg and writes the record, in one
// transaction with the tables and the row of the queue, which the triggers
// write: a Watch that fails changes nothing. It sets the gen of w.
func (w *watcher) make(ctx context.Context, cfg config, qc *queuecdc.Config) error {
	if err := queuecdc.Ready(ctx, w.db); err != nil {
		return fmt.Errorf("cdc: %w", err)
	}
	err := func() error {
		tx, err := begin(ctx, w.db)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		// Before the record is read: it is read with the row of the queue.
		if err := queuecdc.SetUp(ctx, tx, queueName(w.low), qc); err != nil {
			return fmt.Errorf("cdc: %w", err)
		}
		s, err := readState(ctx, tx, w.low, w.table)
		if err != nil {
			return err
		}
		switch {
		case s.rec != nil && s.rec.stopping.Valid:
			return &stoppingError{s.rec.stopping.Int64}
		case s.bad != nil:
			return s.bad
		case s.tbl == nil:
			return errNoTable
		}
		if err := install(ctx, tx, w.low, s, &cfg, false); err != nil {
			return err
		}
		rec, err := readRecord(ctx, tx, w.low)
		if err != nil {
			return err
		}
		w.gen = rec.gen
		return tx.Commit()
	}()
	if errors.Is(err, errNoTable) {
		var s *state
		if s, err = w.load(ctx); err == nil {
			err = w.gone(s)
		}
	}
	return err
}

// load gives how the table stands, once the triggers of the package that
// a table renamed took with it are dropped (dropMoved): of this table or
// of another, they write the changes of a table to the queue of another
// for as long as they are there.
func (w *watcher) load(ctx context.Context) (*state, error) {
	s, err := loadState(ctx, w.db, w.low, w.table)
	if err != nil || len(s.moved) == 0 {
		return s, err
	}
	err = w.write(ctx, func(tx *sql.Tx, s *state) error { return dropMoved(ctx, tx, s.moved) })
	if err != nil {
		return nil, err
	}
	return loadState(ctx, w.db, w.low, w.table)
}

// gone gives the error of a table that is not there, s being how it
// stands. When its triggers were found on other tables (dropMoved), it
// may have been renamed, and its watch ended (renamedError). Else it is
// only not there for now, as in a migration between its DROP TABLE and
// its CREATE TABLE: Consume and Follow wait for it, and make its triggers
// again once it is back, with a Missed message before them.
func (w *watcher) gone(s *state) error {
	if s.rec != nil && len(s.rec.renamed) > 0 {
		return renamedError(w.table, s.rec.renamed)
	}
	return &queuecdc.Absent{Err: fmt.Errorf("cdc: table %q: %w in the main database: changes are watched again once it is made again", w.table, errNoTable)}
}

// write runs f in a transaction that holds the write lock, with how the
// table stands then, and commits.
func (w *watcher) write(ctx context.Context, f func(tx *sql.Tx, s *state) error) error {
	tx, err := begin(ctx, w.db)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	s, err := readState(ctx, tx, w.low, w.table)
	if err != nil {
		return err
	}
	if err := f(tx, s); err != nil {
		return err
	}
	return tx.Commit()
}

// check is the Check of the queue of the table: it checks that the table
// is watched with the record Watch found or made, and that it has the
// triggers of the record. When they are gone, it makes them again, with a
// Missed message before them. An error that ends Consume and Follow is
// under a *queuecdc.Fatal: the table is no longer watched
// (queue.ErrStopped), may have been renamed, or cannot be watched as the
// record says. One that is not there for now is under a *queuecdc.Absent.
func (w *watcher) check(ctx context.Context) error {
	err := w.repair(ctx)
	var te *tableError
	if errors.Is(err, queue.ErrStopped) || errors.As(err, &te) {
		return &queuecdc.Fatal{Err: err}
	}
	return err
}

func (w *watcher) repair(ctx context.Context) error {
	s, err := w.load(ctx)
	if err != nil {
		return err
	}
	switch {
	case !w.mine(s.rec):
		return w.stopped()
	case s.bad != nil:
		return s.bad
	case s.tbl == nil:
		return w.gone(s)
	}
	want, err := wanted(w.low, s.tbl, &s.rec.cfg)
	if err != nil {
		return err
	}
	if s.matches(want, &s.rec.cfg) {
		return nil
	}
	err = w.write(ctx, func(tx *sql.Tx, s *state) error {
		switch {
		case !w.mine(s.rec):
			return w.stopped()
		case s.bad != nil:
			return s.bad
		case s.tbl == nil:
			return errNoTable
		}
		return install(ctx, tx, w.low, s, &s.rec.cfg, true)
	})
	if errors.Is(err, errNoTable) {
		if s, err = w.load(ctx); err == nil {
			err = w.gone(s)
		}
	}
	return err
}

// stopped is the error of a table that is no longer watched with the
// record Watch found or made.
func (w *watcher) stopped() error {
	return fmt.Errorf("%w (table %q)", queue.ErrStopped, w.table)
}

// mine says whether rec is the record of the table that Watch of w found
// or made, and not stopping: else Unwatch was called since.
func (w *watcher) mine(rec *record) bool {
	return rec != nil && !rec.stopping.Valid && rec.gen == w.gen
}
