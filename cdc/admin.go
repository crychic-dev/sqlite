// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
)

// stopBatch is how many changes each statement of Unwatch deletes, so that
// the writes of others go on in between.
const stopBatch = 1000

// Unwatch stops watching the table for good, for every process: it drops
// its triggers in one transaction, so that a write that commits after it
// has no change, and the queue of the table returns queue.ErrStopped from
// then on. It keeps the record, which says the table is stopping and the
// ID of the last change written before, and then deletes the changes, a
// batch at a time, and last, in one transaction, the record and every
// subscription of the queue, those of other programs too: a program that
// only stops handling the changes calls Unsubscribe of its subscription
// instead. A Consume of the queue returns ErrStopped at its next check,
// within a minute, or once its subscription is gone, and the contexts of
// its handlers end as their changes are deleted. A table that is not
// watched is left as it is, and Unwatch returns nil.
//
// If Unwatch stops before it deleted them all, as when ctx ends or the
// process dies, the table stays stopping: List shows it, and Unwatch
// again, or Watch of the table, deletes the rest. No handler gets those
// changes. A Watch of the table while Unwatch deletes starts afresh, as it
// deletes them first: Unwatch deletes only the changes written before it
// dropped the triggers. Unwatch works on a table that is gone, or was
// renamed: it finds the triggers by their names.
func Unwatch(ctx context.Context, db *sql.DB, table string) error {
	if table == "" {
		return errors.New("cdc: Unwatch with no table")
	}
	low := lower(table)
	// Nothing of the package was ever in the database: nothing to write.
	if ok, err := hasTable(ctx, db, recordTable); err != nil || !ok {
		return err
	}
	var last sql.NullInt64
	err := func() error {
		tx, err := begin(ctx, db)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		for _, name := range triggerNames(low) {
			if _, err := tx.ExecContext(ctx, `DROP TRIGGER IF EXISTS main.`+ident(name)); err != nil {
				return err
			}
		}
		rec, err := readRecord(ctx, tx, low)
		if err != nil || rec == nil {
			return err
		}
		if !rec.stopping.Valid {
			// Of the whole table: the last row, found at once, where
			// max(id) of the queue reads each row of it in an index while
			// it holds the write lock. The IDs are AUTOINCREMENT, and no
			// change of the table comes after the triggers are dropped:
			// those after it are of a Watch after this Unwatch.
			if err := tx.QueryRowContext(ctx, `SELECT coalesce(max(id), 0) FROM main.`+queuecdc.Table).Scan(&rec.stopping); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE main.`+recordTable+` SET stopping = ?2 WHERE name = ?1`, low, rec.stopping); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE main.`+queuesTable+` SET gen = 0 WHERE queue = ?1`, queueName(low)); err != nil {
				return err
			}
		}
		last = rec.stopping
		return tx.Commit()
	}()
	if err == nil && last.Valid {
		err = finishStop(ctx, db, low, last.Int64)
	}
	if err != nil {
		return fmt.Errorf("cdc: Unwatch(%q): %w", table, err)
	}
	return nil
}

// stopSQL deletes up to ?3 changes of queue ?1 with an ID up to ?2. The
// triggers of the queue delete their deliveries. Every message of a queue
// of the package is logged, as its queue has no default subscription: they
// are found in the index of the logged messages by queue and ID.
var stopSQL = `DELETE FROM main.` + queuecdc.Table + ` WHERE id IN (
	SELECT id FROM main.` + queuecdc.Table + ` WHERE queue = ?1 AND logged AND id <= ?2 LIMIT ?3)`

// finishStop deletes the changes of a table stopping, whose name in lower
// case is low, up to the ID last, a batch at a time, and then its record
// and the subscriptions of its queue, unless a Watch watches the table
// again by then.
func finishStop(ctx context.Context, db *sql.DB, low string, last int64) error {
	for {
		if stopHook != nil {
			stopHook()
		}
		res, err := db.ExecContext(ctx, stopSQL, queueName(low), last, stopBatch)
		if err != nil {
			return fmt.Errorf("deleting the changes: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n < stopBatch {
			break
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM main.`+recordTable+` WHERE name = ?1 AND stopping = ?2`, low, last)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM main.`+queuecdc.Table+`_subs WHERE queue = ?1`, queueName(low)); err != nil {
		return err
	}
	return tx.Commit()
}

// stopHook, when set by a test, is called before each batch Unwatch deletes.
var stopHook func()

// Watched is a table watched, as List gives it.
type Watched struct {
	// Table is the name of the table, as the schema had it when Watch or
	// the check of its queue last made its triggers.
	Table string
	// Since is when the table was first watched, since its last Unwatch.
	Since time.Time
	// Stopping says Unwatch dropped the triggers of the table and did not
	// delete all its changes yet, as when it stopped part way. Unwatch
	// again, or Watch, ends it.
	Stopping bool
}

// List gives the tables watched, by name: to find a table that no program
// handles any longer, whose changes its queue keeps until Unwatch. The
// Stats of its queue say how many changes wait for each subscription.
func List(ctx context.Context, db *sql.DB) ([]Watched, error) {
	ok, err := hasTable(ctx, db, recordTable)
	if err != nil || !ok {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `SELECT tbl, created_at, stopping IS NOT NULL FROM main.`+recordTable+` ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Watched
	for rows.Next() {
		var w Watched
		var since int64
		if err := rows.Scan(&w.Table, &since, &w.Stopping); err != nil {
			return nil, err
		}
		w.Since = time.UnixMilli(since)
		out = append(out, w)
	}
	return out, rows.Err()
}
