// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
)

// record is the row of a table watched in the table of records.
type record struct {
	table    string // as the schema had it when its triggers were last made
	cfg      config
	triggers []string
	since    time.Time
	// stopping is the ID of the last change Unwatch deletes, once it
	// dropped the triggers.
	stopping sql.NullInt64
	// gen is the generation of the watch, kept in the row of the queue of
	// the table in the table of queues (gen): the largest ID the table of
	// messages gave as the record was made, which the same transaction
	// moved on by one. So a record of the table made after an Unwatch has
	// another, and a position of the queue read before has a lower
	// watermark. Unwatch sets it to 0 as it drops the triggers.
	gen int64
	// renamed are the tables the triggers of the table were found on, and
	// dropped from (dropMoved): the table may have been renamed to one of
	// them. While the table is not there, the watch has ended (renamedError).
	// Watch of the table once it is there again makes the triggers again,
	// and the record forgets them.
	renamed []string
}

// recordSQL makes the table of records: one row for each table watched,
// with what Watch was last given, the names of the triggers it made, and
// when the table was first watched. stopping is set once Unwatch dropped
// the triggers, to the ID of the last change it deletes, and the record
// goes once they are deleted. options also holds, under "renamed", the
// tables the triggers were found on, when they were (dropMoved).
const recordSQL = `CREATE TABLE IF NOT EXISTS main.` + recordTable + ` (
	name       TEXT    NOT NULL PRIMARY KEY,
	tbl        TEXT    NOT NULL,
	options    TEXT    NOT NULL,
	triggers   TEXT    NOT NULL,
	created_at INTEGER NOT NULL,
	stopping   INTEGER
) STRICT, WITHOUT ROWID`

// queuesTable is the table of the queues of the table of messages, which
// has the gen of each queue of a table watched.
const queuesTable = queuecdc.Table + `_queues`

// hasTable says whether the main database has the table name.
func hasTable(ctx context.Context, q querier, name string) (bool, error) {
	var n int
	err := q.QueryRowContext(ctx, `SELECT count(*) FROM main.sqlite_schema WHERE type = 'table' AND name = ?1`, name).Scan(&n)
	return n > 0, err
}

// readRecord reads the record of the table whose name in lower case is
// low, nil when it has none. A database with a table of records has the
// tables of the queues: Watch makes them first.
func readRecord(ctx context.Context, q querier, low string) (*record, error) {
	if ok, err := hasTable(ctx, q, recordTable); err != nil || !ok {
		return nil, err
	}
	var r record
	var opts, trigs string
	var since int64
	var gen sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT tbl, options, triggers, created_at, stopping,
		(SELECT gen FROM main.`+queuesTable+` WHERE queue = ?2) FROM main.`+recordTable+` WHERE name = ?1`, low, queueName(low)).
		Scan(&r.table, &opts, &trigs, &since, &r.stopping, &gen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := r.cfg.decode([]byte(opts)); err != nil {
		return nil, fmt.Errorf("cdc: the options of table %q in %s: %w", r.table, recordTable, err)
	}
	if err := json.Unmarshal([]byte(trigs), &r.triggers); err != nil {
		return nil, fmt.Errorf("cdc: the triggers of table %q in %s: %w", r.table, recordTable, err)
	}
	var mark struct {
		Renamed []string `json:"renamed"`
	}
	if err := json.Unmarshal([]byte(opts), &mark); err != nil {
		return nil, fmt.Errorf("cdc: the options of table %q in %s: %w", r.table, recordTable, err)
	}
	r.renamed = mark.Renamed
	r.since = time.UnixMilli(since)
	r.gen = gen.Int64
	return &r, nil
}

// readTriggers gives the triggers of the package in the database, on any
// table. A trigger of the package has a name of the form triggerName gives
// (tableOf): the others are of the program.
func readTriggers(ctx context.Context, q querier) ([]trigger, error) {
	rows, err := q.QueryContext(ctx, `SELECT name, tbl_name, sql FROM main.sqlite_schema WHERE type = 'trigger'
		AND substr(name, 1, ?1) = ?2 ORDER BY name`, len(triggerPrefix), triggerPrefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []trigger
	for rows.Next() {
		var t trigger
		if err := rows.Scan(&t.name, &t.table, &t.sql); err != nil {
			return nil, err
		}
		var ok bool
		if t.of, ok = tableOf(t.name); ok {
			out = append(out, t)
		}
	}
	return out, rows.Err()
}

// state is how a table and its watch stand in the database.
type state struct {
	rec *record
	tbl *table // nil when the table is not there, or cannot be watched
	// bad is the error of a table that is there and cannot be watched.
	bad error
	// trigs are the triggers of the package on the table, named for it.
	trigs []trigger
	// moved are the triggers of the package, in the whole database, that
	// are on a table other than the one they are named for: a table
	// renamed took them with it, and they write its changes to the queue
	// of the old name. dropMoved drops them.
	moved []trigger
}

// loadState is readState in a read transaction of db, so that its queries
// see one state of the database: each on a connection of its own could
// find the table, and then no columns of it once a rename of another
// connection commits between them.
func loadState(ctx context.Context, db *sql.DB, low, name string) (*state, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	return readState(ctx, tx, low, name)
}

// readState reads how the table name, whose name in lower case is low,
// stands.
func readState(ctx context.Context, q querier, low, name string) (*state, error) {
	var s state
	var err error
	if s.rec, err = readRecord(ctx, q, low); err != nil {
		return nil, err
	}
	if s.tbl, err = readTable(ctx, q, name); err != nil {
		var te *tableError
		switch {
		case errors.As(err, &te):
			s.bad = err
		case !errors.Is(err, errNoTable):
			return nil, err
		}
	}
	all, err := readTriggers(ctx, q)
	if err != nil {
		return nil, err
	}
	for _, t := range all {
		switch {
		case t.of != lower(t.table):
			s.moved = append(s.moved, t)
		case t.of == low:
			s.trigs = append(s.trigs, t)
		}
	}
	return &s, nil
}

// dropMoved drops, in tx, the triggers of the package that are on a table
// other than the one they are named for, and writes in the record of each
// table they are named for the tables they were on, unless Unwatch stops
// it: the table may have been renamed to one of them, and its watch ends
// while no table has its name (renamedError).
func dropMoved(ctx context.Context, tx *sql.Tx, moved []trigger) error {
	to := map[string][]string{}
	for _, t := range moved {
		if _, err := tx.ExecContext(ctx, `DROP TRIGGER main.`+ident(t.name)); err != nil {
			return err
		}
		if !slices.Contains(to[t.of], t.table) {
			to[t.of] = append(to[t.of], t.table)
		}
	}
	for _, low := range slices.Sorted(maps.Keys(to)) {
		rec, err := readRecord(ctx, tx, low)
		if err != nil {
			return err
		}
		if rec == nil || rec.stopping.Valid {
			continue
		}
		tables := rec.renamed
		for _, t := range to[low] {
			if !slices.Contains(tables, t) {
				tables = append(tables, t)
			}
		}
		b, err := json.Marshal(tables)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE main.`+recordTable+` SET options = json_set(options, '$.renamed', json(?2)) WHERE name = ?1`, low, string(b)); err != nil {
			return err
		}
	}
	return nil
}

// matches says whether the triggers of the table are want and no other,
// and the record says so.
func (s *state) matches(want map[string]trigger, cfg *config) bool {
	if s.rec == nil || s.rec.stopping.Valid || s.rec.renamed != nil || len(s.moved) > 0 || s.rec.table != s.tbl.name ||
		!s.rec.cfg.equal(cfg) || !slices.Equal(s.rec.triggers, slices.Sorted(maps.Keys(want))) {
		return false
	}
	if len(s.trigs) != len(want) {
		return false
	}
	for _, t := range s.trigs {
		if w, ok := want[t.name]; !ok || w.sql != t.sql || w.table != t.table {
			return false
		}
	}
	return true
}

// lost says whether writes to the table, whose name in lower case is low,
// may have changes that are missing or wrong: a trigger the record says
// the table has is not there, as when a migration dropped the table and
// made it again, or is not what the options of the record make on the
// table now. SQLite changed it then, as RENAME COLUMN does: the trigger
// reads the column under its new name while the change names it as
// before, and so does a When. Watch with other options finds the
// triggers of the options before, and loses nothing. A trigger as Watch
// made it before its INSERT set logged and nonce (wantedOf) writes the
// same changes: it is made again, and nothing was lost.
func (s *state) lost(low string) bool {
	if s.rec == nil {
		return false
	}
	want, err := wanted(low, s.tbl, &s.rec.cfg)
	if err != nil {
		// The options of the record make no trigger on the table now, as
		// when a column they name was renamed: those there are not theirs.
		return len(s.rec.triggers) > 0
	}
	for _, name := range s.rec.triggers {
		i := slices.IndexFunc(s.trigs, func(t trigger) bool { return t.name == name })
		if i < 0 {
			return true
		}
		if want[name].sql == s.trigs[i].sql {
			continue
		}
		if before, err := wantedOf(low, s.tbl, &s.rec.cfg, true); err != nil || before[name].sql != s.trigs[i].sql {
			return true
		}
	}
	return false
}

// renamedError is the error of a table that is not there, whose triggers
// were found on others.
func renamedError(name string, to []string) error {
	return &tableError{fmt.Sprintf("cdc: table %q is not there, and its triggers were on table %s: it may have been renamed. They are dropped: Watch of the new name watches it, and Unwatch(%q) removes what is left of the old one",
		name, strings.Join(quoteAll(to), ", "), name)}
}

func quoteAll(s []string) []string {
	out := make([]string, len(s))
	for i, x := range s {
		out[i] = fmt.Sprintf("%q", x)
	}
	return out
}

// begin begins a transaction that holds the write lock of the file from its
// first statement, so that what it reads stays as it read it until it
// commits: with BEGIN IMMEDIATE, as the driver begins one unless the DSN
// names _txlock, and else with a first statement that writes. It makes the
// table of records when it is not there.
func begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, recordSQL); err != nil {
		tx.Rollback()
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM main.`+recordTable+` WHERE 0`); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// install makes the triggers of the table, whose name in lower case is low,
// those of cfg in tx, and checks that they compile and call only SQLite's
// own functions. Unless keep is set, it writes the record with them, and
// when the table has none, makes it with a new generation (newGen). With
// keep it leaves the record as it is, as when the check of the queue makes
// the triggers of the record again, but for the name of the table as the
// schema has it now, and the tables it was renamed to, which it forgets.
// It drops the triggers of the package that are on the
// table and not wanted, and those on a table they are not named for
// (dropMoved). When writes made since the record was written may have
// changes missing or wrong (lost), it writes a Missed message to the
// queue first, which goes where the changes go.
func install(ctx context.Context, tx *sql.Tx, low string, s *state, cfg *config, keep bool) error {
	want, err := wanted(low, s.tbl, cfg)
	if err != nil {
		return err
	}
	if err := dropMoved(ctx, tx, s.moved); err != nil {
		return err
	}
	names := slices.Sorted(maps.Keys(want))
	if s.lost(low) {
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.`+queuecdc.Table+` (queue, body, published_at, run_at, logged, nonce)
			VALUES (?1, CAST(?2 AS BLOB), `+nowMS+`, `+nowMS+`, `+queuecdc.LogValues("main."+queuecdc.Table+"_queues", "?1")+`)`, queueName(low), missedBody); err != nil {
			return err
		}
	}
	for _, t := range s.trigs {
		if w, ok := want[t.name]; ok && w.sql == t.sql && w.table == t.table {
			delete(want, t.name)
			continue
		}
		if _, err := tx.ExecContext(ctx, `DROP TRIGGER main.`+ident(t.name)); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if _, err := tx.ExecContext(ctx, want[name].sql); err != nil {
			return fmt.Errorf("cdc: the trigger of table %q: %w", s.tbl.name, err)
		}
	}
	// What SQLite keeps is the statement as it was made: a When that ends
	// the trigger and starts another statement would make it otherwise.
	made, err := readTriggers(ctx, tx)
	if err != nil {
		return err
	}
	for name, w := range want {
		if !slices.ContainsFunc(made, func(t trigger) bool { return t.name == name && t.sql == w.sql && t.table == w.table }) {
			return fmt.Errorf("cdc: the trigger of table %q is not what Watch made: When must be one expression", s.tbl.name)
		}
	}
	if !keep {
		names, err := json.Marshal(names)
		if err != nil {
			return err
		}
		opts, err := cfg.encode()
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO main.`+recordTable+` (name, tbl, options, triggers, created_at)
			VALUES (?1, ?2, ?3, ?4, `+nowMS+`)
			ON CONFLICT (name) DO UPDATE SET tbl = ?2, options = ?3, triggers = ?4`, low, s.tbl.name, string(opts), string(names)); err != nil {
			return err
		}
		if s.rec == nil {
			if err := newGen(ctx, tx, low); err != nil {
				return err
			}
		}
	} else if _, err := tx.ExecContext(ctx, `UPDATE main.`+recordTable+` SET tbl = ?2, options = json_remove(options, '$.renamed') WHERE name = ?1`, low, s.tbl.name); err != nil {
		return err
	}
	return check(ctx, tx, low, s.tbl, cfg)
}

// newGen gives the queue of the table, whose name in lower case is low, a
// new generation, in tx: it moves the largest ID the table of messages
// gave on by one, with no message, and makes it the gen of the queue. So
// each generation has a gen of its own, and each position of the queue
// read after it has a watermark of gen or more, and each read before one
// below gen: Follow tells them apart.
func newGen(ctx context.Context, tx *sql.Tx, low string) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO main.sqlite_sequence (name, seq) SELECT ?1, 0
		WHERE NOT EXISTS (SELECT 1 FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE)`, queuecdc.Table); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE main.sqlite_sequence SET seq = seq + 1 WHERE name = ?1 COLLATE NOCASE`, queuecdc.Table); err != nil {
		return err
	}
	// The messages up to gen are of the generations before: the queue
	// drops them (trimmed_to), with a new trim_nonce, so that a position
	// read before a change gives ErrGap in a copy of the database that
	// reached the same gen in another history.
	_, err := tx.ExecContext(ctx, `UPDATE main.`+queuesTable+` SET gen = (SELECT seq FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE),
		trimmed_to = max(trimmed_to, (SELECT seq FROM main.sqlite_sequence WHERE name = ?1 COLLATE NOCASE)), trim_nonce = random() WHERE queue = ?2`,
		queuecdc.Table, queueName(low))
	return err
}

// check makes SQLite compile, in tx, the trigger of each op of cfg on t,
// whose name in lower case is low, with a statement that writes nothing:
// an error in When fails Watch. And it checks that the When adds nothing
// that another program writing the table would lack: a function, a
// collation or a module of virtual tables of this program. What the table
// needs of them itself, as a generated column or a trigger of the program
// that calls a function of it, it needs without the When too: so the
// check compares the statement with the trigger made without the When, and
// leaves the trigger as cfg has it.
func check(ctx context.Context, tx *sql.Tx, low string, t *table, cfg *config) error {
	bare := *cfg
	bare.When = ""
	for _, op := range cfg.Ops {
		p, err := probe(t, cfg, op)
		if err != nil {
			return err
		}
		if cfg.When == "" {
			if _, err := depsOf(ctx, tx, p); err != nil {
				return fmt.Errorf("cdc: the trigger of %s on table %q does not compile: %w", op, t.name, err)
			}
			continue
		}
		without, err := swap(ctx, tx, low, t, &bare, op, p)
		if err != nil {
			return fmt.Errorf("cdc: the trigger of %s on table %q does not compile: %w", op, t.name, err)
		}
		with, err := swap(ctx, tx, low, t, cfg, op, p)
		if err != nil {
			return fmt.Errorf("cdc: the trigger of %s on table %q does not compile (When?): %w", op, t.name, err)
		}
		if err := added(ctx, tx, with, without, fmt.Sprintf("the When of the trigger of %s on table %q", op, t.name)); err != nil {
			return err
		}
	}
	return nil
}

// swap makes the trigger of op on t that cfg says, in place of the one
// there, and gives what the probe p needs then.
func swap(ctx context.Context, tx *sql.Tx, low string, t *table, cfg *config, op Op, p string) (deps, error) {
	s, err := triggerSQL(low, t, cfg, op)
	if err != nil {
		return deps{}, err
	}
	if _, err := tx.ExecContext(ctx, "DROP TRIGGER IF EXISTS main."+ident(triggerName(low, op))); err != nil {
		return deps{}, err
	}
	if _, err := tx.ExecContext(ctx, s); err != nil {
		return deps{}, err
	}
	return depsOf(ctx, tx, p)
}

// str gives a TEXT column as a string, "" for others.
func str(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	return ""
}
