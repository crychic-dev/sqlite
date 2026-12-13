// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/liustack/sqlite/internal/queuecdc"
)

// A querier reads the database: a *sql.DB, or a transaction.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// triggerPrefix starts the name of each trigger of the package.
const triggerPrefix = "_liustack_cdc_"

// recordTable is the table of the tables watched, one row each.
const recordTable = "_liustack_cdc"

// lower is name in lower case, its ASCII letters only: SQLite tells apart no
// two names of tables that differ only in the case of ASCII letters, and
// does tell apart all others.
func lower(name string) string {
	b := []byte(name)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// queueName is the name of the queue of the table whose name in lower case
// is low.
func queueName(low string) string { return queuecdc.Prefix + low }

// suffixes are the ends of the names of the triggers, by Op.
var suffixes = map[Op]string{Insert: "_ins", Update: "_upd", Delete: "_del"}

// triggerName is the name of the trigger of op on the table whose name in
// lower case is low.
func triggerName(low string, op Op) string {
	return triggerPrefix + hex.EncodeToString([]byte(low)) + suffixes[op]
}

// tableOf gives the name in lower case of the table that the trigger of the
// package named name is for, and false for a name triggerName gives for no
// table, which is a trigger of the program.
func tableOf(name string) (string, bool) {
	rest, ok := strings.CutPrefix(name, triggerPrefix)
	if !ok || len(rest) <= len("_ins") {
		return "", false
	}
	b, err := hex.DecodeString(rest[:len(rest)-len("_ins")])
	if err != nil || len(b) == 0 {
		return "", false
	}
	low := string(b)
	if slices.Contains(triggerNames(low), name) {
		return low, true
	}
	return "", false
}

// triggerNames are the names of the triggers the table whose name in lower
// case is low may have, one for each Op.
func triggerNames(low string) []string {
	return []string{triggerName(low, Insert), triggerName(low, Update), triggerName(low, Delete)}
}

// ident quotes an identifier for SQL.
func ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// literal quotes a string for SQL.
func literal(s string) string { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

// table is a table that may be watched, as the schema has it.
type table struct {
	name string // as the schema has it
	cols []string
	// generated are the generated columns, which an UPDATE cannot set.
	generated map[string]bool
	key       []string // the columns of the declared primary key, in order
}

// col gives the column of t named name in any case of ASCII letters, as t
// has it.
func (t *table) col(name string) (string, bool) {
	low := lower(name)
	for _, c := range t.cols {
		if lower(c) == low {
			return c, true
		}
	}
	return "", false
}

// errNoTable is under the error of a table that is not there.
var errNoTable = errors.New("no such table")

// tableError says why a table cannot be watched, or is not there:
// Consume and Follow of the queue end with it.
type tableError struct{ msg string }

func (e *tableError) Error() string { return e.msg }

// readTable reads the table named name of the main database, and checks
// that it can be watched.
func readTable(ctx context.Context, q querier, name string) (*table, error) {
	var real, typ string
	err := q.QueryRowContext(ctx, `SELECT name, type FROM pragma_table_list WHERE schema = 'main' AND name = ?1 COLLATE NOCASE`, name).Scan(&real, &typ)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("cdc: table %q: %w in the main database", name, errNoTable)
	}
	if err != nil {
		return nil, err
	}
	low := lower(real)
	switch {
	case strings.HasPrefix(low, "sqlite_"):
		return nil, &tableError{fmt.Sprintf("cdc: table %q is SQLite's own", real)}
	case strings.HasPrefix(low, "_liustack_"):
		return nil, &tableError{fmt.Sprintf("cdc: table %q is one of the tables of the driver (a queue, or the list of tables watched)", real)}
	case typ == "view":
		return nil, &tableError{fmt.Sprintf("cdc: %q is a view: watch the tables it reads", real)}
	case typ == "virtual":
		return nil, &tableError{fmt.Sprintf("cdc: %q is a virtual table, which has no triggers", real)}
	case typ == "shadow":
		return nil, &tableError{fmt.Sprintf("cdc: %q is a table of a virtual table, which writes it itself", real)}
	case typ != "table":
		return nil, &tableError{fmt.Sprintf("cdc: %q is a %s, not a table", real, typ)}
	}
	rows, err := q.QueryContext(ctx, `SELECT name, pk, hidden FROM pragma_table_xinfo(?1, 'main') ORDER BY cid`, real)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	t := &table{name: real, generated: map[string]bool{}}
	type keyCol struct {
		name string
		at   int
	}
	var key []keyCol
	for rows.Next() {
		var c string
		var pk, hidden int
		if err := rows.Scan(&c, &pk, &hidden); err != nil {
			return nil, err
		}
		t.cols = append(t.cols, c)
		if hidden == 2 || hidden == 3 {
			t.generated[c] = true
		}
		if pk > 0 {
			key = append(key, keyCol{c, pk})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(key) == 0 {
		// The rowid of a row is no key for it: VACUUM may give rows other
		// rowids, and a change would name another row.
		return nil, &tableError{fmt.Sprintf("cdc: table %q has no declared primary key, which a change needs to name its row", real)}
	}
	slices.SortFunc(key, func(a, b keyCol) int { return a.at - b.at })
	for _, k := range key {
		t.key = append(t.key, k.name)
	}
	return t, nil
}

// columns gives the columns a change of t carries with cfg: the primary key,
// then those of Columns, each once, as t has them.
func columns(t *table, cfg *config) ([]string, error) {
	out := slices.Clone(t.key)
	for _, c := range cfg.Columns {
		have, ok := t.col(c)
		if !ok {
			return nil, &tableError{fmt.Sprintf("cdc: Columns: table %q has no column %q", t.name, c)}
		}
		if !slices.Contains(out, have) {
			out = append(out, have)
		}
	}
	return out, nil
}

// updateOf gives the columns of UpdateOf, as t has them.
func updateOf(t *table, cfg *config) ([]string, error) {
	var out []string
	for _, c := range cfg.UpdateOf {
		have, ok := t.col(c)
		if !ok {
			return nil, &tableError{fmt.Sprintf("cdc: UpdateOf: table %q has no column %q", t.name, c)}
		}
		if !slices.Contains(out, have) {
			out = append(out, have)
		}
	}
	return out, nil
}

// trigger is a trigger of the package: its name, its table and its SQL as
// sqlite_schema has them, and the name in lower case of the table it is
// named for (tableOf).
type trigger struct{ name, table, sql, of string }

// nowMS is the time in milliseconds since 1970, in SQL that SQLite 3.38
// runs, as the other programs that write the table may be that old.
const nowMS = `CAST(round((julianday('now') - 2440587.5) * 86400000.0) AS INTEGER)`

// encode gives SQL for the value of a column of a row (ref, such as
// NEW."id") that json_object writes as JSON: as it is, but a BLOB, which
// json_object refuses or takes for JSON, an infinite REAL, which it
// writes as 9.0e+999, which is not JSON, and a TEXT, which it takes for
// JSON when a JSON function of SQLite made it (the subtype of the value,
// which NEW keeps): || makes a value of its own, with no subtype, in
// every SQLite.
func encode(ref string) string {
	return `CASE typeof(` + ref + `) WHEN 'blob' THEN json_object('$blob', hex(` + ref + `)) ` +
		`WHEN 'real' THEN CASE ` + ref + ` WHEN 9e999 THEN json_object('$real', 'inf') WHEN -9e999 THEN json_object('$real', '-inf') ELSE ` + ref + ` END ` +
		`WHEN 'text' THEN ` + ref + ` || '' ` +
		`ELSE ` + ref + ` END`
}

// row gives SQL for the JSON object of the columns cols of the row NEW or
// OLD (which).
func row(which string, cols []string) string {
	var b strings.Builder
	b.WriteString("json_object(")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(literal(c) + ", " + encode(which+"."+ident(c)))
	}
	b.WriteString(")")
	return b.String()
}

// triggerSQL gives the trigger of op on t, for the table whose name in
// lower case is low, as SQLite keeps it in sqlite_schema: CREATE TRIGGER
// and its name, unqualified, which puts it in the database of its table,
// main. Its INSERT names the table of the queue unqualified too, as SQLite
// wants in a trigger: in a trigger of main it is the table of main. It
// sets logged and nonce of the message itself, so that the trigger _logged
// of package queue has nothing to do.
func triggerSQL(low string, t *table, cfg *config, op Op) (string, error) {
	return triggerOf(low, t, cfg, op, false)
}

func triggerOf(low string, t *table, cfg *config, op Op, before bool) (string, error) {
	cols, err := columns(t, cfg)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString("CREATE TRIGGER " + ident(triggerName(low, op)) + " AFTER " + op.String())
	if op == Update && len(cfg.UpdateOf) > 0 {
		of, err := updateOf(t, cfg)
		if err != nil {
			return "", err
		}
		for i, c := range of {
			if i == 0 {
				b.WriteString(" OF ")
			} else {
				b.WriteString(", ")
			}
			b.WriteString(ident(c))
		}
	}
	b.WriteString(" ON main." + ident(t.name))
	if cfg.When != "" {
		// On lines of their own, so that a comment at the end of the
		// condition ends with its line.
		b.WriteString(" WHEN (\n" + cfg.When + "\n)")
	}
	body := "'op', '" + op.String() + "'"
	if op != Delete {
		body += ", 'new', " + row("NEW", cols)
	}
	if op != Insert {
		body += ", 'old', " + row("OLD", cols)
	}
	q := literal(queueName(low))
	if before {
		b.WriteString(" BEGIN INSERT INTO " + queuecdc.Table + " (queue, body, published_at, run_at) VALUES (" +
			q + ", CAST(json_object(" + body + ") AS BLOB), " + nowMS + ", " + nowMS + "); END")
		return b.String(), nil
	}
	b.WriteString(" BEGIN INSERT INTO " + queuecdc.Table + " (queue, body, published_at, run_at, logged, nonce) VALUES (" +
		q + ", CAST(json_object(" + body + ") AS BLOB), " + nowMS + ", " + nowMS + ", " + queuecdc.LogValues(queuecdc.Table+"_queues", q) + "); END")
	return b.String(), nil
}

// wanted gives the triggers t has when watched with cfg, by name.
func wanted(low string, t *table, cfg *config) (map[string]trigger, error) {
	return wantedOf(low, t, cfg, false)
}

// wantedOf gives the triggers of wanted, or with before those Watch made
// before their INSERT set logged and nonce: they write the same changes,
// and lost takes them for those of today.
func wantedOf(low string, t *table, cfg *config, before bool) (map[string]trigger, error) {
	out := map[string]trigger{}
	for _, op := range cfg.Ops {
		s, err := triggerOf(low, t, cfg, op, before)
		if err != nil {
			return nil, err
		}
		name := triggerName(low, op)
		out[name] = trigger{name: name, table: t.name, sql: s, of: low}
	}
	return out, nil
}

// probe gives a statement that writes nothing and makes SQLite compile the
// trigger of op on t, for EXPLAIN: an UPDATE compiles its triggers of
// UPDATE OF only when it sets one of their columns.
func probe(t *table, cfg *config, op Op) (string, error) {
	tbl := "main." + ident(t.name)
	switch op {
	case Insert:
		k := ident(t.key[0])
		return `INSERT INTO ` + tbl + ` (` + k + `) SELECT ` + k + ` FROM ` + tbl + ` WHERE 0`, nil
	case Update:
		set := []string{t.key[0]}
		if len(cfg.UpdateOf) > 0 {
			of, err := updateOf(t, cfg)
			if err != nil {
				return "", err
			}
			set = nil
			for _, c := range of {
				if !t.generated[c] {
					set = append(set, c)
				}
			}
			if len(set) == 0 {
				return "", &tableError{fmt.Sprintf("cdc: UpdateOf: the columns %s of table %q are generated, and no UPDATE sets them", strings.Join(of, ", "), t.name)}
			}
		}
		for i, c := range set {
			set[i] = ident(c) + " = " + ident(c)
		}
		return `UPDATE ` + tbl + ` SET ` + strings.Join(set, ", ") + ` WHERE 0`, nil
	}
	return `DELETE FROM ` + tbl + ` WHERE 0`, nil
}
