// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"fmt"
	"strings"
)

// dotDump writes the database as SQL, as the sqlite3 shell does: the
// tables in the order they were made, each followed by its rows as
// INSERT, sqlite_sequence last, then the views, triggers and indexes. A
// virtual table is a row put into sqlite_schema, with its shadow tables as
// tables, so that the dump does not need the module of the table to make
// it. The whole is read in one transaction.
//
// Unlike the sqlite3 shell of 3.54.1, which writes a real with 16 digits,
// a real is written so that it reads back as the same value (realValue).
func (s *session) dotDump(args []string) (bool, error) {
	var preserve, dataOnly, noSys bool
	var likes []any
	for _, a := range args[1:] {
		if strings.HasPrefix(a, "-") {
			switch strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-") {
			case "preserve-rowids":
				preserve = true
			case "newlines":
			case "data-only":
				dataOnly = true
			case "nosys":
				noSys = true
			default:
				return false, fmt.Errorf("unknown option: %s", a)
			}
			continue
		}
		likes = append(likes, a)
	}
	// A pattern takes the tables it names, and the shadow tables of a
	// virtual table it names.
	cond := "true"
	if len(likes) > 0 {
		var c []string
		for i := range likes {
			c = append(c, fmt.Sprintf(`name LIKE ?%[1]d ESCAPE '\' OR EXISTS (SELECT 1 FROM sqlite_schema WHERE name LIKE ?%[1]d ESCAPE '\' AND sql LIKE 'CREATE VIRTUAL TABLE%%' AND substr(o.name, 1, length(name)+1) == (name||'_'))`, i+1))
		}
		cond = strings.Join(c, " OR ")
	}

	// An interrupt stops the dump, which then ends as after an error.
	ctx, cancel := s.statementContext()
	defer cancel()
	if _, err := s.conn.ExecContext(ctx, "SAVEPOINT dump"); err != nil {
		return false, err
	}
	defer s.conn.ExecContext(s.ctx, "RELEASE dump")
	virtual, err := s.namesIn(ctx, "SELECT 1 FROM sqlite_schema o WHERE sql LIKE 'CREATE VIRTUAL TABLE%' AND ("+cond+")", likes...)
	if err != nil {
		return false, err
	}
	// All that is read of the schema is read before anything is written,
	// so that a failure there writes nothing.
	type table struct{ name, sql string }
	var tables []table
	rows, err := s.conn.QueryContext(ctx, "SELECT name, sql FROM sqlite_schema AS o WHERE ("+cond+") AND type == 'table' AND sql NOT NULL ORDER BY tbl_name = 'sqlite_sequence', rowid", likes...)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		var t table
		if err := rows.Scan(&t.name, &t.sql); err != nil {
			rows.Close()
			return false, err
		}
		tables = append(tables, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	var others, header []string
	if !dataOnly {
		others, err = s.namesIn(ctx, "SELECT sql FROM sqlite_schema AS o WHERE ("+cond+") AND sql NOT NULL AND type IN ('index', 'trigger', 'view') ORDER BY type COLLATE NOCASE DESC", likes...)
		if err != nil {
			return false, err
		}
	}
	if !dataOnly && len(likes) == 0 {
		// What a program may keep in the header of the file, which the
		// sqlite3 shell 3.54.1 leaves out.
		for _, p := range []string{"user_version", "application_id"} {
			v, err := s.namesIn(ctx, "PRAGMA "+p)
			if err != nil {
				return false, err
			}
			if v[0] != "0" {
				header = append(header, fmt.Sprintf("PRAGMA %s=%s;\n", p, v[0]))
			}
		}
	}

	if len(virtual) > 0 {
		s.w.WriteString("/* WARNING: Script requires that SQLITE_DBCONFIG_DEFENSIVE be disabled */\n")
	}
	if !dataOnly {
		s.w.WriteString("PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\n")
	}
	for _, h := range header {
		s.w.WriteString(h)
	}
	d := &dump{s: s, ctx: ctx, preserve: preserve}
	for _, t := range tables {
		if ctx.Err() != nil {
			break
		}
		if err := d.table(t.name, t.sql, dataOnly, noSys); err != nil && ctx.Err() == nil {
			s.errorf("Error: dump of %s: %v", t.name, s.message(err))
			d.errs++
		}
	}
	if ctx.Err() != nil {
		s.errorf("Error: interrupted")
		d.errs++
		others = nil
	}
	for _, q := range others {
		q = completed(q)
		s.w.WriteString(q)
		if strings.Contains(q, "--") {
			s.w.WriteString("\n;\n")
		} else {
			s.w.WriteString(";\n")
		}
	}
	if d.writable {
		s.w.WriteString("PRAGMA writable_schema=OFF;\n")
	}
	if !dataOnly {
		if d.errs > 0 {
			s.w.WriteString(";\nROLLBACK; -- due to errors\n")
		} else {
			s.w.WriteString("COMMIT;\n")
		}
	}
	if d.errs > 0 {
		return false, errQuiet
	}
	return false, nil
}

// A dump is the state of one .dump.
type dump struct {
	s        *session
	ctx      context.Context
	preserve bool
	writable bool // PRAGMA writable_schema=ON was written
	errs     int
}

func (d *dump) writableSchema() {
	if !d.writable {
		d.s.w.WriteString("PRAGMA writable_schema=ON;\n")
		d.writable = true
	}
}

// table writes the table name made by sql, and its rows.
func (d *dump) table(name, sql string, dataOnly, noSys bool) error {
	w := d.s.w
	sql = completed(sql)
	switch {
	case name == "sqlite_sequence" && !noSys:
		// Made again last: what the tables before it put in goes first,
		// unless it is empty and may not have been made.
		n, err := d.s.namesIn(d.ctx, "SELECT count(*) FROM sqlite_sequence")
		if err != nil {
			return err
		}
		if n[0] != "0" {
			d.writableSchema()
			w.WriteString("CREATE TABLE IF NOT EXISTS sqlite_sequence(name,seq);\nDELETE FROM sqlite_sequence;\n")
		}
	case isStatTable(name) && !noSys:
		if !dataOnly {
			w.WriteString("ANALYZE sqlite_schema;\n")
		}
	case strings.HasPrefix(name, "sqlite_"):
		return nil
	case dataOnly:
	case strings.HasPrefix(sql, "CREATE VIRTUAL TABLE"):
		d.writableSchema()
		fmt.Fprintf(w, "INSERT INTO sqlite_schema(type,name,tbl_name,rootpage,sql)VALUES('table',%s,%s,0,%s);\n",
			plainQuote(name), plainQuote(name), plainQuote(sql))
		return nil
	case strings.HasPrefix(sql, "CREATE TABLE '") || strings.HasPrefix(sql, `CREATE TABLE "`):
		// The shadow tables of FTS, which the virtual table may have made
		// already.
		w.WriteString("CREATE TABLE IF NOT EXISTS " + sql[13:] + ";\n")
	default:
		w.WriteString(sql + ";\n")
	}
	return d.rows(name)
}

// isStatTable says name is one of the tables of ANALYZE, sqlite_stat and a
// character.
func isStatTable(name string) bool {
	return len(name) == len("sqlite_stat1") && strings.HasPrefix(name, "sqlite_stat")
}

// A tableColumn is a column of PRAGMA table_info.
type tableColumn struct {
	name, typ string
	pk        int
}

// rows writes the rows of the table name as INSERT.
func (d *dump) rows(name string) error {
	s := d.s
	var cols []tableColumn
	rows, err := s.conn.QueryContext(d.ctx, "SELECT name, type, pk FROM pragma_table_info(?)", name)
	if err != nil {
		return err
	}
	for rows.Next() {
		var c tableColumn
		if err := rows.Scan(&c.name, &c.typ, &c.pk); err != nil {
			rows.Close()
			return err
		}
		cols = append(cols, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	var names []string
	pks, integerPK := 0, false
	for _, c := range cols {
		names = append(names, quoteName(c.name))
		if c.pk > 0 {
			pks++
			integerPK = pks == 1 && strings.EqualFold(c.typ, "INTEGER")
		}
	}
	rowid := ""
	if d.preserve {
		keep := true
		if integerPK {
			// An INTEGER PRIMARY KEY is the rowid, unless it is DESC or
			// the table is WITHOUT ROWID: then it has an index of its own.
			pk, err := s.namesIn(d.ctx, "SELECT 1 FROM pragma_index_list(?) WHERE origin = 'pk'", name)
			if err != nil {
				return err
			}
			keep = len(pk) > 0
		}
		if keep {
			rowid = d.rowidName(name, cols)
		}
	}
	list := strings.Join(names, ",")
	if rowid != "" {
		list = rowid + "," + list
	}
	insert := "INSERT INTO " + quoteName(name)
	if d.preserve {
		insert += "(" + list + ")"
	}
	insert += " VALUES("
	rows, err = s.conn.QueryContext(d.ctx, "SELECT "+list+" FROM "+quoteName(name))
	if err != nil {
		return err
	}
	defer rows.Close()
	n := len(names)
	if rowid != "" {
		n++
	}
	vals := make([]any, n)
	dest := make([]any, n)
	for i := range vals {
		dest[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		s.w.WriteString(insert)
		for i, v := range vals {
			if i > 0 {
				s.w.WriteByte(',')
			}
			s.w.WriteString(dumpValue(v))
		}
		s.w.WriteString(");\n")
	}
	return rows.Err()
}

// rowidName is the name the rowid of the table goes by, the first of
// rowid, _rowid_ and oid that no column has, or "" when the table has
// none, as a table WITHOUT ROWID.
func (d *dump) rowidName(table string, cols []tableColumn) string {
	for _, r := range []string{"rowid", "_rowid_", "oid"} {
		taken := false
		for _, c := range cols {
			taken = taken || strings.EqualFold(c.name, r)
		}
		if taken {
			continue
		}
		st, err := d.s.conn.PrepareContext(d.ctx, "SELECT "+r+" FROM "+quoteName(table))
		if err != nil {
			return ""
		}
		st.Close()
		return r
	}
	return ""
}

// dumpValue is v as SQL that reads back as the same value.
func dumpValue(v value) string {
	switch v := v.(type) {
	case nil:
		return "NULL"
	case float64:
		return realValue(v)
	case string:
		return sqlQuote(v)
	}
	o := output{null: "NULL", mode: findMode("insert")}
	return o.render(v, encSQL)
}

// plainQuote is s as an SQL string literal with no unistr(), as %Q of
// SQLite's printf gives it.
func plainQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// completed is sql with the comment or the quoted text it ends in ended, as
// shell_complete_sql of the sqlite3 shell makes it: a "--" comment gets
// its line end, so that the ";" after it is not in it.
func completed(sql string) string {
	for i := 0; i < len(sql); i++ {
		switch c := sql[i]; {
		case c == '-' && strings.HasPrefix(sql[i:], "--"):
			end := strings.IndexByte(sql[i:], '\n')
			if end < 0 {
				return sql + "\n"
			}
			i += end
		case c == '/' && strings.HasPrefix(sql[i:], "/*"):
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				return sql + "*/"
			}
			i += 2 + end + 1
		case c == '\'' || c == '"' || c == '`' || c == '[':
			closing := c
			if c == '[' {
				closing = ']'
			}
			end := strings.IndexByte(sql[i+1:], closing)
			if end < 0 {
				return sql + string(closing)
			}
			// A doubled quote is in the text: the scan goes on from it.
			i += 1 + end
		}
	}
	return sql
}
