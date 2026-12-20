// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
)

// An sqlError is a statement that failed: as it was prepared (a parse
// error) or as it ran (a runtime error).
type sqlError struct {
	kind string
	err  error
}

func (e *sqlError) Error() string { return e.err.Error() }

// runSQL runs stmts and then rest, the statements of one input read whole,
// one after the other, and stops at the first that fails, as the sqlite3
// shell does. name and at say where they were read, for an error. It says
// whether all ran.
func (s *session) runSQL(stmts []string, rest, name string, at int) bool {
	if !csqlite.NoStatement(rest) {
		stmts = append(stmts, rest)
	}
	began := time.Now()
	var failed error
	for _, q := range stmts {
		if csqlite.NoStatement(q) {
			continue
		}
		if err := s.exec(q); err != nil {
			failed = err
			break
		}
	}
	if s.timer || s.timerOnce {
		s.timerOnce = false
		fmt.Fprintf(s.w, "Run Time: real %.6f\n", time.Since(began).Seconds())
	}
	if failed != nil {
		s.reportSQL(failed, name, at)
	} else if s.changes {
		var n, total int64
		if err := s.conn.QueryRowContext(s.ctx, "SELECT changes(), total_changes()").Scan(&n, &total); err == nil {
			fmt.Fprintf(s.w, "changes: %d   total_changes: %d\n", n, total)
		}
	}
	if s.once {
		s.closeOut()
	}
	s.flush()
	return failed == nil
}

// reportSQL writes the error of a statement read from name at line (or
// command line argument) at, as the sqlite3 shell does.
func (s *session) reportSQL(err error, name string, at int) {
	kind := "Error"
	if e, ok := err.(*sqlError); ok {
		kind, err = e.kind, e.err
	}
	msg := s.message(err)
	if s.interrupted.Swap(false) {
		msg = "interrupted"
	}
	switch name {
	case "cmdline":
		s.errorf("%s in %s command line argument: %s", kind, ordinal(at), msg)
	case "<stdin>":
		s.errorf("%s near line %d: %s", kind, at, msg)
	default:
		s.errorf("%s near line %d of %s: %s", kind, at, name, msg)
	}
}

// ordinal is n as 1st, 2nd, 3rd, 4th.
func ordinal(n int) string {
	suffix := "th"
	if n%100 < 11 || n%100 > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return fmt.Sprintf("%d%s", n, suffix)
}

// exec runs one statement and writes its rows. Every statement is a query,
// so that one that gives rows (a PRAGMA, RETURNING) shows them.
func (s *session) exec(q string) error {
	ctx, cancel := s.statementContext()
	defer cancel()
	st, err := s.conn.PrepareContext(ctx, q)
	if err != nil {
		return &sqlError{"Parse error", err}
	}
	defer st.Close()
	rows, err := st.QueryContext(ctx)
	if err != nil {
		return &sqlError{"Error", err}
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return &sqlError{"Error", err}
	}
	vals := make([]any, len(names))
	dest := make([]any, len(names))
	for i := range vals {
		dest[i] = &vals[i]
	}
	if kind := explainOf(q); kind != notExplain && isExplainColumns(kind, names) {
		var all [][]value
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return &sqlError{"Error", err}
			}
			all = append(all, slices.Clone(vals))
		}
		if err := rows.Err(); err != nil {
			return &sqlError{"Error", err}
		}
		if kind == explainPlan {
			writePlan(s.w, all)
		} else {
			writeProgram(s.w, names, all)
		}
		return nil
	}
	r := s.out.start(s.w, names)
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return &sqlError{"Error", err}
		}
		r.row(vals)
	}
	if err := rows.Err(); err != nil {
		return &sqlError{"Error", err}
	}
	r.end()
	return nil
}

// statementContext is the context of one statement: an interrupt ends it.
func (s *session) statementContext() (context.Context, context.CancelFunc) {
	s.interrupted.Store(false)
	ctx, cancel := context.WithCancel(s.ctx)
	if s.interrupt == nil {
		return ctx, cancel
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-s.interrupt:
			s.interrupted.Store(true)
			cancel()
		case <-done:
		}
	}()
	return ctx, func() {
		close(done)
		cancel()
	}
}
