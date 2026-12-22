// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/extapi"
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
		if s.txNote != "" {
			s.errorf("%s", s.txNote)
			s.txNote = ""
		}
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
//
// It runs on the driver's connection itself (sql.Conn.Raw), not through
// database/sql: on an interrupt database/sql closes the rows of a query at
// once, and closing the rows of a write not done ends the statement, which
// commits what it wrote. The shell would then show the statement failed
// when it committed. Here only the driver sees the interrupt, and SQLite
// either stops the statement, which then wrote nothing, or finishes it.
//
// A statement that may write gives all its rows before the shell shows
// one, so that the time it takes to show them is not time an interrupt can
// stop the statement in: an interrupt that comes after stops the output, and
// the shell says that the statement is done.
func (s *session) exec(q string) error {
	ctx, cancel := s.statementContext()
	defer cancel()
	return s.conn.Raw(func(dc any) error {
		inTx, err := extapi.InTx(dc)
		if err != nil {
			return &sqlError{"Error", err}
		}
		if rest, ok := plainBegin(q); ok {
			begin, err := extapi.Begin(dc)
			if err != nil {
				return &sqlError{"Error", err}
			}
			q = begin + rest
		}
		err = s.query(ctx, dc, q)
		if err == nil || !inTx {
			return err
		}
		switch still, terr := extapi.InTx(dc); {
		case terr != nil:
		case !still:
			s.txNote = "Note: the transaction was rolled back."
		case isCommit(q):
			s.txNote = "Note: the transaction is still open."
		}
		return err
	})
}

// query runs q on dc, the driver's connection, and writes its rows.
func (s *session) query(ctx context.Context, dc any, q string) error {
	if err := ctx.Err(); err != nil {
		return &sqlError{"Error", err}
	}
	ds, err := dc.(driver.ConnPrepareContext).PrepareContext(ctx, q)
	if err != nil {
		return &sqlError{"Parse error", err}
	}
	defer ds.Close()
	dr, err := ds.(driver.StmtQueryContext).QueryContext(ctx, nil)
	if err != nil {
		return &sqlError{"Error", err}
	}
	defer dr.Close()
	names := dr.Columns()
	dest := make([]driver.Value, len(names))
	// next reads the next row into a slice of its own: the driver gives
	// values that are the shell's to keep.
	next := func() ([]value, error) {
		if err := dr.Next(dest); err != nil {
			return nil, err
		}
		vals := make([]value, len(dest))
		for i, v := range dest {
			vals[i] = v
		}
		return vals, nil
	}
	kind := explainOf(q)
	explain := kind != notExplain && isExplainColumns(kind, names)
	if explain || !extapi.ReadOnly(ds) {
		var all [][]value
		for {
			vals, err := next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return &sqlError{"Error", err}
			}
			all = append(all, vals)
		}
		// The driver gives the write lock back as the rows close, not at
		// their end: close them before the rows are shown, which may take
		// long, so that the writes of the program do not wait for that.
		if err := dr.Close(); err != nil {
			return &sqlError{"Error", err}
		}
		done := s.output(ctx)
		switch {
		case explain && kind == explainPlan:
			writePlan(s.w, all)
		case explain:
			writeProgram(s.w, names, all)
		default:
			r := s.out.start(s.w, names)
			for _, vals := range all {
				r.row(vals)
			}
			r.end()
		}
		switch stopped := done(); {
		case stopped && explain:
			return &sqlError{"Error", ctx.Err()}
		case stopped:
			s.errorf("Note: the output was stopped. The statement ran to its end.")
		}
		return nil
	}
	done := s.output(ctx)
	defer done()
	r := s.out.start(s.w, names)
	for {
		vals, err := next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return &sqlError{"Error", err}
		}
		r.row(vals)
	}
	r.end()
	if s.dest.stopped {
		return &sqlError{"Error", ctx.Err()}
	}
	return nil
}

// statementContext is the context of one statement: an interrupt ends it.
// An interrupt that came before, since the last line of an interactive
// session was read, ends it before it starts.
func (s *session) statementContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(s.ctx)
	s.imu.Lock()
	defer s.imu.Unlock()
	if s.seen {
		cancel()
	}
	s.cancel = cancel
	return ctx, func() {
		s.imu.Lock()
		s.cancel = nil
		s.imu.Unlock()
		cancel()
	}
}

// watchInterrupts receives the interrupts of the session until done is
// closed.
func (s *session) watchInterrupts(done <-chan struct{}) {
	for {
		select {
		case <-s.interrupt:
			s.interruptNow()
		case <-done:
			return
		}
	}
}

// interruptNow marks the session interrupted and ends the statement that
// runs.
func (s *session) interruptNow() {
	s.imu.Lock()
	defer s.imu.Unlock()
	s.seen = true
	if s.cancel != nil {
		s.cancel()
	}
}

// interrupted says an interrupt came since the last line of an interactive
// session was read.
func (s *session) interrupted() bool {
	s.imu.Lock()
	defer s.imu.Unlock()
	return s.seen
}

// forgetInterrupt forgets the interrupts that came before a line of an
// interactive session was read: they ended what ran then.
func (s *session) forgetInterrupt() {
	s.imu.Lock()
	s.seen = false
	s.imu.Unlock()
}

// plainBegin says q begins a transaction without saying how (BEGIN,
// BEGIN DEFERRED, BEGIN TRANSACTION), and gives what follows the BEGIN
// and DEFERRED. A deferred transaction that reads and then writes fails
// with "database is locked" when another connection wrote in between,
// which waiting does not help: the shell begins it as the driver does.
func plainBegin(q string) (rest string, ok bool) {
	w, i := sqlWord(q, 0)
	if !strings.EqualFold(w, "BEGIN") {
		return "", false
	}
	rest = q[i:]
	switch w, j := sqlWord(q, i); {
	case strings.EqualFold(w, "DEFERRED"):
		rest = q[j:]
	case strings.EqualFold(w, "IMMEDIATE"), strings.EqualFold(w, "EXCLUSIVE"):
		return "", false
	}
	return rest, true
}

// isCommit says q is COMMIT or END.
func isCommit(q string) bool {
	w, _ := sqlWord(q, 0)
	return strings.EqualFold(w, "COMMIT") || strings.EqualFold(w, "END")
}

// sqlWord is the word of letters at q[i:] after spaces and comments, and
// where it ends: "" when something else comes first.
func sqlWord(q string, i int) (string, int) {
	for i < len(q) {
		switch {
		case isSpace(q[i]):
			i++
		case strings.HasPrefix(q[i:], "--"):
			end := strings.IndexByte(q[i:], '\n')
			if end < 0 {
				return "", len(q)
			}
			i += end + 1
		case strings.HasPrefix(q[i:], "/*"):
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				return "", len(q)
			}
			i += 2 + end + 2
		default:
			j := i
			for j < len(q) && (q[j]|0x20 >= 'a' && q[j]|0x20 <= 'z') {
				j++
			}
			return q[i:j], j
		}
	}
	return "", i
}
