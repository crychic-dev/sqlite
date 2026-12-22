// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package shell is a command line shell for a database of this driver,
// close to the sqlite3 shell in its options, dot commands and output
// modes, so that a person who knows sqlite3 needs to learn nothing new.
//
// Every statement runs through the driver, on one connection of the
// *sql.DB for the whole session: a transaction begun on one line and ended
// on another, a temporary table and a PRAGMA set hold until the session
// ends. Writes wait for the write lock as the program's own do, so a
// session beside a running server neither gets nor causes "database is
// locked", a replicated database stays replicated, and the functions the
// program registered on the database, and the views and indexes that use
// them, work as in the program. What the driver refuses, the shell shows
// as an error.
//
// A program can give its own command a shell:
//
//	// myapp db shell [OPTIONS] [SQL...]
//	err := shell.Run(ctx, db, os.Args[3:], os.Stdin, os.Stdout, os.Stderr)
//
// or offer one over a connection of its own, to a person at a terminal: see
// [Terminal].
//
// The command github.com/liustack/sqlite/cmd/sqlite opens a file with the
// functions of every package of ext/ and runs the shell on it.
package shell

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/extapi"
	"github.com/liustack/sqlite/internal/lineedit"
	"golang.org/x/term"
)

// An ExitError is the error Run gives for a session that ends with an exit
// status other than 0: 1 after an error in a session that is not
// interactive, or the code of .exit.
type ExitError struct{ Code int }

func (e *ExitError) Error() string { return fmt.Sprintf("exit status %d", e.Code) }

// A LineReader is a stdin that reads a line at a time and shows the prompt
// itself, as a line editor does. Run gives it the prompts of an interactive
// session in place of writing them to stdout. ReadLine gives the line
// without its end, and io.EOF at the end of the input. After another error
// the session ends too, and says so.
type LineReader interface {
	ReadLine(prompt string) (string, error)
}

type interruptKey struct{}

// WithInterrupt is ctx with c: a value received on c interrupts the
// statement that runs, and the session goes on, as Ctrl-C does in the
// sqlite3 shell. It also stops what runs from a file (.read, and input
// that is not interactive) before its next line. Run receives from c until
// it returns: an interrupt between two statements of a line ends the
// second, and one that comes as an interactive session waits for its next
// line is forgotten once the line is read.
func WithInterrupt(ctx context.Context, c <-chan struct{}) context.Context {
	return context.WithValue(ctx, interruptKey{}, c)
}

type noFilesKey struct{}

// WithoutFiles is ctx for a session that opens no file but the database,
// for a program that gives its shell to people who are not on its machine,
// over a connection of the program such as SSH or a WebSocket: they could
// otherwise read and write the files the process can. .read fails, and so
// do .output and .once with the name of a file, ATTACH, VACUUM and VACUUM
// INTO (SQLite attaches a database to run them). What the program attached
// before stays.
//
// The functions and modules the program registered on db do what they do: a
// session on a database with the module of ext/csv reads the files its SQL
// names. And the SQL still reads and changes the whole database, so the
// program decides who gets a session.
func WithoutFiles(ctx context.Context) context.Context {
	return context.WithValue(ctx, noFilesKey{}, true)
}

// Run runs a session of the shell on db: it reads input from stdin, writes
// results to stdout and errors to stderr. args are what follows the file
// name on the command line of the sqlite3 shell: options, then SQL or dot
// commands to run in place of reading stdin. The session ends at the end of
// stdin, .quit or .exit, or when ctx is done: that interrupts the statement
// that runs, and the session ends before the next line it reads, or, with a
// [Terminal], also while it waits for a line.
//
// The session holds one connection of db until it returns, and closes it
// then: it changed the connection (a PRAGMA, a temporary table), which the
// program must not get back.
func Run(ctx context.Context, db *sql.DB, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	s := &session{ctx: ctx, stdin: stdin, stdout: stdout, stderr: stderr, db: db}
	s.interrupt, _ = ctx.Value(interruptKey{}).(<-chan struct{})
	s.noFiles, _ = ctx.Value(noFilesKey{}).(bool)
	s.ttyOut = isTerminal(stdout)
	s.person, s.interactive = stdin.(person)
	opts, err := s.parseArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %v\nUse -help for a list of options.\n", err)
		return &ExitError{1}
	}
	if opts.help {
		if _, err := io.WriteString(stdout, optionsHelp); err != nil {
			fmt.Fprintf(stderr, "Error: cannot write to stdout: %v\n", err)
			return &ExitError{1}
		}
		return nil
	}
	detach := func() {}
	if s.person != nil {
		var end context.CancelCauseFunc
		ctx, end = context.WithCancelCause(ctx)
		defer end(nil)
		s.ctx = ctx
		detach = s.person.attach(ctx, s.interruptNow, func() { end(errHangup) })
		defer func() { detach() }()
	}
	if s.interrupt != nil {
		done := make(chan struct{})
		defer close(done)
		go s.watchInterrupts(done)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %v\n", s.message(err))
		return &ExitError{1}
	}
	defer func() {
		// SQLite rolls back the transaction of a connection that closes.
		var open bool
		conn.Raw(func(dc any) error {
			open, _ = extapi.InTx(dc)
			return nil
		})
		// The session changed the connection: it goes, and the pool opens
		// another. That comes before the last output, which may wait for a
		// person who does not read while the transaction holds the write
		// lock.
		conn.Raw(func(any) error { return driver.ErrBadConn })
		conn.Close()
		if s.person != nil && ctx.Err() != nil {
			// Nothing was written since ctx was done, not the end of the line.
			detach()
			fmt.Fprintln(stderr)
		}
		if open {
			fmt.Fprintln(stderr, "Note: the open transaction was rolled back.")
		}
	}()
	if err := conn.Raw(func(dc any) error { return extapi.StoredTime(dc) }); err != nil {
		fmt.Fprintf(stderr, "Error: %v\n", err)
		return &ExitError{1}
	}
	if s.noFiles {
		if err := conn.Raw(func(dc any) error { return extapi.NoAttach(dc) }); err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", err)
			return &ExitError{1}
		}
	}
	s.conn = conn
	s.setOut(stdout)
	err = s.start(opts)
	// What the session wrote is out only once the file it went to is
	// closed: the status says whether it all was.
	s.closeOut()
	if err == nil && s.writeFailed {
		err = &ExitError{1}
	}
	return err
}

// start runs the session on its connection.
func (s *session) start(opts *options) error {
	ctx, conn, stderr := s.ctx, s.conn, s.stderr
	if opts.version {
		var v, id string
		if err := conn.QueryRowContext(ctx, "SELECT sqlite_version(), sqlite_source_id()").Scan(&v, &id); err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", s.message(err))
			return &ExitError{1}
		}
		fmt.Fprintf(s.w, "%s %s (64-bit)\n", v, id)
		return nil
	}
	if opts.readonly {
		if _, err := conn.ExecContext(ctx, "PRAGMA query_only = 1"); err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", s.message(err))
			return &ExitError{1}
		}
	}
	return s.run(opts)
}

// A session is the state of one run of the shell.
type session struct {
	ctx            context.Context
	db             *sql.DB
	conn           *sql.Conn
	stdin          io.Reader
	stdout, stderr io.Writer
	person         person // stdin, when it is one
	interrupt      <-chan struct{}
	noFiles        bool // WithoutFiles

	out     output
	w       *bufio.Writer
	dest    *outWriter // what w writes to
	outFile *os.File   // what .output or .once opened, or nil
	outName string     // its name, for .show
	once    bool       // outFile is for the next SQL only

	interactive bool
	// ttyOut says stdout is a terminal: the default output mode is then
	// qbox, as in the sqlite3 shell.
	ttyOut    bool
	echo      bool
	bail      bool
	changes   bool
	timer     bool
	timerOnce bool // .timer once: for the next SQL only

	// writeFailed says what the session wrote did not all reach where it
	// went, wFailed that the place results go now failed already.
	writeFailed, wFailed bool

	// exit says .exit ran, with the exit status code.
	exit     bool
	exitCode int
	// imu guards seen and cancel. seen says an interrupt came since the
	// last line of an interactive session was read, cancel ends the
	// statement that runs.
	imu    sync.Mutex
	seen   bool
	cancel context.CancelFunc
	// txNote says what became of the transaction of the statement that
	// failed, for its error.
	txNote string
}

// run runs the session once the options are read.
func (s *session) run(o *options) error {
	if s.ttyOut {
		s.out = ttyOutput()
	} else {
		s.out = batchOutput()
	}
	for _, f := range o.settings {
		f(s)
	}
	for i, c := range o.cmds {
		errs, stop := s.processLine(c, "cmdline", o.cmdArg[i])
		s.flush()
		if errs > 0 && s.bail || stop {
			return s.status(errs > 0)
		}
	}
	if len(o.sql) > 0 {
		// As the sqlite3 shell: they stop at the first error, and an error
		// is an exit status of 1, interactive or not.
		for i, c := range o.sql {
			errs, stop := s.processLine(c, "cmdline", o.sqlArg[i])
			s.flush()
			if errs > 0 || stop {
				return s.status(errs > 0)
			}
		}
		return s.status(false)
	}
	if s.interactive {
		s.banner()
	}
	errs, _ := s.process(bufio.NewReader(s.stdin), "<stdin>", true)
	s.flush()
	if !s.interactive && s.interrupted() {
		// As the sqlite3 shell: the interrupt stopped the input.
		s.errorf("Program interrupted.")
	}
	return s.status(errs > 0 && !s.interactive)
}

// status is what Run gives for a session that ended, failed after an
// error or not.
func (s *session) status(failed bool) error {
	// .exit without a code, or with 0, ends as the input would have.
	switch {
	case s.exit && s.exitCode != 0:
		return &ExitError{s.exitCode}
	case failed:
		return &ExitError{1}
	}
	return nil
}

func (s *session) banner() {
	var v, id string
	if err := s.conn.QueryRowContext(s.ctx, "SELECT sqlite_version(), sqlite_source_id()").Scan(&v, &id); err != nil {
		return
	}
	if len(id) > 19 {
		id = id[:19]
	}
	fmt.Fprintf(s.w, "SQLite version %s %s\nEnter \".help\" for usage hints.\n", v, id)
}

// isTerminal says w is a terminal.
func isTerminal(w io.Writer) bool {
	if t, ok := w.(interface{ isTerminal() bool }); ok {
		return t.isTerminal() // a test
	}
	f, ok := w.(*os.File)
	return ok && term.IsTerminal(int(f.Fd()))
}

// setOut makes w where results go.
func (s *session) setOut(w io.Writer) {
	if s.w != nil {
		s.flush()
	}
	s.dest = &outWriter{w: w}
	s.w = bufio.NewWriter(s.dest)
	s.wFailed = false
}

// An outWriter is where results go. It stops the output of a statement that
// is interrupted: its rows may all be there already, and take long to show.
type outWriter struct {
	w io.Writer
	// ctx is that of the statement whose output is written, or nil, and
	// stopped says some of it was not.
	ctx     context.Context
	stopped bool
}

// outPiece is how much is written before the next look at the context.
const outPiece = 16 << 10

func (o *outWriter) Write(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if o.ctx != nil && o.ctx.Err() != nil {
			o.stopped = true
			return n, o.ctx.Err()
		}
		k, err := o.w.Write(p[n:min(len(p), n+outPiece)])
		n += k
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// output makes what is written from now on the output of the statement of
// ctx, until done, which says whether it was stopped.
func (s *session) output(ctx context.Context) (done func() (stopped bool)) {
	s.dest.ctx = ctx
	return func() bool {
		stopped := s.dest.stopped
		s.dest.ctx, s.dest.stopped = nil, false
		if stopped {
			// Without the rows left in it. What follows starts on a line of
			// its own.
			s.w.Reset(s.dest)
			s.w.WriteByte('\n')
		}
		return stopped
	}
}

// flush writes what is on its way to where results go.
func (s *session) flush() {
	if err := s.w.Flush(); err != nil {
		s.writeError(err)
	}
}

// writeError says, once for each place results go, that what went there
// could not be written, and makes the session end with an exit status of
// 1.
func (s *session) writeError(err error) {
	if errors.Is(err, lineedit.ErrEnded) {
		return // the end of the session, which is no failure
	}
	s.writeFailed = true
	if s.wFailed {
		return
	}
	s.wFailed = true
	// The error alone: the message names the file.
	var pe *os.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	if s.outFile != nil {
		fmt.Fprintf(s.stderr, "Error: cannot write to \"%s\": %v\n", s.outName, err)
	} else {
		fmt.Fprintf(s.stderr, "Error: cannot write to stdout: %v\n", err)
	}
}

// closeOut closes the file of .output or .once and makes stdout where
// results go again.
func (s *session) closeOut() {
	s.flush()
	if s.outFile != nil {
		if err := s.outFile.Close(); err != nil {
			s.writeError(err)
		}
		s.outFile, s.outName, s.once = nil, "", false
	}
	s.setOut(s.stdout)
}

// errorf writes an error to stderr, after what is on its way to stdout.
func (s *session) errorf(format string, a ...any) {
	s.flush()
	fmt.Fprintf(s.stderr, format+"\n", a...)
}

// message is the text of an error as the sqlite3 shell shows it: the
// message of SQLite alone, or interrupted.
func (s *session) message(err error) string {
	if errors.Is(err, context.Canceled) && s.ctx.Err() == nil {
		// Only an interrupt cancels the context of a statement.
		return "interrupted"
	}
	if errors.Is(err, context.Canceled) && context.Cause(s.ctx) == errHangup {
		return errHangup.Error()
	}
	var e *csqlite.Error
	if errors.As(err, &e) {
		return csqlite.Message(e)
	}
	return err.Error()
}

// completeSQL and splitSQL are csqlite.Complete and csqlite.Split, which a
// test counts.
var (
	completeSQL = csqlite.Complete
	splitSQL    = csqlite.Split
)

// process reads lines from in and runs them, as the sqlite3 shell does: a
// line that starts with a dot is a command, and SQL runs once what was read
// ends a statement. name is the input for errors. It gives the number of
// errors, and stop when .quit or .exit ended it.
//
// What it read of a statement that the input does not end runs at the end of
// the input, as in the sqlite3 shell, but not after an error of the input,
// nor in an interactive session: it may be the start of another statement,
// such as a DELETE without the WHERE of the line that did not come.
func (s *session) process(in *bufio.Reader, name string, primary bool) (errs int, stop bool) {
	var buf strings.Builder
	start, lineno := 0, 0
	nul := 0 // the first line of the statement with a NUL, or 0
	refuse := func() {
		s.errorf("Error near line %d: not run: line %d has a NUL character, which SQL cannot hold", start, nul)
		nul = 0
		errs++
	}
	prompt := primary && s.interactive
	for errs == 0 || !s.bail || prompt {
		if s.ctx.Err() != nil {
			return errs + 1, true
		}
		if !prompt && s.interrupted() {
			// As the sqlite3 shell, an interrupt stops a file at its next
			// line, and every .read it is in.
			return errs + 1, false
		}
		p := "sqlite> "
		if buf.Len() > 0 {
			p = "   ...> "
		}
		var text string
		var err error
		if lr, ok := s.stdin.(LineReader); ok && prompt {
			s.flush()
			text, err = lr.ReadLine(p)
			if err == nil {
				text += "\n"
			}
		} else {
			if prompt {
				s.w.WriteString(p)
			}
			s.flush()
			text, err = in.ReadString('\n')
		}
		if err != nil && s.ctx.Err() != nil {
			// The session ended as it waited for the line: what it holds of
			// a statement does not run.
			if prompt {
				s.w.WriteString("\n")
			}
			return errs + 1, true
		}
		if err != nil && err != io.EOF {
			s.errorf("Error: reading %s: %v", name, err)
			return errs + 1, false
		}
		if err != nil && text == "" {
			if prompt {
				s.w.WriteString("\n")
			}
			break
		}
		if prompt {
			s.forgetInterrupt()
			if s.person != nil {
				s.person.running()
			}
		}
		lineno++
		line := strings.TrimSuffix(strings.TrimSuffix(text, "\n"), "\r")
		if strings.IndexByte(line, 0) >= 0 {
			// SQLite reads text up to a NUL, so that it would run the start
			// of the statement. The statement is read to its end, with
			// something else for the NUL, and does not run.
			line = strings.ReplaceAll(line, "\x00", "?")
			if nul == 0 {
				nul = lineno
			}
		}
		if buf.Len() == 0 {
			start = lineno
			if allWhitespace(line) {
				nul = 0
				s.echoLine(line)
				continue
			}
			if line[0] == '.' || line[0] == '#' {
				s.echoLine(line)
				if line[0] == '#' {
					nul = 0
				} else if nul > 0 {
					refuse()
				} else {
					quit, failed := s.dot(line)
					if failed {
						errs++
					}
					s.flush()
					if quit || s.exit {
						return errs, true
					}
				}
				continue
			}
			line = strings.TrimLeft(line, " \t\n\v\f\r")
		} else {
			buf.WriteByte('\n')
		}
		buf.WriteString(line)
		complete := false
		var stmts []string
		var rest string
		// As the sqlite3 shell: only a line with a ';' can end a statement.
		// The text read so far is read again once it ends, not at each line.
		if strings.IndexByte(line, ';') >= 0 {
			var err error
			complete, err = completeSQL(buf.String())
			if err == nil && complete {
				stmts, rest, _, err = splitSQL(buf.String())
			}
			if err != nil {
				s.errorf("Error: %v", s.message(err))
				return errs + 1, true
			}
		}
		if !complete {
			if allWhitespace(buf.String()) {
				s.echoLine(buf.String())
				buf.Reset()
				nul = 0
			}
			continue
		}
		s.echoLine(buf.String())
		if nul > 0 {
			refuse()
		} else if !s.runSQL(stmts, rest, name, start) {
			errs++
		}
		buf.Reset()
		if s.exit {
			return errs, true
		}
	}
	if buf.Len() > 0 {
		// What was left, which may not be complete: SQLite says.
		s.echoLine(buf.String())
		if nul > 0 {
			refuse()
			return errs, false
		}
		if prompt {
			s.errorf("Error near line %d: not run: the input ended before the statement did", start)
			return errs + 1, false
		}
		stmts, rest, _, err := splitSQL(buf.String())
		if err != nil {
			s.errorf("Error: %v", s.message(err))
			return errs + 1, true
		}
		if !s.runSQL(stmts, rest, name, start) {
			errs++
		}
	}
	return errs, false
}

// processLine runs one command line argument: a dot command or SQL. arg is
// its place on the command line, for errors, or 0.
func (s *session) processLine(text, name string, arg int) (errs int, stop bool) {
	if strings.IndexByte(text, 0) >= 0 {
		s.errorf("Error in %s command line argument: not run: it has a NUL character, which SQL cannot hold", ordinal(arg))
		return 1, false
	}
	if strings.HasPrefix(text, ".") {
		s.echoLine(text)
		quit, failed := s.dot(text)
		if failed {
			errs++
		}
		return errs, quit || s.exit
	}
	s.echoLine(text)
	stmts, rest, _, err := splitSQL(text)
	if err != nil {
		s.errorf("Error: %v", s.message(err))
		return 1, true
	}
	if !s.runSQL(stmts, rest, name, arg) {
		errs++
	}
	return errs, s.exit
}

func (s *session) echoLine(line string) {
	if s.echo {
		s.w.WriteString(line)
		s.w.WriteByte('\n')
	}
}

// allWhitespace says text holds only white space and comments, as the
// sqlite3 shell reads it: a block comment that does not end is not, a
// "--" comment that does not end is.
func allWhitespace(text string) bool {
	for i := 0; i < len(text); i++ {
		switch {
		case isSpace(text[i]):
		case strings.HasPrefix(text[i:], "/*"):
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return false
			}
			i += 2 + end + 1
		case strings.HasPrefix(text[i:], "--"):
			end := strings.IndexByte(text[i:], '\n')
			if end < 0 {
				return true
			}
			i += end
		default:
			return false
		}
	}
	return true
}
