// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build js && wasm

package browser

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"syscall/js"
)

// sqlite3_open_v2 flags.
const (
	openReadOnly  = 0x1
	openReadWrite = 0x2
	openCreate    = 0x4
)

// errMultiple is a prepared statement of more than one.
var errMultiple = errors.New("sqlite: a statement with arguments, or one that gives rows, holds one statement")

// connector opens the connections of one database of a pool.
type connector struct {
	pool     *Pool
	key      *[32]byte
	name     string
	readOnly bool
	pragmas  []string // each name(value), in the order of the DSN
	journal  bool     // the DSN names a journal mode
	txlock   string
}

var (
	_ driver.Connector = (*connector)(nil)
	_ io.Closer        = (*connector)(nil)
)

func parseDSN(dsn string) (*connector, error) {
	name, query, _ := strings.Cut(strings.TrimPrefix(dsn, "file:"), "?")
	if name == "" || name == ":memory:" {
		return nil, fmt.Errorf("sqlite: %q names no file of the pool", dsn)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("sqlite: %q: %w", dsn, err)
	}
	c := &connector{name: poolPath(name)}
	for key, vs := range values {
		for _, v := range vs {
			switch key {
			case "_pragma":
				c.pragmas = append(c.pragmas, v)
				switch pragmaName(v) {
				case "journal_mode":
					c.journal = true
				case "query_only":
					c.readOnly = c.readOnly || pragmaValue(v) != "0" && pragmaValue(v) != "false" && pragmaValue(v) != "off"
				}
			case "_txlock":
				switch strings.ToUpper(v) {
				case "IMMEDIATE", "DEFERRED", "EXCLUSIVE":
					c.txlock = strings.ToUpper(v)
				default:
					return nil, fmt.Errorf("sqlite: _txlock=%s is not immediate, deferred or exclusive", v)
				}
			case "mode":
				switch v {
				case "ro":
					c.readOnly = true
				case "rw", "rwc":
				default:
					return nil, fmt.Errorf("sqlite: mode=%s is not ro, rw or rwc", v)
				}
			default:
				return nil, fmt.Errorf("sqlite: the browser driver takes no %s in a DSN", key)
			}
		}
	}
	if c.txlock == "" {
		c.txlock = "IMMEDIATE"
		if c.readOnly {
			c.txlock = "DEFERRED"
		}
	}
	return c, nil
}

// pragmaName is the name of a _pragma value such as journal_mode(wal).
func pragmaName(v string) string {
	name, _, _ := strings.Cut(v, "(")
	name, _, _ = strings.Cut(name, "=")
	return strings.ToLower(strings.TrimSpace(name))
}

func pragmaValue(v string) string {
	_, value, ok := strings.Cut(v, "(")
	if !ok {
		_, value, _ = strings.Cut(v, "=")
	}
	return strings.ToLower(strings.TrimSpace(strings.TrimSuffix(value, ")")))
}

func (c *connector) Driver() driver.Driver { return drv{} }

// Close clears the key once the database closes.
func (c *connector) Close() error {
	if c.key != nil {
		clear(c.key[:])
	}
	return nil
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	flags := openReadWrite | openCreate
	if c.readOnly {
		flags = openReadOnly
	}
	r := c.pool.bridge.Call("open", c.name, flags, c.pool.vfs)
	cn := &conn{b: c.pool.bridge, db: r.Index(1).Int(), txlock: c.txlock}
	if rc := r.Index(0).Int(); rc != 0 {
		err := cn.lastError(rc)
		if cn.db != 0 {
			cn.b.Call("close", cn.db)
		}
		return nil, fmt.Errorf("sqlite: open %s: %w", c.name, err)
	}
	if err := cn.setup(c); err != nil {
		cn.Close()
		return nil, fmt.Errorf("sqlite: open %s: %w", c.name, err)
	}
	return cn, nil
}

// drv is the driver of the pool's connectors. database/sql asks for one; a
// DSN alone names no pool, so it opens nothing.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("sqlite: open a database with Pool.Open")
}

// conn is a connection to a database of the pool. db is its sqlite3 pointer.
type conn struct {
	b      js.Value
	db     int
	txlock string
	closed bool
	args   []byte
	argsJS js.Value
	argsN  int
	meta   [16]byte
}

var (
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
	_ driver.ConnBeginTx        = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.Validator          = (*conn)(nil)
	_ driver.SessionResetter    = (*conn)(nil)
)

// setup keys the connection, sets it up as the DSN asks and gives it the
// tokenizers. Without shared memory, WAL mode needs the exclusive locking mode
// before the file is first read. The last statement reads the file, so that a
// wrong key or a file that is no database fails the open.
func (c *conn) setup(cr *connector) error {
	if cr.key != nil {
		lit := make([]byte, 67)
		copy(lit, "x'")
		hex.Encode(lit[2:66], cr.key[:])
		lit[66] = '\''
		arr := js.Global().Get("Uint8Array").New(len(lit))
		js.CopyBytesToJS(arr, lit)
		clear(lit)
		if rc := c.b.Call("key", c.db, arr).Int(); rc != 0 {
			return c.lastError(rc)
		}
	}
	stmts := []string{"PRAGMA locking_mode=EXCLUSIVE"}
	if !cr.journal && !cr.readOnly {
		stmts = append(stmts, "PRAGMA journal_mode=WAL")
	}
	for _, p := range cr.pragmas {
		stmts = append(stmts, "PRAGMA "+p)
	}
	for _, s := range stmts {
		if err := c.exec(s); err != nil {
			return err
		}
	}
	// Registering the tokenizers prepares a statement, which reads the file:
	// only once the key and the locking mode are set.
	if rc := c.b.Call("tokenizers", c.db).Int(); rc != 0 {
		return c.lastError(rc)
	}
	return c.exec("SELECT count(*) FROM sqlite_schema")
}

// lastError is the connection's error after a call that gave rc.
func (c *conn) lastError(rc int) error {
	if c.db == 0 {
		return &Error{code: rc, msg: "cannot open"}
	}
	r := c.b.Call("error", c.db)
	code := r.Index(0).Int()
	if code == 0 {
		code = rc
	}
	return &Error{code: code, msg: r.Index(1).String()}
}

func (c *conn) exec(sql string) error {
	if rc := c.b.Call("exec", c.db, sql).Int(); rc != 0 {
		return c.lastError(rc)
	}
	return nil
}

// encode puts args in the connection's argument buffer and gives its length.
func (c *conn) encode(s *stmt, args []driver.NamedValue) (int, error) {
	var err error
	if c.args, err = appendArgs(c.args[:0], args, s.index); err != nil {
		return 0, err
	}
	if len(c.args) > c.argsN {
		c.argsN = max(len(c.args), 4096, 2*c.argsN)
		c.argsJS = js.Global().Get("Uint8Array").New(c.argsN)
	}
	js.CopyBytesToJS(c.argsJS, c.args)
	return len(c.args), nil
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r := c.b.Call("prepare", c.db, query)
	switch rc := r.Index(0).Int(); rc {
	case 0:
	case -1:
		return nil, errMultiple
	default:
		return nil, c.lastError(rc)
	}
	s := &stmt{c: c, ptr: r.Index(1).Int()}
	if s.ptr != 0 {
		s.params = c.b.Call("params", s.ptr).Int()
		s.columns()
	}
	return s, nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(args) == 0 {
		if err := c.exec(query); err != nil {
			return nil, err
		}
		id, _ := strconv.ParseInt(c.b.Call("rowid", c.db).String(), 10, 64)
		return result{id: id, changes: int64(c.b.Call("changes", c.db).Int())}, nil
	}
	ds, err := c.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	s := ds.(*stmt)
	defer s.Close()
	return s.ExecContext(ctx, args)
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	ds, err := c.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	s := ds.(*stmt)
	r, err := s.query(ctx, args)
	if err != nil {
		s.Close()
		return nil, err
	}
	r.closeStmt = true
	return r, nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault, sql.LevelSerializable:
	default:
		return nil, fmt.Errorf("sqlite: isolation level %v is not serializable", sql.IsolationLevel(opts.Isolation))
	}
	lock := c.txlock
	if opts.ReadOnly {
		lock = "DEFERRED"
	}
	if err := c.exec("BEGIN " + lock); err != nil {
		return nil, err
	}
	return tx{c}, nil
}

func (c *conn) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	if rc := c.b.Call("close", c.db).Int(); rc != 0 {
		return &Error{code: rc, msg: "cannot close"}
	}
	return nil
}

func (c *conn) IsValid() bool { return !c.closed }

func (c *conn) ResetSession(context.Context) error {
	if c.closed {
		return driver.ErrBadConn
	}
	return nil
}

type tx struct{ c *conn }

func (t tx) Commit() error   { return t.c.exec("COMMIT") }
func (t tx) Rollback() error { return t.c.exec("ROLLBACK") }

type result struct{ id, changes int64 }

func (r result) LastInsertId() (int64, error) { return r.id, nil }
func (r result) RowsAffected() (int64, error) { return r.changes, nil }

// stmt is a prepared statement. ptr is its sqlite3_stmt pointer, 0 for SQL
// of only spaces and comments.
type stmt struct {
	c        *conn
	ptr      int
	params   int
	cols     []string
	isTime   []bool
	prepared int // reprepares when cols was read
}

var (
	_ driver.Stmt             = (*stmt)(nil)
	_ driver.StmtExecContext  = (*stmt)(nil)
	_ driver.StmtQueryContext = (*stmt)(nil)
)

// columns reads the statement's columns, again after SQLite prepared it
// again for a schema change.
func (s *stmt) columns() {
	n := s.c.b.Call("reprepares", s.ptr).Int()
	if s.cols != nil && n == s.prepared {
		return
	}
	s.prepared = n
	cols := s.c.b.Call("columns", s.ptr)
	s.cols = make([]string, cols.Length()/2)
	s.isTime = make([]bool, len(s.cols))
	for i := range s.cols {
		s.cols[i] = cols.Index(2 * i).String()
		s.isTime[i] = isTimeType(cols.Index(2*i + 1).String())
	}
}

func (s *stmt) index(name string) int { return s.c.b.Call("param", s.ptr, name).Int() }

func (s *stmt) Close() error {
	if s.ptr == 0 {
		return nil
	}
	ptr := s.ptr
	s.ptr = 0
	if rc := s.c.b.Call("finalize", ptr).Int(); rc != 0 {
		return s.c.lastError(rc)
	}
	return nil
}

func (s *stmt) NumInput() int { return s.params }

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), named(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), named(args))
}

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.ptr == 0 {
		return result{}, nil
	}
	n, err := s.c.encode(s, args)
	if err != nil {
		return nil, err
	}
	if rc := s.c.b.Call("run", s.ptr, s.c.argsJS, n).Int(); rc != 0 {
		return nil, s.c.lastError(rc)
	}
	js.CopyBytesToGo(s.c.meta[:], s.c.b.Get("meta"))
	return result{
		id:      int64(binary.LittleEndian.Uint64(s.c.meta[:8])),
		changes: int64(binary.LittleEndian.Uint64(s.c.meta[8:])),
	}, nil
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.query(ctx, args)
}

func (s *stmt) query(ctx context.Context, args []driver.NamedValue) (*rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.ptr == 0 {
		return &rows{s: s}, nil
	}
	n, err := s.c.encode(s, args)
	if err != nil {
		return nil, err
	}
	if rc := s.c.b.Call("bind", s.ptr, s.c.argsJS, n).Int(); rc != 0 {
		return nil, s.c.lastError(rc)
	}
	// The first step runs now: it fails the query rather than its first Next,
	// and SQLite prepares the statement again then when the schema changed,
	// so Columns gives its columns of now.
	r := &rows{s: s}
	if err := r.fetch(); err != nil {
		s.c.b.Call("reset", s.ptr)
		return nil, err
	}
	r.fetched = true
	s.columns()
	return r, nil
}

// rows reads the rows of a statement. A statement of its own, one that
// conn.QueryContext prepared, is finalized with them.
type rows struct {
	s         *stmt
	closeStmt bool
	buf       []byte // the row fetched last
	fetched   bool   // buf holds a row, or done is set, that Next has not given
	done      bool
}

var _ driver.Rows = (*rows)(nil)

func (r *rows) Columns() []string { return r.s.cols }

func (r *rows) Close() error {
	if r.closeStmt {
		return r.s.Close()
	}
	if r.s.ptr != 0 {
		r.s.c.b.Call("reset", r.s.ptr)
	}
	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	if r.s.ptr == 0 {
		return io.EOF
	}
	if !r.fetched && !r.done {
		if err := r.fetch(); err != nil {
			return err
		}
	}
	r.fetched = false
	if r.done {
		return io.EOF
	}
	return decodeRow(r.buf, dest, r.s.isTime)
}

// fetch steps to the next row and copies it into buf at once: the engine's
// buffer holds it only until another statement steps.
func (r *rows) fetch() error {
	v := r.s.c.b.Call("step", r.s.ptr)
	switch v.Type() {
	case js.TypeNull:
		r.done = true
		return nil
	case js.TypeNumber:
		return r.s.c.lastError(v.Int())
	}
	n := v.Get("length").Int()
	if cap(r.buf) < n {
		r.buf = make([]byte, n, 2*n)
	}
	r.buf = r.buf[:n]
	js.CopyBytesToGo(r.buf, v)
	return nil
}
