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

	"github.com/liustack/sqlite/browser/internal/wire"
)

// sqlite3_open_v2 flags.
const (
	openReadOnly  = 0x1
	openReadWrite = 0x2
	openCreate    = 0x4
)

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
	rest, uri := strings.CutPrefix(dsn, "file:")
	if uri {
		// A file: URI ends at its fragment, as SQLite reads it.
		rest, _, _ = strings.Cut(rest, "#")
	}
	name, query, _ := strings.Cut(rest, "?")
	if uri {
		var err error
		if name, err = url.PathUnescape(name); err != nil {
			return nil, fmt.Errorf("sqlite: %q: %w", dsn, err)
		}
	}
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

// drv is the driver of the pool's connectors. database/sql asks for one; a
// DSN alone names no pool, so it opens nothing.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("sqlite: open a database with Pool.Open")
}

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
	held, err := c.pool.prepareDatabase(ctx, c.name, !c.readOnly)
	if err != nil {
		return nil, err
	}
	r := c.pool.bridge.Call("open", c.name, flags, c.pool.vfs)
	cn := &conn{b: c.pool.bridge, pool: c.pool, held: held, db: r.Index(1).Int(), txlock: c.txlock}
	if rc := r.Index(0).Int(); rc != 0 {
		err := cn.lastError(rc)
		cn.Close()
		return nil, fmt.Errorf("sqlite: open %s: %w", c.name, err)
	}
	if err := cn.setup(c); err != nil {
		cn.Close()
		return nil, fmt.Errorf("sqlite: open %s: %w", c.name, err)
	}
	return cn, nil
}

// conn is a connection to a database of the pool. db is its sqlite3 pointer.
type conn struct {
	b      js.Value
	pool   *Pool
	held   []string // the paths prepared for it, given back as it closes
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
		return wire.NewError(rc, "cannot open")
	}
	r := c.b.Call("error", c.db)
	code := r.Index(0).Int()
	if code == 0 {
		code = rc
	}
	return wire.NewError(code, r.Index(1).String())
}

// exec runs the statements of sql. One that fails for a file the VFS has no
// handle of runs again, with the statements after it, once the file is
// prepared: SQLite opens a file before it changes anything for it.
func (c *conn) exec(sql string) error {
	for {
		r := c.b.Call("exec", c.db, sql)
		rc := r.Index(0).Int()
		if rc == 0 {
			return nil
		}
		if rc != sqliteCantOpen || !c.prepareMissed() {
			return c.lastError(rc)
		}
		sql = sql[r.Index(1).Int():]
	}
}

// SQLITE_CANTOPEN (sqlite3.h), what the VFS answers for a file it has no
// handle of.
const sqliteCantOpen = 14

// prepareMissed prepares the file that the VFS last found no handle of, such
// as a database that ATTACH names, with its companions, and reports whether
// there was one: the statement that failed for it may run again, as SQLite
// opens such a file before it changes anything.
func (c *conn) prepareMissed() bool {
	path := c.b.Call("missed", c.pool.vfs).String()
	if path == "" {
		return false
	}
	held, err := c.pool.prepareDatabase(context.Background(), path, true)
	if err != nil {
		return false
	}
	c.held = append(c.held, held...)
	return true
}

// encode puts args in the connection's argument buffer and gives its length.
func (c *conn) encode(s *stmt, args []driver.NamedValue) (int, error) {
	var err error
	if c.args, err = wire.AppendArgs(c.args[:0], args, s.index); err != nil {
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
		return nil, wire.ErrMultiple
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
		return wire.Result{ID: id, Changes: int64(c.b.Call("changes", c.db).Int())}, nil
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
	var rc int
	if c.db != 0 {
		rc = c.b.Call("close", c.db).Int()
	}
	for _, path := range c.held {
		c.pool.release(path)
	}
	c.held = nil
	if rc != 0 {
		return wire.NewError(rc, "cannot close")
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
		s.isTime[i] = wire.IsTimeType(cols.Index(2*i + 1).String())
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
	return s.ExecContext(context.Background(), wire.Named(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), wire.Named(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.ptr == 0 {
		return wire.Result{}, nil
	}
	n, err := s.c.encode(s, args)
	if err != nil {
		return nil, err
	}
	rc := s.c.b.Call("run", s.ptr, s.c.argsJS, n).Int()
	if rc == sqliteCantOpen && s.c.prepareMissed() {
		rc = s.c.b.Call("run", s.ptr, s.c.argsJS, n).Int()
	}
	if rc != 0 {
		return nil, s.c.lastError(rc)
	}
	js.CopyBytesToGo(s.c.meta[:], s.c.b.Get("meta"))
	return wire.Result{
		ID:      int64(binary.LittleEndian.Uint64(s.c.meta[:8])),
		Changes: int64(binary.LittleEndian.Uint64(s.c.meta[8:])),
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
	// The first batch is read now: a failure fails the query rather than its
	// first Next, and SQLite prepares the statement again then when the
	// schema changed, so Columns gives its columns of now.
	r := &rows{s: s}
	if err := r.fetch(); err != nil {
		s.c.b.Call("reset", s.ptr)
		return nil, err
	}
	if r.n == 0 && r.err != nil {
		s.c.b.Call("reset", s.ptr)
		return nil, r.err
	}
	s.columns()
	return r, nil
}

// The rows of a query come from the engine in batches: the first of
// firstBatch rows, as a QueryRow reads one, and each after of twice as many
// as the one before, up to wire.BatchRows.
const firstBatch = 16

// rows reads the rows of a statement. A statement of its own, one that
// conn.QueryContext prepared, is finalized with them.
type rows struct {
	s         *stmt
	closeStmt bool
	buf       []byte // the batch read last, in stepBatch's layout
	batch     []byte // the rows of buf not given yet
	n         int    // how many
	size      int    // how many rows the next batch asks for
	done      bool   // the statement gave its last row
	err       error  // the failure after the rows of batch
}

var _ driver.Rows = (*rows)(nil)

func (r *rows) Columns() []string { return r.s.cols }

func (r *rows) Close() error {
	r.n, r.batch = 0, nil
	if r.closeStmt {
		return r.s.Close()
	}
	if r.s.ptr != 0 {
		r.s.c.b.Call("reset", r.s.ptr)
	}
	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	row, err := r.nextRaw()
	if err != nil {
		return err
	}
	return wire.DecodeRow(row, dest, r.s.isTime)
}

// nextRaw gives the next row in the layout of internal/wire/codec.go, as
// Serve sends it. The bytes are the rows' until the next call.
func (r *rows) nextRaw() ([]byte, error) {
	if r.s.ptr == 0 {
		return nil, io.EOF
	}
	for r.n == 0 {
		if r.err != nil {
			return nil, r.err
		}
		if r.done {
			return nil, io.EOF
		}
		if err := r.fetch(); err != nil {
			return nil, err
		}
	}
	size := binary.LittleEndian.Uint32(r.batch)
	row := r.batch[4 : 4+size]
	r.batch = r.batch[4+size:]
	r.n--
	return row, nil
}

// fetch reads the next batch of rows into buf at once: the engine's buffer
// holds it only until another statement steps.
func (r *rows) fetch() error {
	if r.size == 0 {
		r.size = firstBatch
	}
	v := r.s.c.b.Call("stepBatch", r.s.ptr, r.size, wire.BatchBytes)
	r.size = min(2*r.size, wire.BatchRows)
	n := v.Get("length").Int()
	if cap(r.buf) < n {
		r.buf = make([]byte, n, 2*n)
	}
	r.buf = r.buf[:n]
	js.CopyBytesToGo(r.buf, v)
	r.n = int(binary.LittleEndian.Uint32(r.buf))
	r.batch = r.buf[9:]
	switch r.buf[4] {
	case 1:
		r.done = true
	case 2:
		r.done = true
		r.err = r.s.c.lastError(int(int32(binary.LittleEndian.Uint32(r.buf[5:]))))
	}
	return nil
}
