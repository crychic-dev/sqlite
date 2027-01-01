// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package remote opens, from a page, the databases that package browser
// serves in a worker (browser.Serve). A page has no sync access handles to
// the origin private file system, and this package has none of the engine:
// it only sends each statement to the worker and reads its answer, a query's
// rows a batch at a time. It builds for every target, and links nothing of
// SQLite.
package remote

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"

	"github.com/liustack/sqlite/browser/internal/wire"
)

// A Port carries messages between the page and the worker, in order, as
// nsgo's web.Port does.
type Port = wire.Port

// An Error is a failure SQLite reported, the same type as browser.Error.
type Error = wire.Error

// ErrWorkerGone is what a Pool's calls return once its port has closed.
var ErrWorkerGone = errors.New("sqlite: the worker that serves the databases is gone")

// A Pool is the pool that browser.Serve serves at the other end of a port.
type Pool struct {
	port Port

	mu      sync.Mutex
	next    uint32
	waiting map[uint32]chan []byte
	gone    bool
}

// Dial makes the Pool of the worker at the other end of port, which has
// called browser.Serve on it. The Pool reads port's messages from then on.
func Dial(port Port) *Pool {
	p := &Pool{port: port, waiting: map[uint32]chan []byte{}}
	go p.read()
	return p
}

func (p *Pool) read() {
	for msg := range p.port.Messages() {
		if len(msg) < 5 {
			continue
		}
		id := binary.LittleEndian.Uint32(msg)
		p.mu.Lock()
		ch := p.waiting[id]
		delete(p.waiting, id)
		p.mu.Unlock()
		if ch != nil {
			ch <- msg[4:]
		}
	}
	p.mu.Lock()
	p.gone = true
	for id, ch := range p.waiting {
		close(ch)
		delete(p.waiting, id)
	}
	p.mu.Unlock()
}

// request starts a message of op.
func request(op byte) []byte { return append(make([]byte, 4, 64), op) }

// call posts req and waits for its answer, whose fields it gives. Once
// posted, a request is not abandoned for ctx: the worker runs it, and the
// caller must know how it ended.
func (p *Pool) call(ctx context.Context, req []byte) (*wire.Reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ch := make(chan []byte, 1)
	p.mu.Lock()
	if p.gone {
		p.mu.Unlock()
		return nil, ErrWorkerGone
	}
	p.next++
	id := p.next
	p.waiting[id] = ch
	p.mu.Unlock()
	binary.LittleEndian.PutUint32(req, id)
	if err := p.port.Post(req); err != nil {
		p.mu.Lock()
		delete(p.waiting, id)
		p.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", ErrWorkerGone, err)
	}
	ans, ok := <-ch
	if !ok {
		return nil, ErrWorkerGone
	}
	rd := wire.NewReader(ans[1:])
	switch ans[0] {
	case wire.StatusOK:
		return rd, nil
	case wire.StatusSQLite:
		return nil, rd.Error()
	case wire.StatusMultiple:
		return nil, wire.ErrMultiple
	case wire.StatusNotExist:
		return nil, fmt.Errorf("sqlite: %s: %w", rd.String(), fs.ErrNotExist)
	default:
		return nil, errors.New(rd.String())
	}
}

// Open opens the database of dsn in the pool, as browser.Pool.Open does in
// the worker.
func (p *Pool) Open(dsn string) (*sql.DB, error) { return p.open(dsn, nil) }

// OpenEncrypted opens the SQLCipher database of dsn in the pool with a raw
// 32-byte key, as browser.Pool.OpenEncrypted does. The caller may clear key
// after return; the Pool clears its own copy on Close.
func (p *Pool) OpenEncrypted(dsn string, key []byte) (*sql.DB, error) {
	if len(key) != 32 {
		return nil, errors.New("sqlite: expected a 32-byte database key")
	}
	k := new([32]byte)
	copy(k[:], key)
	return p.open(dsn, k)
}

func (p *Pool) open(dsn string, key *[32]byte) (*sql.DB, error) {
	db := sql.OpenDB(&connector{p: p, dsn: dsn, key: key})
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(0)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Files lists the names of the files in the pool.
func (p *Pool) Files(ctx context.Context) ([]string, error) {
	rd, err := p.call(ctx, request(wire.OpFiles))
	if err != nil {
		return nil, err
	}
	names := make([]string, rd.U32())
	for i := range names {
		names[i] = rd.String()
	}
	return names, rd.Err()
}

// Remove deletes the file name of the pool, as browser.Pool.Remove does.
func (p *Pool) Remove(ctx context.Context, name string) error {
	_, err := p.call(ctx, wire.AppendString(request(wire.OpRemove), name))
	return err
}

// Reserve makes room in the pool for at least n files.
func (p *Pool) Reserve(ctx context.Context, n int) error {
	_, err := p.call(ctx, binary.LittleEndian.AppendUint32(request(wire.OpReserve), uint32(n)))
	return err
}

type connector struct {
	p   *Pool
	dsn string
	key *[32]byte
}

var (
	_ driver.Connector = (*connector)(nil)
	_ io.Closer        = (*connector)(nil)
)

func (c *connector) Driver() driver.Driver { return drv{} }

// Close clears the key once the database closes.
func (c *connector) Close() error {
	if c.key != nil {
		clear(c.key[:])
	}
	return nil
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	req := wire.AppendString(request(wire.OpOpen), c.dsn)
	if c.key != nil {
		req = append(append(req, 32), c.key[:]...)
	} else {
		req = append(req, 0)
	}
	rd, err := c.p.call(ctx, req)
	clear(req)
	if err != nil {
		return nil, err
	}
	return &conn{p: c.p, id: rd.U32()}, rd.Err()
}

// drv is the driver of the connectors. database/sql asks for one; a DSN alone
// names no pool, so it opens nothing.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("sqlite: open a database with Pool.Open")
}

type conn struct {
	p      *Pool
	id     uint32
	closed bool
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

func (c *conn) req(op byte) []byte { return binary.LittleEndian.AppendUint32(request(op), c.id) }

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	rd, err := c.p.call(ctx, wire.AppendString(c.req(wire.OpPrepare), query))
	if err != nil {
		return nil, err
	}
	s := &stmt{c: c, id: rd.U32(), params: int(rd.U32())}
	return s, rd.Err()
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	req, err := wire.AppendNamedArgs(wire.AppendString(c.req(wire.OpExec), query), args)
	if err != nil {
		return nil, err
	}
	return c.p.result(ctx, req)
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	req, err := wire.AppendNamedArgs(wire.AppendString(c.req(wire.OpQuery), query), args)
	if err != nil {
		return nil, err
	}
	return c.p.rows(ctx, req)
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault, sql.LevelSerializable:
	default:
		return nil, fmt.Errorf("sqlite: isolation level %v is not serializable", sql.IsolationLevel(opts.Isolation))
	}
	var ro byte
	if opts.ReadOnly {
		ro = 1
	}
	if _, err := c.p.call(ctx, append(c.req(wire.OpBegin), ro)); err != nil {
		return nil, err
	}
	return tx{c}, nil
}

func (c *conn) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	_, err := c.p.call(context.Background(), c.req(wire.OpClose))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (c *conn) IsValid() bool { return !c.closed }

func (c *conn) ResetSession(context.Context) error {
	c.p.mu.Lock()
	gone := c.p.gone
	c.p.mu.Unlock()
	if c.closed || gone {
		return driver.ErrBadConn
	}
	return nil
}

type tx struct{ c *conn }

func (t tx) Commit() error   { return t.end("COMMIT") }
func (t tx) Rollback() error { return t.end("ROLLBACK") }

func (t tx) end(sql string) error {
	_, err := t.c.ExecContext(context.Background(), sql, nil)
	return err
}

// result reads the answer of an exec.
func (p *Pool) result(ctx context.Context, req []byte) (driver.Result, error) {
	rd, err := p.call(ctx, req)
	if err != nil {
		return nil, err
	}
	res := wire.Result{ID: int64(rd.U64()), Changes: int64(rd.U64())}
	return res, rd.Err()
}

// rows reads the answer of a query: its columns, then a batch of rows.
func (p *Pool) rows(ctx context.Context, req []byte) (driver.Rows, error) {
	rd, err := p.call(ctx, req)
	if err != nil {
		return nil, err
	}
	r := &rows{p: p}
	r.cols = make([]string, rd.U32())
	r.isTime = make([]bool, len(r.cols))
	for i := range r.cols {
		r.cols[i] = rd.String()
		r.isTime[i] = rd.U8() == 1
	}
	r.batch(rd)
	return r, rd.Err()
}

type stmt struct {
	c      *conn
	id     uint32
	params int
}

var (
	_ driver.Stmt             = (*stmt)(nil)
	_ driver.StmtExecContext  = (*stmt)(nil)
	_ driver.StmtQueryContext = (*stmt)(nil)
)

func (s *stmt) req(op byte) []byte { return binary.LittleEndian.AppendUint32(request(op), s.id) }

func (s *stmt) Close() error {
	_, err := s.c.p.call(context.Background(), s.req(wire.OpStmtClose))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (s *stmt) NumInput() int { return s.params }

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), wire.Named(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), wire.Named(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	req, err := wire.AppendNamedArgs(s.req(wire.OpStmtExec), args)
	if err != nil {
		return nil, err
	}
	return s.c.p.result(ctx, req)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	req, err := wire.AppendNamedArgs(s.req(wire.OpStmtQuery), args)
	if err != nil {
		return nil, err
	}
	return s.c.p.rows(ctx, req)
}

// rows reads the rows of a query, a batch at a time. cursor names the
// worker's rows while more are to come; the worker lets go of them itself
// once it sends the last.
type rows struct {
	p      *Pool
	cols   []string
	isTime []bool
	rows   [][]byte
	cursor uint32
	more   bool
	err    error
}

var _ driver.Rows = (*rows)(nil)

// batch reads the rows of an answer: their count and each row, then whether
// more follow and the cursor that names them if so.
func (r *rows) batch(rd *wire.Reader) {
	n := int(rd.U32())
	r.rows = r.rows[:0]
	for range n {
		r.rows = append(r.rows, rd.Bytes())
	}
	r.more = rd.U8() == 1
	if r.more {
		r.cursor = rd.U32()
	}
	if err := rd.Err(); err != nil {
		r.err, r.more = err, false
	}
}

func (r *rows) Columns() []string { return r.cols }

func (r *rows) Close() error {
	if !r.more {
		return nil
	}
	r.more = false
	_, err := r.p.call(context.Background(), binary.LittleEndian.AppendUint32(request(wire.OpCursorClose), r.cursor))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (r *rows) Next(dest []driver.Value) error {
	for len(r.rows) == 0 {
		if r.err != nil {
			return r.err
		}
		if !r.more {
			return io.EOF
		}
		rd, err := r.p.call(context.Background(), binary.LittleEndian.AppendUint32(request(wire.OpNext), r.cursor))
		if err != nil {
			r.more = false
			return err
		}
		r.batch(rd)
	}
	row := r.rows[0]
	r.rows = r.rows[1:]
	return wire.DecodeRow(row, dest, r.isTime)
}
