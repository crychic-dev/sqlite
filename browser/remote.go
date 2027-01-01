// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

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
)

// ErrWorkerGone is what a Remote's calls return once its port has closed.
var ErrWorkerGone = errors.New("sqlite: the worker that serves the databases is gone")

// A Remote opens the databases of a pool that Serve serves in a worker, for
// a program in a thread without the origin private file system's sync access
// handles, such as a page. Each statement is a message to the worker and its
// answer; a query's rows come back in batches.
type Remote struct {
	port Port

	mu      sync.Mutex
	next    uint32
	waiting map[uint32]chan []byte
	gone    bool
}

// Dial makes the Remote of the worker at the other end of port, which has
// called Serve on it. The Remote reads port's messages from then on.
func Dial(port Port) *Remote {
	r := &Remote{port: port, waiting: map[uint32]chan []byte{}}
	go r.read()
	return r
}

func (r *Remote) read() {
	for msg := range r.port.Messages() {
		if len(msg) < 5 {
			continue
		}
		id := binary.LittleEndian.Uint32(msg)
		r.mu.Lock()
		ch := r.waiting[id]
		delete(r.waiting, id)
		r.mu.Unlock()
		if ch != nil {
			ch <- msg[4:]
		}
	}
	r.mu.Lock()
	r.gone = true
	for id, ch := range r.waiting {
		close(ch)
		delete(r.waiting, id)
	}
	r.mu.Unlock()
}

// request starts a message of op.
func request(op byte) []byte { return append(make([]byte, 4, 64), op) }

// call posts req and waits for its answer, whose fields it gives. Once
// posted, a request is not abandoned for ctx: the worker runs it, and the
// caller must know how it ended.
func (r *Remote) call(ctx context.Context, req []byte) (*reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ch := make(chan []byte, 1)
	r.mu.Lock()
	if r.gone {
		r.mu.Unlock()
		return nil, ErrWorkerGone
	}
	r.next++
	id := r.next
	r.waiting[id] = ch
	r.mu.Unlock()
	binary.LittleEndian.PutUint32(req, id)
	if err := r.port.Post(req); err != nil {
		r.mu.Lock()
		delete(r.waiting, id)
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: %w", ErrWorkerGone, err)
	}
	ans, ok := <-ch
	if !ok {
		return nil, ErrWorkerGone
	}
	rd := &reader{b: ans[1:]}
	switch ans[0] {
	case statusOK:
		return rd, nil
	case statusSQLite:
		code := int(int32(rd.u32()))
		return nil, &Error{code: code, msg: rd.str()}
	case statusMultiple:
		return nil, errMultiple
	case statusNotExist:
		return nil, fmt.Errorf("sqlite: %s: %w", rd.str(), fs.ErrNotExist)
	default:
		return nil, errors.New(rd.str())
	}
}

// Open opens the database of dsn in the served pool, as Pool.Open does in
// the worker.
func (r *Remote) Open(dsn string) (*sql.DB, error) { return r.open(dsn, nil) }

// OpenEncrypted opens the SQLCipher database of dsn in the served pool with a
// raw 32-byte key, as Pool.OpenEncrypted does. The caller may clear key after
// return; the Remote clears its own copy on Close.
func (r *Remote) OpenEncrypted(dsn string, key []byte) (*sql.DB, error) {
	if len(key) != 32 {
		return nil, errors.New("sqlite: expected a 32-byte database key")
	}
	k := new([32]byte)
	copy(k[:], key)
	return r.open(dsn, k)
}

func (r *Remote) open(dsn string, key *[32]byte) (*sql.DB, error) {
	db := sql.OpenDB(&remoteConnector{r: r, dsn: dsn, key: key})
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(0)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Files lists the names of the files in the served pool.
func (r *Remote) Files(ctx context.Context) ([]string, error) {
	rd, err := r.call(ctx, request(opFiles))
	if err != nil {
		return nil, err
	}
	names := make([]string, rd.u32())
	for i := range names {
		names[i] = rd.str()
	}
	return names, rd.err
}

// Remove deletes the file name of the served pool, as Pool.Remove does.
func (r *Remote) Remove(ctx context.Context, name string) error {
	_, err := r.call(ctx, appendString(request(opRemove), name))
	return err
}

// Reserve makes room in the served pool for at least n files.
func (r *Remote) Reserve(ctx context.Context, n int) error {
	_, err := r.call(ctx, binary.LittleEndian.AppendUint32(request(opReserve), uint32(n)))
	return err
}

type remoteConnector struct {
	r   *Remote
	dsn string
	key *[32]byte
}

var (
	_ driver.Connector = (*remoteConnector)(nil)
	_ io.Closer        = (*remoteConnector)(nil)
)

func (c *remoteConnector) Driver() driver.Driver { return drv{} }

// Close clears the key once the database closes.
func (c *remoteConnector) Close() error {
	if c.key != nil {
		clear(c.key[:])
	}
	return nil
}

func (c *remoteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	req := appendString(request(opOpen), c.dsn)
	if c.key != nil {
		req = append(append(req, 32), c.key[:]...)
	} else {
		req = append(req, 0)
	}
	rd, err := c.r.call(ctx, req)
	clear(req)
	if err != nil {
		return nil, err
	}
	return &remoteConn{r: c.r, id: rd.u32()}, rd.err
}

// drv is the driver of the connectors. database/sql asks for one; a DSN alone
// names no pool, so it opens nothing.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("sqlite: open a database with Pool.Open or Remote.Open")
}

type remoteConn struct {
	r      *Remote
	id     uint32
	closed bool
}

var (
	_ driver.Conn               = (*remoteConn)(nil)
	_ driver.ConnPrepareContext = (*remoteConn)(nil)
	_ driver.ConnBeginTx        = (*remoteConn)(nil)
	_ driver.ExecerContext      = (*remoteConn)(nil)
	_ driver.QueryerContext     = (*remoteConn)(nil)
	_ driver.Validator          = (*remoteConn)(nil)
	_ driver.SessionResetter    = (*remoteConn)(nil)
)

func (c *remoteConn) req(op byte) []byte { return binary.LittleEndian.AppendUint32(request(op), c.id) }

func (c *remoteConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *remoteConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	rd, err := c.r.call(ctx, appendString(c.req(opPrepare), query))
	if err != nil {
		return nil, err
	}
	s := &remoteStmt{c: c, id: rd.u32(), params: int(rd.u32())}
	return s, rd.err
}

func (c *remoteConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	req, err := appendNamedArgs(appendString(c.req(opExec), query), args)
	if err != nil {
		return nil, err
	}
	return c.r.result(ctx, req)
}

func (c *remoteConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	req, err := appendNamedArgs(appendString(c.req(opQuery), query), args)
	if err != nil {
		return nil, err
	}
	return c.r.rows(ctx, req)
}

func (c *remoteConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *remoteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault, sql.LevelSerializable:
	default:
		return nil, fmt.Errorf("sqlite: isolation level %v is not serializable", sql.IsolationLevel(opts.Isolation))
	}
	var ro byte
	if opts.ReadOnly {
		ro = 1
	}
	if _, err := c.r.call(ctx, append(c.req(opBegin), ro)); err != nil {
		return nil, err
	}
	return remoteTx{c}, nil
}

func (c *remoteConn) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	_, err := c.r.call(context.Background(), c.req(opClose))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (c *remoteConn) IsValid() bool { return !c.closed }

func (c *remoteConn) ResetSession(context.Context) error {
	c.r.mu.Lock()
	gone := c.r.gone
	c.r.mu.Unlock()
	if c.closed || gone {
		return driver.ErrBadConn
	}
	return nil
}

type remoteTx struct{ c *remoteConn }

func (t remoteTx) Commit() error   { return t.end("COMMIT") }
func (t remoteTx) Rollback() error { return t.end("ROLLBACK") }

func (t remoteTx) end(sql string) error {
	_, err := t.c.ExecContext(context.Background(), sql, nil)
	return err
}

type result struct{ id, changes int64 }

func (r result) LastInsertId() (int64, error) { return r.id, nil }
func (r result) RowsAffected() (int64, error) { return r.changes, nil }

// result reads the answer of an exec.
func (r *Remote) result(ctx context.Context, req []byte) (driver.Result, error) {
	rd, err := r.call(ctx, req)
	if err != nil {
		return nil, err
	}
	res := result{id: int64(rd.u64()), changes: int64(rd.u64())}
	return res, rd.err
}

// rows reads the answer of a query: its columns, then a batch of rows.
func (r *Remote) rows(ctx context.Context, req []byte) (driver.Rows, error) {
	rd, err := r.call(ctx, req)
	if err != nil {
		return nil, err
	}
	rows := &remoteRows{r: r}
	rows.cols = make([]string, rd.u32())
	rows.isTime = make([]bool, len(rows.cols))
	for i := range rows.cols {
		rows.cols[i] = rd.str()
		rows.isTime[i] = rd.u8() == 1
	}
	rows.batch(rd)
	return rows, rd.err
}

type remoteStmt struct {
	c      *remoteConn
	id     uint32
	params int
}

var (
	_ driver.Stmt             = (*remoteStmt)(nil)
	_ driver.StmtExecContext  = (*remoteStmt)(nil)
	_ driver.StmtQueryContext = (*remoteStmt)(nil)
)

func (s *remoteStmt) req(op byte) []byte { return binary.LittleEndian.AppendUint32(request(op), s.id) }

func (s *remoteStmt) Close() error {
	_, err := s.c.r.call(context.Background(), s.req(opStmtClose))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (s *remoteStmt) NumInput() int { return s.params }

func (s *remoteStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), named(args))
}

func (s *remoteStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), named(args))
}

func (s *remoteStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	req, err := appendNamedArgs(s.req(opStmtExec), args)
	if err != nil {
		return nil, err
	}
	return s.c.r.result(ctx, req)
}

func (s *remoteStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	req, err := appendNamedArgs(s.req(opStmtQuery), args)
	if err != nil {
		return nil, err
	}
	return s.c.r.rows(ctx, req)
}

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

// remoteRows reads the rows of a query, a batch at a time. cursor names the
// worker's rows while more are to come; the worker lets go of them itself
// once it sends the last.
type remoteRows struct {
	r      *Remote
	cols   []string
	isTime []bool
	rows   [][]byte
	cursor uint32
	more   bool
	err    error
}

var _ driver.Rows = (*remoteRows)(nil)

// batch reads the rows of an answer: their count and each row, then whether
// more follow and the cursor that names them if so.
func (r *remoteRows) batch(rd *reader) {
	n := int(rd.u32())
	r.rows = r.rows[:0]
	for range n {
		r.rows = append(r.rows, rd.bytes())
	}
	r.more = rd.u8() == 1
	if r.more {
		r.cursor = rd.u32()
	}
	if rd.err != nil {
		r.err, r.more = rd.err, false
	}
}

func (r *remoteRows) Columns() []string { return r.cols }

func (r *remoteRows) Close() error {
	if !r.more {
		return nil
	}
	r.more = false
	_, err := r.r.call(context.Background(), binary.LittleEndian.AppendUint32(request(opCursorClose), r.cursor))
	if errors.Is(err, ErrWorkerGone) {
		return nil
	}
	return err
}

func (r *remoteRows) Next(dest []driver.Value) error {
	for len(r.rows) == 0 {
		if r.err != nil {
			return r.err
		}
		if !r.more {
			return io.EOF
		}
		rd, err := r.r.call(context.Background(), binary.LittleEndian.AppendUint32(request(opNext), r.cursor))
		if err != nil {
			r.more = false
			return err
		}
		r.batch(rd)
	}
	row := r.rows[0]
	r.rows = r.rows[1:]
	return decodeRow(row, dest, r.isTime)
}
