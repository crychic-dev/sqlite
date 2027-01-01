// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build js && wasm

package browser

import (
	"container/list"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"io/fs"

	"github.com/liustack/sqlite/browser/internal/wire"
)

// cachedStatements is how many prepared statements Serve keeps for the SQL
// of each connection's calls, the least used going first.
const cachedStatements = 256

// Serve answers the requests of the remote.Pool at the other end of port
// with the databases of p, one at a time, until port closes or ctx ends. It runs in
// the worker that installed p.
func Serve(ctx context.Context, p *Pool, port Port) error {
	s := &server{
		pool:    p,
		port:    port,
		conns:   map[uint32]*serveConn{},
		stmts:   map[uint32]*stmt{},
		cursors: map[uint32]*cursor{},
	}
	defer s.closeAll()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-port.Messages():
			if !ok {
				return nil
			}
			if len(msg) < 5 {
				continue
			}
			ans := s.handle(ctx, msg[4], wire.NewReader(msg[5:]), msg[:4])
			clear(msg)
			if err := port.Post(ans); err != nil {
				return err
			}
		}
	}
}

type server struct {
	pool    *Pool
	port    Port
	next    uint32
	conns   map[uint32]*serveConn
	stmts   map[uint32]*stmt // the ones the page prepared
	cursors map[uint32]*cursor
}

// serveConn is a connection with the statements it keeps for the SQL of its
// calls.
type serveConn struct {
	c     *conn
	lru   *list.List // of *cachedSQL, the most used first
	bySQL map[string]*list.Element
	n     int // statements in the cache
}

type cachedSQL struct {
	sql  string
	free []*stmt
}

// cursor is a query whose rows the page has not read to the end.
type cursor struct {
	sc   *serveConn
	sql  string // the SQL of a statement of the cache, "" for the page's own
	rows *rows
}

func (s *server) id() uint32 {
	s.next++
	return s.next
}

// handle runs a request and gives its answer.
func (s *server) handle(ctx context.Context, op byte, rd *wire.Reader, id []byte) []byte {
	ans := append(append(make([]byte, 0, 256), id...), wire.StatusOK)
	ans, err := s.run(ctx, op, rd, ans)
	if err == nil && rd.Err() != nil {
		err = rd.Err()
	}
	if err == nil {
		return ans
	}
	ans = append(append(make([]byte, 0, 64), id...), 0)
	var se *Error
	switch {
	case errors.As(err, &se):
		ans[4] = wire.StatusSQLite
		ans = wire.AppendError(ans, se)
	case errors.Is(err, wire.ErrMultiple):
		ans[4] = wire.StatusMultiple
	case errors.Is(err, fs.ErrNotExist):
		ans[4] = wire.StatusNotExist
		ans = wire.AppendString(ans, err.Error())
	default:
		ans[4] = wire.StatusError
		ans = wire.AppendString(ans, err.Error())
	}
	return ans
}

func (s *server) run(ctx context.Context, op byte, rd *wire.Reader, ans []byte) ([]byte, error) {
	switch op {
	case wire.OpOpen:
		return s.open(ctx, rd, ans)
	case wire.OpFiles:
		names := s.pool.Files()
		ans = binary.LittleEndian.AppendUint32(ans, uint32(len(names)))
		for _, n := range names {
			ans = wire.AppendString(ans, n)
		}
		return ans, nil
	case wire.OpRemove:
		return ans, s.pool.Remove(rd.String())
	case wire.OpReserve:
		return ans, s.pool.Reserve(ctx, int(rd.U32()))
	case wire.OpPrepare, wire.OpClose, wire.OpExec, wire.OpQuery, wire.OpBegin:
		sc := s.conns[rd.U32()]
		if rd.Err() != nil {
			return ans, nil
		}
		if sc == nil {
			return nil, driver.ErrBadConn
		}
		return s.onConn(ctx, op, sc, rd, ans)
	case wire.OpStmtExec, wire.OpStmtQuery, wire.OpStmtClose:
		id := rd.U32()
		st := s.stmts[id]
		if rd.Err() != nil {
			return ans, nil
		}
		if st == nil {
			return nil, errors.New("sqlite: no such statement")
		}
		switch op {
		case wire.OpStmtExec:
			args := rd.NamedArgs()
			if rd.Err() != nil {
				return ans, nil
			}
			res, err := st.ExecContext(ctx, args)
			return appendResult(ans, res), err
		case wire.OpStmtQuery:
			args := rd.NamedArgs()
			if rd.Err() != nil {
				return ans, nil
			}
			r, err := st.query(ctx, args)
			if err != nil {
				return nil, err
			}
			return s.firstBatch(ans, &cursor{rows: r})
		default:
			delete(s.stmts, id)
			for _, c := range s.cursors {
				if c.rows.s == st {
					// The rows finalize it as they close.
					c.rows.closeStmt = true
					return ans, nil
				}
			}
			return ans, st.Close()
		}
	case wire.OpNext, wire.OpCursorClose:
		id := rd.U32()
		c := s.cursors[id]
		if rd.Err() != nil {
			return ans, nil
		}
		if c == nil {
			return nil, errors.New("sqlite: no such cursor")
		}
		if op == wire.OpCursorClose {
			delete(s.cursors, id)
			return ans, s.release(c)
		}
		return s.batch(ans, id, c)
	}
	return nil, errors.New("sqlite: the page asked for what this worker does not know")
}

func (s *server) open(ctx context.Context, rd *wire.Reader, ans []byte) ([]byte, error) {
	dsn := rd.String()
	var key *[32]byte
	if n := rd.U8(); n == 32 {
		key = new([32]byte)
		copy(key[:], rd.Take(32))
	} else if n != 0 {
		return nil, errors.New("sqlite: expected a 32-byte database key")
	}
	if rd.Err() != nil {
		return ans, nil
	}
	cr, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	cr.pool, cr.key = s.pool, key
	dc, err := cr.Connect(ctx)
	cr.Close()
	if err != nil {
		return nil, err
	}
	id := s.id()
	s.conns[id] = &serveConn{c: dc.(*conn), lru: list.New(), bySQL: map[string]*list.Element{}}
	return binary.LittleEndian.AppendUint32(ans, id), nil
}

func (s *server) onConn(ctx context.Context, op byte, sc *serveConn, rd *wire.Reader, ans []byte) ([]byte, error) {
	switch op {
	case wire.OpClose:
		delete(s.conns, s.findConn(sc))
		s.closeConn(sc)
		return ans, nil
	case wire.OpBegin:
		_, err := sc.c.BeginTx(ctx, driver.TxOptions{ReadOnly: rd.U8() == 1})
		return ans, err
	case wire.OpPrepare:
		ds, err := sc.c.PrepareContext(ctx, rd.String())
		if err != nil {
			return nil, err
		}
		st := ds.(*stmt)
		id := s.id()
		s.stmts[id] = st
		ans = binary.LittleEndian.AppendUint32(ans, id)
		return binary.LittleEndian.AppendUint32(ans, uint32(st.params)), nil
	}
	query := rd.String()
	args := rd.NamedArgs()
	if rd.Err() != nil {
		return ans, nil
	}
	if op == wire.OpExec && len(args) == 0 {
		// It may be more than one statement, which sqlite3_exec runs.
		res, err := sc.c.ExecContext(ctx, query, nil)
		return appendResult(ans, res), err
	}
	st, err := sc.take(ctx, query)
	if err != nil {
		return nil, err
	}
	if op == wire.OpExec {
		res, err := st.ExecContext(ctx, args)
		sc.give(query, st)
		return appendResult(ans, res), err
	}
	r, err := st.query(ctx, args)
	if err != nil {
		sc.give(query, st)
		return nil, err
	}
	return s.firstBatch(ans, &cursor{sc: sc, sql: query, rows: r})
}

func appendResult(ans []byte, res driver.Result) []byte {
	var id, n int64
	if res != nil {
		id, _ = res.LastInsertId()
		n, _ = res.RowsAffected()
	}
	ans = binary.LittleEndian.AppendUint64(ans, uint64(id))
	return binary.LittleEndian.AppendUint64(ans, uint64(n))
}

// firstBatch answers a query with its columns and its first rows.
func (s *server) firstBatch(ans []byte, c *cursor) ([]byte, error) {
	st := c.rows.s
	ans = binary.LittleEndian.AppendUint32(ans, uint32(len(st.cols)))
	for i, col := range st.cols {
		ans = wire.AppendString(ans, col)
		var t byte
		if st.isTime[i] {
			t = 1
		}
		ans = append(ans, t)
	}
	return s.batch(ans, 0, c)
}

// batch answers with the next rows of c: their count and the rows, then
// whether more follow and the cursor that names them if so. id is c's, 0 for
// one that has none yet. A cursor whose last row goes lets go of its rows.
func (s *server) batch(ans []byte, id uint32, c *cursor) ([]byte, error) {
	at := len(ans)
	ans = binary.LittleEndian.AppendUint32(ans, 0)
	n, size := 0, 0
	more := true
	for n < wire.BatchRows && size < wire.BatchBytes {
		row, err := c.rows.nextRaw()
		if err == io.EOF {
			more = false
			break
		}
		if err != nil {
			delete(s.cursors, id)
			s.release(c)
			return nil, err
		}
		ans = append(binary.LittleEndian.AppendUint32(ans, uint32(len(row))), row...)
		n++
		size += len(row)
	}
	binary.LittleEndian.PutUint32(ans[at:], uint32(n))
	if !more {
		if id != 0 {
			delete(s.cursors, id)
		}
		if err := s.release(c); err != nil {
			return nil, err
		}
		return append(ans, 0), nil
	}
	if id == 0 {
		id = s.id()
		s.cursors[id] = c
	}
	return binary.LittleEndian.AppendUint32(append(ans, 1), id), nil
}

// release closes the rows of c, giving a statement of the cache back to it.
func (s *server) release(c *cursor) error {
	err := c.rows.Close()
	if c.sc != nil {
		c.sc.give(c.sql, c.rows.s)
	}
	return err
}

func (s *server) findConn(sc *serveConn) uint32 {
	for id, c := range s.conns {
		if c == sc {
			return id
		}
	}
	return 0
}

// closeConn closes a connection and what the page made on it.
func (s *server) closeConn(sc *serveConn) {
	for id, c := range s.cursors {
		if c.rows.s.c == sc.c {
			delete(s.cursors, id)
			c.rows.Close()
		}
	}
	for id, st := range s.stmts {
		if st.c == sc.c {
			delete(s.stmts, id)
			st.Close()
		}
	}
	for e := sc.lru.Front(); e != nil; e = e.Next() {
		for _, st := range e.Value.(*cachedSQL).free {
			st.Close()
		}
	}
	sc.c.Close()
}

func (s *server) closeAll() {
	for id, sc := range s.conns {
		delete(s.conns, id)
		s.closeConn(sc)
	}
}

// take gives a statement of query from the cache, or prepares one.
func (sc *serveConn) take(ctx context.Context, query string) (*stmt, error) {
	if e := sc.bySQL[query]; e != nil {
		cs := e.Value.(*cachedSQL)
		if n := len(cs.free); n > 0 {
			st := cs.free[n-1]
			cs.free = cs.free[:n-1]
			sc.n--
			return st, nil
		}
	}
	ds, err := sc.c.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return ds.(*stmt), nil
}

// give puts a statement of query back in the cache, closing the least used
// ones past its size.
func (sc *serveConn) give(query string, st *stmt) {
	if st.ptr == 0 {
		return
	}
	e := sc.bySQL[query]
	if e == nil {
		e = sc.lru.PushFront(&cachedSQL{sql: query})
		sc.bySQL[query] = e
	} else {
		sc.lru.MoveToFront(e)
	}
	cs := e.Value.(*cachedSQL)
	cs.free = append(cs.free, st)
	sc.n++
	for sc.n > cachedStatements {
		last := sc.lru.Back()
		old := last.Value.(*cachedSQL)
		for _, st := range old.free {
			st.Close()
		}
		sc.n -= len(old.free)
		sc.lru.Remove(last)
		delete(sc.bySQL, old.sql)
	}
}
