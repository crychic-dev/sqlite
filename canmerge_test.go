// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql/driver"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// release asks canMerge about the connection that gives the lock back
// without holding the mutex of the lock: canMerge asks SQLite about every
// statement of the connection, while every writer that comes waits for the
// mutex to join the queue. The batch runs as before.
func TestCanMergeOutsideMutex(t *testing.T) {
	cn, err := NewConnector("file:" + mPath(t) + "?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	var cs [3]*conn
	for i := range cs {
		dc, err := cn.Connect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cs[i] = dc.(*conn)
		t.Cleanup(func() { cs[i].Close() })
	}
	a, l := cs[0], cs[0].wl
	mustExec(t, a, `CREATE TABLE t(x)`)
	tx, err := a.BeginTx(context.Background(), driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, a, `INSERT INTO t VALUES (0)`)
	var wg sync.WaitGroup
	for i, c := range cs[1:] {
		wg.Go(func() {
			if _, err := c.ExecContext(context.Background(), `INSERT INTO t VALUES (?)`, []driver.NamedValue{{Ordinal: 1, Value: int64(i + 1)}}); err != nil {
				t.Error(err)
			}
		})
	}
	for end := time.Now().Add(10 * time.Second); ; {
		l.mu.Lock()
		n := len(l.queue)
		l.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("%d writes in the queue, want 2", n)
		}
		time.Sleep(time.Millisecond)
	}
	var checks, held atomic.Int32
	mergeCheck = func(c *conn) {
		if c != a {
			return
		}
		checks.Add(1)
		// The mutex is free, or another goroutine gives it back at once:
		// only the caller of canMerge would keep it until canMerge returns.
		got := make(chan struct{})
		go func() {
			c.wl.mu.Lock()
			c.wl.mu.Unlock()
			close(got)
		}()
		select {
		case <-got:
		case <-time.After(2 * time.Second):
			held.Add(1)
		}
	}
	t.Cleanup(func() { mergeCheck = nil })
	batches := l.stats.batches.Load()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if checks.Load() == 0 {
		t.Fatal("canMerge was not asked about the connection that gave the lock back")
	}
	if n := held.Load(); n > 0 {
		t.Fatalf("canMerge ran %d times with the mutex of the lock held", n)
	}
	if n := l.stats.batches.Load() - batches; n != 1 {
		t.Fatalf("%d batches ran, want the one of the connection that gave the lock back", n)
	}
}
