// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/testrecord"
)

// A record keeps what happened in a test whose bound is a time, so that a
// call past its bound says what it waited for (testrecord).
type record = testrecord.Record

// A busyRecord tells a record of the waits in the busy handler of the
// connections of a pool (recordBusy).
type busyRecord struct {
	rec   *record
	conns []*connWaits
}

// connWaits is the run of waits a connection is in: those that follow each
// other within 2ms are one, for one statement.
type connWaits struct {
	who      string // the connection, for the record
	from, to time.Time
	n        int
	other    bool // its waits polled: another process held SQLite's lock
}

// recordBusy has the next n connections db gives tell rec of their waits in
// the busy handler, with what kept them out: another process, or a
// connection of this one. The writers of a test get them: the pool keeps
// them idle until then.
func recordBusy(t *testing.T, db *sql.DB, n int, rec *record) *busyRecord {
	t.Helper()
	b := &busyRecord{rec: rec}
	conns := make([]*sql.Conn, n)
	for i := range conns {
		sc, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = sc
		w := &connWaits{who: "a connection of this process"}
		b.conns = append(b.conns, w)
		sc.Raw(func(dc any) error {
			c := dc.(*conn)
			c.c.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, reserve func() bool) (bool, bool) {
				start := time.Now()
				again, polled := c.busyWait(sleep, late, interrupted, reserve)
				w.note(rec, start, time.Now(), polled)
				return again, polled
			}, c.noteLock)
			return nil
		})
	}
	for _, sc := range conns {
		sc.Close()
	}
	return b
}

// note adds a wait from from to to, which polled or not, to the run of w,
// or starts a new run, and tells rec of the run that ended.
func (w *connWaits) note(rec *record, from, to time.Time, polled bool) {
	if w.n > 0 && polled == w.other && from.Sub(w.to) < 2*time.Millisecond {
		w.to, w.n = to, w.n+1
		return
	}
	w.flush(rec)
	w.from, w.to, w.n, w.other = from, to, 1, polled
}

func (w *connWaits) flush(rec *record) {
	if w.n == 0 {
		return
	}
	if w.other {
		rec.Add(w.from, w.to, "%s holding its write lock was kept out by another process, %d waits", w.who, w.n)
	} else {
		rec.Add(w.from, w.to, "%s waited in the busy handler for one of its process, %d waits", w.who, w.n)
	}
	w.n = 0
}

// end tells the record of the runs still open, once the connections run
// no more statements.
func (b *busyRecord) end() {
	for _, w := range b.conns {
		w.flush(b.rec)
	}
}
