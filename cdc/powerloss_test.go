// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite/internal/powerloss"
	"github.com/liustack/sqlite/internal/vfs"
)

// plEvent is one entry of the log of the power loss test: a change of a
// file the VFS made, or a write whose call returned (done, the row it
// wrote, and how many writes the row had by then).
type plEvent struct {
	vfs.Change
	done   int64
	writes int
}

// A power loss at any moment, while goroutines write a table watched,
// leaves each row with exactly the changes of the writes it has: a write
// is there with its change, or neither is. Each write whose call returned
// by then is there. It plays power losses as TestPowerLoss of the root
// does (docs/internals/testing.md), on the driver's settings: WAL and synchronous
// FULL, with a checkpoint each 25 pages. POWERLOSS_POINTS sets the number
// of moments, 60 if not set.
func TestPowerLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("plays many power losses")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "w.db")
	dsn := path + "?_pragma=wal_autocheckpoint(25)"
	func() {
		db := openPath(t, dsn)
		mustExec(t, db, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)`)
		watch(t, db, "orders", Columns("status"))
		db.Close()
	}()
	start, err := powerloss.Start(dir)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var log []plEvent
	add := func(e plEvent) {
		mu.Lock()
		log = append(log, e)
		mu.Unlock()
	}
	prefix := dir + string(filepath.Separator)
	vfs.SetTrace(func(c vfs.Change) {
		if strings.HasPrefix(c.Path, prefix) {
			add(plEvent{Change: c})
		}
	})
	t.Cleanup(func() { vfs.SetTrace(nil) })

	db := openPath(t, dsn)
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 30 {
				id := int64(g*1000 + i)
				if _, err := db.Exec(`INSERT INTO orders (id, status) VALUES (?, 'new')`, id); err != nil {
					t.Error(err)
					return
				}
				add(plEvent{done: id, writes: 1})
				// In a transaction with a write to another row.
				err := func() error {
					tx, err := db.Begin()
					if err != nil {
						return err
					}
					defer tx.Rollback()
					if _, err := tx.Exec(`UPDATE orders SET status = 'paid' WHERE id = ?`, id); err != nil {
						return err
					}
					if _, err := tx.Exec(`INSERT INTO orders (id, status) VALUES (?, 'new')`, id+500); err != nil {
						return err
					}
					return tx.Commit()
				}()
				if err != nil {
					t.Error(err)
					return
				}
				add(plEvent{done: id, writes: 2})
				add(plEvent{done: id + 500, writes: 1})
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	db.Close()
	vfs.SetTrace(nil)

	points := 60
	if n, err := strconv.Atoi(os.Getenv("POWERLOSS_POINTS")); err == nil && n > 0 {
		points = n
	}
	seed := rand.Uint64()
	rng := rand.New(rand.NewPCG(seed, 3))
	at := map[int]bool{len(log): true}
	for range points {
		at[1+rng.IntN(len(log))] = true
	}
	tmp := t.TempDir()
	played := 0
	done := map[int64]int{}
	for k := 1; k <= len(log); k++ {
		if e := log[k-1]; e.done != 0 || e.writes != 0 {
			done[e.done] = e.writes
		} else if err := start.Apply(k-1, e.Change); err != nil {
			t.Fatal(err)
		}
		if !at[k] {
			continue
		}
		for kind := range powerloss.Kinds {
			played++
			sub := filepath.Join(tmp, strconv.Itoa(played))
			if err := os.Mkdir(sub, 0o700); err != nil {
				t.Fatal(err)
			}
			for name, b := range start.Crash(kind, true, rng) {
				if err := os.WriteFile(filepath.Join(sub, name), b, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := plCheck(filepath.Join(sub, "w.db"), done); err != nil {
				t.Fatalf("power loss after entry %d of %d, %s (seed %d): %v", k-1, len(log), powerloss.KindNames[kind], seed, err)
			}
			os.RemoveAll(sub)
		}
	}
	t.Logf("%d entries, %d power losses played", len(log), played)
}

// plCheck opens the database a power loss left at path and says what is
// wrong with it: it must pass integrity_check, each row must have the
// changes of the writes it has, no change may be there whose write is not,
// and each write in done (its row, and how many writes it had by then) must
// be there.
func plCheck(path string, done map[int64]int) error {
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		return err
	}
	defer db.Close()
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		return fmt.Errorf("integrity_check: %q, %v", ok, err)
	}
	// The writes each row has: 1 for 'new', 2 for 'paid'.
	have := map[int64]int{}
	rows, err := db.Query(`SELECT id, CASE status WHEN 'paid' THEN 2 ELSE 1 END FROM orders`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id int64
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		have[id] = n
	}
	rows.Close()
	changes := map[int64]int{}
	rows, err = db.Query(`SELECT CAST(coalesce(CAST(body AS TEXT) ->> '$.new.id', CAST(body AS TEXT) ->> '$.old.id') AS INTEGER) FROM _liustack_queue WHERE queue = 'cdc:orders'`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		changes[id]++
	}
	rows.Close()
	for id, n := range have {
		if changes[id] != n {
			return fmt.Errorf("row %d has %d writes and %d changes", id, n, changes[id])
		}
	}
	for id, n := range changes {
		if have[id] != n {
			return fmt.Errorf("%d changes of row %d, which has %d writes", n, id, have[id])
		}
	}
	for id, n := range done {
		if have[id] < n {
			return fmt.Errorf("row %d had %d writes when its call returned, and has %d", id, n, have[id])
		}
	}
	return nil
}
