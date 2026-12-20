// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/powerloss"
	"github.com/liustack/sqlite/internal/vfs"
)

// plEvent is one entry of the log of a power loss test: a change of a file
// the VFS made, or a message whose Publish returned (published), or that a
// handler got (got).
type plEvent struct {
	vfs.Change
	published, got string
}

// A power loss at any moment, while goroutines publish and a Consume
// handles messages, leaves a database that opens whole, with each message
// whose Publish or whose transaction returned by then: in the table, or
// handed to a handler before. This is what powerloss_test.go at the root
// does for the driver (see docs/internals/testing.md), on the writes of the queue,
// with the driver's settings: WAL and synchronous FULL, here with a
// checkpoint each 25 pages. POWERLOSS_POINTS sets the number of moments,
// 60 if not set.
func TestPowerLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("plays many power losses")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "q.db")
	params := "_pragma=wal_autocheckpoint(25)"
	func() {
		db := openPath(t, path, params)
		newQueue(t, db, "jobs")
		if _, err := db.Exec(`CREATE TABLE orders (body TEXT PRIMARY KEY) STRICT`); err != nil {
			t.Fatal(err)
		}
		waitRounds()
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

	db := openPath(t, path, params)
	q := newQueue(t, db, "jobs")
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		add(plEvent{got: string(m.Body)})
		return nil
	}, Workers(2))
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 40 {
				body := fmt.Sprintf("%d-%d", g, i)
				if i%2 == 0 {
					if err := q.Publish(t.Context(), []byte(body)); err != nil {
						t.Error(err)
						return
					}
					add(plEvent{published: body})
					continue
				}
				err := func() error {
					tx, err := db.Begin()
					if err != nil {
						return err
					}
					defer tx.Rollback() // when it fails
					if _, err := tx.Exec(`INSERT INTO orders (body) VALUES (?)`, body); err != nil {
						return err
					}
					if err := q.PublishTx(t.Context(), tx, []byte(body)); err != nil {
						return err
					}
					return tx.Commit()
				}()
				if err != nil {
					t.Error(err)
					return
				}
				add(plEvent{published: body})
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	eventually(t, 30*time.Second, "every message is handled", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	if err := r.stop(t, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	waitRounds()
	db.Close()
	vfs.SetTrace(nil)

	points := 60
	if n, err := strconv.Atoi(os.Getenv("POWERLOSS_POINTS")); err == nil && n > 0 {
		points = n
	}
	seed := rand.Uint64()
	rng := rand.New(rand.NewPCG(seed, 2))
	at := map[int]bool{len(log): true}
	for range points {
		at[1+rng.IntN(len(log))] = true
	}
	tmp := t.TempDir()
	played := 0
	published, got := map[string]bool{}, map[string]bool{}
	for k := 1; k <= len(log); k++ {
		switch e := log[k-1]; {
		case e.published != "":
			published[e.published] = true
		case e.got != "":
			got[e.got] = true
		default:
			if err := start.Apply(k-1, e.Change); err != nil {
				t.Fatal(err)
			}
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
			if err := plCheck(filepath.Join(sub, "q.db"), published, got); err != nil {
				t.Fatalf("power loss after entry %d of %d, %s (seed %d): %v", k-1, len(log), powerloss.KindNames[kind], seed, err)
			}
			os.RemoveAll(sub)
		}
	}
	t.Logf("%d entries, %d messages, %d power losses played", len(log), len(published), played)
}

// plCheck opens the database a power loss left at path and says what is
// wrong with it: it must pass integrity_check, and hold each message
// published, unless a handler got it, each with the row of the program
// written with it, and the message of each row of the program there.
func plCheck(path string, published, got map[string]bool) error {
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
	if err != nil {
		return err
	}
	defer db.Close()
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		return fmt.Errorf("integrity_check: %q, %v", ok, err)
	}
	there, err := plSet(db, `SELECT CAST(body AS TEXT) FROM `+view(defaultTable))
	if err != nil {
		return err
	}
	orders, err := plSet(db, `SELECT body FROM orders`)
	if err != nil {
		return err
	}
	for b := range published {
		if !got[b] && !there[b] {
			return fmt.Errorf("message %s was published and is gone, and no handler got it", b)
		}
		var g, i int
		fmt.Sscanf(b, "%d-%d", &g, &i)
		if i%2 == 1 && !orders[b] {
			return fmt.Errorf("message %s was published in a transaction whose row is gone", b)
		}
	}
	// The log has a message once its Publish returned, after the commit:
	// the row of the program is there from the commit on, and so must its
	// message be.
	for b := range orders {
		if !got[b] && !there[b] {
			return fmt.Errorf("the row of orders of %s is there, and its message is gone, and no handler got it", b)
		}
	}
	return nil
}

// plSet gives the first column of the rows of a query.
func plSet(db *sql.DB, query string) (map[string]bool, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out[s] = true
	}
	return out, rows.Err()
}
