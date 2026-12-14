// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"database/sql"
	"strings"
	"testing"
	"time"
)

// countUpdates counts in table updates each UPDATE of a message.
func countUpdates(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, s := range []string{
		`CREATE TABLE updates (id INTEGER)`,
		`CREATE TRIGGER count_updates AFTER UPDATE ON ` + defaultTable + ` BEGIN INSERT INTO updates VALUES (NEW.id); END`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
}

// publishEach publishes to q with Publish, with Publish and a key, and with
// PublishTx.
func publishEach(t *testing.T, q *Queue) {
	t.Helper()
	publish(t, q, "x")
	publish(t, q, "y", Dedup("k"))
	tx, err := q.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := q.PublishTx(t.Context(), tx, []byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// Publish writes each message once: it sets logged and nonce in its INSERT,
// and the trigger _logged does not write the message again.
func TestPublishWritesOnce(t *testing.T) {
	db := openDB(t)
	newQueue(t, db, "sys")
	if _, err := db.Exec(`UPDATE ` + defaultTable + `_queues SET no_default = 1 WHERE queue = 'sys'`); err != nil {
		t.Fatal(err)
	}
	qs := map[string]*Queue{
		"plain": newQueue(t, db, "plain"),
		"sys":   newQueue(t, db, "sys"),
		"kept":  newQueue(t, db, "kept", Retain(time.Hour)),
	}
	countUpdates(t, db)
	for _, q := range qs {
		publishEach(t, q)
	}
	if n := count(t, db, `SELECT count(*) FROM updates`); n != 0 {
		t.Fatalf("Publish wrote %d messages again", n)
	}
	for name, want := range map[string]int64{"plain": 0, "sys": 1, "kept": 1} {
		nonces := map[int64]bool{}
		for id, m := range loggedOf(t, db, name) {
			if m[0] != want {
				t.Errorf("message %d of queue %s: logged %d, want %d", id, name, m[0], want)
			}
			if want == 0 && m[1] != 0 {
				t.Errorf("message %d of plain queue %s has nonce %d", id, name, m[1])
			}
			nonces[m[1]] = true
		}
		if want == 1 && (len(nonces) != 3 || nonces[0]) {
			t.Errorf("the messages of queue %s have nonces %v, want three of random()", name, nonces)
		}
	}
}

// A queue that begins or stops keeping messages after New, as another
// process may make it, still has them logged as it is when they are
// published.
func TestPublishLoggedAsQueueIs(t *testing.T) {
	db := openDB(t)
	plain := newQueue(t, db, "plain")
	kept := newQueue(t, db, "kept", Retain(time.Hour))
	for _, s := range []string{
		`UPDATE ` + defaultTable + `_queues SET retain = 60000 WHERE queue = 'plain'`,
		`UPDATE ` + defaultTable + `_queues SET retain = 0 WHERE queue = 'kept'`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	publishEach(t, plain)
	publishEach(t, kept)
	for name, want := range map[string]int64{"plain": 1, "kept": 0} {
		got := loggedOf(t, db, name)
		if len(got) != 3 {
			t.Fatalf("queue %s has %d messages, want 3", name, len(got))
		}
		for id, m := range got {
			if m[0] != want {
				t.Errorf("message %d of queue %s: logged %d, want %d", id, name, m[0], want)
			}
			if want == 1 && m[1] == 0 {
				t.Errorf("logged message %d of queue %s has no nonce", id, name)
			}
		}
	}
}

// New makes again the trigger _logged of a file made before Publish set
// logged and nonce itself, which would write each message it logs again.
// The messages are logged as before.
func TestNewRemakesOldLogged(t *testing.T) {
	db := openDB(t)
	newQueue(t, db, "kept", Retain(time.Hour))
	for _, s := range []string{
		`DROP TRIGGER main.` + defaultTable + `_logged`,
		`CREATE TRIGGER main.` + defaultTable + `_logged AFTER INSERT ON ` + defaultTable + `
		WHEN EXISTS (SELECT 1 FROM ` + defaultTable + `_queues WHERE queue = NEW.queue AND (retain > 0 OR no_default)) BEGIN
			UPDATE ` + defaultTable + ` SET logged = 1, nonce = random() WHERE id = NEW.id;
		END`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	there, err := tablesThere(t.Context(), db, defaultTable)
	if err != nil || there {
		t.Fatalf("tablesThere with the old trigger: %v, %v, want false", there, err)
	}
	q := newQueue(t, db, "kept")
	var sql string
	if err := db.QueryRow(`SELECT sql FROM main.sqlite_schema WHERE type = 'trigger' AND name = ?`, defaultTable+"_logged").Scan(&sql); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, loggedWhen) {
		t.Fatalf("the trigger _logged after New: %s", sql)
	}
	countUpdates(t, db)
	publishEach(t, q)
	if n := count(t, db, `SELECT count(*) FROM updates`); n != 0 {
		t.Fatalf("Publish wrote %d messages again", n)
	}
	// An INSERT of the program is logged by the trigger.
	if _, err := db.Exec(`INSERT INTO ` + defaultTable + ` (queue, body, published_at, run_at) VALUES ('kept', x'00', 0, 0)`); err != nil {
		t.Fatal(err)
	}
	for id, m := range loggedOf(t, db, "kept") {
		if m[0] != 1 || m[1] == 0 {
			t.Errorf("message %d: logged %d, nonce %d", id, m[0], m[1])
		}
	}
}
