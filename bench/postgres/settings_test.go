// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package postgres

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

// TestSettings checks the durability setting of each target on three
// connections of its pool held at once, so that a setting given only to the
// first connection fails, and logs what each side runs with: for
// PostgreSQL its version and every setting that is not its default.
func TestSettings(t *testing.T) {
	for _, tg := range targets(t) {
		t.Run(tg.name, func(t *testing.T) {
			var db *sql.DB
			if tg.pg {
				db = tg.open(t, "postgres")
			} else {
				db = tg.open(t, filepath.Join(t.TempDir(), "settings.db"))
			}
			ctx := context.Background()
			var conns []*sql.Conn
			for range 3 {
				c, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, c)
				q := `SELECT current_setting('synchronous_commit') = $1`
				arg := any(map[bool]string{true: "on", false: "off"}[tg.sync])
				if !tg.pg {
					q, arg = `SELECT synchronous = ? FROM pragma_synchronous`, map[bool]int{true: 2, false: 1}[tg.sync]
				}
				var ok bool
				if err := c.QueryRowContext(ctx, q, arg).Scan(&ok); err != nil {
					t.Fatal(err)
				}
				if !ok {
					t.Errorf("connection %d: not the durability of %s", len(conns), tg.name)
				}
			}
			for _, c := range conns {
				c.Close()
			}
			t.Logf("pool: at most %d connections", db.Stats().MaxOpenConnections)
			if !tg.pg {
				for _, p := range []string{"sqlite_version()", "journal_mode", "synchronous", "cache_size", "busy_timeout", "foreign_keys"} {
					q := "PRAGMA " + p
					if p == "sqlite_version()" {
						q = "SELECT sqlite_version()"
					}
					var v string
					if err := db.QueryRow(q).Scan(&v); err != nil {
						t.Fatal(err)
					}
					t.Logf("%s = %s", p, v)
				}
				return
			}
			var v string
			if err := db.QueryRow(`SELECT version()`).Scan(&v); err != nil {
				t.Fatal(err)
			}
			t.Log(v)
			rows, err := db.Query(`SELECT name, current_setting(name), source FROM pg_settings
				WHERE source NOT IN ('default', 'override')
					OR name IN ('fsync', 'full_page_writes', 'wal_sync_method', 'synchronous_commit', 'commit_delay', 'io_method', 'huge_pages')
				ORDER BY name`)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var name, setting, source string
				if err := rows.Scan(&name, &setting, &source); err != nil {
					t.Fatal(err)
				}
				t.Logf("%s = %s (%s)", name, setting, source)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
