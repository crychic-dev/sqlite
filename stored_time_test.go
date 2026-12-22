// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/extapi"
)

// A connection told to (extapi.StoredTime) gives a DATE, DATETIME or
// TIMESTAMP column as SQLite stores it, as package shell shows it, and
// the other connections of the pool go on giving a time.Time.
func TestStoredTime(t *testing.T) {
	ctx := context.Background()
	db := mOpen(t, "file:"+mPath(t))
	mExec(t, db, `CREATE TABLE e(a DATETIME, b TIMESTAMP)`)
	mExec(t, db, `INSERT INTO e VALUES ('2024-01-02 03:04', 1700000000)`)
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Raw(func(dc any) error { return extapi.StoredTime(dc) }); err != nil {
		t.Fatal(err)
	}
	var a, b any
	// A statement the connection kept from before is read the same way.
	for range 2 {
		if err := c.QueryRowContext(ctx, `SELECT a, b FROM e`).Scan(&a, &b); err != nil {
			t.Fatal(err)
		}
		if a != "2024-01-02 03:04" || b != int64(1700000000) {
			t.Fatalf("%T %v, %T %v, want the text and the integer stored", a, a, b, b)
		}
	}
	other, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := other.QueryRowContext(ctx, `SELECT a FROM e`).Scan(&a); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.(time.Time); !ok {
		t.Fatalf("another connection gives %T", a)
	}
	if err := extapi.StoredTime(42); err == nil {
		t.Fatal("StoredTime of something that is not a connection of the driver")
	}
}

// A connection told to (extapi.NoAttach) attaches no more, and keeps what
// was attached before.
func TestNoAttach(t *testing.T) {
	ctx := context.Background()
	db := mOpen(t, "file:"+mPath(t))
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, `ATTACH ':memory:' AS before; CREATE TABLE before.t(a)`); err != nil {
		t.Fatal(err)
	}
	if err := c.Raw(func(dc any) error { return extapi.NoAttach(dc) }); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, `ATTACH ':memory:' AS after`); err == nil {
		t.Error("ATTACH after NoAttach gave no error")
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO before.t VALUES (1)`); err != nil {
		t.Errorf("a write to a database attached before: %v", err)
	}
	if err := extapi.NoAttach(42); err == nil {
		t.Error("NoAttach of something that is not a connection of the driver")
	}
}
