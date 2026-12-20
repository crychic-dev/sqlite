// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// A plain BEGIN typed in the shell begins as the driver's transactions do,
// with the write lock: a write of the program waits for it, and the write
// of the transaction after a read does not fail with "database is locked".
func TestBeginTakesTheWriteLock(t *testing.T) {
	var db *sql.DB
	// write writes on another connection of the pool, waiting at most a
	// little for the lock, and says whether it wrote.
	write := sqlite.WithFunction("write", 0, func([]driver.Value) (driver.Value, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (100)"); err != nil {
			return int64(0), nil
		}
		return int64(1), nil
	})
	db = openDB(t, filepath.Join(t.TempDir(), "test.db"), write)
	if _, err := db.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	for _, begin := range []string{"BEGIN", "begin deferred", "BEGIN TRANSACTION", "BEGIN /* x */ DEFERRED TRANSACTION tx"} {
		in := begin + ";\nSELECT count(*) FROM t;\nSELECT write();\nINSERT INTO t VALUES (1);\nCOMMIT;\n"
		out, errOut, err := runShell(t, db, nil, in)
		if err != nil || errOut != "" {
			t.Errorf("%s: Run %v %q", begin, err, errOut)
		}
		if lines := strings.Split(out, "\n"); len(lines) < 2 || lines[1] != "0" {
			t.Errorf("%s: the write of another connection did not wait for the transaction: %q", begin, out)
		}
	}
}

// A session that cannot write begins its transactions with BEGIN, which
// takes no lock.
func TestBeginReadOnly(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	out, errOut, err := runShell(t, db, []string{"-readonly"}, "BEGIN;\nSELECT 1;\nCOMMIT;\n")
	if err != nil || errOut != "" || out != "1\n" {
		t.Errorf("Run %v, stdout %q, stderr %q", err, out, errOut)
	}
}

