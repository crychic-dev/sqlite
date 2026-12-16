// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// migrate runs queries on the database name in another process that only
// opens it, with the parameters dsn, and never calls Start, as a migration
// run between stopping and starting a server does.
func migrate(t *testing.T, name, dsn string, queries ...string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^$")
	cmd.Env = append(os.Environ(), procEnv+"=1")
	cmd.Stderr = os.Stderr
	open := name
	if dsn != "" {
		open = "file:" + name + "?" + dsn
	}
	commands := []string{"open " + open}
	for _, q := range queries {
		commands = append(commands, "exec "+q)
	}
	cmd.Stdin = strings.NewReader(strings.Join(append(commands, "close"), "\n") + "\n")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("the migration: %v", err)
	}
	lines := bufio.NewScanner(strings.NewReader(string(out)))
	for i := 0; lines.Scan(); i++ {
		if !strings.HasPrefix(lines.Text(), "ok") {
			t.Fatalf("the migration, command %d: %s", i, lines.Text())
		}
	}
}

// A deploy stops the server, runs a migration that opens the database and
// never calls Start, and starts the server again: the migration leaves its
// writes in the WAL, and the next Start stages them from there, with no
// full copy. A migration that writes past its _wal_limit starts the WAL
// over, and the next Start makes a full copy that says why.
func TestMigrateWithoutStart(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x, y)", "INSERT INTO t VALUES (1, 'a')")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	migrate(t, name, "", "CREATE INDEX t_x ON t(x)", "INSERT INTO t VALUES (2, 'b')", "UPDATE t SET y = 'c' WHERE x = 1")
	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	syncNow(t, r)
	if slices.Contains(got.kinds(), EventFullCopy) {
		t.Fatalf("a full copy after a migration below its _wal_limit:%v", got.String())
	}
	sameAs(t, cfg, name)
	var n int
	if err := r.db.QueryRow("SELECT count(*) FROM t WHERE y IN ('b', 'c')").Scan(&n); err != nil || n != 2 {
		t.Fatalf("the rows of the migration: %d, %v", n, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	// Past a small limit: about 15 frames.
	var big []string
	for i := range 60 {
		big = append(big, fmt.Sprintf("INSERT INTO t VALUES (%d, randomblob(3000))", 100+i))
	}
	migrate(t, name, "_wal_limit=65536", big...)
	var again events
	r = newReplica(t, name, cfg.with(OnEvent(again.add)))
	full := again.wait(t, EventFullCopy)
	if full.Err == nil || !strings.Contains(full.Err.Error(), "started over") || !strings.Contains(full.Err.Error(), "_wal_limit") {
		t.Fatalf("the full copy says %v: want the WAL started over, past _wal_limit", full.Err)
	}
	syncNow(t, r)
	sameAs(t, cfg, name)
}

// A program that wrote to the database before Start, which then failed,
// leaves those writes in the WAL while the staging folder is there, as a
// migration does: the next Start, once the order is fixed, uploads them
// with no full copy.
func TestWrittenBeforeStartKept(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	p := startProc(t, cfg)
	p.must("open " + name)
	p.must("exec INSERT INTO t VALUES (2)")
	if _, err := p.do("start " + cfg.URL); err == nil || !strings.Contains(err.Error(), "written before") {
		t.Fatalf("Start after a write: %v, want it refused", err)
	}
	p.must("close")
	p.exit()

	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	syncNow(t, r)
	if slices.Contains(got.kinds(), EventFullCopy) {
		t.Fatalf("a full copy after a write before Start:%v", got.String())
	}
	sameAs(t, cfg, name)
}
