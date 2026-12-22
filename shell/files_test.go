// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A session of WithoutFiles opens no file but the database: not with a dot
// command, not with SQL, and not from the arguments. Each try fails and
// says so, and the session goes on.
func TestWithoutFiles(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, filepath.Join(dir, "test.db"))
	if _, err := db.Exec("CREATE TABLE t(a); INSERT INTO t VALUES (7)"); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "in.sql")
	if err := os.WriteFile(script, []byte("SELECT 'read';\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	made := filepath.Join(dir, "made")
	const noFiles = "is off: this shell opens no file but its database\n"
	const noAttach = "too many attached databases - max 0"
	for _, c := range []struct{ line, want string }{
		{".read '" + script + "'", "Error: .read " + noFiles},
		{".output '" + made + "'", "Error: .output to a file " + noFiles},
		{".once '" + made + "'", "Error: .once to a file " + noFiles},
		{".o '" + made + "'", "Error: .once to a file " + noFiles},
		{"ATTACH '" + made + "' AS x;", noAttach},
		{"ATTACH '" + made + "' || '' AS x;", noAttach},
		{"VACUUM INTO '" + made + "';", noAttach},
	} {
		for _, args := range [][]string{nil, {c.line}, {"-cmd", c.line}} {
			stdin := ""
			if args == nil {
				stdin = c.line + "\n"
			}
			ctx := WithoutFiles(context.Background())
			out, errOut, err := runShellCtx(ctx, db, args, stdin+"SELECT a FROM t;\n")
			if !strings.Contains(errOut, c.want) {
				t.Errorf("%s, args %q: stderr %q, want %q in it", c.line, args, errOut, c.want)
			}
			// SQL given as an argument is run in place of stdin.
			if len(args) != 1 && out != "7\n" {
				t.Errorf("%s, args %q: stdout %q, want the row of the next line", c.line, args, out)
			}
			if err == nil && len(args) != 2 {
				t.Errorf("%s, args %q: Run gave nil after an error", c.line, args)
			}
			if _, err := os.Stat(made); !os.IsNotExist(err) {
				t.Fatalf("%s, args %q: made a file: %v", c.line, args, err)
			}
		}
	}
}

// What needs no file works in a session of WithoutFiles, and the
// connections of the program keep what the session is refused.
func TestWithoutFilesLeavesTheRest(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, filepath.Join(dir, "test.db"))
	db.SetMaxOpenConns(1)
	in := `CREATE TABLE t(a);
.output off
SELECT 'hidden';
.output stdout
BEGIN;
INSERT INTO t VALUES (1), (2) RETURNING a;
COMMIT;
CREATE TEMP TABLE tt AS SELECT a FROM t ORDER BY a DESC;
SELECT count(*) FROM tt;
.output
.tables
.once stdout
SELECT 3;
.dump t
`
	out, errOut, err := runShellCtx(WithoutFiles(context.Background()), db, nil, in)
	if err != nil || errOut != "" {
		t.Fatalf("Run: %v %q", err, errOut)
	}
	if strings.Contains(out, "hidden") || !strings.HasPrefix(out, "1\n2\n2\n") || !strings.Contains(out, "INSERT INTO t VALUES(2);") {
		t.Errorf("stdout %q", out)
	}
	if _, err := db.Exec("ATTACH ? AS x", filepath.Join(dir, "other.db")); err != nil {
		t.Errorf("ATTACH of the program after the session: %v", err)
	}
}

// A file refused leaves the results on stdout, as one that cannot be
// opened does in any session: not in the .output off before it.
func TestWithoutFilesOutputRefused(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, filepath.Join(dir, "test.db"))
	for _, c := range []struct {
		name string
		ctx  context.Context
		file string
	}{
		{"cannot be opened", context.Background(), filepath.Join(dir, "no", "such")},
		{"refused", WithoutFiles(context.Background()), filepath.Join(dir, "made")},
	} {
		for _, cmd := range []string{".output", ".once"} {
			in := ".output off\nSELECT 'hidden';\n" + cmd + " '" + c.file + "'\nSELECT 'shown';\n"
			out, errOut, _ := runShellCtx(c.ctx, db, nil, in)
			if out != "shown\n" || errOut == "" {
				t.Errorf("%s of a file that is %s: stdout %q, stderr %q", cmd, c.name, out, errOut)
			}
		}
	}
}
