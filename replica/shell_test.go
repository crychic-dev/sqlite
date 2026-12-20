// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/shell"
)

// shellEnv names the database the test binary runs the shell on, with its
// standard input, as the command sqlite does.
const shellEnv = "REPLICA_TEST_SHELL_DB"

func shellHelper(name string) int {
	db, err := sqlite.Open(name)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer db.Close()
	err = shell.Run(context.Background(), db, nil, os.Stdin, os.Stdout, os.Stderr)
	var e *shell.ExitError
	if errors.As(err, &e) {
		return e.Code
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// The shell of another process writes a database this one replicates: its
// writes are staged and uploaded as the server's are, with no full copy,
// and a checkpoint it asks for is refused, with the driver's error.
func TestShellOfAnotherProcess(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (1)")

	in := "CREATE TABLE c(x);\nINSERT INTO c VALUES (1);\nBEGIN;\nINSERT INTO c VALUES (2);\nINSERT INTO t VALUES (2);\nCOMMIT;\n" +
		strings.Repeat("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) INSERT INTO c SELECT randomblob(3000) FROM s;\n", 12) +
		"PRAGMA wal_checkpoint(TRUNCATE);\nSELECT count(*) FROM c;\n"
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), shellEnv+"="+name)
	cmd.Stdin = strings.NewReader(in)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if want := "3602\n"; out.String() != want {
		t.Errorf("the shell wrote %q, want %q", out.String(), want)
	}
	// The one error is the refused checkpoint, which ends in exit status 1.
	lines := strings.Split(strings.TrimSuffix(errOut.String(), "\n"), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], "near line 19:") || !strings.Contains(lines[0], "checkpoint") {
		t.Errorf("stderr of the shell:\n%s", errOut.String())
	}
	t.Logf("the shell said: %s", errOut.String())
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Errorf("the shell ended with %v, want exit status 1", err)
	}

	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies for the writes of a shell", n)
	}
	sameAs(t, cfg, name)
}
