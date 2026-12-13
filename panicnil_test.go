// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite

import (
	"context"
	"database/sql/driver"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// panicNilEnv, set, says the test binary runs TestPanicNil with
// GODEBUG=panicnil=1.
const panicNilEnv = "SQLITE_TEST_PANICNIL"

// nilWords is words whose cursor panics with nil in Column.
type nilWords struct{ words }

func (w nilWords) Open() (VCursor, error) { return nilColumn{&wordsCursor{w: w.words}}, nil }

type nilColumn struct{ *wordsCursor }

func (nilColumn) Column(int) (driver.Value, error) { panic(nil) }

// nilError is an error whose Error method panics with nil.
type nilError struct{}

func (nilError) Error() string { panic(nil) }

// Code of the program that panics with nil fails as for any panic, also
// where recover gives nil for it (GODEBUG=panicnil=1): a Go function, the
// Error method of its error, a collation, a virtual table, the authorizer
// and the init. None of them counts as returned. The test runs itself again
// in a process of its own with that setting.
func TestPanicNil(t *testing.T) {
	if os.Getenv(panicNilEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestPanicNil$", "-test.count=1", "-test.v")
		cmd.Env = append(os.Environ(), "GODEBUG=panicnil=1", panicNilEnv+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("with GODEBUG=panicnil=1: %v\n%s", err, out)
		}
	}
	db := fOpen(t, "file:"+mPath(t),
		WithFunction("pn", 0, func([]driver.Value) (driver.Value, error) { panic(nil) }),
		WithFunction("nilerr", 0, func([]driver.Value) (driver.Value, error) { return nil, nilError{} }),
		WithCollation("pn", func(a, b string) int { panic(nil) }),
		WithModule("nilwords", func(args []string) (VTable, error) { return nilWords{words(args)}, nil }),
		WithAuthorizer(func(action AuthAction, arg3, arg4, schema, trigger string) (AuthResult, error) {
			if action == ActionRead && arg3 == "secret" {
				panic(nil)
			}
			return AuthAllow, nil
		}),
	)
	db.SetMaxOpenConns(1)
	mExec(t, db, `CREATE TABLE secret(x); INSERT INTO secret VALUES (1); CREATE VIRTUAL TABLE w USING nilwords(a)`)
	for q, want := range map[string]string{
		`SELECT pn()`:                 "panic",
		`SELECT nilerr()`:             "panicked",
		`SELECT 'a' < 'b' COLLATE pn`: "panic",
		`SELECT word FROM w`:          "panic",
		`SELECT x FROM secret`:        "panic",
	} {
		var v any
		if err := db.QueryRow(q).Scan(&v); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, %v, want an error with %q", q, v, err, want)
		}
	}
	init := fOpen(t, "file:"+mPath(t), WithInit(func(context.Context, InitConn) error { panic(nil) }))
	if err := init.Ping(); err == nil || !strings.Contains(err.Error(), "init: panic") {
		t.Errorf("Ping with an init that panics: %v, want the panic", err)
	}
}
