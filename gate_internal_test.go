// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/internal/replhook"
)

// The errors database/sql acts on pass a gated call as they are, and the
// gate is not asked: driver.ErrBadConn, on which it runs the call again on
// another connection, and io.EOF, the end of the rows.
func TestGatePassesSignals(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "g.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	asked := 0
	g := &replhook.Gate{Done: func(ctx context.Context, c replhook.Call) error {
		asked++
		return errors.New("asked")
	}}
	err = sc.Raw(func(dc any) error {
		c := dc.(*conn)
		defer c.setGate(nil)
		c.setGate(g)
		for _, e := range []error{driver.ErrBadConn, io.EOF} {
			c.beginCall()
			if got := c.endCall(ctx, e); got != e {
				t.Errorf("%v gave %v", e, got)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if asked != 0 {
		t.Fatalf("the gate was asked %d times", asked)
	}
}
