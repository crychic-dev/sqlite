// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
)

// verifyEnv is a replica of TXIDs 1 to 8 with an L1 of 2 to 5 whose level
// 0 files the head still names: a restore of the latest reads the L1, and
// Verify looks for those 4 files.
func verifyEnv(t *testing.T) *env {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 5, 13), with(d, 4, 14), with(d, 1, 15), with(d, 2, 16)))
	must(t, e.b.Merge(history.L1, 2, 5))
	return e
}

func TestVerify(t *testing.T) {
	ctx := context.Background()
	t.Run("whole", func(t *testing.T) {
		e := verifyEnv(t)
		v, err := Verify(ctx, e.cfg)
		must(t, err)
		// The snapshot, the L1 and the level 0 files 6 to 8.
		if v.Point != e.b.Meta().Head.End || v.Read != 5 || v.Checked != 4 || v.Skipped != 0 {
			t.Errorf("verified %+v", v)
		}
		e.clean()
	})
	t.Run("gone and named", func(t *testing.T) {
		e := verifyEnv(t)
		key, _ := e.b.L0Key(3)
		must(t, e.store.Delete(ctx, key))
		_, err := Verify(ctx, e.cfg)
		if !errors.Is(err, ErrMissing) || !strings.Contains(err.Error(), key) {
			t.Fatalf("verify with a named file gone: %v", err)
		}
		e.clean()
	})
	t.Run("gone and no longer named", func(t *testing.T) {
		// Retention takes the level 0 files the L1 holds away as Verify
		// looks for them.
		e := verifyEnv(t)
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var once sync.Once
		var hookErr error
		h.onHead = func(string) error {
			once.Do(func() {
				hookErr = e.b.DropL0(1, 6)
				if hookErr == nil {
					_, hookErr = e.b.Sweep()
				}
			})
			return nil
		}
		v, err := Verify(ctx, e.cfg)
		must(t, err)
		must(t, hookErr)
		if v.Skipped == 0 || v.Checked+v.Skipped != 4 {
			t.Errorf("verified %+v", v)
		}
		e.clean()
	})
	t.Run("damaged", func(t *testing.T) {
		e := verifyEnv(t)
		key, _ := e.b.L0Key(7)
		raw := append([]byte(nil), e.b.Object(key)...)
		raw[len(raw)-1] ^= 1
		must(t, e.b.Replace(key, raw))
		if _, err := Verify(ctx, e.cfg); !errors.Is(err, ErrBadFile) {
			t.Fatalf("verify of a damaged file: %v", err)
		}
		e.clean()
	})
}
