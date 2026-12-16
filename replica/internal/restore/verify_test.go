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
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// verifyEnv is a replica of TXIDs 1 to 8 with an L1 of 2 to 5 whose level
// 0 files the head still names: a restore of the latest reads the L1, and
// Verify looks for those 4 files.
func verifyEnv(t *testing.T) *env {
	d := syn(512, 3, 0)
	e := newEnv(t, d).synthetic()
	must(t, e.b.Commit(with(d, 1, 10), with(d, 2, 11), with(d, 3, 12), with(d, 5, 13), with(d, 4, 14), with(d, 1, 15), with(d, 2, 16)))
	must(t, e.b.Merge(history.L1, 2, 5))
	e.cfg.ListsDeletes = listsDeletes
	return e
}

// listsDeletes is the ListsDeletes of the stores verifyEnv gives.
var listsDeletes bool

// withListing runs f with Verify asking with HEAD alone, then with Verify
// listing first.
// In the second, verifyEnv gives a store whose listings show each delete.
func withListing(t *testing.T, f func(t *testing.T, list bool)) {
	for _, list := range []bool{false, true} {
		t.Run(map[bool]string{false: "heads", true: "listed"}[list], func(t *testing.T) {
			if list {
				old := headsPerPage
				headsPerPage, listsDeletes = 0, true
				t.Cleanup(func() { headsPerPage, listsDeletes = old, false })
			}
			f(t, list)
		})
	}
}

func TestVerify(t *testing.T) {
	withListing(t, testVerify)
}

func testVerify(t *testing.T, list bool) {
	ctx := context.Background()
	t.Run("whole", func(t *testing.T) {
		e := verifyEnv(t)
		h := &hooked{Store: e.store}
		e.cfg.Store = h
		var heads, lists atomic.Int32
		h.onHead = func(string) error {
			heads.Add(1)
			return nil
		}
		h.onList = func(string) error {
			lists.Add(1)
			return nil
		}
		v, err := Verify(ctx, e.cfg)
		must(t, err)
		// The snapshot, the L1 and the level 0 files 6 to 8.
		if !v.Point.At(e.b.Meta().Head.End) || v.Read != 5 || v.Checked != 4 || v.Skipped != 0 {
			t.Errorf("verified %+v", v)
		}
		// A HEAD for each file the restore did not read, or one LIST.
		wantHeads, wantLists := int32(4), int32(0)
		if list {
			wantHeads, wantLists = 0, 1
		}
		if heads.Load() != wantHeads || lists.Load() != wantLists {
			t.Errorf("%d HEADs and %d LISTs", heads.Load(), lists.Load())
		}
		e.clean()
	})
	t.Run("gone and named", func(t *testing.T) {
		e := verifyEnv(t)
		key, _ := e.b.LogKey(3)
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
		drop := func() {
			once.Do(func() {
				hookErr = e.b.DropL0(1, 6)
				if hookErr == nil {
					_, hookErr = e.b.Sweep()
				}
			})
		}
		h.onHead = func(string) error {
			drop()
			return nil
		}
		h.onList = func(string) error {
			drop()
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
		key, _ := e.b.LogKey(7)
		raw := append([]byte(nil), e.b.Object(key)...)
		raw[len(raw)-1] ^= 1
		must(t, e.b.Replace(key, raw))
		if _, err := Verify(ctx, e.cfg); !errors.Is(err, ErrBadFile) {
			t.Fatalf("verify of a damaged file: %v", err)
		}
		e.clean()
	})
	t.Run("short", func(t *testing.T) {
		// With a snapshot at the end the restore reads no L1: the HEAD or
		// the list must give it at the size the manifest says.
		e := verifyEnv(t)
		must(t, e.b.Snapshot(e.b.End()))
		var key string
		for _, f := range e.b.Meta().Manifest.Files {
			if f.Level == history.L1 {
				key = e.b.Layout().Key(f.Key())
			}
		}
		raw := e.b.Object(key)
		must(t, e.b.Replace(key, raw[:len(raw)-1]))
		_, err := Verify(ctx, e.cfg)
		if !errors.Is(err, ErrBadFile) || !strings.Contains(err.Error(), key) {
			t.Fatalf("verify of a short file: %v", err)
		}
		e.clean()
	})
}

// TestVerifyManifestMoved: the writer moves on and deletes the manifest
// Verify read, as Verify reads the head again after the restore, or as it
// reads it for a file that is gone. Verify goes on from the new version.
func TestVerifyManifestMoved(t *testing.T) {
	withListing(t, func(t *testing.T, _ bool) { testVerifyManifestMoved(t) })
}

func testVerifyManifestMoved(t *testing.T) {
	for _, tc := range []struct {
		name string
		// n is the read of the manifest that finds it gone.
		n    int
		drop bool
	}{
		{"after the restore", 2, false},
		{"for a file gone", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := verifyEnv(t)
			h := &hooked{Store: e.store}
			e.cfg.Store = h
			r := e.b.Meta().Head.Manifest
			old := e.b.Layout().Manifest(r.Epoch, r.N)
			var mu sync.Mutex
			var hookErr error
			reads := 0
			h.onObject = func(key string) error {
				mu.Lock()
				defer mu.Unlock()
				if key == old {
					if reads++; reads == tc.n {
						hookErr = errors.Join(hookErr, e.moveManifest(old, false, with(e.b.DB(e.b.End()), 1, 30)))
					}
				}
				return nil
			}
			if tc.drop {
				var once sync.Once
				drop := func(string) error {
					once.Do(func() {
						mu.Lock()
						defer mu.Unlock()
						err := e.b.DropL0(1, 6)
						if err == nil {
							_, err = e.b.Sweep()
						}
						hookErr = errors.Join(hookErr, err)
					})
					return nil
				}
				h.onHead, h.onList = drop, drop
			}
			v, err := Verify(context.Background(), e.cfg)
			must(t, err)
			must(t, hookErr)
			if reads < tc.n {
				t.Fatalf("the manifest read %d times", reads)
			}
			if v.Point.TXID != 8 || v.Checked+v.Skipped < 4 || (tc.drop && v.Skipped == 0) {
				t.Errorf("verified %+v", v)
			}
			e.clean()
		})
	}
}

// TestVerifyStaleList: a listing that still shows an object deleted, which
// a store need not avoid, does not make Verify take the object as there,
// unless the store says its listings show each delete (ListsDeletes).
func TestVerifyStaleList(t *testing.T) {
	old := headsPerPage
	headsPerPage = 0
	t.Cleanup(func() { headsPerPage = old })
	ctx := context.Background()
	for _, trust := range []bool{false, true} {
		e := verifyEnv(t)
		h := &hooked{Store: e.store}
		e.cfg.Store, e.cfg.ListsDeletes = h, trust
		key, _ := e.b.LogKey(3)
		info, err := e.store.Head(ctx, key)
		must(t, err)
		must(t, e.store.Delete(ctx, key))
		h.stale = []s3.Object{{Key: key, Size: info.Size}}
		_, err = Verify(ctx, e.cfg)
		switch {
		case !trust && (!errors.Is(err, ErrMissing) || !strings.Contains(err.Error(), key)):
			t.Errorf("verify with a stale listing: %v", err)
		case trust && err != nil:
			// The store promised its listings show each delete: the stale
			// entry is the store's fault, as a HEAD that lied would be.
			t.Errorf("verify trusting the listing: %v", err)
		}
		e.clean()
	}
}
