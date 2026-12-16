// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// putTail puts b at the log key after the end of the head of cfg, with
// its SHA-256 as its sha256, as a PUT of the writer that landed after its
// last write of the head.
func putTail(t *testing.T, cfg config, b []byte) {
	t.Helper()
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	h := head(t, cfg)
	sum := sha256.Sum256(b)
	key := history.Layout{Path: path, Replica: h.Replica}.Log(h.End.Seq + 1)
	opt := s3.PutOptions{IfNoneMatch: true, SHA256: &sum, Metadata: map[string]string{"sha256": hex.EncodeToString(sum[:])}}
	if _, err := c.PutBytes(context.Background(), key, b, opt); err != nil {
		t.Fatal(err)
	}
}

// The tail of the head this disk wrote holds a write of this disk whose
// staged file is damaged: the disk does not hold its bytes, so it does not
// write the replica (table two, row 7), and the error says which write.
// With the staged file whole again, the start goes on.
func TestStartKeptCorruptOtherWriter(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := head(t, cfg).End.TXID
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	staged := stagedName(name, end+1)
	whole, err := os.ReadFile(staged)
	if err != nil {
		t.Fatalf("the staged file after the end: %v", err)
	}
	putTail(t, cfg, whole)
	damaged := append([]byte(nil), whole...)
	damaged[len(damaged)/2] ^= 0xff
	if err := os.WriteFile(staged, damaged, 0o600); err != nil {
		t.Fatal(err)
	}
	versions := len(cfg.mem.Versions(headKey(t, cfg)))

	_, err = New(context.Background(), name, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || ow.unheld != end+1 || !strings.Contains(err.Error(), "on no file of its disk") {
		t.Fatalf("Start: %v, want ErrOtherWriter for TXID %d", err, end+1)
	}
	if got := len(cfg.mem.Versions(headKey(t, cfg))); got != versions {
		t.Fatalf("%d versions of the head, want %d", got, versions)
	}

	if err := os.WriteFile(staged, whole, 0o600); err != nil {
		t.Fatal(err)
	}
	r, err = New(context.Background(), name, cfg)
	if err != nil {
		t.Fatalf("Start with the staged file whole: %v", err)
	}
	r.Close()
}

// headKey is the key of the head of cfg in its store.
func headKey(t *testing.T, cfg config) string {
	t.Helper()
	if cfg.mem == nil {
		t.Skip("counts the versions of the head in the store in memory")
	}
	_, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	return history.Layout{Path: path}.Head()
}

// An empty database whose staging holds a write of the replica that is
// not the one in the tail (another branch, from the disk an image of this
// one went on with): the disk does not hold the tail (E), so with the
// option for an empty database the start takes the replica over (table
// two, row 6). The fill restores the end of its head two, which took the
// tail in from the log, and uploads nothing of the staging: the file of
// the other branch goes aside.
func TestStartFillConflictingStaged(t *testing.T) {
	base := testConfig(t)
	cfgA, cntA := countingStore(t, base)
	a := filepath.Join(t.TempDir(), "app.db")
	setUp(t, a)
	ra := newReplica(t, a, cfgA)
	run(t, ra.db, "INSERT INTO t VALUES (1)")
	syncNow(t, ra)
	end := head(t, cfgA).End.TXID
	// b is an image of the disk of a as it is now.
	b := filepath.Join(t.TempDir(), "app.db")
	copyDir(t, filepath.Dir(b), filepath.Dir(a))
	// a stages a write it does not upload.
	cntA.down.Store(1)
	run(t, ra.db, "INSERT INTO t VALUES (3)")
	failClose(t, cntA, ra)
	mine, err := os.ReadFile(stagedName(a, end+1))
	if err != nil {
		t.Fatalf("the staged file of a: %v", err)
	}
	// b goes on from the image, and its PUT of the next TXID lands in the
	// tail after its head. It goes through the store of a: the image holds
	// the state file of a, which names the URL of that store, and a store
	// of its own on MinIO is another proxy at another URL.
	rb := newReplica(t, b, cfgA)
	cntA.down.Store(1)
	run(t, rb.db, "INSERT INTO t VALUES (2)")
	failClose(t, cntA, rb)
	theirs, err := os.ReadFile(stagedName(b, end+1))
	if err != nil {
		t.Fatalf("the staged file of b: %v", err)
	}
	putTail(t, base, theirs)
	want := dump(t, b)
	// a loses its database, not its staging.
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(a + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	ra = newReplica(t, a, cfgA.with(AlwaysTakeOver()))
	if got := ra.Status().Latest.TXID; got != end+1 {
		t.Fatalf("the replica ends at TXID %d, want %d", got, end+1)
	}
	if err := ra.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dump(t, a); got != want {
		t.Fatalf("a holds\n%s\nwant the state of b\n%s", got, want)
	}
	if _, err := os.Stat(stagedName(a, end+1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the staged file of a is still staged: %v", err)
	}
	if !slices.Contains(asideFiles(t, a), capture.FileName(end+1, end+1)) {
		t.Fatalf("aside: %v, want the staged file of a", asideFiles(t, a))
	}
	sum := sha256.Sum256(mine)
	c, _, err := base.store().open()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys(t, base) {
		if body, _, err := c.GetObject(context.Background(), k, 64<<20); err == nil && sha256.Sum256(body) == sum {
			t.Fatalf("the staged file of a went up at %s", k)
		}
	}
}
