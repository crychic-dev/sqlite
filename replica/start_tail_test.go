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
	"strings"
	"testing"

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
