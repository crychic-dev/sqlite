// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
)

func TestStateRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "writer")
	if _, ok, err := LoadState(path); ok || err != nil {
		t.Fatalf("no file: ok %v, %v", ok, err)
	}
	s := State{
		Lineage: history.ID{1}, URL: "s3://b/p", Replica: history.ID{2}, Epoch: 3, End: 40,
		Creating: &Creating{URL: "s3://b/q", Replica: history.ID{4}},
		Base:     &Base{Version: 7, SHA256: history.Digest{5}},
		// Bytes JSON would write otherwise in a string: they come back
		// the same.
		Attempts: [][]byte{[]byte(`{"host":"a<b>&c"}`), []byte("\x00\xff")},
	}
	if err := SaveState(path, s); err != nil {
		t.Fatal(err)
	}
	got, ok, err := LoadState(path)
	if !ok || err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("got %+v %v %v, want %+v", got, ok, err, s)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("the temporary file is left: %v", err)
	}
	// A state file that does not read is an error, never a new lineage.
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadState(path); err == nil {
		t.Error("a broken state file read with no error")
	}
	if err := os.WriteFile(path, []byte(`{"format":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadState(path); err == nil {
		t.Error("a state file with no lineage read with no error")
	}
}
