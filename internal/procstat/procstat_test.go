// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package procstat

import (
	"runtime"
	"testing"
)

// PageIns reads a count on darwin and linux that never goes down, and -1
// elsewhere.
func TestPageIns(t *testing.T) {
	a, err := PageIns()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		if a != -1 {
			t.Fatalf("PageIns %d on %s, want -1", a, runtime.GOOS)
		}
		return
	}
	b, err := PageIns()
	if err != nil {
		t.Fatal(err)
	}
	if a < 0 || b < a {
		t.Fatalf("PageIns %d then %d", a, b)
	}
}
