// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import "sync/atomic"

var trace atomic.Pointer[func(path string, data []byte, synced bool)]

// SetTrace has SaveState tell f of each state file it wrote: with synced
// false once the file has its name, and again with synced true once the
// folder is synced after it. It is for tests that play a power loss: until
// the folder is synced the name may still be the file before. nil turns
// it off.
func SetTrace(f func(path string, data []byte, synced bool)) {
	if f == nil {
		trace.Store(nil)
		return
	}
	trace.Store(&f)
}

func tell(path string, data []byte, synced bool) {
	if p := trace.Load(); p != nil {
		(*p)(path, data, synced)
	}
}
