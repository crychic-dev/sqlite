// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !linux

package replica

import "testing"

// openUnder is the files this process has open in the folder dir: only
// linux lists them, here none are known.
func openUnder(t testing.TB, dir string) []string { return nil }
