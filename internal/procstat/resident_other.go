// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !linux

package procstat

// Resident is the memory of the process in RAM now, -1: only linux is
// read.
func Resident() (int64, error) { return -1, nil }
