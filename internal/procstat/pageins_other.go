// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !darwin && !linux

package procstat

// PageIns is how many page faults of the process read the disk so far, -1:
// only darwin and linux are read.
func PageIns() (int64, error) { return -1, nil }
