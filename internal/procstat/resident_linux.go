// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package procstat

import (
	"bytes"
	"os"
	"strconv"
)

// Resident is the memory of the process in RAM now, in bytes: the second
// number of /proc/self/statm, in pages.
func Resident() (int64, error) {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, err
	}
	f := bytes.Fields(b)
	if len(f) < 2 {
		return -1, nil
	}
	n, err := strconv.ParseInt(string(f[1]), 10, 64)
	if err != nil {
		return 0, err
	}
	return n * int64(os.Getpagesize()), nil
}
