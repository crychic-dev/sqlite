// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package procstat

import "syscall"

// PageIns is how many page faults of the process read the disk so far:
// its major faults (ru_majflt of getrusage), of every thread, those that
// ended too.
func PageIns() (int64, error) {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		return 0, err
	}
	return u.Majflt, nil
}
