// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"os"

	"golang.org/x/sys/unix"
)

// identify is the identity of the file path: its device and inode, and its
// birth time.
func identify(path string) (fileIdentity, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return fileIdentity{}, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	return fileIdentity{Dev: uint64(uint32(st.Dev)), Ino: st.Ino, Birth: st.Btim.Sec*1e9 + st.Btim.Nsec}, nil
}
