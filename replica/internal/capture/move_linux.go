// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// moveFS renames from to to, which must not be taken: renameat2 with
// RENAME_NOREPLACE. A name taken fails with an error that is fs.ErrExist. A
// file system that does not take the flag gets a link and the removal of
// from (keepFS).
func moveFS(from, to string) error {
	err := unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS) {
		return keepFS(from, to)
	}
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	return nil
}
