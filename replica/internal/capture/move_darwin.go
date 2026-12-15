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

// moveFS renames from to to, which must not be taken: renamex_np with
// RENAME_EXCL. A name taken fails with an error that is fs.ErrExist. A
// file system that does not take the flag gets a link and the removal of
// from (keepFS).
func moveFS(from, to string) error {
	err := unix.RenamexNp(from, to, unix.RENAME_EXCL)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EINVAL) {
		return keepFS(from, to)
	}
	if err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	return nil
}
