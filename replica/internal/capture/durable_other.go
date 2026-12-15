// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !windows

package capture

import "os"

// renameFS is rename.
func renameFS(from, to string) error { return os.Rename(from, to) }

// fsyncDir is syncDir: an fsync of the folder.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// keepFS gives the file from the name to, which must not be taken: a link,
// then the removal of from. A crash in between leaves both names of one
// file, which a start sorts out, each name by its bytes. A name taken fails with an
// error that is fs.ErrExist.
func keepFS(from, to string) error {
	if err := os.Link(from, to); err != nil {
		return err
	}
	return os.Remove(from)
}
