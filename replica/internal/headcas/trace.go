// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import "sync/atomic"

// FileChangeKind is what a FileChange did.
type FileChangeKind int

const (
	// FileWritten: the file Path was made, or emptied when it was there,
	// and holds Data. Its bytes are not synced.
	FileWritten FileChangeKind = iota
	// FileSync: the file Path was synced.
	FileSync
	// FileRename: the file Path got the name To, in place of the file that
	// had it.
	FileRename
	// FileDirSync: the folder Path was synced. The files renamed in it have
	// their names on disk.
	FileDirSync
)

// FileChange is one thing SaveState did to a file of the folder of the
// state file, or to the folder.
type FileChange struct {
	Kind FileChangeKind
	Path string
	To   string // for FileRename
	Data []byte // for FileWritten
}

var trace atomic.Pointer[func(FileChange)]

// SetTrace has SaveState tell f what it does to the files, once it is
// done: the new file written, synced and renamed over the state file, and
// the sync of the folder after. It is for tests that play a power loss: a
// file is on disk as it was at its last sync, and has a name once the
// folder is synced after it got it. nil turns it off.
func SetTrace(f func(FileChange)) {
	if f == nil {
		trace.Store(nil)
		return
	}
	trace.Store(&f)
}

func tell(c FileChange) {
	if p := trace.Load(); p != nil {
		(*p)(c)
	}
}
