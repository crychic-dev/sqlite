// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/history"
)

// ChangeKind is what a Change did.
type ChangeKind int

const (
	// ChangeCreate: the file was made, or emptied when it was there.
	ChangeCreate ChangeKind = iota
	// ChangeWritten: the file holds all its bytes. They are not synced.
	ChangeWritten
	// ChangeSync: the file was synced.
	ChangeSync
	// ChangeRename: the file Path got the name To, in place of the file
	// that had it.
	ChangeRename
	// ChangeRemove: the file was removed.
	ChangeRemove
	// ChangeDirSync: the folder Path was synced. The files made in it,
	// renamed in it and removed from it are on disk.
	ChangeDirSync
)

// Change is one thing the capturer did to a file of its staging folder, or
// to the folder (SetTrace).
type Change struct {
	Kind ChangeKind
	Path string
	To   string // for ChangeRename
}

// trace is the function SetTrace set, nil when none is.
var trace atomic.Pointer[func(Change)]

// SetTrace has the capturers tell f what they do to the staged files and to
// the mark of a fill (WriteFill, DropFill): each file made, written,
// synced, renamed and removed, and each sync of a folder, once it is done.
// It is for tests that play a power loss: a file is on disk as it was at
// its last sync, and has a name once the folder is synced after it got it. f is called from every goroutine that stages or
// removes a file. Not told: the folders made, the time set on a file, the
// lock file, snapshots and what a compaction writes. nil turns it off.
func SetTrace(f func(Change)) {
	if f == nil {
		trace.Store(nil)
		return
	}
	trace.Store(&f)
}

// keepTrace is the function SetKeepTrace set, nil when none is.
var keepTrace atomic.Pointer[func(string, history.Keep)]

// SetKeepTrace has the capturers tell f each verdict of the maintenance
// table (history.KeepIn) on a file of the staging folder, by its path,
// before they carry it out. It is for tests that check every change of the
// staging folder follows a verdict. nil turns it off.
func SetKeepTrace(f func(path string, k history.Keep)) {
	if f == nil {
		keepTrace.Store(nil)
		return
	}
	keepTrace.Store(&f)
}

// decideKeep is the verdict of the maintenance table on the file path for in,
// told to the function of SetKeepTrace.
func decideKeep(path string, in history.KeepIn) (history.Keep, error) {
	v, err := history.Decide(in)
	if err != nil {
		return v, err
	}
	if p := keepTrace.Load(); p != nil {
		(*p)(path, v)
	}
	return v, nil
}

func tell(kind ChangeKind, path, to string) {
	if p := trace.Load(); p != nil {
		(*p)(Change{Kind: kind, Path: path, To: to})
	}
}

// remove removes the staged file name.
func remove(name string) error {
	err := os.Remove(name)
	if err == nil {
		tell(ChangeRemove, name, "")
	}
	return err
}

// rename moves a staged file to its name. syncDir makes it durable.
func rename(from, to string) error {
	err := renameFS(from, to)
	if err == nil {
		tell(ChangeRename, from, to)
	}
	return err
}

// place gives the file from the name to, which must not be taken (moveFS):
// a file there is never written over.
func place(from, to string) error {
	err := moveFS(from, to)
	if err == nil {
		tell(ChangeRename, from, to)
	}
	return err
}

// keepName gives the staged file name its KeptName, never over a file there
// (keepFS).
func keepName(name string) error {
	err := keepFS(name, KeptName(name))
	if err == nil {
		tell(ChangeRename, name, KeptName(name))
	}
	return err
}

// syncDirFS is syncDir: it syncs the folder dir.
func syncDirFS(dir string) error {
	if ioWatch.Load() != nil {
		defer watchIO(dir, vfs.OpSync, beginIO(dir, vfs.OpSync))
	}
	err := fsyncDir(dir)
	if err == nil {
		tell(ChangeDirSync, dir, "")
	}
	return err
}

// ioWatch is what SetIOWatch set, nil when nothing is.
var ioWatch atomic.Pointer[ioWatchers]

type ioWatchers struct {
	ended func(path string, op vfs.Op, start time.Time, took time.Duration)
	began func(path string, op vfs.Op, start time.Time)
}

// SetIOWatch is vfs.SetIOWatch for the calls of the capturers on files
// outside SQLite: the reads of the WAL and of the database file as they
// stage, the writes and syncs of the staged files, and the syncs of their
// folders. It is for tests that must tell a replica the disk held from
// one the code held. A nil ended turns both off.
func SetIOWatch(ended func(path string, op vfs.Op, start time.Time, took time.Duration), began func(path string, op vfs.Op, start time.Time)) {
	if ended == nil {
		ioWatch.Store(nil)
		return
	}
	ioWatch.Store(&ioWatchers{ended, began})
}

// beginIO tells SetIOWatch's began of op on path, and gives the start
// watchIO takes. Called as the argument of the deferred watchIO.
func beginIO(path string, op vfs.Op) time.Time {
	start := time.Now()
	if p := ioWatch.Load(); p != nil && p.began != nil {
		p.began(path, op, start)
	}
	return start
}

// watchIO tells SetIOWatch's ended of op on path, begun at start.
func watchIO(path string, op vfs.Op, start time.Time) {
	if p := ioWatch.Load(); p != nil {
		p.ended(path, op, start, time.Since(start))
	}
}

// nameOf is the name of the file r, "" when it is not one.
func nameOf(r any) string {
	if f, ok := r.(interface{ Name() string }); ok {
		return f.Name()
	}
	return ""
}

// reader is r, or with SetIOWatch set a reader that tells it of each read.
func reader(r io.ReaderAt) io.ReaderAt {
	if ioWatch.Load() != nil {
		return watchedReader{r, nameOf(r)}
	}
	return r
}

type watchedReader struct {
	r    io.ReaderAt
	name string
}

func (w watchedReader) ReadAt(p []byte, off int64) (int, error) {
	defer watchIO(w.name, vfs.OpRead, beginIO(w.name, vfs.OpRead))
	return w.r.ReadAt(p, off)
}

// syncFile is f.Sync, told to SetIOWatch.
func syncFile(f *os.File) error {
	if ioWatch.Load() != nil {
		defer watchIO(f.Name(), vfs.OpSync, beginIO(f.Name(), vfs.OpSync))
	}
	return f.Sync()
}

// writer is what writes to f: f, or with SetIOWatch set a writer that
// tells it of each write.
func writer(f *os.File) io.Writer {
	if ioWatch.Load() != nil {
		return watchedFile{f}
	}
	return f
}

type watchedFile struct{ f *os.File }

func (w watchedFile) Write(p []byte) (int, error) {
	defer watchIO(w.f.Name(), vfs.OpWrite, beginIO(w.f.Name(), vfs.OpWrite))
	return w.f.Write(p)
}
