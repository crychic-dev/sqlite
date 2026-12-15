// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// The folder aside, <db>-replica/aside/, holds the files of the staging
// folder that the replicator neither uploads nor removes: staged files that
// are not of this database (another replica, another branch, damaged, not
// readable), and those a database put back or copied in leaves behind. Each
// move makes a folder of its own, aside/<time>-<why>/, and moves the files
// in by name, as they are. Nothing reads them again and nothing removes
// them: they are for a person to look at or delete.

// AsideDir is the folder aside of the database path.
func AsideDir(path string) string { return filepath.Join(path+"-replica", "aside") }

// An Aside is a file moved aside, and why.
type Aside struct {
	Name string // the base name it had and has
	Why  string
}

// Moved is the files one move put aside, and the folder.
type Moved struct {
	Dir   string
	Files []Aside
}

// moveAside moves the files of folder from, by base name, into a new
// folder aside of the database path named after now and why. It is durable
// before it returns: the folder aside and the new folder are synced in the
// folder above them before a file moves, and once the files moved, the new
// folder, the replica folder and from are synced. A file whose name is
// taken in the new folder is a bug: nothing is written over. Moving no file
// makes no folder.
func moveAside(path, from, why string, files []Aside, now time.Time) (Moved, error) {
	if len(files) == 0 {
		return Moved{}, nil
	}
	top := filepath.Join(path + "-replica")
	aside := AsideDir(path)
	if err := os.Mkdir(aside, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return Moved{}, err
	}
	if err := syncDir(top); err != nil {
		return Moved{}, err
	}
	base := now.UTC().Format("20060102T150405.000Z") + "-" + why
	var dir string
	for i := 0; ; i++ {
		dir = filepath.Join(aside, base)
		if i > 0 {
			dir = filepath.Join(aside, fmt.Sprintf("%s-%d", base, i))
		}
		err := os.Mkdir(dir, 0o755)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrExist) || i == 1000 {
			return Moved{}, err
		}
	}
	if err := syncDir(aside); err != nil {
		return Moved{Dir: dir}, err
	}
	m := Moved{Dir: dir}
	var err error
	for _, f := range files {
		src, dst := filepath.Join(from, f.Name), filepath.Join(dir, f.Name)
		if err = moveFS(src, dst); err != nil {
			break
		}
		tell(ChangeRename, src, dst)
		m.Files = append(m.Files, f)
	}
	for _, d := range []string{dir, top, from} {
		if serr := syncDir(d); err == nil {
			err = serr
		}
	}
	return m, err
}
