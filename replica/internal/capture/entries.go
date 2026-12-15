// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// An Entry is a file of the staging folder as a start found it: a staged
// file, a kept one, or one whose name or bytes do not read as either. The
// temporary files of a write that did not finish (.tmp) are not entries.
type Entry struct {
	Name string // its base name
	Kept bool   // it has a kept name (KeptName)
	// File is the staged file, when Err is nil: its name parses, and the
	// file read whole checks (lsr.Verify, and the SHA-256 its trailer holds),
	// its header saying the TXIDs of its name.
	File StagedFile
	// SHA256 is of the whole file, when Err is nil.
	SHA256 [sha256.Size]byte
	// Err says why the file is not a staged file that checks.
	Err error
}

// errUnnamed is the Err of an entry whose name is not one a staged or kept
// file has.
var errUnnamed = errors.New("not the name of a staged file")

// entries reads every file of the staging folder dir whole, in TXID order
// (the entries that do not parse last, by name). A folder that is not there
// is an empty one. A folder that cannot be listed, or a file that cannot be
// opened or read for another reason than its bytes, fails: nothing is
// decided on what could not be read.
func entries(dir string) ([]Entry, error) {
	list, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	var out []Entry
	for _, e := range list {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			continue
		}
		en := Entry{Name: name}
		staged := name
		if s, ok := strings.CutSuffix(name, keptSuffix); ok {
			en.Kept, staged = true, s
		}
		min, max, ok := parseName(staged)
		if !ok || !e.Type().IsRegular() {
			en.Err = errUnnamed
			out = append(out, en)
			continue
		}
		en.File, en.SHA256, en.Err, err = checkStaged(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		if en.Err == nil && (en.File.Min() != min || en.File.TXID() != max) {
			en.Err = fmt.Errorf("it holds TXIDs %d to %d", en.File.Min(), en.File.TXID())
		}
		out = append(out, en)
	}
	slices.SortStableFunc(out, func(a, b Entry) int {
		if (a.Err == nil) != (b.Err == nil) {
			if a.Err == nil {
				return -1
			}
			return 1
		}
		if a.Err != nil {
			return cmp.Compare(a.Name, b.Name)
		}
		return cmp.Or(cmp.Compare(a.File.TXID(), b.File.TXID()), cmp.Compare(a.Name, b.Name))
	})
	return out, nil
}

// checkStaged reads the file name whole: its staged file and SHA-256 when
// it checks, bad saying why when its bytes do not. err is an error of the
// file system.
func checkStaged(name string) (f StagedFile, sum [sha256.Size]byte, bad, err error) {
	file, err := os.Open(name)
	if err != nil {
		return f, sum, nil, err
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		return f, sum, nil, err
	}
	h := sha256.New()
	var r errReader
	r.r = file
	hdr, s, verr := lsr.Verify(bufio.NewReaderSize(io.TeeReader(&r, h), 1<<20))
	if r.err != nil {
		return f, sum, nil, r.err
	}
	if verr != nil {
		return f, sum, verr, nil
	}
	// Verify reads to the end of the trailer: what follows is not of the
	// file.
	if n, err := io.Copy(h, &r); err != nil {
		return f, sum, nil, err
	} else if n > 0 || s.Size != st.Size() {
		return f, sum, fmt.Errorf("%d bytes, the file ends at %d", st.Size(), s.Size), nil
	}
	copy(sum[:], h.Sum(nil))
	return StagedFile{Header: hdr, Post: s.Post, Size: s.Size, Name: name}, sum, nil, nil
}

// errReader keeps the error of the reads of r that are not its end, so
// that a read that failed is not taken for damaged bytes.
type errReader struct {
	r   io.Reader
	err error
}

func (e *errReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && err != io.EOF && e.err == nil {
		e.err = err
	}
	return n, err
}
