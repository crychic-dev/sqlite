// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/lineedit"
)

// chunks gives its strings one a Read, as a terminal gives what was typed.
type chunks []string

func (c *chunks) Read(p []byte) (int, error) {
	if len(*c) == 0 {
		return 0, io.EOF
	}
	n := copy(p, (*c)[0])
	if n < len((*c)[0]) {
		(*c)[0] = (*c)[0][n:]
	} else {
		*c = (*c)[1:]
	}
	return n, nil
}

// testEditor is an editor on typed input, and the modes it put the terminal
// in.
func testEditor(hist *history, typed ...string) (*editor, *bytes.Buffer, *[]string) {
	in := chunks(typed)
	out := &bytes.Buffer{}
	var set []string
	mode := func(name string) func() { return func() { set = append(set, name) } }
	raw := mode("raw")
	return &editor{
		in:    &in,
		out:   out,
		lines: lineedit.New(&in, out, hist),
		modes: modes{func() error { raw(); return nil }, mode("ahead"), mode("before")},
	}, out, &set
}

func readLines(t *testing.T, e *editor) []string {
	t.Helper()
	var got []string
	for {
		line, err := e.ReadLine("sqlite> ")
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
	}
}

func TestEditor(t *testing.T) {
	hist := loadHistory("")
	e, out, modes := testEditor(hist,
		"SELECT 1;\r",
		"SELECT junk", "\x03", "SELECT 2;\r",
		"x\x03SELECT 3;\r\x03",
		"\x1b[A\x1b[A\r", // up twice: the line before the last
		"SELECT 4\x1b[D\x1b[D\x7f\r",
		"abc\x04\r", // Ctrl-D in a line is not the end
		"\x04",
	)
	got := readLines(t, e)
	want := []string{"SELECT 1;", "SELECT 2;", "SELECT 3;", "SELECT 2;", "SELEC 4", "abc"}
	if !slices.Equal(got, want) {
		t.Errorf("lines %q, want %q", got, want)
	}
	if n := strings.Count(out.String(), "^C\r\n"); n != 3 {
		t.Errorf("%d ^C in the output, want 3: %q", n, out.String())
	}
	e.restore()
	e.restore()
	if want := append(slices.Repeat([]string{"raw", "ahead"}, len(want)+1), "before"); !slices.Equal(*modes, want) {
		t.Errorf("modes %q, want %q", *modes, want)
	}
	if h := hist.lines; !slices.Equal(h, want) {
		t.Errorf("history %q, want %q", h, want)
	}
}

// Ctrl-C while a statement runs drops the lines the editor read ahead.
func TestEditorInterrupted(t *testing.T) {
	e, _, _ := testEditor(loadHistory(""), "SELECT 1;\rSELECT 2;\rSELE", "SELECT 3;\r")
	if line, err := e.ReadLine("> "); line != "SELECT 1;" || err != nil {
		t.Fatal(line, err)
	}
	e.interrupted()
	if got := readLines(t, e); !slices.Equal(got, []string{"SELECT 3;"}) {
		t.Errorf("lines %q", got)
	}
}

func TestHistoryFile(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		name, file string
		lines      []string
		added      string // the file after Add of "SELECT 'a b';"
	}{
		{"none", "", nil, "SELECT 'a b';\n"},
		{"readline", "SELECT 1;\n.tables\n", []string{"SELECT 1;", ".tables"}, "SELECT 1;\n.tables\nSELECT 'a b';\n"},
		{"libedit", "_HiStOrY_V2_\nSELECT\\0401;\n.mode\\040csv\\134\\\\\n", []string{"SELECT 1;", `.mode csv\\`},
			"_HiStOrY_V2_\nSELECT\\0401;\n.mode\\040csv\\134\\\\\nSELECT\\040'a\\040b';\n"},
	} {
		path := filepath.Join(dir, c.name)
		if c.file != "" {
			os.WriteFile(path, []byte(c.file), 0o600)
		}
		h := loadHistory(path)
		if !slices.Equal(h.lines, c.lines) {
			t.Errorf("%s: read %q, want %q", c.name, h.lines, c.lines)
		}
		h.Add("SELECT 'a b';")
		h.Add("")
		b, _ := os.ReadFile(path)
		if string(b) != c.added {
			t.Errorf("%s: file %q, want %q", c.name, b, c.added)
		}
		if h.Len() != len(c.lines)+1 || h.At(0) != "SELECT 'a b';" {
			t.Errorf("%s: %d entries, the last %q", c.name, h.Len(), h.At(0))
		}
	}

	// The file is cut to the last historyMax entries at the end.
	path := filepath.Join(dir, "long")
	var b strings.Builder
	for i := range historyMax + 10 {
		b.WriteString(strings.Repeat("x", i%7) + "\n")
	}
	os.WriteFile(path, []byte(b.String()), 0o600)
	h := loadHistory(path)
	h.Add("last")
	h.close()
	if h2 := loadHistory(path); len(h2.lines) != historyMax || h2.inFile != historyMax || h2.At(0) != "last" {
		t.Errorf("after close: %d entries, %d in the file, the last %q", len(h2.lines), h2.inFile, h2.At(0))
	}
}

func TestVis(t *testing.T) {
	for _, s := range []string{"", "a b\tc\nd", `\ \\ \040`, "\x01\x7f é"} {
		if got := unvis(vis(s)); got != s {
			t.Errorf("unvis(vis(%q)) = %q", s, got)
		}
	}
	if got := unvis(`a\^A\M-a\s\x`); got != "a\x01\xe1 \\x" {
		t.Errorf("unvis = %q", got)
	}
}

func TestHistoryPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("SQLITE_HISTORY", "")
	t.Setenv("XDG_STATE_HOME", "")
	if got, want := historyPath(), filepath.Join(home, ".sqlite_history"); got != want {
		t.Errorf("historyPath() = %q, want %q", got, want)
	}
	if os.PathSeparator == '/' {
		state := filepath.Join(home, ".local", "state")
		os.MkdirAll(state, 0o700)
		os.WriteFile(filepath.Join(state, "sqlite_history"), nil, 0o600)
		if got, want := historyPath(), filepath.Join(state, "sqlite_history"); got != want {
			t.Errorf("historyPath() = %q, want %q", got, want)
		}
	}
	t.Setenv("SQLITE_HISTORY", "/x/h")
	if got := historyPath(); got != "/x/h" {
		t.Errorf("historyPath() = %q with SQLITE_HISTORY", got)
	}
}

// The cut at the end keeps what other sessions added to the file since this
// one read it, goes through a file of its own beside it, and cuts the file
// a link names, leaving the link.
func TestHistoryCut(t *testing.T) {
	long := func(t *testing.T, path string) {
		var b strings.Builder
		for i := range historyMax + 10 {
			fmt.Fprintf(&b, "line %d\n", i)
		}
		if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(t *testing.T, path, last string) {
		t.Helper()
		h := loadHistory(path)
		if h.inFile != historyMax || h.At(0) != last {
			t.Errorf("after close: %d entries in the file, the last %q", h.inFile, h.At(0))
		}
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "history")
	long(t, path)
	h := loadHistory(path)
	h.Add("mine")
	// Another session adds a line after this one read the file.
	other := loadHistory(path)
	other.Add("theirs")
	// What was the name of the file beside it is taken.
	if err := os.Mkdir(path+".tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	h.close()
	check(t, path, "theirs")
	if names, _ := os.ReadDir(dir); len(names) != 2 {
		t.Errorf("files left: %v", names)
	}

	if runtime.GOOS == "windows" {
		return // a link needs a privilege
	}
	target := filepath.Join(dir, "target")
	long(t, target)
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	h = loadHistory(link)
	h.Add("by the link")
	h.close()
	if fi, err := os.Lstat(link); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the link is gone: %v %v", fi, err)
	}
	check(t, target, "by the link")
}
