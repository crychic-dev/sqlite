// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Command sqlite is a command line shell for SQLite databases, close to the
// sqlite3 shell, that runs every statement through the driver
// github.com/liustack/sqlite: beside a server of the driver it writes with
// no "database is locked", it keeps a replicated database replicated, and
// the functions of every package of ext/ are there, and the tokenizers
// multilingual1 and chinese1 for full-text search. It needs no C compiler
// to build:
//
//	go install github.com/liustack/sqlite/cmd/sqlite@latest
//
// Usage:
//
//	sqlite [OPTIONS] [FILENAME [SQL...]]
//
// On a terminal the line can be edited, and the arrow keys go through the
// history, which is kept where sqlite3 keeps it (~/.sqlite_history, or the
// file SQLITE_HISTORY names) so that both shells share it. Ctrl-C clears
// the line, or interrupts the statement that runs, and Ctrl-D ends.
//
// See package github.com/liustack/sqlite/shell for what it does.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/chinese" // the dictionary of the tokenizer chinese1
	"github.com/liustack/sqlite/ext/csv"
	"github.com/liustack/sqlite/ext/hash"
	"github.com/liustack/sqlite/ext/regexp"
	"github.com/liustack/sqlite/ext/series"
	"github.com/liustack/sqlite/ext/stats"
	"github.com/liustack/sqlite/ext/unicode"
	"github.com/liustack/sqlite/ext/uuid"
	"github.com/liustack/sqlite/ext/vec"
	"github.com/liustack/sqlite/shell"

	"golang.org/x/term"
)

const usage = `Usage: sqlite [OPTIONS] [FILENAME [SQL...]]
FILENAME is the name of an SQLite database. A new database is created
if the file does not previously exist. Defaults to :memory:.
With -words NAME=FILE the tokenizer chinese1 has the words of FILE, one a
line, as the set NAME: what a table made with words of a program needs.
`

func main() {
	tty := term.IsTerminal(int(os.Stdin.Fd()))
	var in io.Reader = os.Stdin
	if tty {
		in = ttyInput{os.Stdin}
	}
	done := func() {}
	if tty && term.IsTerminal(int(os.Stdout.Fd())) {
		// A line editor, with the history sqlite3 keeps.
		undoVT := enableVT(os.Stdout)
		hist := loadHistory(historyPath())
		ed := newEditor(os.Stdin, os.Stdout, hist)
		in = ed
		sig := make(chan os.Signal, 1)
		// Notify with no signal would take every signal.
		if sigs := endSignals(); len(sigs) > 0 {
			signal.Notify(sig, sigs...)
			go func() {
				s := <-sig
				ed.restore()
				undoVT()
				reraise(s)
			}()
		}
		done = func() {
			ed.restore()
			signal.Stop(sig)
			hist.close()
			undoVT()
		}
	}
	code := run(os.Args[1:], in, os.Stdout, os.Stderr, tty)
	done()
	// A file system may say only as the file closes that what was written
	// to it is lost.
	if err := os.Stdout.Close(); err != nil && code == 0 {
		fmt.Fprintf(os.Stderr, "Error: cannot write to stdout: %v\n", err)
		code = 1
	}
	os.Exit(code)
}

// run runs the command with args and gives its exit status. tty says stdin
// is a terminal.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer, tty bool) int {
	file, rest, readonly, help, words := parse(args)
	if help {
		io.WriteString(stdout, usage)
	}
	for _, spec := range words {
		if err := addWords(spec); err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", err)
			return 1
		}
	}
	showVersion := slices.Contains(rest, "-version") || slices.Contains(rest, "--version")
	if showVersion {
		file = ":memory:" // nothing to open
	}
	// The connector opens nothing: the shell connects once it has read
	// its options, so that one it refuses leaves no file behind.
	c, err := sqlite.NewConnector(dsn(file, readonly),
		csv.Option(), hash.Option(), regexp.Option(), series.Option(),
		stats.Option(), unicode.Option(), uuid.Option(), vec.Option())
	if err != nil {
		fmt.Fprintf(stderr, "Error: unable to open database \"%s\": %v\n", file, err)
		return 1
	}
	db := sql.OpenDB(c)
	defer db.Close()
	ctx := context.Background()
	if tty {
		// Before the options, so that -batch overrides it.
		rest = append([]string{"-interactive"}, rest...)
		// Ctrl-C interrupts the statement that runs, not the shell.
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt)
		defer signal.Stop(sig)
		interrupt := make(chan struct{})
		go func() {
			for range sig {
				if ed, ok := stdin.(*editor); ok {
					ed.interrupted()
				}
				select {
				case interrupt <- struct{}{}:
				default:
				}
			}
		}()
		ctx = shell.WithInterrupt(ctx, interrupt)
	}
	err = shell.Run(ctx, db, rest, stdin, stdout, stderr)
	var exit *shell.ExitError
	switch {
	case errors.As(err, &exit):
		return exit.Code
	case err != nil:
		fmt.Fprintf(stderr, "Error: %v\n", err)
		return 1
	}
	if showVersion {
		fmt.Fprintf(stdout, "liustack/sqlite %s\n", version())
	}
	return 0
}

// version is the version of the module the command was built from: the tag
// for go install of a version or a build of a release, else what go build
// stamps.
func version() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "(devel)"
}

// valueOptions are the options of the sqlite3 shell that take values, and
// how many: what follows one is not the file name, also for an option the
// shell does not have.
var valueOptions = map[string]int{
	"cmd": 1, "cmdline-edit": 1, "escape": 1, "heap": 1, "init": 1, "lookaside": 2,
	"maxsize": 1, "mmap": 1, "newline": 1, "nonce": 1, "nullvalue": 1, "pagecache": 2,
	"screenwidth": 1, "separator": 1, "sorterref": 1, "threadsafe": 1, "vfs": 1,
}

// parse finds the file name in args, the first argument that is not an
// option or the value of one, and gives the other arguments in their order
// for the shell. It reads -readonly and -help, which the command needs
// before it opens the file, and leaves them for the shell too. -words is
// the command's own: its values are words, and the shell does not get it.
func parse(args []string) (file string, rest []string, readonly, help bool, words []string) {
	file = ":memory:"
	found, options := false, true
	for i := 0; i < len(args); i++ {
		a := args[i]
		if options && a == "--" {
			options = false
			rest = append(rest, a)
			continue
		}
		if !options || !strings.HasPrefix(a, "-") || a == "-" {
			if found {
				rest = append(rest, a)
			} else {
				file, found = a, true
			}
			continue
		}
		name := strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-")
		if name == "words" {
			// Without a value it is an empty one, which addWords refuses.
			spec := ""
			if i+1 < len(args) {
				i++
				spec = args[i]
			}
			words = append(words, spec)
			continue
		}
		rest = append(rest, a)
		for n := valueOptions[name]; n > 0 && i+1 < len(args); n-- {
			i++
			rest = append(rest, args[i])
		}
		switch name {
		case "readonly":
			readonly = true
		case "help":
			help = true
		}
	}
	return file, rest, readonly, help, words
}

// addWords gives the tokenizer chinese1 the words of a file, one a line, as
// the set of a name: spec is NAME=FILE. The set is named by its words, as
// chinese.Words names it in the program, so the file must hold the words
// the table was made with.
func addWords(spec string) error {
	name, file, ok := strings.Cut(spec, "=")
	if !ok || name == "" || file == "" {
		return errors.New("-words wants NAME=FILE: the name of a set of words of the tokenizer chinese1 and the file of its words, one a line")
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return fmt.Errorf("-words: %v", err)
	}
	// A file with no word in it is one in another encoding, or the wrong
	// file: its set would be the empty one, and say nothing.
	if !utf8.Valid(b) {
		return fmt.Errorf("-words: %s is not UTF-8: save the file as UTF-8", file)
	}
	set, err := chinese.Words(name, slices.Collect(strings.Lines(string(b))))
	if err != nil {
		return fmt.Errorf("-words %s: %v", spec, err)
	}
	if none, _ := chinese.Words(name, nil); set == none {
		return fmt.Errorf("-words: %s has no Chinese word of two characters or more", file)
	}
	return nil
}

// dsn is the name the driver opens file with. A database that holds
// something keeps its journal mode (_pragma=journal_mode with no value):
// the command looks at a file, and turning it to WAL would stay after it.
// A new or empty file gets the driver's, WAL. A file: URI is opened as it
// says. With readonly the file is opened read-only.
func dsn(file string, readonly bool) string {
	if strings.HasPrefix(file, "file:") {
		switch {
		case !readonly:
			return file
		case strings.Contains(file, "?"):
			return file + "&mode=ro"
		}
		return file + "?mode=ro"
	}
	var params []string
	if readonly {
		params = append(params, "mode=ro")
	}
	if fi, err := os.Stat(file); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 && file != ":memory:" {
		params = append(params, "_pragma=journal_mode")
	}
	if len(params) == 0 {
		return file
	}
	p := filepath.ToSlash(file)
	if filepath.VolumeName(file) != "" {
		p = "/" + p
	}
	p = strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(p)
	return "file:" + p + "?" + strings.Join(params, "&")
}
