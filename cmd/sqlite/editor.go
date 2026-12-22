// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"io"
	"os"
	"sync"
	"time"

	"github.com/liustack/sqlite/internal/lineedit"

	"golang.org/x/term"
)

// An editor reads the lines of an interactive session on a terminal, with
// line editing and the history of history.go: the arrow keys move in the
// line and through the history. It puts the terminal in raw mode only
// while it reads a line, so that Ctrl-C while a statement runs is SIGINT,
// which interrupts the statement, and Ctrl-C at the prompt is a key, which
// clears the line.
type editor struct {
	in    io.Reader
	out   io.Writer
	lines *lineedit.Editor
	modes modes

	// mu guards reading, a line is read, and changed, the terminal is not
	// in the mode it had before the first line, so that a signal can put
	// it back too.
	mu               sync.Mutex
	reading, changed bool
}

// modes puts the terminal in the mode for each part of a session: raw while
// a line is read, ahead while a statement runs, and before as it was before
// the first line.
type modes struct {
	raw           func() error
	ahead, before func()
}

// newEditor is the editor of the terminal of the files in and out.
func newEditor(in, out *os.File, hist lineedit.History) *editor {
	e := &editor{in: ttyInput{in}, out: out, lines: lineedit.New(in, out, hist), modes: terminalModes(int(in.Fd()))}
	outFd := int(out.Fd())
	e.lines.Size = func() int {
		w, _, err := term.GetSize(outFd)
		if err != nil {
			return 0
		}
		return w
	}
	return e
}

// Read is the input read as it comes, for a session that reads it without
// prompts.
func (e *editor) Read(p []byte) (int, error) { return e.in.Read(p) }

// A ttyInput is the terminal as an input read a line at a time. The end of
// the terminal, a window that is closed, reads as Ctrl-D does, which ends
// the input: here it is an error, so that half a statement does not run.
type ttyInput struct{ f *os.File }

func (t ttyInput) Read(p []byte) (int, error) {
	n, err := t.f.Read(p)
	if err == io.EOF && hungUp(int(t.f.Fd())) {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// ReadLine reads a line after prompt. Ctrl-C clears the line and asks
// again, Ctrl-D on an empty line is the end of the input.
func (e *editor) ReadLine(prompt string) (string, error) {
	e.mu.Lock()
	err := e.modes.raw()
	e.reading, e.changed = err == nil, e.changed || err == nil
	e.mu.Unlock()
	if err != nil {
		return "", err
	}
	defer func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.reading {
			e.reading = false
			e.modes.ahead()
		}
	}()
	return e.lines.ReadLine(prompt)
}

// restore puts the terminal in the mode it had before the first line, and
// ends that it marks what is pasted. A signal that ends the process calls it
// too: it waits no longer than a moment for a terminal that takes no output.
func (e *editor) restore() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.changed {
		e.modes.before()
		e.reading, e.changed = false, false
		written := make(chan struct{})
		go func() {
			io.WriteString(e.out, lineedit.PasteOff)
			close(written)
		}()
		select {
		case <-written:
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// interrupted drops what was typed ahead, at Ctrl-C while a statement runs:
// the terminal drops what it holds, and the editor may hold the start of it.
func (e *editor) interrupted() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.reading {
		e.lines.Drop()
	}
}
