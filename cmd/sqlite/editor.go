// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"slices"
	"sync"

	"golang.org/x/term"
)

// An editor reads the lines of an interactive session on a terminal, with
// line editing and the history of history.go: the arrow keys move in the
// line and through the history. It puts the terminal in raw mode only
// while it reads a line, so that Ctrl-C while a statement runs is SIGINT,
// which interrupts the statement, and Ctrl-C at the prompt is a key, which
// clears the line.
type editor struct {
	in   io.Reader
	out  io.Writer
	keys *keys
	t    *term.Terminal
	hist term.History
	// raw puts the terminal in raw mode and gives what takes it out, and
	// width is the width of the terminal, or 0 when not known.
	raw   func() (func(), error)
	width func() int

	// undo takes the terminal out of raw mode while it is in it, held
	// with mu, so that a signal can take it out too.
	mu   sync.Mutex
	undo func()
}

// newEditor is the editor of the terminal of the files in and out.
func newEditor(in, out *os.File, hist term.History) *editor {
	inFd, outFd := int(in.Fd()), int(out.Fd())
	e := &editor{in: in, out: out, hist: hist}
	e.raw = func() (func(), error) {
		st, err := term.MakeRaw(inFd)
		if err != nil {
			return nil, err
		}
		return func() { term.Restore(inFd, st) }, nil
	}
	e.width = func() int {
		w, _, err := term.GetSize(outFd)
		if err != nil {
			return 0
		}
		return w
	}
	e.start()
	return e
}

// start makes the line editor: again after Ctrl-C, which leaves the one
// before in the middle of a line.
func (e *editor) start() {
	if e.keys == nil {
		e.keys = &keys{r: e.in}
	}
	e.t = term.NewTerminal(struct {
		io.Reader
		io.Writer
	}{e.keys, e.out}, "")
	e.t.History = e.hist
}

// Read is the input read as it comes, for a session that reads it without
// prompts.
func (e *editor) Read(p []byte) (int, error) { return e.in.Read(p) }

// ReadLine reads a line after prompt. Ctrl-C clears the line and asks
// again, Ctrl-D on an empty line is the end of the input.
func (e *editor) ReadLine(prompt string) (string, error) {
	e.mu.Lock()
	undo, err := e.raw()
	if err != nil {
		e.mu.Unlock()
		return "", err
	}
	e.undo = undo
	e.mu.Unlock()
	defer e.restore()
	for {
		if w := e.width(); w > 0 {
			e.t.SetSize(w, 0)
		}
		e.t.SetPrompt(prompt)
		line, err := e.t.ReadLine()
		switch {
		case errors.Is(err, errCtrlC):
			io.WriteString(e.out, "^C\r\n")
			e.start()
			continue
		case errors.Is(err, term.ErrPasteIndicator):
			err = nil
		}
		return line, err
	}
}

// restore takes the terminal out of raw mode if it is in it. A signal that
// ends the process calls it too.
func (e *editor) restore() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.undo != nil {
		e.undo()
		e.undo = nil
	}
}

// errCtrlC is the error keys gives for Ctrl-C.
var errCtrlC = errors.New("^C")

// keys is the input of the line editor, with each Ctrl-C taken out and
// given as errCtrlC once the bytes before it are read: term.Terminal ends
// the input at Ctrl-C, as at Ctrl-D.
type keys struct {
	r    io.Reader
	held []byte // read after a Ctrl-C, given next
}

func (k *keys) Read(p []byte) (int, error) {
	var n int
	var err error
	if len(k.held) > 0 {
		n = copy(p, k.held)
		k.held = k.held[n:]
	} else if n, err = k.r.Read(p); n == 0 {
		return 0, err
	}
	if i := bytes.IndexByte(p[:n], 3); i >= 0 {
		k.held = append(slices.Clone(p[i+1:n]), k.held...)
		return i, errCtrlC
	}
	return n, err
}
