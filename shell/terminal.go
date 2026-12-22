// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"errors"
	"io"
	"slices"

	"github.com/liustack/sqlite/internal/lineedit"
)

// A Terminal is a person at a terminal at the other end of a connection of
// the program, as the stdin, stdout and stderr of a session:
//
//	t := shell.NewTerminal(conn)
//	err := shell.Run(shell.WithoutFiles(ctx), db, nil, t, t, t)
//
// The session is interactive with no -interactive. It has the prompt, line
// editing and a history of the lines typed since it was made. What is pasted
// reaches SQLite as it is, also tabs, control characters and long lines,
// except that each end of a line is a \n and that a statement with a NUL
// character is refused. In a terminal without bracketed paste, a control
// character that is an editing key, such as Ctrl-U, acts as that key.
//
// In a session Ctrl-C clears the line, or interrupts the statement that
// runs as [WithInterrupt] does and drops what was typed ahead. Ctrl-D on an
// empty line ends the session. So do the end of the connection, which is a
// read that fails or gives io.EOF, and the end of the context of [Run], at
// once: the statement that runs is interrupted, what was typed and has not
// run does not, and a transaction left open is rolled back. A statement that
// was not ended does not run, also after Ctrl-D. A write that waits because
// the other end does not read holds that up until the program closes the
// connection, so do that too when the context is done.
type Terminal struct {
	lines *lineedit.Editor
	rest  []byte // of the line that Read gives
}

// NewTerminal is the terminal at the other end of rw, any connection that
// carries bytes both ways: an SSH channel, a WebSocket as a stream, a TCP or
// Unix socket. The terminal itself must be in raw mode and send each key as
// it is hit. Its width is 80 until SetSize.
//
// Once a session or ReadLine began, a goroutine reads rw, so that Ctrl-C and
// the end of the connection are seen while a statement runs. It ends when a
// read of rw fails, so the program closes the connection once it is done.
//
// It reads up to 4 MiB ahead of the session. With more than that typed ahead,
// a Ctrl-C and the end of the connection are seen only as the session takes
// the lines before them: the statement under way runs to its end, and of the
// lines after it about as many run as there is text past the 4 MiB. After
// the end of the connection that is what the connection itself still holds
// in its buffers.
func NewTerminal(rw io.ReadWriter) *Terminal {
	return &Terminal{lines: lineedit.NewConn(rw, &history{})}
}

// ReadLine shows prompt and reads a line, without its end. It makes the
// Terminal a [LineReader]. It gives io.EOF for Ctrl-D only, and
// io.ErrUnexpectedEOF when the connection ended.
func (t *Terminal) ReadLine(prompt string) (string, error) { return t.lines.ReadLine(prompt) }

// Read reads what is typed, a line at a time with no prompt, as a session
// with -batch does.
func (t *Terminal) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(t.rest) == 0 {
		line, err := t.lines.ReadLine("")
		if err != nil {
			return 0, err
		}
		t.lines.Running()
		t.rest = append([]byte(line), '\n')
	}
	n := copy(p, t.rest)
	t.rest = t.rest[n:]
	return n, nil
}

// Write writes p with each \n as \r\n. While a line is read it goes above
// the prompt, so the program can tell the person something at any time. Once
// the connection ended, or the context of the session that uses it, it
// writes nothing and gives an error. It does not end a write that waits for
// the other end to read: closing the connection does.
func (t *Terminal) Write(p []byte) (int, error) { return t.lines.Write(p) }

// SetSize sets the size of the terminal, in characters, also while a line is
// read. A width of 0 is one that is not known, and changes nothing.
func (t *Terminal) SetSize(width, height int) { t.lines.SetSize(width) }

// isTerminal makes qbox the default output mode.
func (*Terminal) isTerminal() bool { return true }

// attach and running tell the Terminal of the session it serves: see
// lineedit.Editor.
func (t *Terminal) attach(ctx context.Context, interrupt, hangup func()) (detach func()) {
	return t.lines.Attach(ctx, interrupt, hangup)
}

func (t *Terminal) running() { t.lines.Running() }

// A person is a stdin that says when a Ctrl-C and the end of the input come,
// while a statement runs too: a Terminal, or a type of the program that
// embeds one.
type person interface {
	LineReader
	attach(ctx context.Context, interrupt, hangup func()) (detach func())
	running()
}

// errHangup is why the context of a session ended when its connection did.
var errHangup = errors.New("the connection ended")

// A history is the last lines typed into a Terminal.
type history struct{ lines []string }

// A history holds historyLines lines, none longer than historyLong, so that
// a session holds little of what was pasted into it.
const (
	historyLines = 500
	historyLong  = 64 << 10
)

func (h *history) Add(line string) {
	if line == "" || len(line) > historyLong {
		return
	}
	if len(h.lines) == historyLines {
		h.lines = slices.Delete(h.lines, 0, 1)
	}
	h.lines = append(h.lines, line)
}

func (h *history) Len() int        { return len(h.lines) }
func (h *history) At(i int) string { return h.lines[len(h.lines)-1-i] }
