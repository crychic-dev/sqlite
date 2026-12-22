// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package lineedit is the line editor of the shell: the command
// github.com/liustack/sqlite/cmd/sqlite uses it on a local terminal, and
// shell.Terminal on a connection.
//
// Its keys are those of golang.org/x/term's Terminal, which it is here in
// place of: that one drops tabs, control characters, bytes that are not
// UTF-8 and all past 4096 characters of a line without a word, so that a
// statement pasted into it ran as another one. The rule here is that every
// byte that comes is a key the editor knows or is in the line it gives.
package lineedit

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
)

// A History is the lines typed before. At(0) is the last one added. Its
// methods must not use the editor.
type History interface {
	Add(line string)
	Len() int
	At(i int) string
}

// An Editor reads lines from a terminal that is in raw mode, and shows them
// as they are edited.
type Editor struct {
	// Size gives the width of the terminal before each line, or 0 when it
	// is not known. Nil leaves it to SetSize.
	Size func() int

	in   *input
	out  io.Writer
	hist History

	size atomic.Int64 // the width of SetSize

	// mu guards what follows, the line on the screen: Write may come from
	// another goroutine while a line is read. A write that waits for the
	// other end to read holds it.
	mu     sync.Mutex
	width  int // of the rows on the screen
	prompt []rune
	line   []rune
	pos    int // the cursor, in line
	// off is where the cursor of the terminal is, in cells from the start
	// of the prompt, and wrap that it waits past the last column of a row.
	off    int
	wrap   bool
	shown  bool // the prompt and the line are on the screen
	pastes bool // the terminal marks what is pasted
	screen []byte
	// entry is the line of the history shown, -1 for none, and typed the
	// line that was there before it.
	entry int
	typed []rune
}

// New is the editor of a local terminal. It reads in only while a line is
// read.
func New(in io.Reader, out io.Writer, hist History) *Editor {
	return newEditor(newInput(in, false), out, hist)
}

// NewConn is the editor of the terminal at the other end of rw. From the
// first line or Attach on it reads rw in a goroutine, which ends once a
// read of rw fails.
func NewConn(rw io.ReadWriter, hist History) *Editor {
	return newEditor(newInput(rw, true), rw, hist)
}

func newEditor(in *input, out io.Writer, hist History) *Editor {
	e := &Editor{in: in, out: out, hist: hist, width: 80}
	e.size.Store(80)
	return e
}

// Attach makes the editor of a connection serve a session until detach: a
// Ctrl-C that comes while a statement runs calls interrupt, the end of the
// connection calls hangup, which must end ctx, and once ctx is done ReadLine
// gives no line and nothing is written until detach. A statement runs from
// Attach to the first ReadLine, and from each Running to the ReadLine after
// it. The two functions must not block, nor use the editor.
func (e *Editor) Attach(ctx context.Context, interrupt, hangup func()) (detach func()) {
	detached := e.in.attach(ctx, interrupt, hangup)
	return func() {
		detached()
		e.mu.Lock()
		defer e.mu.Unlock()
		e.pasteOff()
		e.flush()
	}
}

// Running says the line that was read runs from now on.
func (e *Editor) Running() { e.in.run(true) }

// Drop forgets what was typed ahead of the next line, as a terminal does at
// Ctrl-C.
func (e *Editor) Drop() { e.in.drop() }

// ReadLine reads a line after prompt, without its end. The line has every
// byte that was typed or pasted, except those of the keys that edit it. CR,
// LF and CR LF each end a line. Ctrl-C clears the line and asks again, and
// Ctrl-D on an empty line is io.EOF, which nothing else is: the end of the
// terminal is io.ErrUnexpectedEOF.
//
// The terminal is asked to mark what is pasted (bracketed paste), so that
// the control characters in it are text and not keys. In a terminal that
// does not mark it, those that are keys act as keys. It does so from the
// first line on, also while a statement runs: to the end of the session of
// Attach, or of the line without one. On a local terminal the caller writes
// PasteOff at the end.
func (e *Editor) ReadLine(prompt string) (string, error) {
	e.in.run(false)
	e.mu.Lock()
	defer e.mu.Unlock()
	defer func() {
		e.shown = false
		if e.in.alone() {
			e.pasteOff()
		}
		e.flush()
	}()
	e.prompt = runes(prompt)
	if !e.pastes {
		e.puts(pasteOn)
		e.pastes = true
	}
	e.begin()
	for {
		if e.in.ended() {
			return "", ErrEnded
		}
		e.fit()
		text, k, have := e.in.next()
		switch k {
		case keyNone:
			e.flush()
			e.mu.Unlock()
			err := e.in.wait(have)
			e.mu.Lock()
			if err != nil {
				return "", err
			}
		case keyEnter:
			e.moveTo(e.offset(len(e.line)))
			e.puts("\r\n")
			line := textOf(e.line)
			if e.hist != nil {
				e.hist.Add(line)
			}
			return line, nil
		case keyCtrlC:
			e.moveTo(e.offset(len(e.line)))
			e.puts("^C\r\n")
			e.begin()
		case keyCtrlD:
			if len(e.line) == 0 {
				return "", io.EOF
			}
			e.delete(e.pos, e.pos+1)
		case keyText:
			e.insert(text)
		default:
			e.edit(k)
		}
	}
}

// pasteOff ends the mode in which the terminal marks what is pasted.
func (e *Editor) pasteOff() {
	if e.pastes {
		e.puts(PasteOff)
		e.pastes = false
	}
}

// begin shows the prompt with an empty line.
func (e *Editor) begin() {
	if e.Size != nil {
		if w := e.Size(); w > 0 {
			e.size.Store(int64(w))
		}
	}
	e.width = int(e.size.Load())
	e.line, e.pos, e.entry, e.typed = nil, 0, -1, nil
	e.off, e.wrap, e.shown = 0, false, true
	e.paint()
}

// edit does what the key k does to the line.
func (e *Editor) edit(k key) {
	switch k {
	case keyLeft:
		e.move(e.pos - 1)
	case keyRight:
		e.move(e.pos + 1)
	case keyWordLeft:
		e.move(e.wordLeft())
	case keyWordRight:
		e.move(e.wordRight())
	case keyHome:
		e.move(0)
	case keyEnd:
		e.move(len(e.line))
	case keyBackspace:
		e.delete(e.pos-1, e.pos)
	case keyDelete:
		e.delete(e.pos, e.pos+1)
	case keyDeleteWord:
		e.delete(e.wordLeft(), e.pos)
	case keyDeleteBefore:
		e.delete(0, e.pos)
	case keyDeleteAfter:
		e.delete(e.pos, len(e.line))
	case keyTranspose:
		// The two characters around the cursor, or the last two at the end.
		i := min(e.pos, len(e.line)-1)
		if i < 1 {
			return
		}
		line := slices.Clone(e.line)
		line[i-1], line[i] = line[i], line[i-1]
		e.set(line, i+1)
	case keyUp:
		if e.hist == nil || e.entry+1 >= e.hist.Len() {
			return
		}
		if e.entry < 0 {
			e.typed = e.line
		}
		e.entry++
		line := runes(e.hist.At(e.entry))
		e.set(line, len(line))
	case keyDown:
		if e.entry < 0 {
			return
		}
		e.entry--
		line := e.typed
		if e.entry >= 0 {
			line = runes(e.hist.At(e.entry))
		}
		e.set(line, len(line))
	case keyClearScreen:
		e.puts("\x1b[2J\x1b[H")
		e.off, e.wrap = 0, false
		e.paint()
	}
}

func blank(r rune) bool { return r == ' ' || r == '\t' }

// wordLeft is the start of the word before the cursor, and wordRight that
// of the word after it.
func (e *Editor) wordLeft() int {
	i := e.pos
	for i > 0 && blank(e.line[i-1]) {
		i--
	}
	for i > 0 && !blank(e.line[i-1]) {
		i--
	}
	return i
}

func (e *Editor) wordRight() int {
	i := e.pos
	for i < len(e.line) && !blank(e.line[i]) {
		i++
	}
	for i < len(e.line) && blank(e.line[i]) {
		i++
	}
	return i
}

func (e *Editor) move(pos int) {
	e.pos = min(max(pos, 0), len(e.line))
	e.moveTo(e.offset(e.pos))
}

// insert puts text in the line at the cursor. It does not count the cells
// before it, so that a long paste, which comes in many pieces, takes no
// longer than its length.
func (e *Editor) insert(text []rune) {
	e.line = slices.Insert(e.line, e.pos, text...)
	e.pos += len(text)
	e.put(text)
	if e.pos < len(e.line) {
		off := e.off
		e.put(e.line[e.pos:])
		e.moveTo(off)
	}
	e.settle()
}

// delete takes the characters from up to to out of the line.
func (e *Editor) delete(from, to int) {
	from, to = max(from, 0), min(to, len(e.line))
	if from >= to {
		return
	}
	e.line = slices.Delete(e.line, from, to)
	e.pos = from
	e.repaint(from)
}

func (e *Editor) set(line []rune, pos int) {
	e.line, e.pos = line, pos
	e.repaint(0)
}

// Write writes p to the terminal, with each \n as \r\n. While a line is
// read it goes above the prompt. It is ErrEnded, and writes nothing, once
// the session or the connection ended.
func (e *Editor) Write(p []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.fit()
	if e.shown {
		e.moveTo(0)
		e.puts("\x1b[J")
	}
	e.screen = append(e.screen, bytes.ReplaceAll(p, []byte("\n"), []byte("\r\n"))...)
	if e.shown {
		if !bytes.HasSuffix(p, []byte("\n")) {
			e.puts("\r\n")
		}
		e.off = 0
		e.paint()
	}
	if err := e.flush(); err != nil {
		return 0, err
	}
	return len(p), nil
}

// SetSize sets the width of the terminal. A width of 0 or less is not
// known, and changes nothing. It never waits: ReadLine or Write, whichever
// is next, shows the line at the new width.
func (e *Editor) SetSize(width int) {
	if width > 0 && int64(width) != e.size.Swap(int64(width)) {
		e.in.wake()
	}
}

// fit takes the size of SetSize, and shows the line at it.
func (e *Editor) fit() {
	width := int(e.size.Load())
	if width == e.width {
		return
	}
	e.width = width
	if e.shown {
		// The terminal broke the rows anew, as it does with rows that ran
		// on, and took its cursor along.
		e.off = e.offset(e.pos)
		e.moveTo(0)
		e.puts("\x1b[J")
		e.paint()
	}
}

// What follows writes to screen, which flush sends.

func (e *Editor) puts(s string) { e.screen = append(e.screen, s...) }

func (e *Editor) flush() error {
	if len(e.screen) == 0 {
		return nil
	}
	if e.in.closed() {
		e.screen = e.screen[:0]
		return ErrEnded
	}
	_, err := e.out.Write(e.screen)
	e.screen = e.screen[:0]
	return err
}

// step is the offset after r is shown at off: a wide character that does
// not fit at the end of a row goes on the next.
func (e *Editor) step(off int, r rune) (at, next int) {
	n := cells(r)
	if n == 2 && r >= ' ' && r != 0x7f && off%e.width == e.width-1 {
		off++
	}
	return off, off + n
}

// offset is where the character i of the line is shown.
func (e *Editor) offset(i int) int {
	off := 0
	for _, r := range e.prompt {
		_, off = e.step(off, r)
	}
	for _, r := range e.line[:i] {
		_, off = e.step(off, r)
	}
	return off
}

// put shows text at the cursor.
func (e *Editor) put(text []rune) {
	for _, r := range text {
		at, next := e.step(e.off, r)
		if at > e.off {
			e.puts(" ")
		}
		e.screen = glyph(e.screen, r)
		if next > at {
			e.wrap = next%e.width == 0
		}
		e.off = next
	}
}

// settle takes the cursor to the next row when the row it is on is full: a
// terminal does so only with the next character. A space does it, not a
// line end, so that the terminal takes the rows for one line when it is
// resized or copied from.
func (e *Editor) settle() {
	if e.wrap {
		e.puts(" \r")
		e.wrap = false
	}
}

// moveTo takes the cursor to off.
func (e *Editor) moveTo(off int) {
	e.settle()
	csi := func(n int, c byte) {
		if n > 0 {
			e.puts("\x1b[")
			e.screen = append(strconv.AppendInt(e.screen, int64(n), 10), c)
		}
	}
	rows, cols := off/e.width-e.off/e.width, off%e.width-e.off%e.width
	csi(-rows, 'A')
	csi(rows, 'B')
	csi(-cols, 'D')
	csi(cols, 'C')
	e.off = off
}

// paint shows the prompt and the line from the cursor on.
func (e *Editor) paint() {
	e.put(e.prompt)
	e.put(e.line)
	e.settle()
	e.moveTo(e.offset(e.pos))
}

// repaint shows the line again from the character from on, where the
// terminal still shows the one before.
func (e *Editor) repaint(from int) {
	e.moveTo(e.offset(from))
	e.put(e.line[from:])
	e.settle()
	e.puts("\x1b[J")
	e.moveTo(e.offset(e.pos))
}
