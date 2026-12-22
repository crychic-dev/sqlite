// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lineedit

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
)

// maxHeld is how many bytes typed ahead are held before the editor stops
// reading the connection. No byte is lost: they wait at the other end.
const maxHeld = 4 << 20

// ErrEnded is the error of a line, and of a write, after the end of the
// session or of the connection.
var ErrEnded = errors.New("the session ended")

// An input is what was typed and not used yet. It reads the terminal as a
// line needs it, or, for a connection, in a goroutine, so that Ctrl-C and
// the end of the connection are seen while a statement runs.
type input struct {
	r io.Reader
	// connection says the input is read in a goroutine.
	connection bool

	mu   sync.Mutex
	grew sync.Cond // buf, err or woken changed, or the session is over
	// woken says wait is to give up once.
	woken bool
	buf   []byte
	err   error // what ended the input, given once buf is used
	// paste says buf starts inside a paste, and afterCR that a CR was the
	// last byte used: a LF after it is the same line end.
	paste, afterCR bool

	// For a connection.
	listening bool // the goroutine runs
	full      bool // it ended with maxHeld bytes held
	// buf[:seen] was looked at for a Ctrl-C, and seenPaste says it ends
	// inside a paste.
	seen      int
	seenPaste bool
	session   *session
	// running says a statement runs: Ctrl-C is then no key of the line.
	running bool
}

// A session is what Attach was given.
type session struct {
	ctx               context.Context
	interrupt, hangup func()
}

// ended says the session is over: its context is done, as hangup makes it.
func (in *input) ended() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.over()
}

// closed says nothing more is written: the session is over, or the
// connection ended.
func (in *input) closed() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.over() || in.connection && in.err != nil
}

// alone says a connection is read for no session.
func (in *input) alone() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.connection && in.session == nil
}

func (in *input) over() bool { return in.session != nil && in.session.ctx.Err() != nil }

func newInput(r io.Reader, connection bool) *input {
	in := &input{r: r, connection: connection}
	in.grew.L = &in.mu
	return in
}

// next takes the next key, or the next run of text, from what was read.
// With keyNone it takes nothing: have is how many bytes there are.
func (in *input) next() (text []rune, k key, have int) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.afterCR && len(in.buf) > 0 {
		in.afterCR = false
		if in.buf[0] == '\n' {
			in.take(1)
		}
	}
	text, k, n := decode(in.buf, in.paste)
	switch k {
	case keyNone:
		return nil, k, len(in.buf)
	case keyEnter:
		in.afterCR = in.buf[0] == '\r'
	case keyPasteStart:
		in.paste = true
	case keyPasteEnd:
		in.paste = false
	}
	in.take(n)
	return text, k, 0
}

func (in *input) take(n int) {
	in.buf = in.buf[n:]
	in.seen = max(0, in.seen-n)
	if in.full {
		in.listen()
	}
}

// inputError is err as the error of a line. io.EOF is only for Ctrl-D: when
// the terminal itself ends, what was typed of a statement may be half of it.
// A console of Windows gives it for Ctrl-Z too.
func inputError(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// wait waits for more bytes than have, or for wake, and gives the error that
// ended the input when none will come.
func (in *input) wait(have int) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	if !in.connection {
		if in.err != nil {
			return in.err
		}
		b := make([]byte, 4096)
		in.mu.Unlock()
		n, err := in.r.Read(b)
		in.mu.Lock()
		in.buf = append(in.buf, b[:n]...)
		in.err = inputError(err)
		return nil
	}
	in.listen()
	for {
		switch {
		case in.over():
			return ErrEnded
		case len(in.buf) > have || in.woken:
			in.woken = false
			return nil
		case in.err != nil:
			return in.err
		}
		in.grew.Wait()
	}
}

// wake ends the wait for more bytes, if there is one.
func (in *input) wake() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.woken = true
	in.grew.Broadcast()
}

// listen starts the goroutine that reads the connection, unless it runs or
// has nothing to do. The goroutine ends as the connection does, or with
// maxHeld bytes held, until a line takes some of them.
func (in *input) listen() {
	if in.listening || in.err != nil || len(in.buf) >= maxHeld {
		return
	}
	in.listening, in.full = true, false
	room := maxHeld - len(in.buf)
	go func() {
		b := make([]byte, 16<<10)
		for room > 0 {
			n, err := in.r.Read(b[:min(len(b), room)])
			room = in.read(b[:n], err)
		}
	}()
}

// read takes in what a Read of the connection gave, and gives how much more
// to read: 0 to end.
func (in *input) read(b []byte, err error) int {
	in.mu.Lock()
	defer in.mu.Unlock()
	held := len(in.buf)
	in.buf = append(in.buf, b...)
	in.look(held)
	if err != nil {
		in.err = inputError(err)
		// Before the reader of a line can see the error: what it holds of
		// a statement must not run.
		if in.session != nil {
			in.session.hangup()
		}
	}
	in.grew.Broadcast()
	room := maxHeld - len(in.buf)
	in.full = room == 0
	if err != nil {
		room = 0
	}
	in.listening = room > 0
	return room
}

// look finds a Ctrl-C in the bytes that just came, those after held. While a
// statement runs it interrupts it, and what was typed before it is dropped,
// as a terminal drops it. Between two lines that were typed ahead it drops
// the ones left. Else it is a key of the line, and in a paste it is text.
func (in *input) look(held int) {
	end := 0
	for in.seen < len(in.buf) {
		b := in.buf[in.seen:]
		n := 1
		switch {
		case b[0] == ctrlC && !in.seenPaste:
			end = in.seen + 1
		case b[0] == escape:
			mark := pasteStart
			if in.seenPaste {
				mark = pasteEnd
			}
			if len(b) < len(mark) && strings.HasPrefix(mark, string(b)) {
				b = nil // the rest of it may follow
			} else if len(b) >= len(mark) && string(b[:len(mark)]) == mark {
				in.seenPaste = !in.seenPaste
				n = len(mark)
			}
		}
		if b == nil {
			break
		}
		in.seen += n
	}
	switch {
	case end == 0 || in.session == nil:
	case in.running:
		in.interrupted(end)
	case bytes.ContainsAny(in.buf[:min(held, end)], "\r\n"):
		in.take(end - 1)
		in.paste, in.afterCR = false, false
	}
}

// interrupted drops buf[:n], which ends with a Ctrl-C, and interrupts the
// statement that runs.
func (in *input) interrupted(n int) {
	in.take(n)
	in.paste, in.afterCR = false, false
	in.session.interrupt()
}

// run says whether a statement runs from now on, or a line is read.
func (in *input) run(running bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.running = running
	// A Ctrl-C right after the line that came with it, as over a slow
	// connection, is for the statement of that line.
	if running && in.session != nil && !in.paste && len(in.buf) > 0 && in.buf[0] == ctrlC {
		in.interrupted(1)
	}
}

// attach starts to read a connection for a session: see Editor.Attach.
func (in *input) attach(ctx context.Context, interrupt, hangup func()) (detach func()) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.session, in.running = &session{ctx, interrupt, hangup}, true
	if in.err != nil {
		hangup()
	}
	in.listen()
	stop := context.AfterFunc(ctx, func() {
		in.mu.Lock()
		defer in.mu.Unlock()
		in.grew.Broadcast()
	})
	return func() {
		stop()
		in.mu.Lock()
		defer in.mu.Unlock()
		in.session, in.running = nil, false
	}
}

// drop forgets what was typed ahead.
func (in *input) drop() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.take(len(in.buf))
	in.paste, in.afterCR = false, false
}
