// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lineedit

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

// typed gives its strings one a Read, as a terminal gives what was typed.
type typed []string

func (c *typed) Read(p []byte) (int, error) {
	if len(*c) == 0 {
		return 0, io.EOF
	}
	n := copy(p, (*c)[0])
	if (*c)[0] = (*c)[0][n:]; (*c)[0] == "" {
		*c = (*c)[1:]
	}
	return n, nil
}

// lines is a history in memory.
type lines []string

func (h *lines) Add(l string)    { *h = append(*h, l) }
func (h *lines) Len() int        { return len(*h) }
func (h *lines) At(i int) string { return (*h)[len(*h)-1-i] }

func readAll(t testing.TB, e *Editor) []string {
	t.Helper()
	var got []string
	for {
		line, err := e.ReadLine("> ")
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
	}
}

// Only Ctrl-D is the end of the input. The end of the terminal, such as a
// window that is closed, is an error: what was typed is not all there.
func TestReadLineEnd(t *testing.T) {
	for _, c := range []struct {
		in   typed
		want error
	}{
		{typed{"\x04"}, io.EOF},
		{typed{""}, io.ErrUnexpectedEOF},
		{typed{"WHERE a"}, io.ErrUnexpectedEOF},
	} {
		e := New(&c.in, io.Discard, nil)
		for range 2 {
			if line, err := e.ReadLine("> "); line != "" || err != c.want {
				t.Errorf("ReadLine: %q, %v, want %v", line, err, c.want)
			}
			c.want = io.ErrUnexpectedEOF
		}
	}
}

// A Ctrl-C that comes between two lines typed ahead, where no statement runs,
// drops those that are left. One that came with the lines is a key of the
// last.
func TestCtrlCBetweenLines(t *testing.T) {
	near, far := net.Pipe()
	defer far.Close()
	go io.Copy(io.Discard, far)
	e := NewConn(near, nil)
	defer near.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer e.Attach(ctx, func() { t.Error("interrupted with no statement") }, cancel)()
	read := func(want string) {
		t.Helper()
		if line, err := e.ReadLine("> "); line != want || err != nil {
			t.Fatalf("ReadLine: %q, %v, want %q", line, err, want)
		}
	}
	go func() {
		time.Sleep(20 * time.Millisecond) // while the first line is read
		io.WriteString(far, "a\rb\rjunk\x03c\rd\re\r")
	}()
	read("a")
	read("b")
	read("c")
	io.WriteString(far, "\x03")
	io.WriteString(far, "f\r")
	read("f")
}

func paste(s string) string { return pasteStart + s + pasteEnd }

// Each case is what comes from the terminal, and the lines it gives.
func TestReadLine(t *testing.T) {
	up := "\x1b[A"
	for _, c := range []struct {
		name  string
		typed typed
		want  []string
	}{
		{"line ends", typed{"a\rb\nc\r\nd\r", "\ne\r\r\nf\r"}, []string{"a", "b", "c", "d", "e", "", "f"}},
		{"an end in halves, then a paste", typed{"a\r", paste("\nb\r\nc\n\nd") + "\r"}, []string{"a", "", "b", "c", "", "d"}},
		{"Ctrl-C", typed{"junk", "\x03", "x\x03a\r\x03", "b\r"}, []string{"a", "b"}},
		{"Ctrl-D", typed{"abc\x04\x1b[D\x04\r\x04", "never\r"}, []string{"ab"}},
		{"the end of the input drops half a line", typed{"a\r", "b"}, []string{"a"}},
		{"history", typed{"a\rb\rc", up, up, "\r", up + up + up + "\x1b[B\r", "x" + up + "\x1b[B" + "\r"}, []string{"a", "b", "a", "b", "x"}},
		{"moving", typed{"ac\x1b[Db\x1b[Hx\x1b[Fy\x02\x02z\x06\x061\r"}, []string{"xabzcy1"}},
		{"deleting", typed{"abcd\x1b[D\x7f\x1b[3~\r", "one two\x17\r", "one two\x1b[D\x1b[D\x15\r", "one two\x1bb\x0b\r"}, []string{"ab", "one ", "wo", "one "}},
		{"words", typed{"one two\x1b[1;5D\x1b[1;3D1\x1bf2\r"}, []string{"1one 2two"}},
		{"transpose", typed{"abc\x14\r", "abc\x02\x02\x14x\r"}, []string{"acb", "baxc"}},
		{"keys with no use", typed{"a\x1b[15~\x1b[5~\x1bOP\x1b[[Ab\r"}, []string{"ab"}},
		{"a key in pieces", typed{"ab\x1b", "[", "D", "x\r"}, []string{"axb"}},

		{"tabs", typed{"a\tb\r", paste("\t\tc") + "\r"}, []string{"a\tb", "\t\tc"}},
		{"characters in pieces", typed{"\xe4", "\xb8", "\xad\r"}, []string{"中"}},
		{"U+FFFD", typed{"a\ufffdb\r"}, []string{"a\ufffdb"}},
		{"not UTF-8", typed{"\xe9\r", "a\xe4\xb8b\r", "\xff\xfe\x7f\r"}, []string{"\xe9", "a\xe4\xb8b", "\xff"}},
		{"controls that are no keys", typed{"\x00\x07\x0f\x13\x1a\x1c\r"}, []string{"\x00\x07\x0f\x13\x1a\x1c"}},
		{"colors", typed{"\x1b[1;31mred\x1b[0m\r"}, []string{"\x1b[1;31mred\x1b[0m"}},
		{"a sequence that does not end", typed{"\x1b[" + strings.Repeat("0", 40), "A\r"}, []string{"\x1b[" + strings.Repeat("0", 40) + "A"}},
		{"an escape in text", typed{"'\x1b' FROM t\r"}, []string{"'\x1b' FROM t"}},
		{"keys in a paste", typed{paste("a\x01\x03\x04\x08\x0b\x15\x7f\x1b[A\x1b") + "\r"}, []string{"a\x01\x03\x04\x08\x0b\x15\x7f\x1b[A\x1b"}},
		{"a paste in pieces", typed{"x\x1b[20", "0~a\x1b[2", "01", "~\x1b[Dy\r"}, []string{"xya"}},
		{"history keeps the bytes", typed{"a\t\xe9\x07\r", up + "\r"}, []string{"a\t\xe9\x07", "a\t\xe9\x07"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			got := readAll(t, New(&c.typed, &out, &lines{}))
			if !slices.Equal(got, c.want) {
				t.Errorf("lines %q, want %q", got, c.want)
			}
		})
	}
}

// Any bytes that are pasted come back as they were, however they are cut
// into reads.
func TestPastedBytes(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		b := make([]byte, 1+r.IntN(40))
		for i := range b {
			for {
				b[i] = byte(r.IntN(256))
				if r.IntN(3) == 0 {
					b[i] = "\x1b[201~\t\x03"[r.IntN(8)]
				}
				if b[i] != '\r' && b[i] != '\n' {
					break
				}
			}
		}
		want := string(b)
		if strings.Contains(want+pasteEnd[:5], pasteEnd) {
			continue
		}
		var in typed
		for rest := paste(want) + "\r"; rest != ""; {
			n := 1 + r.IntN(len(rest))
			in = append(in, rest[:n])
			rest = rest[n:]
		}
		if got := readAll(t, New(&in, io.Discard, nil)); len(got) != 1 || got[0] != want {
			t.Fatalf("pasted %q, got %q", want, got)
		}
	}
}

// A line of 1 MiB is whole, and takes no more than a moment.
func TestLongLine(t *testing.T) {
	long := strings.Repeat("0123456\t9abcde世", 1<<16)
	for name, in := range map[string]typed{
		"typed":     {long + "\r"},
		"pasted":    {paste(long), "\r"},
		"in a line": {"''\x02\x02'", paste(long), "\r"},
	} {
		want := long
		if name == "in a line" {
			want = "'" + long + "''"
		}
		began := time.Now()
		got := readAll(t, New(&in, io.Discard, nil))
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s: a line of %d bytes is not what came back (%d lines)", name, len(want), len(got))
		}
		if d := time.Since(began); d > 5*time.Second {
			t.Errorf("%s: took %v", name, d)
		}
	}
}

// A vt is a terminal as an emulator is one: rows of cells, and a cursor
// that waits past the last column until the next character.
type vt struct {
	t     *testing.T
	width int
	rows  [][]rune
	x, y  int
	wait  bool
	held  []byte
}

func (v *vt) row(y int) []rune {
	for len(v.rows) <= y {
		v.rows = append(v.rows, slices.Repeat([]rune{' '}, v.width))
	}
	return v.rows[y]
}

func (v *vt) Write(p []byte) (int, error) {
	s := string(p)
	for s != "" {
		if strings.HasPrefix(s, "\x1b[") {
			i := strings.IndexFunc(s[2:], func(r rune) bool { return r >= '@' && r <= '~' }) + 2
			n := 1
			fmt.Sscanf(s[2:i], "%d", &n)
			switch s[i] {
			case 'A':
				v.y = max(0, v.y-n)
			case 'B':
				if v.y += n; v.y >= len(v.rows) {
					v.t.Fatal("the cursor went below the last row")
				}
			case 'C':
				if v.x += n; v.x >= v.width {
					v.t.Fatal("the cursor went past the last column")
				}
			case 'D':
				v.x = max(0, v.x-n)
			case 'J':
				if n == 2 {
					v.rows = nil
				} else {
					copy(v.row(v.y)[v.x:], slices.Repeat([]rune{' '}, v.width))
					v.rows = v.rows[:v.y+1]
				}
			case 'H':
				v.x, v.y = 0, 0
			case 'h', 'l':
				s = s[i+1:]
				continue
			default:
				v.t.Fatalf("escape %q", s[:i+1])
			}
			v.wait = false
			s = s[i+1:]
			continue
		}
		r := []rune(s)[0]
		s = s[len(string(r)):]
		switch r {
		case '\r':
			v.x, v.wait = 0, false
			continue
		case '\n':
			v.y++
			v.row(v.y)
			continue
		}
		w := RuneWidth(r)
		if v.wait || v.x+w > v.width {
			v.x, v.wait = 0, false
			v.y++
		}
		row := v.row(v.y)
		row[v.x] = r
		if w == 2 {
			row[v.x+1] = 0
		}
		if v.x += w; v.x == v.width {
			v.x, v.wait = v.width-1, true
		}
	}
	return len(p), nil
}

func (v *vt) String() string {
	var b strings.Builder
	for _, row := range v.rows {
		b.WriteString(strings.TrimRight(string(row), " ") + "\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

// After every key the terminal shows the prompt and the line, and its
// cursor is where the editor's is, at any width.
func TestScreen(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	keys := []string{
		"a", "b", " ", "\t", "\x07", "\xff", "世", "é", "word ", paste("0123456789\x1b"),
		"\x1b[D", "\x1b[D", "\x1b[C", "\x1b[H", "\x1b[F", "\x1b[A", "\x1b[B", "\x1bb", "\x1bf",
		"\x7f", "\x1b[3~", "\x17", "\x14", "\x0c",
	}
	for range 300 {
		width := 7 + r.IntN(20)
		v := &vt{t: t, width: width}
		v.row(0)
		e := New(nil, v, &lines{"SELECT 1;", "a line of the history that is longer than a row"})
		e.SetSize(width)
		e.prompt = runes("sqlite> ")
		e.begin()
		e.flush()
		var hit []string
		for range 60 {
			k := keys[r.IntN(len(keys))]
			hit = append(hit, k)
			switch r.IntN(40) {
			case 0:
				width = 7 + r.IntN(20)
				hit = append(hit, fmt.Sprint("width ", width))
				// A terminal breaks the rows anew: here it starts with the
				// line shown at the new width.
				w := &vt{t: t, width: width}
				w.row(0)
				f := New(nil, w, nil)
				f.width, f.prompt, f.line, f.pos = width, e.prompt, e.line, e.pos
				f.paint()
				f.flush()
				*v = *w
				e.SetSize(width)
				e.fit()
			case 1:
				hit = append(hit, "Write")
				e.Write([]byte("message\n"))
				if !slices.Contains(strings.Split(v.String(), "\n"), "message") {
					t.Fatalf("after %q the terminal shows no message:\n%s", hit, v)
				}
				v.rows, v.y = v.rows[slices.IndexFunc(v.rows, func(row []rune) bool {
					return strings.HasPrefix(string(row), "sqlite>")
				}):], 0
				v.y = e.off / width
			}
			e.in.buf = []byte(k)
			for {
				text, k, _ := e.in.next()
				if k == keyNone {
					break
				} else if k == keyText {
					e.insert(text)
				} else {
					e.edit(k)
				}
			}
			e.flush()

			want := &vt{t: t, width: width}
			want.row(0)
			for _, r := range append(slices.Clone(e.prompt), e.line...) {
				want.Write(glyph(nil, r))
			}
			if v.String() != want.String() {
				t.Fatalf("width %d, after %q the terminal shows\n%s\nwant\n%s", width, hit, v, want)
			}
			if off := e.offset(e.pos); v.x != off%width || v.y != off/width || v.wait {
				t.Fatalf("width %d, after %q the cursor is at %d,%d, want %d", width, hit, v.x, v.y, off)
			}
		}
	}
}
