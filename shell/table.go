// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import "strings"

// A frame is the lines a table style draws around and between its cells.
type frame struct {
	start, sep, end string // the start of a line of cells, between two, the end
	top, title, mid string // the line over the table, under the names, between rows
	bottom, empty   string // the line under the rows, and under the names with no row
	rtrim           bool   // no space at the end of a line
}

// line draws a horizontal line of the widths w: left, then for each
// column fill over its width and margin, with join between, then right.
// A "" left means no line.
func line(left, fill, join, right string, w []int, margin int) string {
	if left == "" && fill == "" {
		return ""
	}
	var b strings.Builder
	b.WriteString(left)
	for i, n := range w {
		if i > 0 {
			b.WriteString(join)
		}
		b.WriteString(strings.Repeat(fill, n+margin))
	}
	b.WriteString(right)
	return b.String()
}

func (r *result) frame(w []int) frame {
	switch r.o.mode.style {
	case styleBox:
		return frame{
			start: "│ ", sep: " │ ", end: " │",
			top:    line("╭", "─", "┬", "╮", w, 2),
			title:  line("╞", "═", "╪", "╡", w, 2),
			mid:    line("├", "─", "┼", "┤", w, 2),
			bottom: line("╰", "─", "┴", "╯", w, 2),
			empty:  line("╘", "═", "╧", "╛", w, 2),
		}
	case styleTable:
		l := line("+", "-", "+", "+", w, 2)
		return frame{start: "| ", sep: " | ", end: " |", top: l, title: l, mid: l, bottom: l, empty: l}
	case styleMarkdown:
		l := line("|", "-", "|", "|", w, 2)
		return frame{start: "| ", sep: " | ", end: " |", title: l, empty: l}
	default: // styleColumn
		l := strings.TrimRight(line("", "-", "  ", "", w, 0), " ")
		return frame{sep: "  ", title: l, empty: l, rtrim: true}
	}
}

// table writes the rows kept, once all are read.
func (r *result) table() {
	o := r.o
	hdr := o.showHeaders()
	if len(r.names) == 0 || r.rows == 0 && hdr != hdrAlways {
		return
	}
	type cell struct {
		lines []string
		num   bool
	}
	var grid [][]cell
	w := make([]int, len(r.names))
	multi := false
	add := func(texts []string, num []bool) {
		row := make([]cell, len(texts))
		for i, t := range texts {
			lines := strings.Split(t, "\n")
			if len(lines) > 1 {
				multi = true
				if lines[len(lines)-1] == "" {
					lines = lines[:len(lines)-1]
				}
			}
			for k, l := range lines {
				l = strings.TrimSuffix(l, "\r")
				lines[k] = l
				w[i] = max(w[i], lineWidth(l, 0))
			}
			row[i] = cell{lines: lines, num: num != nil && num[i]}
		}
		grid = append(grid, row)
	}
	if hdr >= hdrOn {
		titles := make([]string, len(r.names))
		for i, n := range r.names {
			titles[i] = escapeControls(o.encodeText(o.limitTitle(n), o.mode.title))
		}
		add(titles, nil)
	}
	for i := range r.cells {
		add(r.cells[i], r.num[i])
	}
	f := r.frame(w)
	put := func(s string) {
		if s != "" {
			r.w.WriteString(s)
			r.w.WriteByte('\n')
		}
	}
	put(f.top)
	for i, row := range grid {
		title := i == 0 && hdr >= hdrOn
		for k := 0; ; k++ {
			more := false
			for _, c := range row {
				if len(c.lines) > k+1 {
					more = true
				}
			}
			limited := o.lineLimit > 0 && k == o.lineLimit
			var b strings.Builder
			b.WriteString(f.start)
			for j, c := range row {
				if j > 0 {
					b.WriteString(f.sep)
				}
				text := ""
				switch {
				case limited && len(c.lines) > k:
					text = "..."
					if w[j] < 3 {
						text = text[:w[j]]
					}
				case !limited && len(c.lines) > k:
					text = expandTabs(c.lines[k])
				}
				pad := w[j] - lineWidth(text, 0)
				switch {
				case title:
					b.WriteString(strings.Repeat(" ", pad/2))
					b.WriteString(text)
					b.WriteString(strings.Repeat(" ", pad-pad/2))
				case c.num:
					b.WriteString(strings.Repeat(" ", pad))
					b.WriteString(text)
				default:
					b.WriteString(text)
					b.WriteString(strings.Repeat(" ", pad))
				}
			}
			b.WriteString(f.end)
			s := b.String()
			if f.rtrim {
				s = strings.TrimRight(s, " ")
			}
			r.w.WriteString(s)
			r.w.WriteByte('\n')
			if !more || limited {
				break
			}
		}
		if i+1 < len(grid) {
			switch {
			case title:
				put(f.title)
			case multi && f.mid != "":
				put(f.mid)
			case multi && r.o.mode.style == styleColumn:
				r.w.WriteByte('\n')
			}
		}
	}
	if r.rows == 0 {
		put(f.empty)
	} else {
		put(f.bottom)
	}
}
