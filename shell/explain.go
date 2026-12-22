// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bufio"
	"slices"
	"strconv"
	"strings"

	"github.com/liustack/sqlite/internal/lineedit"
)

// The EXPLAIN statements are shown as the sqlite3 shell shows them in
// every mode: the plan of EXPLAIN QUERY PLAN as a tree, and the program of
// EXPLAIN in columns, with its loops indented.
const (
	notExplain = iota
	explainProgram
	explainPlan
)

// explainOf says whether q is an EXPLAIN statement, and which, from its
// first words.
func explainOf(q string) int {
	w, rest := firstWord(q)
	if !strings.EqualFold(w, "explain") {
		return notExplain
	}
	if w, _ = firstWord(rest); strings.EqualFold(w, "query") {
		return explainPlan
	}
	return explainProgram
}

// firstWord is the first word of q after spaces and comments, and what
// follows it.
func firstWord(q string) (string, string) {
	for {
		q = strings.TrimLeft(q, " \t\n\r\f")
		switch {
		case strings.HasPrefix(q, "--"):
			i := strings.IndexByte(q, '\n')
			if i < 0 {
				return "", ""
			}
			q = q[i+1:]
		case strings.HasPrefix(q, "/*"):
			i := strings.Index(q[2:], "*/")
			if i < 0 {
				return "", ""
			}
			q = q[i+4:]
		default:
			n := 0
			for n < len(q) && (q[n] >= 'a' && q[n] <= 'z' || q[n] >= 'A' && q[n] <= 'Z') {
				n++
			}
			return q[:n], q[n:]
		}
	}
}

// isExplainColumns says whether names are the columns of the kind of
// EXPLAIN, as the formats below read them by position.
func isExplainColumns(kind int, names []string) bool {
	switch kind {
	case explainPlan:
		return len(names) == 4
	case explainProgram:
		return len(names) == 8 && slices.Equal(names[:4], []string{"addr", "opcode", "p1", "p2"})
	}
	return false
}

// plainText is v as sqlite3_column_text gives it.
func plainText(v value) string {
	switch v := v.(type) {
	case nil:
		return ""
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		return realText(v)
	case string:
		return v
	case []byte:
		return string(v)
	}
	return ""
}

func plainInt(v value) int64 {
	n, _ := v.(int64)
	return n
}

// writePlan writes the rows of EXPLAIN QUERY PLAN (id, parent, notused,
// detail) as a tree.
func writePlan(w *bufio.Writer, rows [][]value) {
	type node struct {
		id, parent int64
		text       string
	}
	nodes := make([]node, len(rows))
	for i, r := range rows {
		nodes[i] = node{plainInt(r[0]), plainInt(r[1]), plainText(r[3])}
	}
	if len(nodes) == 0 {
		return
	}
	if strings.HasPrefix(nodes[0].text, "-") {
		// A first line of its own, such as the one of a statement that
		// a trigger runs.
		if len(nodes) == 1 {
			return
		}
		w.WriteString(nodes[0].text[min(3, len(nodes[0].text)):])
		w.WriteByte('\n')
		nodes = nodes[1:]
	}
	w.WriteString("QUERY PLAN\n")
	var level func(prefix string, parent int64)
	level = func(prefix string, parent int64) {
		var kids []node
		for _, n := range nodes {
			if n.parent == parent {
				kids = append(kids, n)
			}
		}
		for i, n := range kids {
			last := i == len(kids)-1
			if last {
				w.WriteString(prefix + "`--" + n.text + "\n")
			} else {
				w.WriteString(prefix + "|--" + n.text + "\n")
			}
			// As the sqlite3 shell, which keeps the prefix in 100 bytes.
			if len(prefix) < 100-7 {
				if last {
					level(prefix+"   ", n.id)
				} else {
					level(prefix+"|  ", n.id)
				}
			}
		}
	}
	level("", 0)
}

// writeProgram writes the rows of EXPLAIN in columns, the body of each
// loop indented by two.
func writeProgram(w *bufio.Writer, names []string, rows [][]value) {
	next := []string{"Next", "Prev", "VPrev", "VNext", "SorterNext", "Return"}
	yield := []string{"Yield", "SeekLT", "SeekGT", "RowSetRead", "Rewind"}
	indent := make([]int, len(rows))
	isYield := make([]bool, len(rows))
	for op, r := range rows {
		code := plainText(r[1])
		p1, p2 := plainInt(r[2]), plainInt(r[3])
		// p2 as the index of its instruction: they differ in the
		// programs of triggers and foreign keys.
		p2op := int(p2) + op - int(plainInt(r[0]))
		isYield[op] = slices.Contains(yield, code)
		if slices.Contains(next, code) && p2op > 0 {
			for i := p2op; i < op; i++ {
				indent[i] += 2
			}
		}
		if code == "Goto" && p2op < op && p2op >= 0 && (isYield[p2op] || p1 != 0) {
			for i := p2op; i < op; i++ {
				indent[i] += 2
			}
		}
	}
	widths := []int{4, 13, 4, 4, 4, 13, 2, 13}
	for op, r := range rows {
		if op == 0 {
			for i, n := range names {
				pad(w, n, widths[i])
				w.WriteString(sep(i, len(names), "  "))
			}
			for i := range names {
				w.WriteString(strings.Repeat("-", widths[i]))
				w.WriteString(sep(i, len(names), "  "))
			}
		}
		for i, v := range r {
			s, width, gap := plainText(v), widths[i], "  "
			if i == len(r)-1 {
				width = 0
			}
			if n := strWidth(s); n > width {
				width, gap = n, " "
			}
			if i == 1 {
				w.WriteString(strings.Repeat(" ", indent[op]))
			}
			pad(w, s, width)
			w.WriteString(sep(i, len(r), gap))
		}
	}
}

func sep(i, n int, gap string) string {
	if i == n-1 {
		return "\n"
	}
	return gap
}

// pad writes s and spaces after it to width w.
func pad(w *bufio.Writer, s string, width int) {
	w.WriteString(s)
	if n := strWidth(s); n < width {
		w.WriteString(strings.Repeat(" ", width-n))
	}
}

func strWidth(s string) int {
	n := 0
	for _, r := range s {
		n += lineedit.RuneWidth(r)
	}
	return n
}
