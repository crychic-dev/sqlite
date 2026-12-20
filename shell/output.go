// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bufio"
	"encoding/hex"
	"strconv"
	"strings"
	"sync"

	"github.com/liustack/sqlite/internal/csqlite"
)

// A style is how the rows of a query are laid out.
type style int

const (
	styleList     style = iota // one line a row, the values between separators
	styleBox                   // a table drawn with box characters
	styleColumn                // columns lined up, under a line of dashes
	styleTable                 // a table drawn with + - |
	styleMarkdown              // a table of Markdown
	styleLine                  // one value a line
	styleJSON                  // a JSON array of objects
	styleInsert                // INSERT statements
	styleCount                 // the number of rows
	styleOff                   // nothing
)

// An encoding is how a text or a blob is written.
type encoding int

const (
	encPlain   encoding = iota // as it is
	encSQL                     // an SQL literal
	encRelaxed                 // as it is, or an SQL literal where that could be misread
	encCSV                     // quoted for CSV where it needs it
	encJSON                    // a JSON string
)

// headers says whether the column names are shown.
type headers int

const (
	hdrNone   headers = iota // the mode shows names its own way, or none
	hdrOff                   // not shown
	hdrOn                    // shown above the rows
	hdrAlways                // shown also when there is no row
)

// A modeInfo is one output mode of .mode, as the sqlite3 shell has it.
type modeInfo struct {
	name           string
	style          style
	colSep, rowSep string // set as the mode is chosen, unless ""
	null           string // set as the mode is chosen, unless setNull is false
	setNull        bool
	text, title    encoding
	headers        headers // the default
}

var modes = []modeInfo{
	{name: "box", style: styleBox, setNull: true, headers: hdrAlways},
	{name: "column", style: styleColumn, setNull: true, headers: hdrAlways},
	{name: "count", style: styleCount},
	{name: "csv", style: styleList, colSep: ",", rowSep: "\r\n", setNull: true, text: encCSV, title: encCSV, headers: hdrOff},
	{name: "insert", style: styleInsert, null: "NULL", setNull: true, text: encSQL, title: encSQL, headers: hdrOff},
	{name: "json", style: styleJSON, null: "null", setNull: true, text: encJSON, title: encJSON},
	{name: "line", style: styleLine, colSep: ": ", rowSep: "\n", setNull: true},
	{name: "list", style: styleList, colSep: "|", rowSep: "\n", setNull: true, headers: hdrOff},
	{name: "markdown", style: styleMarkdown, setNull: true, headers: hdrAlways},
	{name: "off", style: styleOff},
	{name: "qbox", style: styleBox, null: "NULL", setNull: true, text: encSQL, headers: hdrAlways},
	{name: "quote", style: styleList, colSep: ",", rowSep: "\n", null: "NULL", setNull: true, text: encSQL, title: encSQL, headers: hdrOff},
	{name: "table", style: styleTable, setNull: true, headers: hdrAlways},
	{name: "tabs", style: styleList, colSep: "\t", rowSep: "\n", setNull: true, text: encCSV, title: encCSV, headers: hdrOff},
}

func findMode(name string) *modeInfo {
	for i := range modes {
		if modes[i].name == name {
			return &modes[i]
		}
	}
	return nil
}

// output is how query results are written: the mode and what was set on
// top of it.
type output struct {
	mode           *modeInfo
	headers        headers // as .headers set it, or hdrNone for the default of the mode
	colSep, rowSep string
	null           string
	table          string // the table of the insert mode
	text           encoding
	// limits are the limits of the interactive default mode: the
	// characters of a value, the lines of a value in a table, and the
	// characters of a column name. 0 for none.
	charLimit, lineLimit, titleLimit int
	// tty says this is the default mode of an interactive session.
	tty bool
}

// setMode changes to mode m, as .mode does: what the mode sets, and the
// headers if .headers did not set them.
func (o *output) setMode(m *modeInfo) {
	o.mode = m
	if m.colSep != "" {
		o.colSep = m.colSep
	}
	if m.rowSep != "" {
		o.rowSep = m.rowSep
	}
	if m.setNull {
		o.null = m.null
	}
	o.text = m.text
	o.charLimit, o.lineLimit, o.titleLimit = 0, 0, 0
	o.tty = false
}

// batchMode is the default mode of a session that is not interactive.
func batchOutput() output {
	o := output{colSep: "|", rowSep: "\n"}
	o.setMode(findMode("list"))
	return o
}

// ttyOutput is the default mode of an interactive session: qbox with text
// quoted only where it could be misread, and limits on what one value
// shows.
func ttyOutput() output {
	o := output{colSep: "|", rowSep: "\n"}
	o.setMode(findMode("qbox"))
	o.text = encRelaxed
	o.charLimit, o.lineLimit, o.titleLimit = 300, 5, 20
	o.tty = true
	return o
}

// showHeaders is whether the names are shown, after .headers.
func (o *output) showHeaders() headers {
	if o.mode.headers == hdrNone {
		return hdrNone
	}
	if o.headers != hdrNone {
		return o.headers
	}
	return o.mode.headers
}

// value is one value of a row, as database/sql gives it.
type value = any

// render is v as the mode writes it with the text encoding enc.
func (o *output) render(v value, enc encoding) string {
	var s string
	switch v := v.(type) {
	case nil:
		return o.null
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		if o.mode.style == styleJSON || o.mode.style == styleInsert {
			return realValue(v)
		}
		return realText(v)
	case string:
		s = o.encodeText(v, enc)
	case []byte:
		switch enc {
		case encSQL, encRelaxed:
			return "x'" + hex.EncodeToString(v) + "'"
		case encJSON:
			var b strings.Builder
			b.WriteByte('"')
			for _, c := range v {
				b.WriteString(`\u00`)
				b.WriteString(hex.EncodeToString([]byte{c}))
			}
			b.WriteByte('"')
			return b.String()
		}
		s = string(v)
	default:
		s = o.encodeText(toText(v), enc)
	}
	s = escapeControls(s)
	if o.charLimit > 0 {
		if cut, ok := cutWidth(s, o.charLimit); ok {
			s = cut + "..."
		}
	}
	return s
}

// toText is a value of a type the driver does not give, as text.
func toText(v any) string {
	if t, ok := v.(interface{ String() string }); ok {
		return t.String()
	}
	return ""
}

// encodeText writes the text s with the encoding enc.
func (o *output) encodeText(s string, enc encoding) string {
	switch enc {
	case encRelaxed:
		if o.relaxable(s) {
			return s
		}
		return sqlQuote(s)
	case encSQL:
		return sqlQuote(s)
	case encCSV:
		if s == "" || csvNeedsQuote(s) || strings.Contains(s, o.colSep) {
			return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
		}
		return s
	case encJSON:
		return jsonQuote(s)
	}
	return s
}

// relaxable says the text s can be shown as it is in the interactive
// default mode: it does not look like a number, NULL, nothing, or begin
// or end with a quote or a space.
func (o *output) relaxable(s string) bool {
	if s == "" {
		return o.null != ""
	}
	if s[0] == '\'' || isSpace(s[0]) || s[len(s)-1] == '\'' || isSpace(s[len(s)-1]) {
		return false
	}
	if s == o.null {
		return false
	}
	i := 0
	if s[0] == '-' || s[0] == '+' {
		i = 1
	}
	if s[i:] == "Inf" {
		return false
	}
	return !looksNumeric(s[i:])
}

// looksNumeric says s is digits, with a fraction and an exponent or not.
func looksNumeric(s string) bool {
	i := 0
	digits := func() int {
		n := 0
		for i < len(s) && '0' <= s[i] && s[i] <= '9' {
			i++
			n++
		}
		return n
	}
	if digits() == 0 {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		digits()
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if digits() == 0 {
			return false
		}
	}
	return i == len(s)
}

func isSpace(c byte) bool { return c == ' ' || '\t' <= c && c <= '\r' }

// sqlQuote is s as an SQL string literal, with unistr() when it holds a
// control character, as SQLite's printf("%#Q") gives it.
func sqlQuote(s string) string {
	ctrl := false
	for i := 0; i < len(s); i++ {
		if s[i] <= 0x1f {
			ctrl = true
			break
		}
	}
	var b strings.Builder
	if !ctrl {
		b.WriteByte('\'')
		b.WriteString(strings.ReplaceAll(s, "'", "''"))
		b.WriteByte('\'')
		return b.String()
	}
	b.WriteString("unistr('")
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'':
			b.WriteString("''")
		case c == '\\':
			b.WriteString(`\\`)
		case c <= 0x1f:
			b.WriteString(`\u00`)
			b.WriteString(hex.EncodeToString([]byte{c}))
		default:
			b.WriteByte(c)
		}
	}
	b.WriteString("')")
	return b.String()
}

// csvNeedsQuote says a CSV field of s is quoted, as the sqlite3 shell
// quotes it: a control character, a space, a quote of either kind, DEL, or
// a byte past ASCII.
func csvNeedsQuote(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c == '"' || c == '\'' || c >= 0x7f {
			return true
		}
	}
	return false
}

// jsonQuote is s as a JSON string.
func jsonQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 {
				b.WriteString(`\u00`)
				b.WriteString(hex.EncodeToString([]byte{c}))
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// escapeControls shows each control character but a tab, a line end and
// the \r of \r\n as ^ and a letter, as the sqlite3 shell does.
func escapeControls(s string) string {
	n := -1
	for i := 0; i < len(s); i++ {
		if isControl(s, i) {
			n = i
			break
		}
	}
	if n < 0 {
		return s
	}
	var b strings.Builder
	b.WriteString(s[:n])
	for i := n; i < len(s); i++ {
		if isControl(s, i) {
			b.WriteByte('^')
			b.WriteByte(0x40 + s[i])
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isControl(s string, i int) bool {
	c := s[i]
	return c <= 0x1f && c != '\t' && c != '\n' && (c != '\r' || i+1 >= len(s) || s[i+1] != '\n')
}

// quoteName is a name as an SQL identifier, quoted when it is not a plain
// word or is a keyword.
func quoteName(name string) string {
	if !needsQuote(name) {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func needsQuote(name string) bool {
	if name == "" {
		return true
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		alpha := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '_'
		if !alpha && (i == 0 || c < '0' || c > '9') {
			return true
		}
	}
	return isKeyword(name)
}

var keywords = sync.OnceValue(func() map[string]bool {
	words, err := csqlite.Keywords()
	if err != nil {
		// Then every name is quoted: still valid SQL.
		return nil
	}
	m := make(map[string]bool, len(words))
	for _, w := range words {
		m[w] = true
	}
	return m
})

func isKeyword(name string) bool {
	k := keywords()
	return k == nil || k[strings.ToUpper(name)]
}

// A result writes the rows of one query in the mode of o.
type result struct {
	o     *output
	w     *bufio.Writer
	names []string
	rows  int
	// cells holds the rendered rows of a table, which is written once all
	// are read, as its widths need them all. num says each is a number.
	cells [][]string
	num   [][]bool
	// insert is the start of the INSERT statement of each row.
	insert string
	// lineW is the width of the widest name, in the line mode.
	lineW int
}

func (o *output) start(w *bufio.Writer, names []string) *result {
	r := &result{o: o, w: w, names: names}
	switch o.mode.style {
	case styleInsert:
		var b strings.Builder
		b.WriteString("INSERT INTO ")
		b.WriteString(quoteName(o.tableName()))
		if o.showHeaders() >= hdrOn {
			for i, n := range names {
				if i == 0 {
					b.WriteByte('(')
				} else {
					b.WriteByte(',')
				}
				b.WriteString(quoteName(n))
			}
			b.WriteByte(')')
		}
		b.WriteString(" VALUES(")
		r.insert = b.String()
	case styleLine:
		for i, n := range names {
			n = o.limitTitle(n)
			names[i] = n
			r.lineW = max(r.lineW, lineWidth(n, 0))
		}
	}
	return r
}

func (o *output) tableName() string {
	if o.table == "" {
		return "tab"
	}
	return o.table
}

// limitTitle cuts a column name to the limit of names, with ... at the
// end, and makes its tabs and line ends spaces.
func (o *output) limitTitle(n string) string {
	if o.titleLimit == 0 {
		return n
	}
	n = strings.Map(func(r rune) rune {
		if r == '\t' || r == '\n' || r == '\r' {
			return ' '
		}
		return r
	}, n)
	if lineWidth(n, 0) <= o.titleLimit {
		return n
	}
	cut, _ := cutWidth(n, o.titleLimit-3)
	return cut + "..."
}

// row writes or keeps one row.
func (r *result) row(vals []value) {
	o := r.o
	switch o.mode.style {
	case styleOff, styleCount:
	case styleList:
		if r.rows == 0 && o.showHeaders() >= hdrOn {
			r.listNames()
		}
		for i, v := range vals {
			if i > 0 {
				r.w.WriteString(o.colSep)
			}
			r.w.WriteString(o.render(v, o.text))
		}
		r.w.WriteString(o.rowSep)
	case styleJSON:
		if r.rows == 0 {
			r.w.WriteString("[{")
		} else {
			r.w.WriteString("},\n{")
		}
		for i, v := range vals {
			if i > 0 {
				r.w.WriteByte(',')
			}
			r.w.WriteString(jsonQuote(r.names[i]))
			r.w.WriteByte(':')
			r.w.WriteString(o.render(v, encJSON))
		}
	case styleInsert:
		r.w.WriteString(r.insert)
		for i, v := range vals {
			if i > 0 {
				r.w.WriteByte(',')
			}
			r.w.WriteString(o.render(v, encSQL))
		}
		r.w.WriteString(");\n")
	case styleLine:
		if r.rows > 0 {
			r.w.WriteByte('\n')
		}
		for i, v := range vals {
			n := r.names[i]
			r.w.WriteString(strings.Repeat(" ", r.lineW-lineWidth(n, 0)))
			r.w.WriteString(n)
			r.w.WriteString(o.colSep)
			lines := strings.Split(o.render(v, o.text), "\n")
			for k, l := range lines {
				if k > 0 {
					r.w.WriteString(strings.Repeat(" ", r.lineW+len(o.colSep)))
				}
				if o.lineLimit > 0 && k == o.lineLimit {
					r.w.WriteString("...\n")
					break
				}
				r.w.WriteString(l)
				r.w.WriteByte('\n')
			}
		}
	default:
		cells := make([]string, len(vals))
		num := make([]bool, len(vals))
		for i, v := range vals {
			cells[i] = o.render(v, o.text)
			switch v.(type) {
			case int64, float64:
				num[i] = true
			}
		}
		r.cells = append(r.cells, cells)
		r.num = append(r.num, num)
	}
	r.rows++
}

// end writes what follows the rows.
func (r *result) end() {
	switch r.o.mode.style {
	case styleCount:
		r.w.WriteString(strconv.Itoa(r.rows))
		r.w.WriteByte('\n')
	case styleJSON:
		if r.rows > 0 {
			r.w.WriteString("}]\n")
		}
	case styleBox, styleColumn, styleTable, styleMarkdown:
		r.table()
	case styleList:
		if r.rows == 0 && r.o.showHeaders() == hdrAlways {
			r.listNames()
		}
	}
}

// listNames writes the column names as the list mode does, as a row.
func (r *result) listNames() {
	o := r.o
	for i, n := range r.names {
		if i > 0 {
			r.w.WriteString(o.colSep)
		}
		r.w.WriteString(escapeControls(o.encodeText(n, o.mode.title)))
	}
	r.w.WriteString(o.rowSep)
}
