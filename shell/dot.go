// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
)

// A dotCmd is one dot command.
type dotCmd struct {
	name  string
	usage string // the arguments, for .help
	help  string
	// run runs the command with its arguments, the name first. It gives
	// quit to end the input it was read from, or an error to show.
	run func(s *session, args []string) (quit bool, err error)
}

// errUsage is an error of the arguments of a command: the shell shows the
// usage of the command.
var errUsage = errors.New("usage")

// dotCmds are the dot commands of the shell, by name.
var dotCmds []dotCmd

func init() {
	dotCmds = []dotCmd{
		{"bail", "on|off", "Stop after hitting an error.  Default OFF", flag(func(s *session) *bool { return &s.bail })},
		{"changes", "on|off", "Show number of rows changed by SQL", flag(func(s *session) *bool { return &s.changes })},
		{"databases", "", "List names and files of attached databases", (*session).dotDatabases},
		{"dump", "?OBJECTS?", "Render database content as SQL", (*session).dotDump},
		{"echo", "on|off", "Turn command echo on or off", flag(func(s *session) *bool { return &s.echo })},
		{"exit", "?CODE?", "Exit this program with return-code CODE", (*session).dotExit},
		{"headers", "off|on|always", "Turn display of headers on or off", (*session).dotHeaders},
		{"help", "?PATTERN?", "Show help text for PATTERN", (*session).dotHelp},
		{"indexes", "?PATTERN?", "Show names of indexes matching PATTERN", (*session).dotIndexes},
		{"mode", "?MODE? ?TABLE?", "Set output mode", (*session).dotMode},
		{"nullvalue", "STRING", "Use STRING in place of NULL values", (*session).dotNullvalue},
		{"once", "?FILE?", "Output for the next SQL command only to FILE", (*session).dotOnce},
		{"output", "?FILE?", "Send output to FILE or stdout if FILE is omitted", (*session).dotOutput},
		{"print", "STRING...", "Print literal STRING", (*session).dotPrint},
		{"quit", "", "Stop interpreting input stream, exit if primary.", func(*session, []string) (bool, error) { return true, nil }},
		{"read", "FILE", "Read input from FILE", (*session).dotRead},
		{"schema", "?--nosys? ?PATTERN?", "Show the CREATE statements matching PATTERN", (*session).dotSchema},
		{"separator", "COL ?ROW?", "Change the column and row separators", (*session).dotSeparator},
		{"show", "", "Show the current values for various settings", (*session).dotShow},
		{"tables", "?TABLE?", "List names of tables matching LIKE pattern TABLE", (*session).dotTables},
		{"timeout", "MS", "Try opening locked tables for MS milliseconds", (*session).dotTimeout},
		{"timer", "on|off|once", "Turn SQL timer on or off", (*session).dotTimer},
	}
}

// otherDotCmds are the dot commands of the sqlite3 shell that this shell
// does not have. .indices is .indexes.
var otherDotCmds = []string{
	"archive", "auth", "backup", "binary", "breakpoint", "cd", "check", "clone", "connection",
	"crlf", "crnl", "dbconfig", "dbinfo", "dbtotxt", "diskused", "eqp", "excel", "expert",
	"explain", "filectrl", "fullschema", "imposter", "import", "intck", "iotrace", "limits", "lint",
	"load", "log", "nonce", "open", "parameter", "progress", "prompt", "recover", "restore", "save",
	"scanstats", "scanstatus", "selecttrace", "selftest", "session", "sha3sum", "shell", "stats",
	"system", "testcase", "testctrl", "trace", "treetrace", "unmodule", "version", "vfsinfo",
	"vfslist", "vfsname", "wheretrace", "width", "www",
}

// findDot is the command a name or the start of one names, as the sqlite3
// shell takes ".h" for ".headers": the first in the order of names. other
// is a command of the sqlite3 shell this shell does not have.
func findDot(name string) (cmd *dotCmd, other string) {
	if name == "indices" {
		name = "indexes"
	}
	type entry struct {
		name string
		cmd  *dotCmd
	}
	var all []entry
	for i := range dotCmds {
		all = append(all, entry{dotCmds[i].name, &dotCmds[i]})
	}
	for _, n := range otherDotCmds {
		all = append(all, entry{n, nil})
	}
	slices.SortFunc(all, func(a, b entry) int { return strings.Compare(a.name, b.name) })
	for _, exact := range []bool{true, false} {
		for _, e := range all {
			if exact && e.name == name || !exact && strings.HasPrefix(e.name, name) {
				if e.cmd == nil {
					return nil, e.name
				}
				return e.cmd, ""
			}
		}
	}
	return nil, ""
}

// dot runs a line that starts with a dot. It gives quit when the command
// ends the input it came from, and failed when it gave an error.
func (s *session) dot(line string) (quit, failed bool) {
	args := splitArgs(line[1:])
	if len(args) == 0 {
		return false, false
	}
	cmd, other := findDot(args[0])
	switch {
	case other != "":
		s.errorf("Error: .%s is not supported here: use the sqlite3 shell for it", other)
		return false, true
	case cmd == nil:
		s.errorf("Error: unknown command or invalid arguments:  \"%s\". Enter \".help\" for help", args[0])
		return false, true
	}
	// The file of .once takes the output of the next command, of any kind.
	var once *os.File
	if s.once {
		once = s.outFile
	}
	quit, err := cmd.run(s, args)
	if once != nil && s.outFile == once {
		s.closeOut()
	}
	switch {
	case errors.Is(err, errQuiet):
		return quit, true
	case errors.Is(err, errUsage):
		s.errorf("Usage: .%s %s", cmd.name, cmd.usage)
		return quit, true
	case err != nil:
		s.errorf("Error: %v", s.message(err))
		return quit, true
	}
	return quit, false
}

// splitArgs cuts the text of a dot command into its arguments: words
// between spaces, or quoted with ' or ", where " reads backslash escapes.
func splitArgs(line string) []string {
	var args []string
	i := 0
	for {
		for i < len(line) && isSpace(line[i]) {
			i++
		}
		if i >= len(line) {
			return args
		}
		if q := line[i]; q == '\'' || q == '"' {
			i++
			from := i
			for i < len(line) && line[i] != q {
				if q == '"' && line[i] == '\\' && i+1 < len(line) {
					i++
				}
				i++
			}
			a := line[from:min(i, len(line))]
			if q == '"' {
				a = unescape(a)
			}
			args = append(args, a)
			i++
			continue
		}
		from := i
		for i < len(line) && !isSpace(line[i]) {
			i++
		}
		args = append(args, line[from:i])
	}
}

// boolValue reads on, off and the other words the sqlite3 shell takes,
// and takes anything else as off, after saying so, as the sqlite3 shell
// does.
func (s *session) boolValue(a string) bool {
	switch strings.ToLower(a) {
	case "on", "yes", "true":
		return true
	case "off", "no", "false":
		return false
	}
	if n, err := strconv.ParseInt(a, 0, 64); err == nil {
		return n != 0
	}
	s.errorf("ERROR: Not a boolean value: \"%s\". Assuming \"no\".", a)
	return false
}

// flag is a command that turns the setting at f on or off.
func flag(f func(*session) *bool) func(*session, []string) (bool, error) {
	return func(s *session, args []string) (bool, error) {
		if len(args) != 2 {
			return false, errUsage
		}
		*f(s) = s.boolValue(args[1])
		return false, nil
	}
}

func (s *session) dotExit(args []string) (bool, error) {
	code := 0
	if len(args) > 1 {
		n, err := strconv.Atoi(args[1])
		if err != nil {
			return false, errUsage
		}
		code = n
	}
	s.exit, s.exitCode = true, code
	return true, nil
}

func (s *session) dotHeaders(args []string) (bool, error) {
	if len(args) != 2 {
		return false, errUsage
	}
	if args[1] == "always" {
		s.out.headers = hdrAlways
		return false, nil
	}
	s.out.headers = hdrOff
	if s.boolValue(args[1]) {
		s.out.headers = hdrOn
	}
	return false, nil
}

func (s *session) dotHelp(args []string) (bool, error) {
	n := 0
	for _, c := range dotCmds {
		if len(args) > 1 && !strings.HasPrefix(c.name, args[1]) {
			continue
		}
		fmt.Fprintf(s.w, "%-24s %s\n", strings.TrimSpace("."+c.name+" "+c.usage), c.help)
		n++
	}
	if n == 0 {
		fmt.Fprintf(s.w, "Nothing matches '%s'\n", args[1])
	}
	return false, nil
}

func (s *session) dotMode(args []string) (bool, error) {
	if len(args) == 1 {
		fmt.Fprintln(s.w, s.describeMode())
		return false, nil
	}
	if len(args) > 3 {
		return false, errUsage
	}
	m := findMode(args[1])
	if m == nil {
		return false, fmt.Errorf("unknown mode \"%s\": use one of %s", args[1], modeNames())
	}
	s.out.setMode(m)
	if len(args) == 3 {
		s.out.table = args[2]
	}
	return false, nil
}

func modeNames() string {
	var names []string
	for _, m := range modes {
		names = append(names, m.name)
	}
	return strings.Join(names, " ")
}

// describeMode is the mode as .mode shows it: its name and what differs
// from what the mode sets.
func (s *session) describeMode() string {
	o := &s.out
	m := o.mode
	var b strings.Builder
	b.WriteString(".mode " + m.name)
	if o.tty {
		b.WriteString(" --limits on --quote relaxed")
	}
	if m.style == styleInsert && o.table != "" {
		b.WriteString(" --tablename " + cQuote(o.table))
	}
	if m.colSep != "" && o.colSep != m.colSep {
		b.WriteString(" --colsep " + cQuote(o.colSep))
	}
	if m.rowSep != "" && o.rowSep != m.rowSep {
		b.WriteString(" --rowsep " + cQuote(o.rowSep))
	}
	if m.setNull && o.null != m.null {
		b.WriteString(" --null " + cQuote(o.null))
	}
	if m.headers != hdrNone && o.headers != hdrNone && o.headers != m.headers {
		b.WriteString(" --titles " + headersName(o.headers))
	}
	return b.String()
}

func headersName(h headers) string {
	switch h {
	case hdrOn:
		return "on"
	case hdrAlways:
		return "always"
	}
	return "off"
}

// cQuote is s in double quotes, with C's escapes.
func cQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < ' ' {
				fmt.Fprintf(&b, `\%03o`, c)
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (s *session) dotNullvalue(args []string) (bool, error) {
	if len(args) != 2 {
		return false, errUsage
	}
	s.out.null = args[1]
	return false, nil
}

func (s *session) dotSeparator(args []string) (bool, error) {
	if len(args) != 2 && len(args) != 3 {
		return false, errUsage
	}
	s.out.colSep = unescape(args[1])
	if len(args) == 3 {
		s.out.rowSep = unescape(args[2])
	}
	return false, nil
}

func (s *session) dotPrint(args []string) (bool, error) {
	fmt.Fprintln(s.w, strings.Join(args[1:], " "))
	return false, nil
}

// errNoFiles ends the error of a command that WithoutFiles turns off.
var errNoFiles = errors.New("is off: this shell opens no file but its database")

// openOut sends results to the file name from now on.
func (s *session) openOut(name string, once bool) error {
	if strings.HasPrefix(name, "|") {
		return errors.New("output to a pipe is not supported here: use the sqlite3 shell for it")
	}
	if strings.HasPrefix(name, "-") {
		return fmt.Errorf("the option %s is not supported here: use the sqlite3 shell for it", name)
	}
	if name == "off" {
		name = os.DevNull
	} else if s.noFiles {
		cmd := ".output"
		if once {
			cmd = ".once"
		}
		// As a file that cannot be opened: results go to stdout again.
		s.closeOut()
		return fmt.Errorf("%s to a file %w", cmd, errNoFiles)
	}
	s.closeOut()
	f, err := os.Create(name)
	if err != nil {
		return fmt.Errorf("cannot open \"%s\": %v", name, err)
	}
	s.outFile, s.outName, s.once = f, name, once
	s.setOut(f)
	return nil
}

func (s *session) dotOutput(args []string) (bool, error) {
	switch len(args) {
	case 1:
		s.closeOut()
		return false, nil
	case 2:
		if args[1] == "stdout" {
			s.closeOut()
			return false, nil
		}
		return false, s.openOut(args[1], false)
	}
	return false, errUsage
}

func (s *session) dotOnce(args []string) (bool, error) {
	switch len(args) {
	case 1:
		s.closeOut()
		return false, nil
	case 2:
		if args[1] == "stdout" {
			s.closeOut()
			return false, nil
		}
	default:
		return false, errUsage
	}
	return false, s.openOut(args[1], true)
}

func (s *session) dotRead(args []string) (bool, error) {
	if len(args) != 2 {
		return false, errUsage
	}
	if strings.HasPrefix(args[1], "|") {
		return false, errors.New("reading the output of a command is not supported here: use the sqlite3 shell for it")
	}
	if s.noFiles {
		return false, fmt.Errorf(".read %w", errNoFiles)
	}
	f, err := os.Open(args[1])
	if err != nil {
		return false, fmt.Errorf("cannot open \"%s\"", args[1])
	}
	defer f.Close()
	errs, _ := s.process(bufio.NewReader(f), args[1], false)
	if errs > 0 {
		// The errors were shown already.
		return false, errQuiet
	}
	return false, nil
}

// errQuiet is a command that failed and said why already.
var errQuiet = errors.New("")

func (s *session) dotTimeout(args []string) (bool, error) {
	if len(args) != 2 {
		return false, errUsage
	}
	ms, err := strconv.Atoi(args[1])
	if err != nil || ms < 0 {
		return false, errUsage
	}
	_, err = s.conn.ExecContext(s.ctx, "PRAGMA busy_timeout = "+strconv.Itoa(ms))
	if err != nil {
		return false, errors.New(s.message(err))
	}
	return false, nil
}

func (s *session) dotShow(args []string) (bool, error) {
	if len(args) != 1 {
		return false, errUsage
	}
	o := &s.out
	onOff := func(b bool) string {
		if b {
			return "on"
		}
		return "off"
	}
	output := "stdout"
	if s.outFile != nil {
		output = s.outName
	}
	file := ""
	for _, d := range s.databases() {
		if d.name == "main" {
			file = d.file
		}
	}
	for _, kv := range [][2]string{
		{"echo", onOff(s.echo)},
		{"headers", headersName(o.showHeaders())},
		{"mode", o.mode.name},
		{"nullvalue", cQuote(o.null)},
		{"output", output},
		{"colseparator", cQuote(o.colSep)},
		{"rowseparator", cQuote(o.rowSep)},
		{"filename", file},
	} {
		fmt.Fprintf(s.w, "%12s: %s\n", kv[0], kv[1])
	}
	return false, nil
}

// A database is one of PRAGMA database_list.
type database struct{ name, file string }

func (s *session) databases() []database {
	rows, err := s.conn.QueryContext(s.ctx, "PRAGMA database_list")
	if err != nil {
		return nil
	}
	defer rows.Close()
	var dbs []database
	for rows.Next() {
		var seq int
		var d database
		if rows.Scan(&seq, &d.name, &d.file) == nil {
			dbs = append(dbs, d)
		}
	}
	return dbs
}

func (s *session) dotDatabases(args []string) (bool, error) {
	if len(args) != 1 {
		return false, errUsage
	}
	rows, err := s.conn.QueryContext(s.ctx, "PRAGMA database_list")
	if err != nil {
		return false, errors.New(s.message(err))
	}
	defer rows.Close()
	for rows.Next() {
		var seq int
		var d database
		if err := rows.Scan(&seq, &d.name, &d.file); err != nil {
			return false, errors.New(s.message(err))
		}
		if d.file == "" {
			d.file = `""`
		}
		fmt.Fprintf(s.w, "%s: %s\n", d.name, d.file)
	}
	if err := rows.Err(); err != nil {
		return false, errors.New(s.message(err))
	}
	return false, nil
}

// names runs q, which gives one column of text, and gives its rows.
func (s *session) names(q string, args ...any) ([]string, error) {
	return s.namesIn(s.ctx, q, args...)
}

// namesIn is names with the context ctx.
func (s *session) namesIn(ctx context.Context, q string, args ...any) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, errors.New(s.message(err))
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, errors.New(s.message(err))
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New(s.message(err))
	}
	return out, nil
}

func (s *session) dotTables(args []string) (bool, error) {
	if len(args) > 2 {
		return false, errUsage
	}
	var parts []string
	var qargs []any
	for _, d := range s.databases() {
		sel := "SELECT name FROM "
		if d.name != "main" {
			sel = "SELECT " + sqlQuote(d.name) + "||'.'||name FROM "
		}
		q := sel + quoteIdent(d.name) + ".sqlite_schema WHERE type IN ('table','view') AND name NOT LIKE 'sqlite__%' ESCAPE '_'"
		if len(args) == 2 {
			q += " AND name LIKE ?"
			qargs = append(qargs, args[1])
		}
		parts = append(parts, q)
	}
	if len(parts) == 0 {
		return false, nil
	}
	names, err := s.names(strings.Join(parts, " UNION ALL ")+" ORDER BY 1", qargs...)
	if err != nil {
		return false, err
	}
	s.columns(names)
	return false, nil
}

func (s *session) dotIndexes(args []string) (bool, error) {
	if len(args) > 2 {
		return false, errUsage
	}
	q := "SELECT if(t.schema='main',i.name,t.schema||'.'||i.name) FROM pragma_table_list t, pragma_index_list(t.name,t.schema) i WHERE i.name NOT LIKE 'sqlite__%' ESCAPE '_'"
	var qargs []any
	if len(args) == 2 {
		q += " AND i.name LIKE '%'||?||'%'"
		qargs = append(qargs, args[1])
	}
	names, err := s.names(q+" ORDER BY 1", qargs...)
	if err != nil {
		return false, err
	}
	s.columns(names)
	return false, nil
}

// quoteIdent is name in double quotes.
func quoteIdent(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// columns writes names in as many columns as fit in 80 characters, down
// each column first, as the sqlite3 shell lists tables.
func (s *session) columns(names []string) {
	if len(names) == 0 {
		return
	}
	const screen = 80
	w := make([]int, len(names))
	for i, n := range names {
		w[i] = lineWidth(n, 0)
	}
	// layout gives the widths of n columns, or nil when they do not fit.
	layout := func(n int) []int {
		rows := (len(names) + n - 1) / n
		ws := make([]int, n)
		total := 2 * (n - 1)
		for i, x := range w {
			ws[i/rows] = max(ws[i/rows], x)
		}
		for _, x := range ws {
			total += x
		}
		if total > screen {
			return nil
		}
		return ws
	}
	cols, ws := 1, []int{slices.Max(w)}
	if len(names) > 1 && screen > ws[0]+3 {
		for next := 2; ; {
			l := layout(next)
			if l == nil {
				break
			}
			cols, ws = next, l
			rows := (len(names) + cols - 1) / cols
			if rows == 1 {
				break
			}
			for next++; (len(names)+next-1)/next == rows; next++ {
			}
		}
	}
	rows := (len(names) + cols - 1) / cols
	margin := 2
	if cols > 1 {
		total := 0
		for _, x := range ws {
			total += x
		}
		margin = min((screen-total)/(cols-1), 5)
	}
	for r := range rows {
		var b strings.Builder
		for c := range cols {
			i := c*rows + r
			if c > 0 {
				b.WriteString(strings.Repeat(" ", margin))
			}
			if i < len(names) {
				b.WriteString(names[i])
				b.WriteString(strings.Repeat(" ", ws[c]-w[i]))
			} else {
				b.WriteString(strings.Repeat(" ", ws[c]))
			}
		}
		fmt.Fprintln(s.w, strings.TrimRight(b.String(), " "))
	}
}

func (s *session) dotSchema(args []string) (bool, error) {
	pattern, nosys := "", false
	for _, a := range args[1:] {
		switch {
		case a == "--nosys" || a == "-nosys":
			nosys = true
		case strings.HasPrefix(a, "-"):
			return false, fmt.Errorf(".schema %s is not supported here: use the sqlite3 shell for it", a)
		case pattern != "":
			return false, errUsage
		default:
			pattern = a
		}
	}
	for _, d := range s.databases() {
		q := "SELECT sql, type, name FROM " + quoteIdent(d.name) + ".sqlite_schema WHERE sql IS NOT NULL"
		if nosys {
			q += " AND name NOT LIKE 'sqlite__%' ESCAPE '_'"
		}
		var qargs []any
		if pattern != "" {
			key := "lower(tbl_name)"
			if strings.Contains(pattern, ".") {
				key = "lower(" + sqlQuote(d.name) + "||'.'||tbl_name)"
			}
			if strings.ContainsAny(pattern, "*?[") {
				q += " AND " + key + " GLOB ?"
			} else {
				q += " AND " + key + " LIKE ? ESCAPE '\\'"
			}
			qargs = append(qargs, pattern)
		}
		rows, err := s.conn.QueryContext(s.ctx, q+" ORDER BY rowid", qargs...)
		if err != nil {
			return false, errors.New(s.message(err))
		}
		type entry struct{ sql, typ, name string }
		var entries []entry
		for rows.Next() {
			var e entry
			if err := rows.Scan(&e.sql, &e.typ, &e.name); err != nil {
				rows.Close()
				return false, errors.New(s.message(err))
			}
			entries = append(entries, e)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return false, errors.New(s.message(err))
		}
		for _, e := range entries {
			fmt.Fprintln(s.w, s.schemaText(d.name, e.sql, e.typ, e.name))
		}
	}
	return false, nil
}

// schemaText is the CREATE statement sql of an object of the database
// schema as .schema shows it: named with its database when that is not
// main, with a ';', and a view with the names of its columns.
func (s *session) schemaText(schema, sql, typ, name string) string {
	if schema != "main" {
		for _, p := range []string{"TABLE", "INDEX", "UNIQUE INDEX", "VIEW", "TRIGGER", "VIRTUAL TABLE"} {
			head := "CREATE " + p + " "
			if strings.HasPrefix(sql, head) {
				q := schema
				if needsQuote(schema) && schema != "temp" {
					q = quoteIdent(schema)
				}
				sql = head + q + "." + sql[len(head):]
				break
			}
		}
	}
	sql += ";"
	if typ == "view" {
		cols, err := s.names("SELECT name FROM pragma_table_info(?, ?)", name, schema)
		if err == nil {
			for i, c := range cols {
				cols[i] = quoteName(c)
			}
			sql += "\n/* " + quoteName(name) + "(" + strings.Join(cols, ",") + ") */"
		}
	}
	return sql
}

func (s *session) dotTimer(args []string) (bool, error) {
	if len(args) != 2 {
		return false, errUsage
	}
	if args[1] == "once" {
		s.timerOnce = true
		return false, nil
	}
	s.timer = s.boolValue(args[1])
	return false, nil
}
