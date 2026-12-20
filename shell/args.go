// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"fmt"
	"strconv"
	"strings"
)

// options are what the command line arguments of a session ask for.
type options struct {
	// settings change the output once the default mode is chosen, in the
	// order of the arguments.
	settings []func(*session)
	// cmds are the commands of -cmd, sql the SQL and dot commands to run
	// in place of stdin, and cmdArg and sqlArg their places on the command
	// line.
	cmds, sql      []string
	cmdArg, sqlArg []int
	help, version  bool
	readonly       bool
}

// optionsHelp lists the options of Run.
const optionsHelp = `OPTIONS include:
   --                   treat no subsequent arguments as options
   -bail                stop after hitting an error
   -batch               force batch I/O
   -box                 set '.mode box'
   -cmd COMMAND         run "COMMAND" before reading stdin
   -column              set '.mode column'
   -csv                 set '.mode csv'
   -echo                print inputs before execution
   -[no]header          turn headers on or off
   -help                show this message
   -interactive         force interactive I/O
   -json                set '.mode json'
   -line                set '.mode line'
   -list                set '.mode list'
   -markdown            set '.mode markdown'
   -nullvalue TEXT      set text string for NULL values. Default ''
   -quote               set '.mode quote'
   -readonly            open the database read-only
   -separator SEP       set output column separator. Default: '|'
   -table               set '.mode table'
   -tabs                set '.mode tabs'
   -version             show SQLite version
`

// unsupportedOptions are options of the sqlite3 shell this shell does not
// have.
var unsupportedOptions = map[string]bool{
	"append": true, "ascii": true, "cmdline-edit": true, "deserialize": true, "escape": true,
	"heap": true, "html": true, "ifexists": true, "init": true, "lookaside": true, "maxsize": true,
	"memtrace": true, "mmap": true, "multiplex": true, "newline": true, "nofollow": true,
	"nonce": true, "no-rowid-in-view": true, "pagecache": true, "pcachetrace": true, "safe": true,
	"screenwidth": true, "sorterref": true, "stats": true, "unsafe-testing": true, "vfs": true,
	"vfstrace": true, "zip": true, "A": true,
}

// parseArgs reads the command line arguments. The places it keeps count
// the program and the file name before args, as the sqlite3 shell counts.
func (s *session) parseArgs(args []string) (*options, error) {
	o := &options{}
	options := true
	for i := 0; i < len(args); i++ {
		a := args[i]
		place := i + 2
		if !options || !strings.HasPrefix(a, "-") || a == "-" {
			o.sql = append(o.sql, a)
			o.sqlArg = append(o.sqlArg, place)
			continue
		}
		if a == "--" {
			options = false
			continue
		}
		name := strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-")
		value := func() (string, error) {
			if i+1 >= len(args) {
				return "", fmt.Errorf("missing argument to %s", a)
			}
			i++
			return args[i], nil
		}
		if m := findMode(name); m != nil && name != "count" && name != "off" && name != "insert" && name != "qbox" {
			o.settings = append(o.settings, func(s *session) { s.out.setMode(m) })
			continue
		}
		switch name {
		case "bail":
			s.bail = true
		case "batch":
			s.interactive, s.ttyOut = false, false
		case "interactive":
			s.interactive = true
		case "echo":
			s.echo = true
		case "header":
			o.settings = append(o.settings, func(s *session) { s.out.headers = hdrAlways })
		case "noheader":
			o.settings = append(o.settings, func(s *session) { s.out.headers = hdrOff })
		case "separator":
			v, err := value()
			if err != nil {
				return nil, err
			}
			o.settings = append(o.settings, func(s *session) { s.out.colSep = v })
		case "nullvalue":
			v, err := value()
			if err != nil {
				return nil, err
			}
			o.settings = append(o.settings, func(s *session) { s.out.null = v })
		case "cmd":
			v, err := value()
			if err != nil {
				return nil, err
			}
			o.cmds = append(o.cmds, v)
			o.cmdArg = append(o.cmdArg, place+1)
		case "readonly":
			o.readonly = true
		case "noinit":
			// No ~/.sqliterc is read.
		case "help":
			o.help = true
		case "version":
			o.version = true
		default:
			if unsupportedOptions[name] {
				return nil, fmt.Errorf("%s is not supported here: use the sqlite3 shell for it", a)
			}
			return nil, fmt.Errorf("unknown option: %s", a)
		}
	}
	return o, nil
}

// unescape reads the backslash escapes of s, as the sqlite3 shell does in
// a separator and a quoted argument of a dot command: \t \n \r \\ \" \',
// \xHH and octal.
func unescape(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' || i+1 >= len(s) {
			b.WriteByte(c)
			continue
		}
		i++
		switch c = s[i]; c {
		case 'a':
			b.WriteByte('\a')
		case 'b':
			b.WriteByte('\b')
		case 'e':
			b.WriteByte(0x1b)
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'v':
			b.WriteByte('\v')
		case 'x':
			j := i + 1
			for j < len(s) && j < i+3 && isHex(s[j]) {
				j++
			}
			if j == i+1 {
				b.WriteByte('x')
				continue
			}
			v, _ := strconv.ParseUint(s[i+1:j], 16, 8)
			b.WriteByte(byte(v))
			i = j - 1
		default:
			if '0' <= c && c <= '7' {
				j := i
				for j < len(s) && j < i+3 && '0' <= s[j] && s[j] <= '7' {
					j++
				}
				v, _ := strconv.ParseUint(s[i:j], 8, 8)
				b.WriteByte(byte(v))
				i = j - 1
				continue
			}
			b.WriteByte(c)
		}
	}
	return b.String()
}

func isHex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}
