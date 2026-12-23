// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"unicode"
)

// camelCase cuts identifiers at their capitals: NewDetectorConfig gives new,
// detector and config.
type camelCase struct {
	// whole adds each identifier of several parts whole, colocated with
	// its first part.
	whole bool
	// before runs on each text before it is cut.
	before func(text string) error
	calls  *atomic.Int64
}

func (c camelCase) Tokenize(text string, why TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	if c.calls != nil {
		c.calls.Add(1)
	}
	if c.before != nil {
		if err := c.before(text); err != nil {
			return err
		}
	}
	word := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }
	for i := 0; i < len(text); {
		if !word(rune(text[i])) {
			i++
			continue
		}
		from, parts := i, 0
		for i < len(text) && word(rune(text[i])) {
			j := i + 1
			for j < len(text) && word(rune(text[j])) && !unicode.IsUpper(rune(text[j])) {
				j++
			}
			if err := add(strings.ToLower(text[i:j]), i, j, false); err != nil {
				return err
			}
			if parts++; parts == 1 && c.whole {
				end := j
				for end < len(text) && word(rune(text[end])) {
					end++
				}
				if end > j {
					if err := add(strings.ToLower(text[from:end]), from, end, true); err != nil {
						return err
					}
				}
			}
			i = j
		}
	}
	return nil
}

func withCamelCase(c camelCase) Option {
	return WithTokenizer("camelcase", func(args []string) (Tokenizer, error) { return c, nil })
}

func openTokenized(t *testing.T, opts ...Option) *sql.DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "t.db"), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func queryStrings(t *testing.T, db interface {
	Query(string, ...any) (*sql.Rows, error)
}, q string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return out
}

// checkSearchTable holds the index of table to its rows.
func checkSearchTable(t *testing.T, db *sql.DB, table string) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO ` + table + `(` + table + `, rank) VALUES ('integrity-check', 1)`); err != nil {
		t.Errorf("the index of %s: %v", table, err)
	}
}

// A tokenizer of the program cuts the text of a table made with its name:
// a part of an identifier finds it, and snippet() marks the text as it is.
func TestGoTokenizer(t *testing.T) {
	db := openTokenized(t, withCamelCase(camelCase{}))
	mustExecDB(t, db, `CREATE VIRTUAL TABLE docs USING fts5(body, tokenize='camelcase')`)
	mustExecDB(t, db, `INSERT INTO docs VALUES ('cfg := NewDetectorConfig() makes it'), ('nothing here')`)
	for q, want := range map[string]string{
		`detector`:          `cfg := New[Detector]Config() makes it`,
		`NewDetectorConfig`: `cfg := [NewDetectorConfig]() makes it`,
		`config makes`:      `cfg := NewDetector[Config]() [makes] it`,
		`det*`:              `cfg := New[Detector]Config() makes it`,
	} {
		got := queryStrings(t, db, `SELECT highlight(docs, 0, '[', ']') FROM docs WHERE docs MATCH ?`, q)
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
	if got := queryStrings(t, db, `SELECT snippet(docs, 0, '[', ']', '...', 3) FROM docs('detector')`); len(got) != 1 || !strings.Contains(got[0], "New[Detector]") {
		t.Errorf("snippet: %q", got)
	}
	mustExecDB(t, db, `UPDATE docs SET body = 'OtherThing' WHERE rowid = 1`)
	mustExecDB(t, db, `DELETE FROM docs WHERE rowid = 2`)
	if got := queryStrings(t, db, `SELECT body FROM docs('detector OR nothing OR thing')`); len(got) != 1 || got[0] != "OtherThing" {
		t.Errorf("after the update and the delete: %q", got)
	}
	checkSearchTable(t, db, "docs")
}

// A colocated token is found at the place of the token before it, FTS5
// wraps the tokenizer as its own, the arguments reach the function that
// makes it, and an empty token is its bytes of the text.
func TestGoTokenizerForms(t *testing.T) {
	var got [][]string
	db := openTokenized(t,
		WithTokenizer("CamelCase", func(args []string) (Tokenizer, error) {
			got = append(got, args)
			return camelCase{whole: true}, nil
		}),
		WithTokenizer("plain", func(args []string) (Tokenizer, error) { return spans{}, nil }))
	mustExecDB(t, db, `CREATE VIRTUAL TABLE docs USING fts5(body, tokenize="camelcase a 'b c'")`)
	mustExecDB(t, db, `INSERT INTO docs VALUES ('NewDetectorConfig runs')`)
	if len(got) == 0 || len(got[0]) != 2 || got[0][0] != "a" || got[0][1] != "b c" {
		t.Errorf("the arguments: %q", got)
	}
	for q, want := range map[string]string{
		`newdetectorconfig`:      `[New]DetectorConfig runs`,
		`detector`:               `New[Detector]Config runs`,
		`newdetectorconfig runs`: `[New]DetectorConfig [runs]`,
	} {
		if got := queryStrings(t, db, `SELECT highlight(docs, 0, '[', ']') FROM docs WHERE docs MATCH ?`, q); len(got) != 1 || got[0] != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
	mustExecDB(t, db, `CREATE VIRTUAL TABLE stems USING fts5(body, tokenize='porter camelcase')`)
	mustExecDB(t, db, `INSERT INTO stems VALUES ('RunningDatabases')`)
	if got := queryStrings(t, db, `SELECT body FROM stems('database run')`); len(got) != 1 {
		t.Errorf("porter around it: %q", got)
	}
	mustExecDB(t, db, `CREATE VIRTUAL TABLE p USING fts5(body, tokenize='plain')`)
	mustExecDB(t, db, `INSERT INTO p VALUES ('go routines'), ('other')`)
	if got := queryStrings(t, db, `SELECT body FROM p('go')`); len(got) != 1 || got[0] != "go routines" {
		t.Errorf("empty tokens: %q", got)
	}
	for _, table := range []string{"docs", "stems", "p"} {
		checkSearchTable(t, db, table)
	}
}

// spans gives each word as an empty token: its bytes of the text.
type spans struct{}

func (spans) Tokenize(text string, why TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	for i := 0; i < len(text); {
		if text[i] == ' ' {
			i++
			continue
		}
		j := i
		for j < len(text) && text[j] != ' ' {
			j++
		}
		if err := add("", i, j, false); err != nil {
			return err
		}
		i = j
	}
	return nil
}

// tokens gives the tokens it holds, whatever the text, and what add
// answered each.
type tokens struct {
	list []struct {
		token      string
		start, end int
		colocated  bool
	}
	errs  *[]error
	after func(add func(token string, start, end int, colocated bool) error)
}

func (k tokens) Tokenize(text string, why TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	for _, x := range k.list {
		err := add(x.token, x.start, x.end, x.colocated)
		if k.errs != nil {
			*k.errs = append(*k.errs, err)
		}
	}
	if k.after != nil {
		k.after(add)
	}
	// It does not say that add failed: the write must fail all the same.
	return nil
}

// A token that could make highlight() read past the text or mark the wrong
// bytes fails the statement, also when the tokenizer does not return the
// error add gave it.
func TestGoTokenizerRules(t *testing.T) {
	type tok = struct {
		token      string
		start, end int
		colocated  bool
	}
	for name, c := range map[string]struct {
		list []tok
		want string
	}{
		"past the end":     {[]tok{{"a", 0, 99, false}}, "want 0 <= start < end"},
		"before the start": {[]tok{{"a", -1, 1, false}}, "want 0 <= start < end"},
		"empty":            {[]tok{{"a", 1, 1, false}}, "want 0 <= start < end"},
		"colocated first":  {[]tok{{"a", 0, 1, true}}, "the first token of a text cannot be colocated"},
		"start goes back":  {[]tok{{"b", 2, 3, false}, {"a", 0, 3, false}}, "never go back"},
		"end goes back":    {[]tok{{"abc", 0, 3, false}, {"b", 1, 2, false}}, "never go back"},
		"whole then parts": {[]tok{{"abc", 0, 3, false}, {"a", 0, 1, true}, {"b", 1, 2, false}}, "never go back"},
	} {
		var errs []error
		db := openTokenized(t, WithTokenizer("fixed", func([]string) (Tokenizer, error) { return tokens{list: c.list, errs: &errs}, nil }))
		_, err := db.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='fixed'); INSERT INTO ft VALUES ('abc')`)
		if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "tokenizer fixed") {
			t.Errorf("%s: %v", name, err)
		}
		if len(errs) == 0 || errs[len(errs)-1] == nil {
			t.Errorf("%s: add answered %v", name, errs)
		}
		if n := queryStrings(t, db, `SELECT count(*) FROM ft`); n[0] != "0" {
			t.Errorf("%s: %s rows in the table", name, n[0])
		}
	}
	// Tokens that overlap, as pairs of characters do, are fine.
	db := openTokenized(t, WithTokenizer("fixed", func([]string) (Tokenizer, error) {
		return tokens{list: []tok{{"ab", 0, 2, false}, {"bc", 1, 3, false}, {"c", 2, 3, false}, {"x", 0, 1, true}}}, nil
	}))
	mustExecDB(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='fixed'); INSERT INTO ft VALUES ('abc')`)
	checkSearchTable(t, db, "ft")
}

// The add of a call is of no use once the call returned.
func TestGoTokenizerAddAfterTheCall(t *testing.T) {
	var kept func(token string, start, end int, colocated bool) error
	db := openTokenized(t, WithTokenizer("keeps", func([]string) (Tokenizer, error) {
		return tokens{after: func(add func(string, int, int, bool) error) { kept = add }}, nil
	}))
	mustExecDB(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='keeps'); INSERT INTO ft VALUES ('abc')`)
	if err := kept("a", 0, 1, false); err == nil || !strings.Contains(err.Error(), "after Tokenize returned") {
		t.Errorf("got %v", err)
	}
	checkSearchTable(t, db, "ft")
}

// A token longer than FTS5 takes is cut where FTS5 cuts it.
func TestGoTokenizerLongToken(t *testing.T) {
	db := openTokenized(t, WithTokenizer("plain", func([]string) (Tokenizer, error) { return spans{}, nil }))
	long := strings.Repeat("a", 40000)
	mustExecDB(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='plain')`)
	if _, err := db.Exec(`INSERT INTO ft VALUES (?)`, long+" b"); err != nil {
		t.Fatal(err)
	}
	if got := queryStrings(t, db, `SELECT count(*) FROM ft WHERE ft MATCH ?`, long); got[0] != "1" {
		t.Errorf("%s rows for the long token", got[0])
	}
	if got := queryStrings(t, db, `SELECT count(*) FROM ft WHERE ft MATCH ?`, strings.Repeat("a", 32768)); got[0] != "1" {
		t.Errorf("%s rows for the token as FTS5 cuts it", got[0])
	}
	checkSearchTable(t, db, "ft")
}

// The names of FTS5's own tokenizers and of the driver's are refused in any
// case of letters, and so are a name with a NUL, none, one too long and a
// nil function.
func TestGoTokenizerNames(t *testing.T) {
	make := func([]string) (Tokenizer, error) { return spans{}, nil }
	for _, name := range []string{"unicode61", "Unicode61", "PORTER", "ascii", "trigram", "multilingual1", "Chinese1", "", "a\x00b", strings.Repeat("n", 256)} {
		if _, err := NewConnector(":memory:", WithTokenizer(name, make)); err == nil {
			t.Errorf("%q is taken as a name", name)
		}
	}
	if _, err := NewConnector(":memory:", WithTokenizer("mine", nil)); err == nil {
		t.Error("a nil function is taken")
	}
	// The later of two of one name is the one tables get.
	db := openTokenized(t,
		WithTokenizer("mine", func([]string) (Tokenizer, error) { return nil, errors.New("the first") }),
		WithTokenizer("MINE", make))
	mustExecDB(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='mine'); INSERT INTO ft VALUES ('a b')`)
}

var errNoWords = errors.New("no words for this")

// failing is how a tokenizer fails on a text that holds boom.
var failing = map[string]func(text string) error{
	"error": func(text string) error {
		if strings.Contains(text, "boom") {
			return errNoWords
		}
		return nil
	},
	"error as a bad connection": func(text string) error {
		if strings.Contains(text, "boom") {
			return driver.ErrBadConn
		}
		return nil
	},
	"panic": func(text string) error {
		if strings.Contains(text, "boom") {
			panic("no words for this")
		}
		return nil
	},
}

var failingWrites = []string{
	`INSERT INTO ft VALUES ('boom')`,
	`INSERT OR FAIL INTO ft VALUES ('boom')`,
	`INSERT INTO ft SELECT 'fine' UNION ALL SELECT 'boom'`,
	`INSERT OR FAIL INTO ft SELECT 'fine' UNION ALL SELECT 'boom'`,
	`UPDATE ft SET b = 'boom' WHERE rowid = 1`,
	`DELETE FROM ft WHERE rowid = 2`,
}

// seedFailing makes the table ft with a row the tokenizer will fail on, and
// the table beside.
func seedFailing(t *testing.T, exec func(string) error, on *atomic.Bool) {
	t.Helper()
	on.Store(false)
	for _, q := range []string{`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='camelcase')`,
		`INSERT INTO ft VALUES ('seed'), ('boom seed')`, `CREATE TABLE beside(x)`} {
		if err := exec(q); err != nil {
			t.Fatal(err)
		}
	}
	on.Store(true)
}

func failingOption(how func(string) error, on *atomic.Bool, calls *atomic.Int64) Option {
	return withCamelCase(camelCase{calls: calls, before: func(text string) error {
		if !on.Load() {
			return nil
		}
		return how(text)
	}})
}

// checkFailing checks the error of a statement the tokenizer failed, and
// that nothing of the statement stays.
func checkFailing(t *testing.T, name string, err error, db *sql.DB, on *atomic.Bool) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "tokenizer camelcase") && !strings.Contains(err.Error(), "panic in the tokenizer camelcase") {
		t.Errorf("%s: %v", name, err)
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, errNoWords) {
		t.Errorf("%s: the error of the tokenizer is in the chain of %v", name, err)
	}
	on.Store(false)
	if got := queryStrings(t, db, `SELECT group_concat(c0) FROM (SELECT c0 FROM ft_content ORDER BY id)`); got[0] != "seed,boom seed" {
		t.Errorf("%s leaves %q in the table", name, got[0])
	}
	checkSearchTable(t, db, "ft")
}

// A tokenizer that fails a write alone or in a transaction: nothing of the
// statement stays, and the statement ran once. SQLite undoes the statement
// alone when it wrote several rows, and the whole transaction otherwise.
func TestGoTokenizerFailsAWrite(t *testing.T) {
	for how, fail := range failing {
		for _, stmt := range failingWrites {
			for _, inTx := range []bool{false, true} {
				name := how + ": " + stmt
				var on atomic.Bool
				var calls atomic.Int64
				db := openTokenized(t, failingOption(fail, &on, &calls))
				db.SetMaxOpenConns(1)
				seedFailing(t, func(q string) error { _, err := db.Exec(q); return err }, &on)
				calls.Store(0)
				var err error
				stays := "0"
				if inTx {
					tx, e := db.Begin()
					if e != nil {
						t.Fatal(e)
					}
					if _, e := tx.Exec(`INSERT INTO beside VALUES (1)`); e != nil {
						t.Fatal(e)
					}
					_, err = tx.Exec(stmt)
					switch e := tx.Commit(); {
					case e == nil && strings.Contains(stmt, "UNION ALL"):
						stays = "1"
					case e == nil:
						t.Errorf("%s: the transaction commits", name)
					}
				} else {
					_, err = db.Exec(stmt)
				}
				if n := calls.Load(); n > 3 {
					// One row cut again to delete it, one new: never the
					// statement a second time.
					t.Errorf("%s: the tokenizer ran %d times", name, n)
				}
				checkFailing(t, name, err, db, &on)
				if got := queryStrings(t, db, `SELECT count(*) FROM beside`); got[0] != stays {
					t.Errorf("%s: %s rows of the transaction stay, want %s", name, got[0], stays)
				}
			}
		}
	}
}

// A tokenizer that fails a statement of a batch fails that statement alone:
// the writes before and after it commit.
func TestGoTokenizerFailsInABatch(t *testing.T) {
	for how, fail := range failing {
		for _, stmt := range failingWrites {
			name := how + ": " + stmt
			var on atomic.Bool
			c := batchConn(t, failingOption(fail, &on, nil))
			seedFailing(t, c.c.Exec, &on)
			pre, r, post := batchReq(`INSERT INTO beside VALUES (1)`), batchReq(stmt), batchReq(`INSERT INTO beside VALUES (2)`)
			if back := c.runBatch([]*request{pre, r, post}); len(back) != 0 {
				t.Errorf("%s: %d requests back to the queue", name, len(back))
			}
			if r.err == nil || !strings.Contains(r.err.Error(), "tokenizer camelcase") || errors.Is(r.err, driver.ErrBadConn) {
				t.Errorf("%s: %v", name, r.err)
			}
			if pre.err != nil || post.err != nil {
				t.Errorf("%s: the writes beside it: %v, %v", name, pre.err, post.err)
			}
			if c.c.Spent() {
				t.Errorf("%s: the connection is given up", name)
			}
			on.Store(false)
			if n := batchCount(t, c, `SELECT count(*) FROM beside`); n != 2 {
				t.Errorf("%s: %d rows beside it, want 2", name, n)
			}
			if n := batchCount(t, c, `SELECT count(*) FROM ft_content WHERE c0 IN ('seed', 'boom seed')`); n != 2 {
				t.Errorf("%s: %d of the two rows are left", name, n)
			}
			if n := batchCount(t, c, `SELECT count(*) FROM ft_content`); n != 2 {
				t.Errorf("%s: %d rows in the table, want 2", name, n)
			}
			if err := c.c.Exec(`INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1)`); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
}

// A tokenizer that fails a search fails the search alone: the transaction it
// runs in goes on.
func TestGoTokenizerFailsARead(t *testing.T) {
	for how, fail := range failing {
		for _, q := range []string{`SELECT count(*) FROM ft('boom')`, `SELECT highlight(ft, 0, '[', ']') FROM ft('seed') ORDER BY rowid DESC`} {
			name := how + ": " + q
			var on atomic.Bool
			db := openTokenized(t, failingOption(fail, &on, nil))
			db.SetMaxOpenConns(1)
			seedFailing(t, func(q string) error { _, err := db.Exec(q); return err }, &on)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(`INSERT INTO beside VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			var s string
			err = tx.QueryRow(q).Scan(&s)
			if err == nil || !strings.Contains(err.Error(), "tokenizer camelcase") || errors.Is(err, driver.ErrBadConn) {
				t.Errorf("%s: %v", name, err)
			}
			if _, err := tx.Exec(`INSERT INTO beside VALUES (2)`); err != nil {
				t.Errorf("%s: the transaction after it: %v", name, err)
			}
			if err := tx.Commit(); err != nil {
				t.Errorf("%s: %v", name, err)
			}
			on.Store(false)
			if got := queryStrings(t, db, `SELECT count(*) FROM beside`); got[0] != "2" {
				t.Errorf("%s: %s rows of the transaction, want 2", name, got[0])
			}
			checkSearchTable(t, db, "ft")
		}
	}
}

// The function that makes the tokenizer fails as the tokenizer does: as a
// table is made, and as a connection first writes a table that is there.
func TestGoTokenizerIsNotMade(t *testing.T) {
	for name, make := range map[string]func([]string) (Tokenizer, error){
		"error": func([]string) (Tokenizer, error) { return nil, errNoWords },
		"nil":   func([]string) (Tokenizer, error) { return nil, nil },
		"panic": func([]string) (Tokenizer, error) { panic("no words for this") },
	} {
		path := filepath.Join(t.TempDir(), "t.db")
		good, err := Open(path, withCamelCase(camelCase{}))
		if err != nil {
			t.Fatal(err)
		}
		mustExecDB(t, good, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='camelcase'); INSERT INTO ft VALUES ('seed'); CREATE TABLE beside(x)`)
		good.Close()
		db, err := Open(path, WithTokenizer("camelcase", make))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE VIRTUAL TABLE other USING fts5(b, tokenize='camelcase')`); err == nil || !strings.Contains(err.Error(), "tokenizer camelcase") {
			t.Errorf("%s: making a table: %v", name, err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`INSERT INTO beside VALUES (1)`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`INSERT INTO ft VALUES ('new')`); err == nil || !strings.Contains(err.Error(), "tokenizer camelcase") || errors.Is(err, errNoWords) {
			t.Errorf("%s: writing: %v", name, err)
		}
		if err := tx.Commit(); err == nil {
			t.Errorf("%s: the transaction commits", name)
		}
		db.Close()
		good, err = Open(path, withCamelCase(camelCase{}))
		if err != nil {
			t.Fatal(err)
		}
		if got := queryStrings(t, good, `SELECT group_concat(c0) || '/' || (SELECT count(*) FROM beside) FROM ft_content`); got[0] != "seed/0" {
			t.Errorf("%s leaves %q", name, got[0])
		}
		checkSearchTable(t, good, "ft")
		good.Close()
	}
}

// Register gives the tokenizer to every connector made after it.
func TestGoTokenizerRegistered(t *testing.T) {
	registry.Lock()
	saved, gen := registry.opts, registry.gen
	registry.Unlock()
	defer func() {
		registry.Lock()
		registry.opts, registry.gen = saved, gen
		registry.Unlock()
	}()
	Register(withCamelCase(camelCase{}))
	db := openTokenized(t)
	mustExecDB(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='camelcase'); INSERT INTO ft VALUES ('NewThing')`)
	var n int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM ft('thing')`).Scan(&n); err != nil || n != 1 {
		t.Errorf("%d rows, %v", n, err)
	}
}

func mustExecDB(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}
