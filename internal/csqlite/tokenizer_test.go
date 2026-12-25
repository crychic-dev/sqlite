// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func mustExec(t *testing.T, c *Conn, sql string) {
	t.Helper()
	if err := c.Exec(sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// checkIndex fails the test unless the index of ft fits its rows.
func checkIndex(t *testing.T, c *Conn) {
	t.Helper()
	mustExec(t, c, `INSERT INTO ft(ft) VALUES ('integrity-check')`)
	if v := mustOne(t, c, `PRAGMA integrity_check`); v != "ok" {
		t.Errorf("integrity_check: %s", v)
	}
}

// Every connection of the engine has the tokenizer, with nothing set up on
// it: FTS5 calls it for rows, queries and highlight().
func TestTokenizer(t *testing.T) {
	c := open(t, ":memory:")
	mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1');
		INSERT INTO ft VALUES ('one two three'), ('two four')`)
	for query, want := range map[string]string{
		"two":         "one [two] three|[two] four",
		"thr*":        "one two [three]",
		`"one two"`:   "[one two] three",
		`"two three"`: "one [two three]",
		"five":        "",
	} {
		got := mustOne(t, c, `SELECT coalesce(group_concat(h, '|'), '') FROM
			(SELECT highlight(ft, 0, '[', ']') h FROM ft('`+query+`') ORDER BY rowid)`)
		if got != want {
			t.Errorf("%s: %q, want %q", query, got, want)
		}
	}
	mustExec(t, c, `UPDATE ft SET b = 'five' WHERE rowid = 1; DELETE FROM ft WHERE rowid = 2`)
	checkIndex(t, c)
	if v := mustOne(t, c, `SELECT count(*) FROM ft('two')`); v != "0" {
		t.Errorf("%s rows with a word of the rows deleted", v)
	}
}

// tokenize='porter multilingual1' stems what the tokenizer gives.
func TestTokenizerPorter(t *testing.T) {
	c := open(t, ":memory:")
	mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='porter multilingual1');
		INSERT INTO ft VALUES ('running databases')`)
	if v := mustOne(t, c, `SELECT count(*) FROM ft('database run')`); v != "1" {
		t.Errorf("%s rows, want 1", v)
	}
	checkIndex(t, c)
}

// The instances FTS5 makes are given back as the connection closes.
func TestTokenizerInstancesFreed(t *testing.T) {
	live := func() uint32 {
		tokenizers.mu.Lock()
		defer tokenizers.mu.Unlock()
		return tokenizers.n - uint32(len(tokenizers.free))
	}
	before := live()
	c, err := Open(":memory:", OpenReadWrite|OpenCreate|OpenMemory, "")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, c, `CREATE VIRTUAL TABLE a USING fts5(x, tokenize='multilingual1');
		CREATE VIRTUAL TABLE b USING fts5(x, tokenize='porter multilingual1');
		INSERT INTO a VALUES ('x'); INSERT INTO b VALUES ('x')`)
	if n := live() - before; n != 2 {
		t.Errorf("%d instances for two tables", n)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if n := live() - before; n != 0 {
		t.Errorf("%d instances left after Close", n)
	}
}

// words cuts a text at its spaces.
type words struct{}

func (words) Tokenize(text []byte, flags int, out *Tokens) error {
	for i := 0; i < len(text); {
		if text[i] == ' ' {
			i++
			continue
		}
		j := i
		for j < len(text) && text[j] != ' ' {
			j++
		}
		if !out.Add(text[i:j], i, j, false) {
			break
		}
		i = j
	}
	return nil
}

// A connection that closes gives back the tokenizers it was given, also one
// whose name a later one took, and keeps those of the driver.
func TestTokenizerRegistrationsFreed(t *testing.T) {
	live := func() uint32 {
		tokenizerRegs.mu.Lock()
		defer tokenizerRegs.mu.Unlock()
		return tokenizerRegs.n - uint32(len(tokenizerRegs.free))
	}
	before := live()
	c, err := Open(":memory:", OpenReadWrite|OpenCreate|OpenMemory, "")
	if err != nil {
		t.Fatal(err)
	}
	made := 0
	for range 2 {
		if err := c.CreateTokenizer("words", func(args []string) (Tokenizer, error) {
			made++
			return words{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	mustExec(t, c, `CREATE VIRTUAL TABLE a USING fts5(x, tokenize='words');
		CREATE VIRTUAL TABLE b USING fts5(x, tokenize='multilingual1');
		INSERT INTO a VALUES ('one two'); INSERT INTO b VALUES ('x')`)
	if v := mustOne(t, c, `SELECT count(*) FROM a WHERE a MATCH 'two'`); v != "1" || made != 1 {
		t.Errorf("%s rows, the tokenizer made %d times", v, made)
	}
	if n := live() - before; n != 2 {
		t.Errorf("%d registrations for two", n)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if n := live() - before; n != 0 {
		t.Errorf("%d registrations left after Close", n)
	}
	c = open(t, filepath.Join(t.TempDir(), "t.db"))
	mustExec(t, c, `CREATE VIRTUAL TABLE b USING fts5(x, tokenize='multilingual1'); INSERT INTO b VALUES ('x')`)
}

const noDictionary = `the tokenizer chinese1 needs its dictionary: import _ "github.com/liustack/sqlite/chinese" in the program`

// Every connection has the name chinese1, and a program that does not import
// the dictionary has nothing behind it: making a table fails and says what to
// import, and a table that is there can be neither written nor searched, with
// nothing of a write left.
func TestChineseWithoutItsDictionary(t *testing.T) {
	c := open(t, ":memory:")
	err := c.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='chinese1')`)
	if err == nil || !strings.Contains(err.Error(), noDictionary) {
		t.Fatalf("got %v", err)
	}
	if v := mustOne(t, c, `SELECT count(*) FROM sqlite_schema`); v != "0" {
		t.Errorf("%s objects left", v)
	}
	for _, stmt := range []string{
		`INSERT INTO ft VALUES ('new')`,
		`DELETE FROM ft WHERE rowid = 1`,
	} {
		for _, begin := range []string{"", "BEGIN; INSERT INTO beside VALUES (1);"} {
			path := filepath.Join(t.TempDir(), "t.db")
			c := open(t, path)
			mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1');
				INSERT INTO ft VALUES ('seed');
				CREATE TABLE beside(x);
				PRAGMA writable_schema = ON;
				UPDATE sqlite_schema SET sql = replace(sql, 'multilingual1', 'chinese1') WHERE name = 'ft'`)
			c = open(t, path)
			mustExec(t, c, begin)
			if err := c.Exec(stmt); err == nil || !strings.Contains(err.Error(), noDictionary) {
				t.Fatalf("%s: %v", stmt, err)
			}
			c.Exec(`COMMIT`) // fails when the whole transaction is gone
			if v := mustOne(t, c, `SELECT group_concat(c0) FROM ft_content`); v != "seed" {
				t.Errorf("%s%s leaves %q in the table", begin, stmt, v)
			}
			if _, err := one(t, c, `SELECT count(*) FROM ft WHERE ft MATCH 'seed'`); err == nil || !strings.Contains(err.Error(), noDictionary) {
				t.Errorf("a search: %v", err)
			}
		}
	}
}

// newerTable makes a table of a newer version of the driver, with an argument
// this one does not know, and gives a new connection to its file.
func newerTable(t *testing.T) *Conn {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.db")
	c := open(t, path)
	mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1');
		INSERT INTO ft VALUES ('seed');
		CREATE TABLE beside(x);
		PRAGMA writable_schema = ON;
		UPDATE sqlite_schema SET sql = replace(sql, 'multilingual1', 'multilingual1 lemma russian') WHERE name = 'ft'`)
	return open(t, path)
}

const unknownArgument = `this version of the driver does not know the argument "lemma" of the tokenizer multilingual1`

// An argument the tokenizer does not know fails CREATE VIRTUAL TABLE with an
// error that says so.
func TestTokenizerUnknownArgument(t *testing.T) {
	c := open(t, ":memory:")
	err := c.Exec(`CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1 lemma russian')`)
	if err == nil || !strings.Contains(err.Error(), unknownArgument) {
		t.Fatalf("got %v", err)
	}
	if v := mustOne(t, c, `SELECT count(*) FROM sqlite_schema`); v != "0" {
		t.Errorf("%s objects left", v)
	}
	// The error is of that call only.
	if err := c.Exec(`SELECT nothing`); err == nil || strings.Contains(err.Error(), "lemma") {
		t.Errorf("a later error is %v", err)
	}
}

// Writing a table of a newer version fails after FTS5 put the row in the
// table: nothing of it may stay, or the table is corrupt once the
// transaction commits.
func TestTokenizerUnknownArgumentAsItWrites(t *testing.T) {
	for _, stmt := range []string{
		`INSERT INTO ft VALUES ('new')`,
		`UPDATE ft SET b = 'new' WHERE rowid = 1`,
		`DELETE FROM ft WHERE rowid = 1`,
		`INSERT INTO ft SELECT 'new' UNION ALL SELECT 'newer'`,
	} {
		for _, begin := range []string{"", "BEGIN; INSERT INTO beside VALUES (1);"} {
			c := newerTable(t)
			mustExec(t, c, begin)
			err := c.Exec(stmt)
			if err == nil || !strings.Contains(err.Error(), unknownArgument) {
				t.Fatalf("%s: %v", stmt, err)
			}
			if !c.Spent() {
				t.Errorf("%s: the connection is not given up", stmt)
			}
			c.Exec(`COMMIT`) // fails when the whole transaction is gone
			if v := mustOne(t, c, `SELECT group_concat(c0) FROM ft_content`); v != "seed" {
				t.Errorf("%s%s leaves %q in the table", begin, stmt, v)
			}
			mustExec(t, c, `PRAGMA writable_schema = ON;
				UPDATE sqlite_schema SET sql = replace(sql, ' lemma russian', '') WHERE name = 'ft'`)
			checkIndex(t, open(t, mustOne(t, c, `SELECT file FROM pragma_database_list`)))
		}
	}
}

// A panic in the tokenizer is the error of the statement. Nothing of it stays
// in the table, and the connection still runs C.
func TestTokenizerPanic(t *testing.T) {
	defer func() { tokenizing = nil }()
	for _, stmt := range []string{
		`INSERT INTO ft VALUES ('boom')`,
		`INSERT INTO ft SELECT 'fine' UNION ALL SELECT 'boom'`,
		`UPDATE ft SET b = 'boom' WHERE rowid = 1`,
		`DELETE FROM ft WHERE rowid = 2`,
	} {
		for _, begin := range []string{"", "BEGIN; INSERT INTO beside VALUES (1);"} {
			tokenizing = nil
			c := open(t, ":memory:")
			mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1');
				INSERT INTO ft VALUES ('seed'), ('boom seed'); CREATE TABLE beside(x);`+begin)
			tokenizing = func(text []byte) {
				if strings.Contains(string(text), "boom") {
					panic("no words for this")
				}
			}
			err := c.Exec(stmt)
			var e *Error
			if !errors.As(err, &e) || e.Code() != sqliteNoMem || !strings.Contains(e.Error(), "panic in the tokenizer multilingual1: no words for this") {
				t.Fatalf("%s: %v", stmt, err)
			}
			if c.Broken() || !c.Spent() {
				t.Errorf("%s: broken %v, spent %v", stmt, c.Broken(), c.Spent())
			}
			tokenizing = nil
			c.Exec(`COMMIT`)
			if v := mustOne(t, c, `SELECT group_concat(c0) FROM ft_content`); v != "seed,boom seed" {
				t.Errorf("%s%s leaves %q in the table", begin, stmt, v)
			}
			checkIndex(t, c)
		}
	}
}

// Cutting a text allocates nothing in Go, however long it is.
func TestTokenizerAllocs(t *testing.T) {
	c := open(t, ":memory:")
	mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1'); INSERT INTO ft VALUES ('x')`)
	s, _, err := c.Prepare(`INSERT INTO ft(rowid, b) VALUES (2, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Finalize()
	allocs := func(words int) float64 {
		text := strings.Repeat("word ", words)
		return testing.AllocsPerRun(20, func() {
			mustExec(t, c, `BEGIN`)
			if err := s.BindText(1, text); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Step(); err != nil {
				t.Fatal(err)
			}
			s.Reset()
			mustExec(t, c, `ROLLBACK`)
		})
	}
	allocs(1000) // the buffer of the tokenizer grows
	if few, many := allocs(1), allocs(1000); many > few {
		t.Errorf("a row of 1000 words allocates %v times, one of 1 word %v", many, few)
	}
}

func BenchmarkOpenMemory(b *testing.B) {
	for b.Loop() {
		c, err := Open(":memory:", OpenReadWrite|OpenCreate|OpenMemory, "")
		if err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

// A statement that only reads writes nothing a failed tokenizer could leave
// half done: it fails alone, and the transaction it runs in goes on.
func TestTokenizerFailsARead(t *testing.T) {
	defer func() { tokenizing = nil }()
	for _, stmt := range []string{
		`SELECT count(*) FROM ft('boom')`,
		`SELECT highlight(ft, 0, '[', ']') FROM ft('seed') ORDER BY rowid DESC`,
	} {
		tokenizing = nil
		c := open(t, ":memory:")
		mustExec(t, c, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='multilingual1');
			INSERT INTO ft VALUES ('seed'), ('boom seed'); CREATE TABLE beside(x);
			BEGIN; INSERT INTO beside VALUES (1);`)
		tokenizing = func(text []byte) {
			if strings.Contains(string(text), "boom") {
				panic("no words for this")
			}
		}
		_, err := one(t, c, stmt)
		var e *Error
		if !errors.As(err, &e) || e.Code() != 1 || !strings.Contains(e.Error(), "panic in the tokenizer multilingual1: no words for this") {
			t.Fatalf("%s: %v", stmt, err)
		}
		if c.Broken() || c.Spent() {
			t.Errorf("%s: broken %v, spent %v", stmt, c.Broken(), c.Spent())
		}
		tokenizing = nil
		mustExec(t, c, `INSERT INTO beside VALUES (2); COMMIT`)
		if v := mustOne(t, c, `SELECT count(*) FROM beside`); v != "2" {
			t.Errorf("%s: %s rows of the transaction, want 2", stmt, v)
		}
		checkIndex(t, c)
	}
}

// A table of a newer version fails a search as it fails a write, and the
// transaction the search runs in goes on.
func TestTokenizerUnknownArgumentAsItReads(t *testing.T) {
	c := newerTable(t)
	mustExec(t, c, `BEGIN; INSERT INTO beside VALUES (1)`)
	_, err := one(t, c, `SELECT count(*) FROM ft('seed')`)
	var e *Error
	if !errors.As(err, &e) || e.Code() != 1 || !strings.Contains(e.Error(), unknownArgument) {
		t.Fatalf("got %v", err)
	}
	if c.Spent() {
		t.Error("the connection is given up")
	}
	mustExec(t, c, `COMMIT`)
	if v := mustOne(t, c, `SELECT count(*) FROM beside`); v != "1" {
		t.Errorf("%s rows of the transaction, want 1", v)
	}
}
