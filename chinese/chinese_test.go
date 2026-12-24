// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
	ichinese "github.com/liustack/sqlite/internal/chinese"
)

func open(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func exec(t testing.TB, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func list(t testing.TB, db *sql.DB, q string, args ...any) string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s sql.NullString
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s.String)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return strings.Join(out, "|")
}

// check fails the test unless the index of the table fits its rows.
func check(t testing.TB, db *sql.DB, table string) {
	t.Helper()
	exec(t, db, "INSERT INTO "+table+"("+table+", rank) VALUES ('integrity-check', 1)")
}

// What MATCH finds in a table of chinese1, written by hand.
func TestMatch(t *testing.T) {
	db := open(t)
	exec(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='chinese1')`)
	texts := []string{
		"美国总统布什访问北京",        // 1
		"他宣布什么时候出发",         // 2
		"过道很窄",              // 3
		"北京大学图书馆今天闭馆",       // 4
		"黄海、东海、南海",          // 5
		"海南的天气",             // 6
		"臺灣的經濟學家",           // 7
		"用微信发消息，Go 1.27 很快", // 8
		"奥地利经济学派",           // 9
	}
	for i, s := range texts {
		exec(t, db, `INSERT INTO ft(rowid, b) VALUES (?, ?)`, i+1, s)
	}
	for _, c := range []struct{ match, want string }{
		{`布什`, "1"},                // a word: not where 宣布 and 什么 meet
		{`布什 `, "1"},               // white space around it changes nothing
		{`"布" + "什"`, "1|2"},       // the characters side by side
		{`过道`, "3"},                // in the dictionary and never cut as a word
		{`北京`, "1|4"},              // a word inside a longer word
		{`北京大学`, "4"},              //
		{`图书馆`, "4"},               //
		{`大学图书馆`, "4"},             // not one word: the characters as they are
		{`海南`, "6"},                // not across the commas of row 5
		{`"东海、南海"`, "5"},           //
		{`"东海南海"`, ""},             //
		{`台湾`, "7"},                // Traditional and Simplified
		{`經濟學家`, "7"},              //
		{`微信`, "8"},                // not in the dictionary
		{`go`, "8"},                //
		{`"go 1.27"`, "8"},         //
		{`经济学`, "7"},               // a word of 经济学家, and none of 经济 学派
		{`"经" + "济" + "学"`, "7|9"}, // the characters side by side
		{`经济 AND 学派`, "9"},         //
		{`北京 NOT 图书馆`, "1"},        //
		{`北*`, "1|4"},              // a prefix
		{`"美国总统布什访问北京"`, "1"},      //
		{`"总统布什，访问"`, ""},          // a comma the text does not have
		{`NEAR(布什 北京, 3)`, "1"},    //
	} {
		if got := list(t, db, `SELECT rowid FROM ft WHERE ft MATCH ? ORDER BY rowid`, c.match); got != c.want {
			t.Errorf("MATCH %s finds %q, want %q", c.match, got, c.want)
		}
	}
	// The table is written like any other.
	exec(t, db, `UPDATE ft SET b = '布什回到华盛顿' WHERE rowid = 2`)
	exec(t, db, `DELETE FROM ft WHERE rowid = 1`)
	if got := list(t, db, `SELECT rowid FROM ft WHERE ft MATCH '布什'`); got != "2" {
		t.Errorf("after the writes 布什 finds %q", got)
	}
	exec(t, db, `INSERT INTO ft(ft) VALUES ('optimize')`)
	check(t, db, "ft")
	exec(t, db, `INSERT INTO ft(ft) VALUES ('rebuild')`)
	check(t, db, "ft")
	if got := list(t, db, `SELECT highlight(ft, 0, '[', ']') FROM ft WHERE ft MATCH '"北京大学图书馆今天"'`); got != "[北京大学图书馆今天]闭馆" {
		t.Errorf("highlight gives %q", got)
	}
}

// Words of the program are words of the index, and the name of their set
// tells one set from another.
func TestWords(t *testing.T) {
	set, err := Words("shop", []string{"微信", "鸿蒙智行", "問界", "微信"})
	if err != nil {
		t.Fatal(err)
	}
	if same, err := Words("shop", []string{"问界", "鸿蒙智行", "微信"}); err != nil || same != set {
		t.Errorf("the same words give %s and %s, %v", set, same, err)
	}
	if other, err := Words("shop", []string{"问界", "微信"}); err != nil || other == set {
		t.Errorf("other words give %s again, %v", other, err)
	}
	if mixed, err := Words("shop", []string{"问界M9", "鸿蒙智行", "微信", "T恤", "iPhone 15"}); err != nil || mixed != set {
		t.Errorf("the words with letters around them give %s and not %s, %v", mixed, set, err)
	}
	if !strings.HasPrefix(set, "shop_") || len(set) != len("shop_")+12 {
		t.Errorf("the set is named %q", set)
	}
	for _, c := range []struct {
		name  string
		words []string
	}{
		{"Shop", nil}, {"", nil}, {"a b", nil}, {"s", []string{strings.Repeat("长", 129)}},
	} {
		if set, err := Words(c.name, c.words); err == nil || !strings.HasPrefix(err.Error(), "chinese: ") {
			t.Errorf("Words(%q, %q) gives %q, %v", c.name, c.words, set, err)
		}
	}

	db := open(t)
	exec(t, db, `CREATE VIRTUAL TABLE plain USING fts5(b, tokenize='chinese1')`)
	exec(t, db, `CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='chinese1 `+set+`')`)
	for _, table := range []string{"plain", "ft"} {
		exec(t, db, `INSERT INTO `+table+`(rowid, b) VALUES (1, '用微信发消息'), (2, '他微笑着写信'), (3, '問界M9 上市')`)
	}
	// Without the word, 微信 is two characters side by side. With it, it
	// is a word, and the string of a query is cut the same way.
	for _, c := range []struct{ table, match, want string }{
		{"plain", `微信`, "1"},
		{"ft", `微信`, "1"},
		{"ft", `问界`, "3"},
		{"ft", `"问界m9"`, "3"},
		{"plain", `问界`, "3"},
	} {
		if got := list(t, db, `SELECT rowid FROM `+c.table+` WHERE `+c.table+` MATCH ? ORDER BY rowid`, c.match); got != c.want {
			t.Errorf("%s MATCH %s finds %q, want %q", c.table, c.match, got, c.want)
		}
	}
	check(t, db, "ft")
	check(t, db, "plain")
}

const otherWords = "the table was made with other words than the program gives chinese.Words now"

// A table made with words the program does not have now can be neither
// searched nor written: it fails and says so, nothing of a write stays, and
// Rebuild makes it one of the words the program has.
func TestOtherWords(t *testing.T) {
	old, err := Words("old", []string{"更多", "台中"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "t.db")
	db := openAt(t, path)
	exec(t, db, `CREATE TABLE posts(id INTEGER PRIMARY KEY, b);
		CREATE VIRTUAL TABLE ft USING fts5(b, content='posts', content_rowid='id', tokenize='chinese1 `+old+`');
		CREATE TRIGGER posts_ai AFTER INSERT ON posts BEGIN INSERT INTO ft(rowid, b) VALUES (new.id, new.b); END;
		CREATE TRIGGER posts_ad AFTER DELETE ON posts BEGIN INSERT INTO ft(ft, rowid, b) VALUES ('delete', old.id, old.b); END;
		CREATE VIRTUAL TABLE own USING fts5(b, tokenize='chinese1 `+old+`');
		INSERT INTO posts VALUES (1, '台中有更多的人');
		INSERT INTO own(rowid, b) VALUES (1, '台中有更多的人')`)
	db.Close()

	// The program starts again with other words.
	ichinese.AddSet(old, nil)
	set, err := Words("new", []string{"更多"})
	if err != nil {
		t.Fatal(err)
	}
	db = openAt(t, path)
	for _, q := range []string{
		`SELECT rowid FROM ft WHERE ft MATCH '台中'`,
		`INSERT INTO posts VALUES (2, '更多')`,
		`DELETE FROM posts WHERE id = 1`,
		`INSERT INTO ft(ft) VALUES ('rebuild')`,
		`INSERT INTO own(rowid, b) VALUES (2, '更多')`,
		`DELETE FROM own WHERE rowid = 1`,
		`INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1)`,
	} {
		if _, err := db.Exec(q); err == nil || !strings.Contains(err.Error(), otherWords) || !strings.Contains(err.Error(), old) {
			t.Errorf("%s: %v", q, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO posts VALUES (3, '更多')`); err == nil {
		t.Error("a write in a transaction did not fail")
	}
	tx.Commit()
	if got := list(t, db, `SELECT group_concat(id) FROM posts`) + " " + list(t, db, `SELECT group_concat(rowid) FROM own`); got != "1 1" {
		t.Errorf("the failed writes left the rows %s", got)
	}
	// Reading the text of the rows needs no tokenizer.
	if got := list(t, db, `SELECT b FROM own`); got != "台中有更多的人" {
		t.Errorf("own holds %q", got)
	}

	ctx := context.Background()
	for _, table := range []string{"ft", "own"} {
		if err := Rebuild(ctx, db, table, set); err != nil {
			t.Fatal(err)
		}
		if got := list(t, db, `SELECT rowid FROM `+table+` WHERE `+table+` MATCH '更多'`); got != "1" {
			t.Errorf("%s: 更多 finds %q after Rebuild", table, got)
		}
		check(t, db, table)
	}
	exec(t, db, `INSERT INTO posts VALUES (2, '更多'); DELETE FROM posts WHERE id = 1`)
	check(t, db, "ft")
}

func openAt(t testing.TB, path string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func schema(t testing.TB, db *sql.DB, table string) string {
	t.Helper()
	return list(t, db, `SELECT sql FROM sqlite_schema WHERE name = ?`, table)
}

// Rebuild makes a table of another tokenizer one of chinese1, each kind of
// table in its way, and leaves one that is made so already as it is.
func TestRebuild(t *testing.T) {
	ctx := context.Background()
	set, err := Words("shop", []string{"微信"})
	if err != nil {
		t.Fatal(err)
	}
	db := open(t)
	exec(t, db, `CREATE TABLE posts(id INTEGER PRIMARY KEY, title, body);
		INSERT INTO posts VALUES (1, '布什', '美国总统布什访问北京'), (2, '发布', '他宣布什么时候出发'), (7, '微信', '用微信发消息');
		CREATE VIRTUAL TABLE ext USING fts5(title, body, content='posts', content_rowid='id', tokenize='multilingual1', prefix='1 2');
		CREATE TRIGGER posts_ai AFTER INSERT ON posts BEGIN INSERT INTO ext(rowid, title, body) VALUES (new.id, new.title, new.body); END;
		INSERT INTO ext(ext) VALUES ('rebuild');
		INSERT INTO ext(ext, rank) VALUES ('rank', 'bm25(10.0, 1.0)');
		INSERT INTO ext(ext, rank) VALUES ('automerge', 3);
		CREATE VIRTUAL TABLE own USING fts5(title, tag UNINDEXED, body, tokenize = "porter multilingual1");
		CREATE TRIGGER posts_own AFTER INSERT ON posts BEGIN INSERT INTO own(rowid, title, tag, body) VALUES (new.id, new.title, 't', new.body); END;
		INSERT INTO own(rowid, title, tag, body) SELECT id, title, 'tag' || id, body FROM posts;
		CREATE VIRTUAL TABLE "an ""odd"" name" USING fts5(b);
		INSERT INTO "an ""odd"" name"(rowid, b) VALUES (5, '布什访问北京');
		CREATE VIRTUAL TABLE none USING fts5(b, content='', tokenize='multilingual1');
		INSERT INTO none(rowid, b) VALUES (1, '布什');
		CREATE TABLE plain(a)`)
	// With multilingual1 布什 finds every text with the two characters.
	if got := list(t, db, `SELECT rowid FROM ext WHERE ext MATCH '布什' ORDER BY rowid`); got != "1|2" {
		t.Fatalf("before: %q", got)
	}
	for _, c := range []struct{ table, set, tokenize, found string }{
		{"ext", "", `tokenize='chinese1'`, "1"},
		{"own", set, `tokenize='porter chinese1 ` + set + `'`, "1"},
		{`an "odd" name`, "", `tokenize='chinese1'`, "5"},
	} {
		if err := Rebuild(ctx, db, c.table, c.set); err != nil {
			t.Fatalf("%s: %v", c.table, err)
		}
		made := schema(t, db, c.table)
		if !strings.Contains(made, c.tokenize) {
			t.Errorf("%s is now %s", c.table, made)
		}
		q := "`" + strings.ReplaceAll(c.table, "`", "``") + "`"
		if got := list(t, db, `SELECT rowid FROM `+q+` WHERE `+q+` MATCH '布什' ORDER BY rowid`); got != c.found {
			t.Errorf("%s: 布什 finds %q", c.table, got)
		}
		exec(t, db, `INSERT INTO `+q+`(`+q+`, rank) VALUES ('integrity-check', 1)`)
		// Again it does nothing: the table is not made again.
		before := list(t, db, `SELECT rootpage FROM sqlite_schema WHERE name = ?`, c.table+"_data")
		if err := Rebuild(ctx, db, c.table, c.set); err != nil {
			t.Fatal(err)
		}
		if after := list(t, db, `SELECT rootpage FROM sqlite_schema WHERE name = ?`, c.table+"_data"); after != before || schema(t, db, c.table) != made {
			t.Errorf("%s was made again", c.table)
		}
	}
	// The rest of each table is as it was.
	if got := schema(t, db, "ext"); got != `CREATE VIRTUAL TABLE ext USING fts5(title, body, content='posts', content_rowid='id', tokenize='chinese1', prefix='1 2')` {
		t.Errorf("ext is %s", got)
	}
	if got := list(t, db, `SELECT k || '=' || v FROM ext_config WHERE k <> 'version' ORDER BY k`); got != "automerge=3|rank=bm25(10.0, 1.0)" {
		t.Errorf("ext is set to %q", got)
	}
	if got := list(t, db, `SELECT rowid || title || tag || body FROM own ORDER BY rowid`); got != "1布什tag1美国总统布什访问北京|2发布tag2他宣布什么时候出发|7微信tag7用微信发消息" {
		t.Errorf("own holds %q", got)
	}
	if got := list(t, db, `SELECT rowid FROM own WHERE own MATCH '微信'`); got != "7" {
		t.Errorf("own: 微信 finds %q", got)
	}
	// The triggers of the program still write the tables.
	exec(t, db, `INSERT INTO posts VALUES (9, '新的', '布什又来了')`)
	for _, table := range []string{"ext", "own"} {
		if got := list(t, db, `SELECT rowid FROM `+table+` WHERE `+table+` MATCH '布什' ORDER BY rowid`); got != "1|9" {
			t.Errorf("%s: 布什 finds %q after a write", table, got)
		}
		check(t, db, table)
	}
	// No temporary table is left on any connection.
	if got := list(t, db, `SELECT count(*) FROM sqlite_temp_schema`); got != "0" {
		t.Errorf("%s temporary objects left", got)
	}

	// What it cannot make again, it leaves as it is.
	for table, want := range map[string]string{
		"none":    "keeps no text",
		"plain":   "not an FTS5 table",
		"nothing": "no such table",
	} {
		before := schema(t, db, table)
		if err := Rebuild(ctx, db, table, ""); err == nil || !strings.Contains(err.Error(), want) || !strings.HasPrefix(err.Error(), "chinese: ") {
			t.Errorf("%s: %v", table, err)
		}
		if schema(t, db, table) != before {
			t.Errorf("%s was changed", table)
		}
	}
	if got := list(t, db, `SELECT rowid FROM none WHERE none MATCH '布什'`); got != "1" {
		t.Errorf("none: 布什 finds %q", got)
	}
	if err := Rebuild(ctx, db, "ext", "shop_000000000000"); err == nil || !strings.Contains(err.Error(), "shop_000000000000") {
		t.Errorf("a set that is not there: %v", err)
	}
}

// A database in memory lives in its connections: Rebuild leaves it whole.
func TestRebuildInMemory(t *testing.T) {
	ctx := context.Background()
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec(t, db, `CREATE TABLE posts(id INTEGER PRIMARY KEY, body);
		INSERT INTO posts VALUES (1, '美国总统布什访问北京'), (2, '他宣布什么时候出发');
		CREATE VIRTUAL TABLE ext USING fts5(body, content='posts', content_rowid='id', tokenize='multilingual1');
		INSERT INTO ext(ext) VALUES ('rebuild');
		CREATE VIRTUAL TABLE own USING fts5(body, tokenize='multilingual1');
		INSERT INTO own(rowid, body) SELECT id, body FROM posts`)
	for _, table := range []string{"ext", "own"} {
		if err := Rebuild(ctx, db, table, ""); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		if got := list(t, db, `SELECT count(*) FROM posts`); got != "2" {
			t.Fatalf("after %s the table posts has %q rows", table, got)
		}
		if got := list(t, db, `SELECT rowid FROM `+table+` WHERE `+table+` MATCH '布什'`); got != "1" {
			t.Errorf("%s: 布什 finds %q", table, got)
		}
	}
	// Nothing of the work is left in the database.
	if got := list(t, db, `SELECT count(*) FROM sqlite_schema WHERE name LIKE '%rebuild%'`); got != "0" {
		t.Errorf("%s tables of the rebuild are left", got)
	}
}
