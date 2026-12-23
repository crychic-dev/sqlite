// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"html/template"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/search"
)

// The examples of docs/guides/full-text-search.md, run by TestDoc.
// TestDocExamples checks that each Go block of the doc is in this file as it
// is.

func addSearch(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
	CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
		content='posts', content_rowid='id', tokenize='multilingual1');

	CREATE TRIGGER posts_fts_insert AFTER INSERT ON posts BEGIN
		INSERT INTO posts_fts(rowid, title, body) VALUES (new.id, new.title, new.body);
	END;
	CREATE TRIGGER posts_fts_delete AFTER DELETE ON posts BEGIN
		INSERT INTO posts_fts(posts_fts, rowid, title, body) VALUES ('delete', old.id, old.title, old.body);
	END;
	CREATE TRIGGER posts_fts_update AFTER UPDATE OF id, title, body ON posts BEGIN
		INSERT INTO posts_fts(posts_fts, rowid, title, body) VALUES ('delete', old.id, old.title, old.body);
		INSERT INTO posts_fts(rowid, title, body) VALUES (new.id, new.title, new.body);
	END;

	-- Index the posts that are there already.
	INSERT INTO posts_fts(posts_fts) VALUES ('rebuild');
`)
	return err
}

type Result struct {
	ID          int64
	Title, Body []search.Part
}

func results(ctx context.Context, db *sql.DB, text string) ([]Result, error) {
	hits, err := search.Find(ctx, db, search.Query{
		Table:   "posts_fts",
		Text:    text,            // as it was typed
		Weights: []float64{5, 1}, // a word in the title counts 5 times
		Limit:   20,
	})
	if err != nil {
		return nil, err
	}
	var results []Result
	for _, h := range hits {
		var title, body string
		err := db.QueryRowContext(ctx, `SELECT title, body FROM posts WHERE id = ?`, h.RowID).Scan(&title, &body)
		if errors.Is(err, sql.ErrNoRows) {
			continue // deleted since the search
		}
		if err != nil {
			return nil, err
		}
		r := Result{ID: h.RowID}
		if r.Title, err = search.Snippet("multilingual1", title, text, 0); err != nil {
			return nil, err
		}
		if r.Body, err = search.Snippet("multilingual1", body, text, 120); err != nil {
			return nil, err
		}
		results = append(results, r)
	}
	return results, nil
}

func ofTenant(ctx context.Context, db *sql.DB, text string, tenantID int64) ([]search.Hit, error) {
	hits, err := search.Find(ctx, db, search.Query{
		Table: "posts_fts",
		Text:  text,
		In:    `SELECT id FROM posts WHERE tenant_id = ? AND deleted_at IS NULL`,
		Args:  []any{tenantID},
	})
	return hits, err
}

func ownSQL(ctx context.Context, db *sql.DB, text string) (*sql.Rows, error) {
	expr, err := search.Expr("multilingual1", text)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx,
		`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, expr)
	return rows, err
}

type camelCase struct{}

func (camelCase) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	start, last := -1, ' ' // where the word being read begins, and the character before
	for i, r := range text {
		in := unicode.IsLetter(r) || unicode.IsDigit(r)
		// A word ends where the letters end, and before a capital that follows a small letter.
		if start >= 0 && (!in || unicode.IsUpper(r) && !unicode.IsUpper(last)) {
			if err := add(strings.ToLower(text[start:i]), start, i, false); err != nil {
				return err
			}
			start = -1
		}
		if in && start < 0 {
			start = i
		}
		last = r
	}
	if start >= 0 {
		return add(strings.ToLower(text[start:]), start, len(text), false)
	}
	return nil
}

func init() {
	sqlite.Register(sqlite.WithTokenizer("camelcase",
		func(args []string) (sqlite.Tokenizer, error) { return camelCase{}, nil }))
}

func searchCode(ctx context.Context, db *sql.DB, word string) (*sql.Rows, error) {
	if _, err := db.ExecContext(ctx,
		`CREATE VIRTUAL TABLE IF NOT EXISTS code USING fts5(body, tokenize='camelcase')`); err != nil {
		return nil, err
	}
	// In double quotes the word is text, whatever it holds.
	return db.QueryContext(ctx,
		`SELECT highlight(code, 0, '[', ']') FROM code WHERE code MATCH ?`,
		`"`+strings.ReplaceAll(word, `"`, `""`)+`"`)
}

func TestDocTokenizer(t *testing.T) {
	ctx := t.Context()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if rows, err := searchCode(ctx, db, "x"); err != nil {
		t.Fatal(err)
	} else {
		rows.Close()
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO code VALUES ('func NewDetectorConfig() *v2Config'), ('parseHTTPRequest, café'), ('nothing')`); err != nil {
		t.Fatal(err)
	}
	for word, want := range map[string]string{
		"detector":    "func New[Detector]Config() *v2Config",
		"config":      "func NewDetector[Config]() *v2[Config]",
		"V2":          "func NewDetectorConfig() *[v2]Config",
		"httprequest": "parse[HTTPRequest], café",
		"CAFÉ":        "parseHTTPRequest, [café]",
	} {
		rows, err := searchCode(ctx, db, word)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			got = append(got, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s finds %q, want %q", word, got, want)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO code(code, rank) VALUES ('integrity-check', 1)`); err != nil {
		t.Error(err)
	}
}

func TestDoc(t *testing.T) {
	ctx := t.Context()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE posts(id INTEGER PRIMARY KEY, tenant_id INT, title TEXT, body TEXT, deleted_at TEXT);
		INSERT INTO posts VALUES (1, 1, '出行', '我们明天去北京开会', NULL), (2, 2, '北京', '天气', NULL)`)
	if err := addSearch(ctx, db); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO posts VALUES (3, 1, 'x', '北京 <script>', '2026-01-01'), (4, 1, 'gone', '北京', NULL);
		DELETE FROM posts WHERE id = 4;
		INSERT INTO posts VALUES (3, 1, 'x', '東京 <script>', '2026-01-01') ON CONFLICT(id) DO UPDATE SET body = '北京 <script>';
		UPDATE posts SET id = 5 WHERE id = 3;
		INSERT INTO posts_fts(posts_fts, rank) VALUES ('integrity-check', 1)`)

	found, err := results(ctx, db, "北京")
	if err != nil {
		t.Fatal(err)
	}
	page := template.Must(template.New("").Parse(
		`{{range .}}{{.ID}} {{range .Title}}{{if .Hit}}<mark>{{.Text}}</mark>{{else}}{{.Text}}{{end}}{{end}}: {{range .Body}}{{if .Hit}}<mark>{{.Text}}</mark>{{else}}{{.Text}}{{end}}{{end}}
{{end}}`))
	var out bytes.Buffer
	if err := page.Execute(&out, found); err != nil {
		t.Fatal(err)
	}
	want := "2 <mark>北京</mark>: 天气\n5 x: <mark>北京</mark> &lt;script&gt;\n1 出行: 我们明天去<mark>北京</mark>开会\n"
	if out.String() != want {
		t.Errorf("the page is\n%s\nwant\n%s", out.String(), want)
	}

	hits, err := ofTenant(ctx, db, "北京", 1)
	if err != nil || len(hits) != 1 || hits[0].RowID != 1 {
		t.Errorf("of tenant 1: %v, %v", hits, err)
	}
	rows, err := ownSQL(ctx, db, "北京 开会")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	if n != 1 || rows.Err() != nil {
		t.Errorf("Expr: %d rows, %v", n, rows.Err())
	}
}

func TestDocExamples(t *testing.T) {
	blocks := goBlocks(t, filepath.Join("..", "docs", "guides", "full-text-search.md"))
	if len(blocks) == 0 {
		t.Fatal("docs/guides/full-text-search.md has no Go block")
	}
	src, err := os.ReadFile("doc_example_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, l := range strings.Split(string(src), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	for _, b := range blocks {
		found := false
		for i := range lines {
			if i+len(b) <= len(lines) && slices.Equal(lines[i:i+len(b)], b) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("this block of docs/guides/full-text-search.md is not in doc_example_test.go as it is:\n%s", strings.Join(b, "\n"))
		}
	}
	zh := goBlocks(t, filepath.Join("..", "docs", "guides", "full-text-search.zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/guides/full-text-search.zh-CN.md has %d Go blocks, docs/guides/full-text-search.md %d", len(zh), len(blocks))
	}
	for i := range blocks {
		var en, cn []string
		for _, l := range blocks[i] {
			if c := code(l); c != "" {
				en = append(en, c)
			}
		}
		for _, l := range zh[i] {
			if c := code(l); c != "" {
				cn = append(cn, c)
			}
		}
		if !slices.Equal(en, cn) {
			t.Errorf("Go block %d of docs/guides/full-text-search.zh-CN.md is not the code of docs/guides/full-text-search.md:\n%s", i+1, strings.Join(cn, "\n"))
		}
	}
}

// goBlocks gives the lines of each Go block of the Markdown file path,
// without the leading spaces and tabs, and without the blank lines.
func goBlocks(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var blocks [][]string
	var block []string
	in := false
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		switch {
		case !in && line == "```go":
			in, block = true, nil
		case in && line == "```":
			in = false
			blocks = append(blocks, block)
		case in && line != "":
			block = append(block, line)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return blocks
}

// code is line without its comment, or "" for a line that is a comment.
func code(line string) string {
	if strings.HasPrefix(line, "//") {
		return ""
	}
	if i := strings.Index(line, " //"); i >= 0 {
		return line[:i]
	}
	return line
}
