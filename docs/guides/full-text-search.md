---
summary: 'How to add full-text search to a SQLite app in any language, Chinese, Japanese, Korean and Thai included: the FTS5 table with the built-in tokenizer multilingual1, search.Find for what a person typed, highlights, filters, a tokenizer of your own written in Go, how fast it is, and its limits'
description: 'Add full-text search to your Go app on SQLite: Chinese, Japanese, Korean, Thai and languages with spaces in one table, with no extension to install.'
audience: app
order: 8
read_when:
  - Adding a search box to an app, in one language or several
  - FTS5 finds nothing for Chinese, Japanese, Korean or Thai, or only words of three characters and more (unicode61, trigram)
  - Asked how to run a Chinese tokenizer such as jieba, simple or IK with SQLite
  - A person's search text gives "fts5 syntax error"
  - Another tool says "no such tokenizer" with the name multilingual1
  - Writing a custom FTS5 tokenizer in Go, or moving one from another driver
  - Changing search/ or internal/multilingual
---

# SQLite full-text search in Chinese, Japanese, Korean and other languages

SQLite's FTS5 does not find 北京 in 我们明天去北京开会. Its default tokenizer takes a Chinese sentence as one word, and `trigram` finds nothing shorter than three characters. This driver has a tokenizer for all languages built in, `multilingual1`, and a package that turns what a person typed into sorted results. There is no extension to install, no dictionary to load, and no language to name.

## Add search to a table

Say the texts are in a table `posts`, with `title` and `body` both `TEXT NOT NULL`. The search table keeps only an index of them, and three triggers keep it in step with every write, whoever makes it:

```go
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
```

`id` must be the `INTEGER PRIMARY KEY` of the table. Run it once, as a migration. `rebuild` holds the write lock while it runs, about a minute for 500,000 paragraphs of Chinese.

To write a post that may be there already, use `INSERT ... ON CONFLICT(id) DO UPDATE`. `INSERT OR REPLACE` runs no delete trigger, so the old text stays in the index.

## Search

Give `search.Find` the text as it was typed. It gives the ids of the rows, best first:

```go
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
```

- **Order.** First the rows with the text as it was typed (case and accents aside, and in languages with spaces, punctuation too), then those with all of its words, then the best of those with some. `Hit.Match` says which of the three (`Phrase`, `All`, `Some`), so a page can put a line between them, or leave the last ones out.
- **Any text is safe.** Quotes, `*`, `AND`, emoji and an empty box are text, not the query language of FTS5. There is no syntax error to handle.
- **Pages.** Set `Offset` for the next page. The pages end after at most 100 rows with only some of the words.
- **A time limit.** A question on a table of millions of rows can take seconds. Give a search anyone can run a `ctx` with a timeout: the search stops when it ends.

## Show the match in the text

`search.Snippet(text, query, size)` gives the part of a text that fits the search best, of about `size` characters, cut into pieces. The pieces that match have `Hit` set. They are plain text, so a template escapes them and an HTML tag in a post cannot get into your page:

```html
<p>{{range .Body}}{{if .Hit}}<mark>{{.Text}}</mark>{{else}}{{.Text}}{{end}}{{end}}</p>
```

## Search only some of the rows

`In` is a `SELECT` of the ids that may be found, and `Args` are its arguments:

```go
hits, err := search.Find(ctx, db, search.Query{
	Table: "posts_fts",
	Text:  text,
	In:    `SELECT id FROM posts WHERE tenant_id = ? AND deleted_at IS NULL`,
	Args:  []any{tenantID},
})
```

Use it and do not filter the hits afterwards, or a page can come back half empty. In SQL of your own, write `+rowid IN (...)` with the plus sign. Without it FTS5 runs the whole search again for each row the filter allows: with 50,000 rows allowed of 100,000, 17 seconds and not 18 milliseconds.

## Write your own SQL

`search.Expr(text)` gives a safe `MATCH` expression that finds the rows with every word:

```go
expr, err := search.Expr("multilingual1", text)
if err != nil {
	return nil, err
}
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, expr)
```

If you write the expression yourself, know that a single character of Chinese, Japanese or Korean at the end needs a `*`: `'"第5条"*'` finds 第5条规定, and `'"第5条"'` does not.

## What counts as the same word

- **Scripts without spaces** (Chinese, Japanese, Korean, Thai, Lao, Khmer, Burmese): any run of characters finds the texts that hold it. 京都 also finds 東京都, as no dictionary says where a word ends.
- **Languages with spaces:** whole words, or their beginning with `*` in SQL of your own. Search for `book` does not find `books`. For English, `tokenize='porter multilingual1'` does that. `search.Snippet` then marks only the words that are the same as typed, not `books` for `book`.
- **Written another way:** upper and lower case, accents (`resume` and `résumé`), Traditional and Simplified Chinese (臺灣 and 台湾), full and half width, and the forms of Arabic letters are the same.

It looks for the words, not for what they mean: "when did the war start" finds texts with those words.

## Write your own FTS5 tokenizer in Go

When a text needs rules of its own, write the tokenizer in Go and give it to the driver with `sqlite.WithTokenizer`. This one cuts identifiers at their capital letters, so that `detector` finds `NewDetectorConfig`:

```go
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
```

A table names it as it names any tokenizer, and `snippet()` and `highlight()` mark the text as it was written:

```go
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
```

Searching `detector` gives `New[Detector]Config`. What follows the name in `tokenize='camelcase a b'` comes to the function as `args`. `tokenize='porter camelcase'` stems what the tokenizer gives. `search.Find` and `search.Expr` cut words as `multilingual1` does, so search such a table with SQL of your own.

A token stands at `text[start:end]`. The driver refuses a token outside the text, one that begins or ends before the token ahead of it, and a first token that is `colocated`. A colocated token shares the place of the one before, which is how to give a word a second form: add `new`, then `newdetectorconfig` colocated with it, and both `new` and `newdetectorconfig` find the row.

**The tokenizer is your code inside SQLite, and the driver promises nothing about what it does to the index.** When it returns an error or panics, the statement fails and nothing it wrote stays. The rest is yours to keep:

- **The same text gives the same tokens, always.** FTS5 cuts the text of a row again to delete it, and a search only finds the tokens the rows gave. A tokenizer that changes its rules, reads a dictionary that changes, or depends on the time leaves rows that are not found and cannot be deleted cleanly. Give changed rules a new name and build the table again.
- **Never return an error for a text you gave tokens for before.** The row can then be neither deleted nor changed until the tokenizer takes its text again. Give no tokens for a text you cannot cut.
- **Do not wait, and do not use the database.** A write runs the tokenizer while it holds the write lock, so every write to the file waits as long as it takes, and a cancelled context does not stop it. A statement on the database from inside it can wait for the very write that runs it, and then neither ends.
- **It runs on goroutines that are not the caller's**, and on several at once when the function returns the same tokenizer each time. Call `add` only inside `Tokenize`, on the goroutine that called it. A panic on a goroutine the tokenizer started ends the process.
- **Every connection needs it.** A database opened without it fails a search of the table and a write to it with `no such tokenizer`. A transaction that commits after such a failed write may leave a row without its index. `sqlite.Register` in an `init` function gives it to every database the program opens.
- **The [`sqlite` command](shell.md) does not have it.** A program can give itself a shell that does with `shell.Run`.


## How fast is it?

On a 4-core cloud server (AMD EPYC 7B13), 10 results, the texts in the cache of the system:

| | Rows | Half of the searches within | 99 in 100 within |
| :-- | --: | --: | --: |
| Chinese, short searches | 498,438 | 1 ms | 40 ms |
| Chinese, questions | 498,438 | 23 ms | 87 ms |
| English, questions | 208,217 | 72 ms | 152 ms |
| Japanese, questions | 207,431 | 80 ms | 253 ms |
| Korean, questions | 202,528 | 29 ms | 282 ms |

A question takes longer in a larger table, about in proportion to its rows: FTS5 scores each row with any of the words. Elasticsearch skips most of them and answers in 1 to 2 ms.

The index of a Chinese text is about as large as the text, half of what `trigram` makes. Writing 500,000 paragraphs took 79 seconds.

## Limits

- **Chinese, Japanese and Korean are cut every two characters, with no dictionary.** The `cjk` analyzer of Elasticsearch cuts the same way. A search finds every row that holds its characters side by side, also across the end of a word: 京都 finds 東京都, and 布什 finds 宣布什么.
- **Only this driver can use the table.** With another driver or the `sqlite3` shell, a search, a write to the table, and so a write to `posts` through the triggers, fail with `no such tokenizer: multilingual1`. `PRAGMA integrity_check` of the whole database fails there too. Reading `posts` and `VACUUM` work. Use the [`sqlite` command](shell.md) of this driver.
- **A replicated database** is restored and checked with its search tables, as the replicator is part of the driver.
- **`detail=column` and `detail=none`** do not work: FTS5 then has no phrases, which this tokenizer needs.
- **A table with `content=''`** can be searched, but questions in Chinese, Japanese and Korean get a coarser order, as their text cannot be read again.
- **The tokenizer never changes.** An index holds the words as they were cut, so other rules would break it. New rules will come under a new name, and `multilingual1` stays.
