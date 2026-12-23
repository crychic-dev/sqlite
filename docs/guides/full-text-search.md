---
summary: 'How to add full-text search to a SQLite app in any language, Chinese, Japanese, Korean and Thai included: the FTS5 table with the built-in tokenizer multilingual1, search.Find for what a person typed, highlights, filters, how good the results are beside Elasticsearch, how fast it is, and its limits'
description: 'Add full-text search to your Go app on SQLite: Chinese, Japanese, Korean, Thai and languages with spaces in one table, with no extension to install.'
audience: app
order: 8
read_when:
  - Adding a search box to an app, in one language or several
  - FTS5 finds nothing for Chinese, Japanese, Korean or Thai, or only words of three characters and more (unicode61, trigram)
  - Asked how to run a Chinese tokenizer such as jieba, simple or IK with SQLite
  - A person's search text gives "fts5 syntax error"
  - Another tool says "no such tokenizer" with the name multilingual1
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
	results = append(results, Result{
		ID:    h.RowID,
		Title: search.Snippet(title, text, 0),
		Body:  search.Snippet(body, text, 120),
	})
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
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, search.Expr(text))
```

If you write the expression yourself, know that a single character of Chinese, Japanese or Korean at the end needs a `*`: `'"第5条"*'` finds 第5条规定, and `'"第5条"'` does not.

## What counts as the same word

- **Scripts without spaces** (Chinese, Japanese, Korean, Thai, Lao, Khmer, Burmese): any run of characters finds the texts that hold it. 京都 also finds 東京都, as no dictionary says where a word ends.
- **Languages with spaces:** whole words, or their beginning with `*` in SQL of your own. Search for `book` does not find `books`. For English, `tokenize='porter multilingual1'` does that. `search.Snippet` then marks only the words that are the same as typed, not `books` for `book`.
- **Written another way:** upper and lower case, accents (`resume` and `résumé`), Traditional and Simplified Chinese (臺灣 and 台湾), full and half width, and the forms of Arabic letters are the same.

It looks for the words, not for what they mean: "when did the war start" finds texts with those words.

## How good are the results?

The measure is nDCG@10, from 0 to 1: how near to the top the right texts are. The Chinese questions and what is right come from [MIRACL](https://github.com/project-miracl/miracl), 1,705 questions on 498,438 paragraphs of Wikipedia. The short searches are 422 names and nouns, most of them titles of Wikipedia. Elasticsearch 9.5.9 ran on the same texts.

| | `search.Find` | Elasticsearch with IK | FTS5 `trigram` |
| :-- | --: | --: | --: |
| Chinese, questions | **0.37** | 0.28 | 0.18 |
| Chinese, short searches | **0.85** | 0.73 | 0.53 |

| Questions in | `search.Find` | Elasticsearch, analyzer of the language |
| :-- | --: | --: |
| Japanese | 0.53 | 0.54 (kuromoji) |
| Korean | 0.50 | **0.57** (nori) |
| English | 0.55 | **0.59** (english) |
| Russian | 0.43 | **0.48** (russian) |

About 60 in 100 of the Chinese paragraphs have Traditional characters, which IK does not turn into Simplified ones by itself. With that done for it first, IK gets 0.32 and 0.80. Try it on your own texts before you decide.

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

- **Only this driver can use the table.** With another driver or the `sqlite3` shell, a search, a write to the table, and so a write to `posts` through the triggers, fail with `no such tokenizer: multilingual1`. `PRAGMA integrity_check` of the whole database fails there too. Reading `posts` and `VACUUM` work. Use the [`sqlite` command](shell.md) of this driver.
- **A replicated database** is restored and checked with its search tables, as the replicator is part of the driver.
- **`detail=column` and `detail=none`** do not work: FTS5 then has no phrases, which this tokenizer needs.
- **A table with `content=''`** can be searched, but questions in Chinese, Japanese and Korean get a coarser order, as their text cannot be read again.
- **The tokenizer never changes.** An index holds the words as they were cut, so other rules would break it. New rules will come under a new name, and `multilingual1` stays.
