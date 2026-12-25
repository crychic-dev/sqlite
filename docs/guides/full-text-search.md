---
summary: 'How to add full-text search to a SQLite app in any language, Chinese, Japanese, Korean and Thai included: the FTS5 table with the built-in tokenizer multilingual1, or chinese1 for Chinese cut into words with a dictionary as jieba does, search.Find for what a person typed, highlights, filters, a tokenizer of your own written in Go, how fast it is, and its limits'
description: 'Add full-text search to your Go app on SQLite: Chinese, Japanese, Korean, Thai and languages with spaces in one table, with no extension to install.'
audience: app
order: 8
read_when:
  - Adding a search box to an app, in one language or several
  - FTS5 finds nothing for Chinese, Japanese, Korean or Thai, or only words of three characters and more (unicode61, trigram)
  - Asked how to run a Chinese tokenizer such as jieba, simple or IK with SQLite
  - A person's search text gives "fts5 syntax error"
  - Another tool says "no such tokenizer" with the name multilingual1
  - A search for book should find books (stemming, porter)
  - Searching code, where detector should find NewDetectorConfig (camelCase)
  - Writing a custom FTS5 tokenizer in Go, or moving one from another driver
  - Changing search/, chinese/, internal/multilingual or internal/chinese
---

# SQLite full-text search in Chinese, Japanese, Korean and other languages

SQLite's FTS5 does not find 北京 in 我们明天去北京开会. Its default tokenizer takes a Chinese sentence as one word, and `trigram` finds nothing shorter than three characters. This driver has two tokenizers built in: `multilingual1` for every language, and `chinese1`, which cuts Chinese into words with a dictionary as jieba does. Package `search` turns what a person typed into sorted results. There is no extension to install.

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

For text that is mostly Chinese, name `chinese1` in place of `multilingual1`: see [Chinese word segmentation with a dictionary](#chinese-word-segmentation-with-a-dictionary).

`id` must be the `INTEGER PRIMARY KEY` of the table. Run it once, as a migration. `rebuild` holds the write lock while it runs, about half a minute for 500,000 paragraphs of Chinese.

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

- **Order.** First the rows with the text as it was typed (case and accents aside, and in languages with spaces, punctuation too), then those with all of its words, then the best of those with some. `Hit.Match` says which (`Phrase`, `All`, `Some`), so a page can put a line between them, or leave the last ones out. Of rows that score the same, the newer comes first.
- **Score.** `Hit.Score` says how well a row fits, the more the better: the `bm25()` of FTS5 with your weights. To mix in a signal of your own, ask for more rows with `Limit` and sort them again in Go. Compare scores only within one `Match`, and on a table with [`stem`](#find-other-forms-of-an-english-word-stemming) within one `Hit.Stem` too.
- **How many of the words a row has.** Set `CountWords: true` and each hit says how many words of the text it has, `Hit.Matched`, of how many, `Hit.Words`, as the table cuts them. With it a page can leave out the rows of `Some` that share only a word like "the" with the text. It asks FTS5 once more for each word.
- **Newest first.** For messages or a chat, set `Order: search.Newest`: within each `Match` the rows with the larger rowid come first, and no row is scored, so a word that every row has is as quick as a rare one (under a millisecond in 50,000 rows, where scoring them takes about 50 ms). `Score` is then 0. It is newest first when the rowids grow with time, as an `INTEGER PRIMARY KEY` does.
- **Any text is safe.** Quotes, `*`, `AND`, emoji and an empty box are text, not the query language of FTS5. There is no syntax error to handle.
- **Pages.** Set `Offset` for the next page. The pages end after at most 100 rows with only some of the words.
- **A time limit.** A question on a table of millions of rows can take seconds. Give a search anyone can run a `ctx` with a timeout: the search stops when it ends.

## Show the match in the text

`search.Snippet("multilingual1", text, query, size)` gives the part of a text that fits the search best, of about `size` characters, cut into pieces. The pieces that match have `Hit` set. They are plain text, so a template escapes them and an HTML tag in a post cannot get into your page:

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

Use it and do not filter the hits afterwards, or a page can come back half empty. Find runs it once in each statement it runs, one for each kind of match it looks at, so keep it fast: an index on the columns it filters by. In SQL of your own, write `+rowid IN (...)` with the plus sign. Without it FTS5 runs the whole search again for each row the filter allows: with 50,000 rows allowed of 100,000, 17 seconds and not 18 milliseconds.

## Write your own SQL

`search.Expr("multilingual1", text)` gives a safe `MATCH` expression that finds the rows with every word:

```go
expr, err := search.Expr("multilingual1", text)
if err != nil {
	return nil, err
}
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, expr)
```

If you write the expression yourself for a table of `multilingual1`, know that a single character of Chinese, Japanese or Korean at the end needs a `*`: `'"第5条"*'` finds 第5条规定, and `'"第5条"'` does not.

## What counts as the same word

- **Scripts without spaces** (Chinese, Japanese, Korean, Thai, Lao, Khmer, Burmese): any run of characters finds the texts that hold it. With `multilingual1`, 京都 also finds 東京都, as no dictionary says where a word ends. With `chinese1`, Chinese is found by word first.
- **Languages with spaces:** whole words, or their beginning with `*` in SQL of your own. Search for `book` does not find `books`. For English, the argument `stem` does that ([stemming](#find-other-forms-of-an-english-word-stemming)): `book` then finds `books`, and the rows with the word as typed come first. `tokenize='porter multilingual1'` finds them too, but takes `iOS` for `io` and `settings` for `setting` with nothing to tell them apart.
- **Written another way:** upper and lower case, accents (`resume` and `résumé`), Traditional and Simplified Chinese (臺灣 and 台湾), full and half width, and the forms of Arabic letters are the same.

It looks for the words, not for what they mean: "when did the war start" finds texts with those words.

## Find other forms of an English word (stemming)

On a plain table, a search for `book` does not find `books`. Add the argument `stem`, and each English word is also kept by its stem, the form Porter's rules cut it to:

```sql
CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
	content='posts', content_rowid='id', tokenize='multilingual1 stem');
```

`book` then finds `books`, `booked` and `booking`, and `search.Find` puts the rows that have the word as typed first: `books` gives `two books` before `the book`, and `iOS` gives `build for iOS` before `io.Reader`. Give `search.Find` the table as before, and `search.Snippet` and `search.Expr` the tokenizer as the table names it, `"multilingual1 stem"`. For `chinese1`, write `tokenize='chinese1 stem'`. It goes with `camelcase` and with words of your own in any order after them: `'chinese1 app_8c1f2a3b9d0e camelcase stem'`.

- **English only:** words of 3 to 64 letters a to z and digits, after case and accents are folded. Words of other languages are found as before.
- **The word as typed still counts.** `tokenize='porter multilingual1'` keeps only the stems, so to it `iOS` and `io` are one word and `settings` and `setting` are too, and nothing puts the one typed first. With `stem` the index holds both, so it is larger: on the English docs of this driver (640 KB), 376 KB with `stem`, 289 KB without, 271 KB with `porter`.
- **`Hit.Stem` tells the rows found by a stem only** in `Phrase` and `All`: `io.Reader` for `iOS`. Sort a `Match` again within each value of it, or the stems come before the words as typed. `Some` asks for the stems only, and its rows are ordered by score with no word as typed first.
- **SQL of your own finds the word as typed.** `MATCH 'books'` gives `two books` only. `search.Expr("multilingual1 stem", "books")` gives a MATCH expression that finds the stems too.
- **Not with `porter`,** which would stem the stems again. `search` and `chinese.Rebuild` fail on a table that has both.
- **A table that exists is made again to add it,** as for `camelcase`: `chinese.Rebuild(ctx, db, "posts_fts", set+" stem")` for `chinese1`, and for `multilingual1` drop the table, create it with the argument and run its `rebuild`, in one transaction.

## Search code: names in camelCase

In code, `NewDetectorConfig` is one word to every tokenizer, so `detector` does not find it. Add the argument `camelcase` to the tokenizer, and a name in camelCase is also cut into its parts:

```sql
CREATE VIRTUAL TABLE snippets_fts USING fts5(title, code,
	content='snippets', content_rowid='id', tokenize='multilingual1 camelcase');
```

`detector`, `config`, `DetectorConfig`, `NewDetectorConfig` and `newdetectorconfig` then find `NewDetectorConfig`, and `search.Snippet` marks `New[Detector]Config`. Give `search.Find` the table as before, and `search.Snippet` and `search.Expr` the tokenizer as the table names it, `"multilingual1 camelcase"`. For `chinese1`, write `tokenize='chinese1 camelcase'`, or `'chinese1 app_8c1f2a3b9d0e camelcase'` with words of your own.

- **Where a name is cut:** before a capital that follows a small letter or a digit, and before the last of several capitals when a small letter follows. `parseHTTPRequest` gives parse, http and request. A single `s` stays with the capitals before it: `getIDsByName` gives get, ids, by and name.
- **Digits stay with the letters before them:** `utf8Decode` gives utf8 and decode, and `sqlite3` stays whole.
- **Only names of the letters a to z and digits are cut.** `snake_case` and `kebab-case` are cut at `_` and `-` by every table, with or without the argument.
- **A name is cut by its capitals, not by its words.** `utf` does not find `utf8Decode`. `useOAuthToken` is use, o, auth and token, so `oauth` does not find it and `OAuth` does. A part of a name typed in small letters as one word, such as `detectorconfig`, finds nothing: type `DetectorConfig` or `detector config`. A name typed in small letters with a word after it, such as `iphone case`, finds `iPhone case` as a row with all the words, not as typed, so it comes after the rows that write `iphone case`.
- **In SQL of your own, use `search.Expr`.** It asks for the parts or the whole name, so `IPv4` also finds a row that writes `IPV4`. A plain `MATCH '"IPv4"'` asks for the parts only.
- **`highlight()` and `snippet()` of FTS5 mark only the first part** of a name found by the whole of it, `[New]DetectorConfig`. `search.Snippet` marks all of it.
- **A table that exists is made again to add it.** For `chinese1`, `chinese.Rebuild(ctx, db, "posts_fts", set+" camelcase")` does it. For `multilingual1`, in one transaction, drop the table, create it with the argument, and run its `rebuild`. A table without the argument cuts as it always did.

## Chinese word segmentation with a dictionary

`multilingual1` knows no words. A search finds every row that has its characters side by side, so 布什 also finds 他宣布什么时候出发. For text that is mostly Chinese, use the tokenizer `chinese1`. It cuts Chinese into words as jieba does, with the dictionary of jieba, so 布什 finds the rows about 布什 first.

Import `github.com/liustack/sqlite/chinese`, which holds the dictionary, and name the tokenizer in the table. The triggers stay as they are:

```sql
CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
	content='posts', content_rowid='id', tokenize='chinese1');
```

`search.Find` searches the table as it searches any other. Give `search.Snippet` and `search.Expr` the tokenizer of the table, `"chinese1"`.

### Add your own words

The dictionary is from 2014. It has no 微信, no 抖音 and no 区块链, and it does not know the names of your products. Until a word is added, it is single characters to the tokenizer, and a search for 微信 finds 稍微信任 among the first rows. Give the tokenizer your words when the program starts, the same words every time:

```go
// The words the dictionary does not have.
var words = []string{"微信", "抖音", "区块链"}

func openChinese(ctx context.Context, path string) (db *sql.DB, tokenize string, err error) {
	if db, err = sqlite.Open(path); err != nil {
		return nil, "", err
	}
	set, err := chinese.Words("app", words)
	if err != nil {
		return nil, "", err
	}
	// Makes the table again when it was made with other words, or with
	// another tokenizer. A table made with these words is left as it is.
	if err := chinese.Rebuild(ctx, db, "posts_fts", set); err != nil {
		return nil, "", err
	}
	return db, "chinese1 " + set, nil
}
```

`chinese.Words` names the set of words by a fingerprint of them, such as `app_8c1f2a3b9d0e`, and `chinese.Rebuild` makes the table with `tokenize='chinese1 app_8c1f2a3b9d0e'`. The name is how a table knows its words. When the list changes, the name changes, and `Rebuild` at the next start indexes the table again, which holds the write lock as long as it takes, about half a minute for 500,000 paragraphs. Until it is done the program can neither search the table nor write to it, and its other writes wait 5 seconds and then fail with database is locked. So call it where the example does, before the program serves requests, as any migration that cannot be split ([migrations.md](migrations.md#rebuilds-and-big-index-builds)). `Rebuild` is also how a table of `multilingual1` becomes one of `chinese1`: with no words of your own, give it `""` for the set.

Give the list as it is, product names and all. Of each entry only the Chinese counts, every two characters and more that stand side by side: 问界M9 adds the word 问界, and M9 is a word already, as every run of letters and digits is. T恤 and iPhone add nothing, and a search finds them as they are written.

Keep the words in a file, one a line, when you also open the database with the [`sqlite` command](shell.md): `sqlite -words app=words.txt app.db` gives it the same words. The program reads the same file, with `//go:embed words.txt` and `strings.Split`.

### What a search finds

`search.Find` cuts what was typed as the rows are cut, and gives the rows in this order:

| `Hit.Match` | The row has | For 布什 |
| :-- | :-- | :-- |
| `Phrase` | the text as it was typed | 美国总统布什访问北京 |
| `All` | every word of the text, anywhere | |
| `Characters` | the characters of every word side by side, as parts of other words | 他宣布什么时候出发 |
| `Some` | some of the words, or of the words inside them | |

- **Rows that only have the characters come after every row found by word**, with their own `Match`, so a page can leave them out. They are there because no dictionary cuts every sentence right: 奥地利经济学派 is cut into 奥地利, 经济 and 学派, and a search for 经济学 would not find it by word.
- **A long word is also found by the words inside it**, last: 北京大学 finds a row with 北京的大学 as `Some`.
- **A word the dictionary does not have is found where its characters stand side by side**, and never by one of them alone. So 猫狗 finds 猫狗大战 and not 我养了猫也养了狗. Type 猫 狗, with a space, for rows with both.
- **In SQL of your own**, `MATCH '布什'` finds by word, and `MATCH '"布" + "什"'` finds the characters side by side. A string that is not one word, such as `'"北京大学图书馆看书"'`, finds the text as it is written.


## Write your own FTS5 tokenizer in Go

When a text needs rules of its own, write the tokenizer in Go and give it to the driver with `sqlite.WithTokenizer`. This one keeps `#go` and `@ann` as words of their own, so that `#go` finds the posts tagged go and not every post with the word:

```go
type hashtags struct{}

func (hashtags) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) (err error) {
	start, tag := -1, false // where the word being read begins, and whether # or @ is before it
	for i, r := range text + " " {
		in := unicode.IsLetter(r) || unicode.IsDigit(r)
		if in && start < 0 {
			start, tag = i, i > 0 && (text[i-1] == '#' || text[i-1] == '@')
		}
		if in || start < 0 {
			continue
		}
		word := strings.ToLower(text[start:i])
		switch {
		case !tag:
			err = add(word, start, i, false)
		case why&sqlite.TokenizeQuery != 0:
			// #go typed finds only the tag.
			err = add(text[start-1:start]+word, start-1, i, false)
		default:
			// In a row, #go and then go at the same place.
			if err = add(text[start-1:start]+word, start-1, i, false); err == nil {
				err = add(word, start, i, true)
			}
		}
		if err != nil {
			return err
		}
		start = -1
	}
	return nil
}

func init() {
	sqlite.Register(sqlite.WithTokenizer("hashtags",
		func(args []string) (sqlite.Tokenizer, error) { return hashtags{}, nil }))
}
```

A table names it as it names any tokenizer, and `snippet()` and `highlight()` mark the text as it was written:

```go
func searchNotes(ctx context.Context, db *sql.DB, word string) (*sql.Rows, error) {
	if _, err := db.ExecContext(ctx,
		`CREATE VIRTUAL TABLE IF NOT EXISTS notes USING fts5(body, tokenize='hashtags')`); err != nil {
		return nil, err
	}
	// In double quotes the word is text, whatever it holds.
	return db.QueryContext(ctx,
		`SELECT highlight(notes, 0, '[', ']') FROM notes WHERE notes MATCH ? ORDER BY rowid`,
		`"`+strings.ReplaceAll(word, `"`, `""`)+`"`)
}
```

Searching `#go` gives `[#Go] is fun`, and `go` finds it too. What follows the name in `tokenize='hashtags a b'` comes to the function as `args`. `tokenize='porter hashtags'` stems what the tokenizer gives. `search.Find` and `search.Expr` cut words as `multilingual1` does, so search such a table with SQL of your own.

A token stands at `text[start:end]`. The driver refuses a token outside the text, one that begins or ends before the token ahead of it, and a first token that is `colocated`. A colocated token shares the place of the one before, which is how to give a word a second form: in a row the example adds `#go`, then `go` colocated with it, so both find the row. In a query (`TokenizeQuery`) it adds only `#go`, as two tokens at one place there ask for either.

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
| Chinese with `chinese1`, short searches | 498,438 | 3 ms | 72 ms |
| Chinese with `chinese1`, questions | 498,438 | 34 ms | 141 ms |
| English, questions | 208,217 | 72 ms | 152 ms |
| Japanese, questions | 207,431 | 80 ms | 253 ms |
| Korean, questions | 202,528 | 29 ms | 282 ms |

A question takes longer in a larger table, about in proportion to its rows: FTS5 scores each row with any of the words. Elasticsearch skips most of them and answers in 1 to 2 ms.

The index of a Chinese text is about as large as the text, half of what `trigram` makes. Writing 500,000 paragraphs took 79 seconds. With `chinese1` the index is 7% larger, and writing takes as long.

## Limits

- **`multilingual1` cuts Chinese, Japanese and Korean every two characters, with no dictionary.** The `cjk` analyzer of Elasticsearch cuts the same way. A search finds every row that holds its characters side by side, also across the end of a word: 京都 finds 東京都, and 布什 finds 宣布什么. For Chinese, `chinese1` finds by word. There is no built-in dictionary for Japanese or Korean. To find their words, give the driver an analyzer written in Go with `sqlite.WithTokenizer` ([your own tokenizer](#write-your-own-fts5-tokenizer-in-go)), and search such a table with SQL of your own.
- **`chinese1` has a dictionary of Chinese only, and an old one.** It is from 2014, so [add the words](#add-your-own-words) made since and your own. It cuts the kanji of Japanese by the Chinese dictionary too, so keep a table that is mostly Japanese or Korean on `multilingual1`. The dictionary adds 2.9 MB to the program. A word of your own is Chinese only: of 问界M9 the word is 问界.
- **On a table of `chinese1`, `highlight()` and `snippet()` of FTS5 mark only the first character** of a word that was found as a word. `search.Snippet` marks all of it.
- **A table made with words of your own can be used only by a program that gives the same words.** Any other fails a search of it and a write to it, and says which set of words is missing. The [`sqlite` command](shell.md) has the dictionary and not your words: give it them with `-words app=words.txt`. Restoring a replica checks the table: call `chinese.Words` with the same words first.
- **Only this driver can use the table.** With another driver or the `sqlite3` shell, a search, a write to the table, and so a write to `posts` through the triggers, fail with `no such tokenizer: multilingual1` (or `chinese1`). `PRAGMA integrity_check` of the whole database fails there too. Reading `posts` and `VACUUM` work. Use the [`sqlite` command](shell.md) of this driver.
- **A replicated database** is restored and checked with its search tables, as the replicator is part of the driver.
- **`detail=column` and `detail=none`** do not work: FTS5 then has no phrases, which both tokenizers need.
- **A table with `content=''`** can be searched, but questions in Chinese, Japanese and Korean get a coarser order, as their text cannot be read again.
- **The tokenizers never change.** An index holds the words as they were cut, so other rules or another dictionary would break it. New ones will come under a new name, and `multilingual1` and `chinese1` stay.
