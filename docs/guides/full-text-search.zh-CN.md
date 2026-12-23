---
summary: '怎么给 SQLite 应用加上全文搜索，中文、日文、韩文、泰文和其他语言都行：用内置分词器 multilingual1 建 FTS5 表，用 search.Find 搜用户打的字，怎么高亮、怎么过滤，怎么用 Go 写自己的分词器，有多快，有哪些限制'
description: '给你的 Go 应用加上 SQLite 全文搜索：中文、日文、韩文、泰文和用空格的语言放在一张表里，不用装分词扩展。'
audience: app
order: 8
read_when:
  - 想给应用加一个搜索框，一种或多种语言
  - FTS5 搜不到中文、日文、韩文、泰文，或者只搜得到三个字以上的词（unicode61、trigram）
  - 有人问 SQLite 怎么用 jieba、simple、IK 这类中文分词
  - 用户打的搜索词报 fts5 syntax error
  - 别的工具报 no such tokenizer，名字是 multilingual1
  - 想用 Go 写自定义的 FTS5 分词器，或者把别的驱动上的分词器搬过来
  - 改 search/ 或 internal/multilingual
translatedFrom: d81fe29ba415

---

# SQLite 全文检索：中文、日文、韩文和其他语言 {#sqlite-full-text-search-in-chinese-japanese-korean-and-other-languages}

SQLite 的 FTS5 在「我们明天去北京开会」里搜不到「北京」。它默认的分词器把一整句中文当成一个词，`trigram` 又搜不到不足三个字的词。本驱动内置了一个管所有语言的分词器 `multilingual1`，还有一个包，把用户打的字变成排好序的结果。不用装扩展，不用加载词典，也不用告诉它是什么语言。

## 给一张表加上搜索 {#add-search-to-a-table}

假设正文在 `posts` 表里，`title` 和 `body` 都是 `TEXT NOT NULL`。搜索表只存它的索引，三个触发器让索引跟上每一次写入，不管是谁写的：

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

`id` 必须是这张表的 `INTEGER PRIMARY KEY`。作为一次数据库迁移运行一遍就行。`rebuild` 运行期间一直占着写锁，50 万段中文大约一分钟。

写一条可能已经存在的帖子，用 `INSERT ... ON CONFLICT(id) DO UPDATE`。`INSERT OR REPLACE` 不会触发删除触发器，旧的正文会留在索引里。

## 搜索 {#search}

把用户打的字原样交给 `search.Find`，它给出行的 id，最合适的在前：

```go
hits, err := search.Find(ctx, db, search.Query{
	Table:   "posts_fts",
	Text:    text,            // 用户打的字，原样
	Weights: []float64{5, 1}, // 标题里的一个词算 5 倍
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
		continue // 搜完之后被删了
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

- **顺序。** 先是原样含有这段文字的行（大小写和重音不计，用空格的语言标点也不计），再是每个词都有的行，最后是只有一部分词的行里最好的那些。`Hit.Match` 说明是哪一种（`Phrase`、`All`、`Some`），页面可以在它们之间画一条线，也可以不要最后一种。
- **打什么都不会出错。** 引号、`*`、`AND`、表情、空的搜索框，都当普通文字，不当 FTS5 的查询语法。没有语法错误要处理。
- **翻页。** 用 `Offset` 取下一页。只有一部分词的行最多给最好的 100 条，之后就没有下一页了。
- **时限。** 几百万行的表上，一个问句可能要几秒。谁都能用的搜索，请给它一个带超时的 `ctx`，时间一到搜索就停。

## 在正文里标出对上的字 {#show-the-match-in-the-text}

`search.Snippet(text, query, size)` 给出正文里最对得上搜索词的一段，长约 `size` 个字，切成几截。对上的那几截 `Hit` 是 true。每一截都是普通文字，由模板转义，帖子里的 HTML 标签进不了你的页面：

```html
<p>{{range .Body}}{{if .Hit}}<mark>{{.Text}}</mark>{{else}}{{.Text}}{{end}}{{end}}</p>
```

## 只搜一部分行 {#search-only-some-of-the-rows}

`In` 是一条 `SELECT`，给出允许找到的 id，`Args` 是它的参数：

```go
hits, err := search.Find(ctx, db, search.Query{
	Table: "posts_fts",
	Text:  text,
	In:    `SELECT id FROM posts WHERE tenant_id = ? AND deleted_at IS NULL`,
	Args:  []any{tenantID},
})
```

要用它，不要拿到结果之后再过滤，不然一页可能只剩一半。自己写 SQL 时，写成带加号的 `+rowid IN (...)`。不带加号，FTS5 会给过滤条件放行的每一行都把整个搜索重跑一遍：10 万行里放行 5 万行，要 17 秒，带加号是 18 毫秒。

## 自己写 SQL {#write-your-own-sql}

`search.Expr(text)` 给出一条安全的 `MATCH` 语句，找出每个词都有的行：

```go
expr, err := search.Expr("multilingual1", text)
if err != nil {
	return nil, err
}
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, expr)
```

如果 `MATCH` 语句也自己写，要知道一点：末尾只有一个中日韩文字时，后面要加 `*`。`'"第5条"*'` 找得到「第5条规定」，`'"第5条"'` 找不到。

## 哪些算同一个词 {#what-counts-as-the-same-word}

- **没有空格的文字**（中文、日文、韩文、泰文、老挝文、高棉文、缅甸文）：任意一串连着的字，能找到所有含有它的正文。搜「京都」也会找到「東京都」，因为没有词典告诉它词在哪里断开。
- **用空格的语言**：按整个词找，自己写 SQL 时可以用 `*` 找词的开头。搜 `book` 找不到 `books`。英文可以用 `tokenize='porter multilingual1'` 解决。这时 `search.Snippet` 只标出和输入相同的词，搜 `book` 不会标 `books`。
- **写法不同**：大小写、音标（`resume` 和 `résumé`）、繁体和简体（臺灣和台湾）、全角和半角、阿拉伯字母的几种写法，都算一样。

它找的是词，不懂意思：搜「二战是什么时候开始的」，找到的是有这些字的正文。

## 用 Go 写自己的 FTS5 分词器 {#write-your-own-fts5-tokenizer-in-go}

正文需要自己的切法时，用 Go 写一个分词器，用 `sqlite.WithTokenizer` 交给驱动。下面这个在大写字母处把标识符切开，搜 `detector` 就能找到 `NewDetectorConfig`：

```go
type camelCase struct{}

func (camelCase) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	start, last := -1, ' ' // 正在读的词从哪里开始，和前一个字符
	for i, r := range text {
		in := unicode.IsLetter(r) || unicode.IsDigit(r)
		// 字母断了，词就结束。小写字母后面来了大写字母，词也结束。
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

建表时像写别的分词器一样写它的名字，`snippet()` 和 `highlight()` 标的是原来的正文：

```go
func searchCode(ctx context.Context, db *sql.DB, word string) (*sql.Rows, error) {
	if _, err := db.ExecContext(ctx,
		`CREATE VIRTUAL TABLE IF NOT EXISTS code USING fts5(body, tokenize='camelcase')`); err != nil {
		return nil, err
	}
	// 放进双引号里，不管词里有什么，都只当文字。
	return db.QueryContext(ctx,
		`SELECT highlight(code, 0, '[', ']') FROM code WHERE code MATCH ?`,
		`"`+strings.ReplaceAll(word, `"`, `""`)+`"`)
}
```

搜 `detector` 得到 `New[Detector]Config`。`tokenize='camelcase a b'` 里名字后面的部分，会作为 `args` 交给那个函数。`tokenize='porter camelcase'` 会给它切出的词再做词干还原。`search.Find` 和 `search.Expr` 按 `multilingual1` 的规则切词，所以这种表要自己写 SQL 来搜。

一个词在正文里的位置是 `text[start:end]`。有三种词驱动不收：位置超出正文的，开头或结尾比前一个词还靠前的，第一个词就标了 `colocated` 的。标了 `colocated` 的词和前一个词占同一个位置，想让一个词多一种写法就用它：先给 `new`，再给标了 `colocated` 的 `newdetectorconfig`，搜 `new` 和搜 `newdetectorconfig` 都能找到这一行。

**分词器是你的代码，跑在 SQLite 里面。它把索引弄成什么样，驱动不做任何保证。** 它返回错误或者 panic 时，这条语句失败，语句写的东西一点不留。其余的要你自己守住：

- **同一段正文，每次切出的词都一样。** FTS5 删一行时会把它的正文再切一遍，搜索也只找得到当初切出来的词。规则改了、读的词典变了、结果跟时间有关，都会留下搜不到又删不干净的行。规则变了就换个名字，把表重建一遍。
- **以前切过的正文，以后不要对它报错。** 一报错，这一行就删不掉也改不了，直到分词器重新肯切它。切不了的正文就不给词，不要返回错误。
- **不要等待，也不要用数据库。** 写的时候分词器在写锁里面跑，它跑多久，这个文件的所有写就等多久，取消 context 也停不下它。在分词器里对这个数据库跑语句，它可能要等正在跑分词器的那次写，结果两边都结束不了。
- **它不在调用方的 goroutine 里跑**。那个函数每次返回同一个分词器时，它还会在几个 goroutine 里同时跑。`add` 只能在 `Tokenize` 里调，而且只能在调 `Tokenize` 的那个 goroutine 里调。分词器自己开的 goroutine 里 panic，整个进程会退出。
- **每条连接都要有它。** 打开数据库时没带它，搜这张表和写这张表都报 `no such tokenizer`。写失败以后事务还是提交了，可能留下一行没有索引的正文。在 `init` 函数里用 `sqlite.Register` 注册，程序打开的每个数据库就都有了。
- **[`sqlite` 命令](shell.zh-CN.md)里没有它。** 程序可以用 `shell.Run` 给自己做一个带分词器的命令行。


## 有多快 {#how-fast-is-it}

4 核云服务器（AMD EPYC 7B13），取 10 条结果，正文已经在系统缓存里：

| | 行数 | 一半的搜索不超过 | 100 次里 99 次不超过 |
| :-- | --: | --: | --: |
| 中文短词 | 498,438 | 1 毫秒 | 40 毫秒 |
| 中文问句 | 498,438 | 23 毫秒 | 87 毫秒 |
| 英文问句 | 208,217 | 72 毫秒 | 152 毫秒 |
| 日文问句 | 207,431 | 80 毫秒 | 253 毫秒 |
| 韩文问句 | 202,528 | 29 毫秒 | 282 毫秒 |

表越大，问句越慢，大致和行数成正比：只要有一个词对上，FTS5 就给这一行打分。Elasticsearch 会跳过其中大部分，1 到 2 毫秒就有结果。

中文正文的索引和正文差不多大，是 `trigram` 的一半。写入 50 万段用了 79 秒。

## 限制 {#limits}

- **中文、日文和韩文每两个字切一次，不用词典。** Elasticsearch 自带的 `cjk` 也是这种切法。只要这几个字在正文里连着出现就算找到，跨了词的边界也算：搜「京都」会找到「東京都」，搜「布什」会找到「宣布什么」。
- **这张表只有本驱动能用。** 用别的驱动或者 `sqlite3` 命令行，搜索会报 `no such tokenizer: multilingual1`，写这张表也会报，所以经过触发器写 `posts` 也会失败。对整个库跑 `PRAGMA integrity_check` 在那里也会报错。读 `posts` 和 `VACUUM` 没问题。命令行请用本驱动的 [`sqlite` 命令](shell.zh-CN.md)。
- **开了复制的数据库**，恢复和检查时搜索表都正常，因为复制就是驱动的一部分。
- **`detail=column` 和 `detail=none`** 不能用：那样 FTS5 就没有短语了，而这个分词器离不开短语。
- **`content=''` 的表**可以搜，但是中日韩文的问句排序会粗一些，因为没有正文可以再读一遍。
- **分词规则永远不变。** 索引里存的是当时切出来的词，换一套规则就会弄坏它。新规则会用新名字，`multilingual1` 一直保留。
