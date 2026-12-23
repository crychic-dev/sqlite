---
summary: '怎么给 SQLite 应用加上全文搜索，中文、日文、韩文、泰文和其他语言都行：用内置分词器 multilingual1 建 FTS5 表，用 search.Find 搜用户打的字，怎么高亮、怎么过滤，效果和 Elasticsearch 比怎么样，有多快，有哪些限制'
description: '给你的 Go 应用加上 SQLite 全文搜索：中文、日文、韩文、泰文和用空格的语言放在一张表里，不用装分词扩展。'
audience: app
order: 8
read_when:
  - 想给应用加一个搜索框，一种或多种语言
  - FTS5 搜不到中文、日文、韩文、泰文，或者只搜得到三个字以上的词（unicode61、trigram）
  - 有人问 SQLite 怎么用 jieba、simple、IK 这类中文分词
  - 用户打的搜索词报 fts5 syntax error
  - 别的工具报 no such tokenizer，名字是 multilingual1
  - 改 search/ 或 internal/multilingual
translatedFrom: e5b814201ecb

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
	results = append(results, Result{
		ID:    h.RowID,
		Title: search.Snippet(title, text, 0),
		Body:  search.Snippet(body, text, 120),
	})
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
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, search.Expr(text))
```

如果 `MATCH` 语句也自己写，要知道一点：末尾只有一个中日韩文字时，后面要加 `*`。`'"第5条"*'` 找得到「第5条规定」，`'"第5条"'` 找不到。

## 哪些算同一个词 {#what-counts-as-the-same-word}

- **没有空格的文字**（中文、日文、韩文、泰文、老挝文、高棉文、缅甸文）：任意一串连着的字，能找到所有含有它的正文。搜「京都」也会找到「東京都」，因为没有词典告诉它词在哪里断开。
- **用空格的语言**：按整个词找，自己写 SQL 时可以用 `*` 找词的开头。搜 `book` 找不到 `books`。英文可以用 `tokenize='porter multilingual1'` 解决。这时 `search.Snippet` 只标出和输入相同的词，搜 `book` 不会标 `books`。
- **写法不同**：大小写、音标（`resume` 和 `résumé`）、繁体和简体（臺灣和台湾）、全角和半角、阿拉伯字母的几种写法，都算一样。

它找的是词，不懂意思：搜「二战是什么时候开始的」，找到的是有这些字的正文。

## 搜得准不准 {#how-good-are-the-results}

用的指标是 nDCG@10，从 0 到 1，越高说明对的正文排得越靠前。中文问句和标准答案来自 [MIRACL](https://github.com/project-miracl/miracl)，1,705 个问题，498,438 段维基百科。短词是 422 个名称和名词，大多是维基百科的条目名。Elasticsearch 9.5.9 跑的是同样的正文。

| | `search.Find` | Elasticsearch 加 IK | FTS5 `trigram` |
| :-- | --: | --: | --: |
| 中文问句 | **0.37** | 0.28 | 0.18 |
| 中文短词 | **0.85** | 0.73 | 0.53 |

| 问句 | `search.Find` | Elasticsearch，用这种语言的分析器 |
| :-- | --: | --: |
| 日文 | 0.53 | 0.54（kuromoji） |
| 韩文 | 0.50 | **0.57**（nori） |
| 英文 | 0.55 | **0.59**（english） |
| 俄文 | 0.43 | **0.48**（russian） |

中文正文里大约六成含有繁体字，IK 自己不会把它们转成简体。先替它转好，IK 是 0.32 和 0.80。做决定之前，先拿你自己的正文试一试。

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

- **这张表只有本驱动能用。** 用别的驱动或者 `sqlite3` 命令行，搜索会报 `no such tokenizer: multilingual1`，写这张表也会报，所以经过触发器写 `posts` 也会失败。对整个库跑 `PRAGMA integrity_check` 在那里也会报错。读 `posts` 和 `VACUUM` 没问题。命令行请用本驱动的 [`sqlite` 命令](shell.zh-CN.md)。
- **开了复制的数据库**，恢复和检查时搜索表都正常，因为复制就是驱动的一部分。
- **`detail=column` 和 `detail=none`** 不能用：那样 FTS5 就没有短语了，而这个分词器离不开短语。
- **`content=''` 的表**可以搜，但是中日韩文的问句排序会粗一些，因为没有正文可以再读一遍。
- **分词规则永远不变。** 索引里存的是当时切出来的词，换一套规则就会弄坏它。新规则会用新名字，`multilingual1` 一直保留。
