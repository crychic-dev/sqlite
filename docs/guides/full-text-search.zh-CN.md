---
summary: '怎么给 SQLite 应用加上全文搜索，中文、日文、韩文、泰文和其他语言都行：用内置分词器 multilingual1 建 FTS5 表，中文可以用 chinese1 像 jieba 那样按词典切词，用 search.Find 搜用户打的字，怎么高亮、怎么过滤，怎么用 Go 写自己的分词器，有多快，有哪些限制'
description: '给你的 Go 应用加上 SQLite 全文搜索：中文、日文、韩文、泰文和用空格的语言放在一张表里，不用装分词扩展。'
audience: app
order: 8
read_when:
  - 想给应用加一个搜索框，一种或多种语言
  - FTS5 搜不到中文、日文、韩文、泰文，或者只搜得到三个字以上的词（unicode61、trigram）
  - 有人问 SQLite 怎么用 jieba、simple、IK 这类中文分词
  - 用户打的搜索词报 fts5 syntax error
  - 别的工具报 no such tokenizer，名字是 multilingual1
  - 想让搜 book 也找到 books（词干还原、porter）
  - 搜代码，想让 detector 找到 NewDetectorConfig（驼峰命名）
  - 想用 Go 写自定义的 FTS5 分词器，或者把别的驱动上的分词器搬过来
  - 改 search/、chinese/、internal/multilingual 或 internal/chinese
translatedFrom: 11b7480c5f28

---

# SQLite 全文检索：中文、日文、韩文和其他语言 {#sqlite-full-text-search-in-chinese-japanese-korean-and-other-languages}

SQLite 的 FTS5 在「我们明天去北京开会」里搜不到「北京」。它默认的分词器把一整句中文当成一个词，`trigram` 又搜不到不足三个字的词。本驱动内置了两个分词器：`multilingual1` 管所有语言，`chinese1` 像 jieba 那样用词典把中文切成词。`search` 包把用户打的字变成排好序的结果。不用装扩展。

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

正文以中文为主时，把 `multilingual1` 换成 `chinese1`，见[中文分词：用词典切词](#chinese-word-segmentation-with-a-dictionary)。

`id` 必须是这张表的 `INTEGER PRIMARY KEY`。作为一次数据库迁移运行一遍就行。`rebuild` 运行期间一直占着写锁，50 万段中文大约半分钟。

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

- **顺序。** 先是原样含有这段文字的行（大小写和重音不计，用空格的语言标点也不计），再是每个词都有的行，最后是只有一部分词的行里最好的那些。`Hit.Match` 说明是哪一种（`Phrase`、`All`、`Some`），页面可以在它们之间画一条线，也可以不要最后一种。分数一样的行，新的在前。
- **分数。** `Hit.Score` 说明一行有多贴合，越大越好，是 FTS5 的 `bm25()`，带上你给的权重。想把自己的信号合进来，就用 `Limit` 多要一些行，在 Go 里重新排。分数只在同一种 `Match` 里比，带 [`stem`](#find-other-forms-of-an-english-word-stemming) 的表还要在同一种 `Hit.Stem` 里比。
- **一行有几个词。** 设 `CountWords: true`，每条结果会说明这一行有这段文字的几个词（`Hit.Matched`），一共几个（`Hit.Words`），按表的切法算。有了它，页面可以把 `Some` 里只和这段文字共有「的」这类词的行去掉。每个词要多问一次 FTS5。
- **新的在前。** 消息或聊天记录，设 `Order: search.Newest`：同一种 `Match` 里 rowid 大的在前，而且不给任何一行打分，所以每行都有的词和少见的词一样快（5 万行里不到 1 毫秒，打分要 50 毫秒左右）。这时 `Score` 是 0。rowid 随时间变大时才是新的在前，`INTEGER PRIMARY KEY` 就是这样。
- **打什么都不会出错。** 引号、`*`、`AND`、表情、空的搜索框，都当普通文字，不当 FTS5 的查询语法。没有语法错误要处理。
- **翻页。** 用 `Offset` 取下一页。只有一部分词的行最多给最好的 100 条，之后就没有下一页了。
- **时限。** 几百万行的表上，一个问句可能要几秒。谁都能用的搜索，请给它一个带超时的 `ctx`，时间一到搜索就停。

## 在正文里标出对上的字 {#show-the-match-in-the-text}

`search.Snippet("multilingual1", text, query, size)` 给出正文里最对得上搜索词的一段，长约 `size` 个字，切成几截。对上的那几截 `Hit` 是 true。每一截都是普通文字，由模板转义，帖子里的 HTML 标签进不了你的页面：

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

要用它，不要拿到结果之后再过滤，不然一页可能只剩一半。Find 跑的每条语句都会把它跑一次，每种要找的 `Match` 一条，所以让它快一些：给它过滤用的列建索引。自己写 SQL 时，写成带加号的 `+rowid IN (...)`。不带加号，FTS5 会给过滤条件放行的每一行都把整个搜索重跑一遍：10 万行里放行 5 万行，要 17 秒，带加号是 18 毫秒。

## 自己写 SQL {#write-your-own-sql}

`search.Expr("multilingual1", text)` 给出一条安全的 `MATCH` 语句，找出每个词都有的行：

```go
expr, err := search.Expr("multilingual1", text)
if err != nil {
	return nil, err
}
rows, err := db.QueryContext(ctx,
	`SELECT rowid FROM posts_fts WHERE posts_fts MATCH ? ORDER BY rank LIMIT 20`, expr)
```

如果 `multilingual1` 的表的 `MATCH` 语句也自己写，要知道一点：末尾只有一个中日韩文字时，后面要加 `*`。`'"第5条"*'` 找得到「第5条规定」，`'"第5条"'` 找不到。

## 哪些算同一个词 {#what-counts-as-the-same-word}

- **没有空格的文字**（中文、日文、韩文、泰文、老挝文、高棉文、缅甸文）：任意一串连着的字，能找到所有含有它的正文。用 `multilingual1` 时，搜「京都」也会找到「東京都」，因为没有词典告诉它词在哪里断开。用 `chinese1` 时，中文先按词找。
- **用空格的语言**：按整个词找，自己写 SQL 时可以用 `*` 找词的开头。搜 `book` 找不到 `books`。英文用参数 `stem` 解决（[词干还原](#find-other-forms-of-an-english-word-stemming)）：`book` 能找到 `books`，照原样含有这个词的行排在前面。`tokenize='porter multilingual1'` 也能找到，但它把 `iOS` 当成 `io`、`settings` 当成 `setting`，分不出哪个是打的。
- **写法不同**：大小写、音标（`resume` 和 `résumé`）、繁体和简体（臺灣和台湾）、全角和半角、阿拉伯字母的几种写法，都算一样。

它找的是词，不懂意思：搜「二战是什么时候开始的」，找到的是有这些字的正文。

## 找到英文单词的其他形式（词干还原） {#find-other-forms-of-an-english-word-stemming}

普通的表里，搜 `book` 找不到 `books`。加上参数 `stem`，每个英文单词还会按词干存一份，词干是按 Porter 的规则切出来的形式：

```sql
CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
	content='posts', content_rowid='id', tokenize='multilingual1 stem');
```

这样搜 `book` 能找到 `books`、`booked`、`booking`，`search.Find` 会把照原样含有这个词的行排在前面：搜 `books` 时 `two books` 排在 `the book` 前面，搜 `iOS` 时 `build for iOS` 排在 `io.Reader` 前面。`search.Find` 照旧给表名，`search.Snippet` 和 `search.Expr` 给表里写的分词器，`"multilingual1 stem"`。`chinese1` 写成 `tokenize='chinese1 stem'`。它可以和 `camelcase`、自己的词一起用，放在它们后面，先后不限：`'chinese1 app_8c1f2a3b9d0e camelcase stem'`。

- **只管英文：** 由 a 到 z 的字母和数字组成、3 到 64 个字符的词，大小写和音标先折叠。别的语言的词照旧找。
- **照原样打的词还算数。** `tokenize='porter multilingual1'` 只存词干，对它来说 `iOS` 和 `io` 是一个词，`settings` 和 `setting` 也是，没法把打的那个排在前面。`stem` 两样都存，所以索引更大：拿这个驱动的英文文档（640 KB）来建，带 `stem` 是 376 KB，不带是 289 KB，用 `porter` 是 271 KB。
- **`Hit.Stem` 标出只靠词干找到的行**，在 `Phrase` 和 `All` 里：搜 `iOS` 时的 `io.Reader`。要在一种 `Match` 里重排，就按它分开排，不然词干找到的会排到照原样的前面。`Some` 只按词干找，里面的行按分数排，不会把照原样的排在前面。
- **自己写 SQL 时按原样找。** `MATCH 'books'` 只找到 `two books`。`search.Expr("multilingual1 stem", "books")` 给出的 MATCH 表达式会连词干一起找。
- **不能和 `porter` 一起用**，那样会给词干再做一次词干还原。两个都有的表，`search` 和 `chinese.Rebuild` 都会报错。
- **已有的表要重建才能加上它**，和 `camelcase` 一样：`chinese1` 用 `chinese.Rebuild(ctx, db, "posts_fts", set+" stem")`，`multilingual1` 在一个事务里删掉表，带上参数重新建，再跑一次 `rebuild`。

## 搜代码：驼峰命名的名字 {#search-code-names-in-camelcase}

代码里的 `NewDetectorConfig` 对哪个分词器都是一个词，所以搜 `detector` 找不到它。给分词器加上参数 `camelcase`，驼峰命名的名字还会被切成几段：

```sql
CREATE VIRTUAL TABLE snippets_fts USING fts5(title, code,
	content='snippets', content_rowid='id', tokenize='multilingual1 camelcase');
```

这样搜 `detector`、`config`、`DetectorConfig`、`NewDetectorConfig`、`newdetectorconfig` 都能找到 `NewDetectorConfig`，`search.Snippet` 标出的是 `New[Detector]Config`。`search.Find` 照旧给表名，`search.Snippet` 和 `search.Expr` 给表里写的分词器，`"multilingual1 camelcase"`。`chinese1` 写成 `tokenize='chinese1 camelcase'`，有自己的词时写 `'chinese1 app_8c1f2a3b9d0e camelcase'`。

- **在哪里切：** 小写字母或数字后面的大写字母前切一刀，几个大写字母连着、后面跟小写字母时，在最后一个大写字母前切一刀。`parseHTTPRequest` 切成 parse、http、request。大写字母后面只跟一个 `s` 时，`s` 留在前一段：`getIDsByName` 切成 get、ids、by、name。
- **数字跟着前面的字母：** `utf8Decode` 切成 utf8 和 decode，`sqlite3` 不切。
- **只切由 a 到 z 的字母和数字组成的名字。** `snake_case` 和 `kebab-case` 不管加不加参数，每张表都会在 `_` 和 `-` 处切开。
- **按大写字母切，不按单词切。** 搜 `utf` 找不到 `utf8Decode`。`useOAuthToken` 切成 use、o、auth、token，所以搜 `oauth` 找不到它，搜 `OAuth` 找得到。把名字里的一段用小写连成一个词来搜，比如 `detectorconfig`，什么也找不到，要打 `DetectorConfig` 或者 `detector config`。用小写打一个名字、后面再跟一个词，比如 `iphone case`，找到的 `iPhone case` 算每个词都有的行，不算照原样，所以排在写成 `iphone case` 的行后面。
- **自己写 SQL 时用 `search.Expr`。** 它要的是几段或者整个名字，所以搜 `IPv4` 也能找到写成 `IPV4` 的行。直接写 `MATCH '"IPv4"'` 只要那几段。
- **FTS5 自己的 `highlight()` 和 `snippet()` 只标第一段**，在按整个名字找到时是 `[New]DetectorConfig`。`search.Snippet` 会标出整个名字。
- **已有的表要重建才能加上它。** `chinese1` 用 `chinese.Rebuild(ctx, db, "posts_fts", set+" camelcase")`。`multilingual1` 在一个事务里删掉表，带上参数重新建，再跑一次 `rebuild`。不带参数的表还是原来的切法。

## 中文分词：用词典切词 {#chinese-word-segmentation-with-a-dictionary}

`multilingual1` 不认识词。只要搜的几个字在正文里连着出现就算找到，所以搜「布什」也会找到「他宣布什么时候出发」。正文以中文为主时，用分词器 `chinese1`。它按 jieba 的切法、用 jieba 的词典把中文切成词，搜「布什」先给出讲布什的行。

引入装着词典的包 `github.com/liustack/sqlite/chinese`，建表时写上这个分词器的名字。触发器不用改：

```sql
CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
	content='posts', content_rowid='id', tokenize='chinese1');
```

`search.Find` 搜这张表和搜别的表一样。`search.Snippet` 和 `search.Expr` 要告诉它们表的分词器：`"chinese1"`。

### 加自己的词 {#add-your-own-words}

词典是 2014 年的。里面没有微信、抖音、区块链，也不认识你的产品名。一个词没加进去之前，分词器把它当成一个个单字，搜「微信」时「稍微信任」也会排在前面。程序启动时把你的词交给分词器，每次启动都给同一批词：

```go
// 词典里没有的词。
var words = []string{"微信", "抖音", "区块链"}

func openChinese(ctx context.Context, path string) (db *sql.DB, tokenize string, err error) {
	if db, err = sqlite.Open(path); err != nil {
		return nil, "", err
	}
	set, err := chinese.Words("app", words)
	if err != nil {
		return nil, "", err
	}
	// 表是用别的词建的，或者是用别的分词器建的，就重建一遍。
	// 表已经是用这批词建的，就不动它。
	if err := chinese.Rebuild(ctx, db, "posts_fts", set); err != nil {
		return nil, "", err
	}
	return db, "chinese1 " + set, nil
}
```

`chinese.Words` 用这批词的指纹给它们起名，比如 `app_8c1f2a3b9d0e`，`chinese.Rebuild` 用 `tokenize='chinese1 app_8c1f2a3b9d0e'` 建表。表就是靠这个名字记住自己用的是哪批词。词改了，名字就变，下次启动时 `Rebuild` 会把表重新索引一遍，这期间一直占着写锁，50 万段大约半分钟。重建完成之前，程序搜不了这张表，也写不了它，别的写入等 5 秒后报 database is locked。所以像例子里那样，在程序开始接请求之前调用它，和其他拆不开的迁移一样（[migrations.md](migrations.md#rebuilds-and-big-index-builds)）。把 `multilingual1` 的表换成 `chinese1` 也用 `Rebuild`：没有自己的词时，词集那个参数传 `""`。

词表照原样给就行，产品名也一样。每一项只算其中的汉字，连着两个字以上的才是词：「问界M9」加进去的是「问界」，M9 本来就是一个词，每一串连着的字母和数字都是。「T恤」和「iPhone」不加任何词，搜的时候照写法就能找到。

如果还要用 [`sqlite` 命令](shell.zh-CN.md)打开这个库，就把词放在一个文件里，一行一个：`sqlite -words app=words.txt app.db` 让命令行拿到同一批词。程序读同一个文件，用 `//go:embed words.txt` 加 `strings.Split`。

### 搜索会找到什么 {#what-a-search-finds}

`search.Find` 按切正文的办法切用户打的字，按下面的顺序给出行：

| `Hit.Match` | 这一行有什么 | 搜「布什」的例子 |
| :-- | :-- | :-- |
| `Phrase` | 原样有用户打的这段文字 | 美国总统布什访问北京 |
| `All` | 每个词都有，位置不限 | |
| `Characters` | 每个词的那几个字都连着出现，但是在别的词里面 | 他宣布什么时候出发 |
| `Some` | 有其中一些词，或者这些词里面的词 | |

- **只是字面上有这几个字的行，排在所有按词找到的行后面**，`Match` 也是单独的一级，页面可以不显示它们。留着它们，是因为没有哪本词典能把每句话都切对：「奥地利经济学派」会切成「奥地利」「经济」「学派」，按词搜「经济学」找不到它。
- **长词也会按它里面的词去找**，排在最后：搜「北京大学」会找到写着「北京的大学」的行，算 `Some`。
- **词典里没有的词，要这几个字连着出现才算找到**，只沾到其中一个字不算。所以搜「猫狗」找得到「猫狗大战」，找不到「我养了猫也养了狗」。想找两个字都有的行，就打「猫 狗」，中间加一个空格。
- **自己写 SQL 时**，`MATCH '布什'` 是按词找，`MATCH '"布" + "什"'` 是找这两个字连着出现的地方。不是一个词的字符串，比如 `'"北京大学图书馆看书"'`，是找原样写着这段文字的行。


## 用 Go 写自己的 FTS5 分词器 {#write-your-own-fts5-tokenizer-in-go}

正文需要自己的切法时，用 Go 写一个分词器，用 `sqlite.WithTokenizer` 交给驱动。下面这个把 `#go` 和 `@ann` 当成单独的词，搜 `#go` 只找打了 go 标签的帖子，不会把所有带 go 这个词的帖子都找出来：

```go
type hashtags struct{}

func (hashtags) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) (err error) {
	start, tag := -1, false // 正在读的词从哪里开始，它前面是不是 # 或 @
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
			// 搜 #go 只找这个标签。
			err = add(text[start-1:start]+word, start-1, i, false)
		default:
			// 在行里先给 #go，再在同一个位置给 go。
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

建表时像写别的分词器一样写它的名字，`snippet()` 和 `highlight()` 标的是原来的正文：

```go
func searchNotes(ctx context.Context, db *sql.DB, word string) (*sql.Rows, error) {
	if _, err := db.ExecContext(ctx,
		`CREATE VIRTUAL TABLE IF NOT EXISTS notes USING fts5(body, tokenize='hashtags')`); err != nil {
		return nil, err
	}
	// 放进双引号里，不管词里有什么，都只当文字。
	return db.QueryContext(ctx,
		`SELECT highlight(notes, 0, '[', ']') FROM notes WHERE notes MATCH ? ORDER BY rowid`,
		`"`+strings.ReplaceAll(word, `"`, `""`)+`"`)
}
```

搜 `#go` 得到 `[#Go] is fun`，搜 `go` 也能找到它。`tokenize='hashtags a b'` 里名字后面的部分，会作为 `args` 交给那个函数。`tokenize='porter hashtags'` 会给它切出的词再做词干还原。`search.Find` 和 `search.Expr` 按 `multilingual1` 的规则切词，所以这种表要自己写 SQL 来搜。

一个词在正文里的位置是 `text[start:end]`。有三种词驱动不收：位置超出正文的，开头或结尾比前一个词还靠前的，第一个词就标了 `colocated` 的。标了 `colocated` 的词和前一个词占同一个位置，想让一个词多一种写法就用它：例子在行里先给 `#go`，再给标了 `colocated` 的 `go`，两个都能找到这一行。在查询里（`TokenizeQuery`）它只给 `#go`，因为查询里同一个位置的两个词是二者有一个就行。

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
| 中文短词，用 `chinese1` | 498,438 | 3 毫秒 | 72 毫秒 |
| 中文问句，用 `chinese1` | 498,438 | 34 毫秒 | 141 毫秒 |
| 英文问句 | 208,217 | 72 毫秒 | 152 毫秒 |
| 日文问句 | 207,431 | 80 毫秒 | 253 毫秒 |
| 韩文问句 | 202,528 | 29 毫秒 | 282 毫秒 |

表越大，问句越慢，大致和行数成正比：只要有一个词对上，FTS5 就给这一行打分。Elasticsearch 会跳过其中大部分，1 到 2 毫秒就有结果。

中文正文的索引和正文差不多大，是 `trigram` 的一半。写入 50 万段用了 79 秒。用 `chinese1` 时索引大 7%，写入一样快。

## 限制 {#limits}

- **`multilingual1` 把中文、日文和韩文每两个字切一次，不用词典。** Elasticsearch 自带的 `cjk` 也是这种切法。只要这几个字在正文里连着出现就算找到，跨了词的边界也算：搜「京都」会找到「東京都」，搜「布什」会找到「宣布什么」。中文可以用 `chinese1`，它按词找。日文和韩文没有内置词典。要按词找，用 `sqlite.WithTokenizer` 接一个 Go 写的分析器（[自己写分词器](#write-your-own-fts5-tokenizer-in-go)），这样的表用自己写的 SQL 搜。
- **`chinese1` 只有中文词典，而且是旧的。** 词典是 2014 年的，之后出现的词和你自己的词要[自己加](#add-your-own-words)。日文里的汉字它也拿中文词典去切，所以以日文或韩文为主的表请继续用 `multilingual1`。词典让程序大 2.9 MB。自己加的词只能是汉字：「问界M9」里的词是「问界」。
- **在 `chinese1` 的表上，FTS5 自带的 `highlight()` 和 `snippet()` 只标出第一个字**，如果这个词是按词找到的。`search.Snippet` 会把整个词标出来。
- **用了自己的词的表，只有给出同一批词的程序能用。** 别的程序搜它、写它都会失败，错误里会写明缺的是哪个词集。本驱动的 [`sqlite` 命令](shell.zh-CN.md)带着词典，但没有你的词：用 `-words app=words.txt` 给它。恢复副本时会检查这张表：先用同一批词调一次 `chinese.Words`。
- **这张表只有本驱动能用。** 用别的驱动或者 `sqlite3` 命令行，搜索会报 `no such tokenizer: multilingual1`（或者 `chinese1`），写这张表也会报，所以经过触发器写 `posts` 也会失败。对整个库跑 `PRAGMA integrity_check` 在那里也会报错。读 `posts` 和 `VACUUM` 没问题。命令行请用本驱动的 [`sqlite` 命令](shell.zh-CN.md)。
- **开了复制的数据库**，恢复和检查时搜索表都正常，因为复制就是驱动的一部分。
- **`detail=column` 和 `detail=none`** 不能用：那样 FTS5 就没有短语了，而这两个分词器都离不开短语。
- **`content=''` 的表**可以搜，但是中日韩文的问句排序会粗一些，因为没有正文可以再读一遍。
- **分词规则和词典永远不变。** 索引里存的是当时切出来的词，换一套规则或者换一本词典就会弄坏它。新的会用新名字，`multilingual1` 和 `chinese1` 一直保留。
