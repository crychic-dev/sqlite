---
summary: '怎么用本驱动的 sqlite 命令在命令行里打开一个正在运行的 Go 服务的 SQLite 数据库：安装、查询、看有哪些表、导出，有哪些命令和输出格式，和 sqlite3 命令行有什么不同、为什么，以及程序怎么用 shell.Run 给自己配上同样的命令行'
description: '在命令行里查看或修改正在运行的 Go 服务的数据库，用熟悉的 sqlite3 命令，不报 database is locked。'
audience: app
order: 7
read_when:
  - 想在命令行里打开正在运行的服务的数据库，看一看或者改一行
  - 有人要一个 sqlite3 命令行，而机器上没有 sqlite3，也没有 C 编译器
  - sqlite3 命令行在服务旁边报 database is locked，或者表结构里的视图、索引用了 sqlite3 没有的 Go 函数
  - 想给程序加一个子命令，在它自己的数据库上打开 SQL 命令行（shell.Run）
  - 想从另一台机器打开服务器上的数据库，走你程序自己的连接（shell.NewTerminal、shell.WithoutFiles）
  - 改 shell/ 或 cmd/sqlite
translatedFrom: 451a108be406
---

# 在你的 Go 服务运行时，从命令行打开 SQLite 数据库 {#open-a-sqlite-database-from-the-command-line-while-your-go-server-runs}

`sqlite` 是一个 SQLite 数据库的命令行，用法和 `sqlite3` 命令行一样：同样的选项、点命令和输出格式。它的每条语句都经过本驱动执行，所以你可以打开一个正在运行的服务的数据库，在服务写入的同时查询、改一行，两边都不会报 `database is locked`。开着复制的数据库照常复制，`ext/` 各个包的函数都能用，用到它们的视图和索引也能用。它就是一个 Go 程序：不用装 sqlite3，也不用 C 编译器。

## 安装 {#install}

```sh
go install github.com/liustack/sqlite/cmd/sqlite@latest
```

在 linux、macOS 和 Windows 的 amd64、arm64 上都能用 `CGO_ENABLED=0` 编译。

也可以从 [GitHub Releases](https://github.com/liustack/sqlite/releases) 下载对应系统的命令：linux、macOS、Windows 的 amd64 和 arm64 各一个压缩包，附带 `SHA256SUMS` 用来校验。macOS 的程序已签名并经过公证。Windows 的程序没有签名，第一次运行时 SmartScreen 可能会弹出提示。

## 打开数据库 {#open-a-database}

```sh
sqlite app.db                                     # 进入会话：输入 SQL 和点命令
sqlite app.db "SELECT count(*) FROM users"        # 跑一条查询就退出
sqlite -json app.db "SELECT * FROM users LIMIT 3" # 同上，输出 JSON
sqlite -readonly app.db                           # 什么都写不进去
sqlite app.db < fix.sql                           # 跑一个脚本：出错后退出码是 1，加 -bail 就停在出错的地方
sqlite app.db .dump > app.sql                     # 整个数据库导出成 SQL
```

文件不存在就新建，和驱动新建的文件一样用 WAL 模式。已经有的数据库保持它原来的日志模式：看一眼文件不会把它改成 WAL。不给文件名就打开一个内存数据库。

在终端里的会话中，方向键可以在行内移动，也可以往回翻历史。历史存在 `sqlite3` 存的地方（`~/.sqlite_history`，或者 `SQLITE_HISTORY` 指定的文件），两个命令行共用。一条语句可以写好几行，哪一行用 `;` 把它结束了，它就执行。Ctrl-C 清掉当前这一行，或者停下正在跑的语句和它所在的 `.read`，会话继续。被 Ctrl-C 停下的写入什么都没写，显示做完了的写入就是真的做完了。结果很长时，Ctrl-C 也能停下输出，如果其中的写入已经做完，命令行会说出来。唯一的例外是程序开了 `replica.SyncCommit()` 复制，又给自己配了这个命令行：写入在等上传时被 Ctrl-C 停下，可能已经提交了，它的错误会说明这一点（`replica.ErrOutcomeUnknown`）。Ctrl-D、`.quit` 或 `.exit` 结束会话，还没写完的语句不会执行。

```
sqlite> .tables
orders     users
sqlite> SELECT id, email FROM users WHERE id = 7;
╭────┬─────────────────╮
│ id │      email      │
╞════╪═════════════════╡
│  7 │ ann@example.com │
╰────┴─────────────────╯
```

## 命令 {#commands}

| 命令 | 做什么 |
| :-- | :-- |
| `.tables ?PATTERN?` | 列出表和视图 |
| `.schema ?--nosys? ?PATTERN?` | 显示 `CREATE` 语句 |
| `.indexes ?PATTERN?` | 列出索引 |
| `.databases` | 列出附加的数据库和它们的文件 |
| `.dump ?OPTIONS? ?TABLE...?` | 把整个数据库或者其中几张表导出成 SQL：`--data-only`、`--nosys`、`--preserve-rowids` |
| `.mode ?MODE? ?TABLE?` | 选输出格式，或者看当前是哪种 |
| `.headers on\|off\|always` | 显不显示列名 |
| `.nullvalue TEXT`、`.separator COL ?ROW?` | NULL 显示成什么，以及 list 一类格式的分隔符 |
| `.output ?FILE?`、`.once ?FILE?` | 把输出写到文件，从现在起一直写，或者只写下一条语句的 |
| `.read FILE` | 执行一个文件里的 SQL 和命令 |
| `.print TEXT...` | 输出一段文字 |
| `.echo on\|off`、`.bail on\|off`、`.changes on\|off`、`.timer on\|off\|once` | 回显每条输入、遇到第一个错误就停、显示改了多少行、显示每条语句用了多久 |
| `.timeout MS` | 写入等写锁最多等多久（默认 5 秒） |
| `.show`、`.help ?PATTERN?` | 显示当前设置，显示命令列表 |
| `.quit`、`.exit ?CODE?` | 结束会话 |

输出格式：`qbox`（输出到终端时的默认格式）、`list`（其他时候的默认格式）、`box`、`column`、`table`、`markdown`、`csv`、`tabs`、`json`、`line`、`quote`、`insert`、`count`、`off`。

选项：`-readonly`、`-cmd COMMAND`、`-bail`、`-batch`、`-interactive`、`-echo`、`-header`、`-noheader`、`-separator SEP`、`-nullvalue TEXT`、`-box`、`-column`、`-csv`、`-json`、`-line`、`-list`、`-markdown`、`-quote`、`-table`、`-tabs`、`-version`、`-help`，还有 `-words NAME=FILE`（程序给 `chinese1` 加的词）。

`EXPLAIN QUERY PLAN` 显示成一棵树，`EXPLAIN` 按列显示程序，和 `sqlite3` 显示的一样。

## 在运行中的服务旁边用 {#beside-a-running-server}

这个命令行就是本驱动的又一个进程，所以它的写入和驱动的其他进程一样排队：

- **不报 `database is locked`。** 服务全速写入的时候，命令行的写入在服务下一次停顿时拿到写锁，服务的写入紧接着又拿回去。`sqlite3` 命令行的写入在两次尝试之间按 SQLite 的做法睡一会儿，可能一直等到它的 busy timeout 用完。
- **事务要短。** 你敲的 `BEGIN` 按 `BEGIN IMMEDIATE` 执行，和驱动自己开事务的方式一样：它一开始就拿写锁，所以先读后写的事务不会因为服务在中间写了一次而报 `database is locked`。它一直占着写锁到 `COMMIT`，服务的每个写入都要等它。等过了 busy timeout 的写入会报 `database is locked`，服务那边也一样。`-readonly` 和单纯的 `SELECT` 不占写锁。
- **命令行会说事务怎么样了。** 一个错误结束了事务时（事务里的写入被 Ctrl-C 停下，或者约束写了 `ON CONFLICT ROLLBACK`），命令行会说事务回滚了。`COMMIT` 失败时（比如延迟检查的外键没通过）事务还开着，命令行也会说。会话结束时还有事务开着，就回滚它，并且说出来。
- **复制照常进行。** 服务开着复制（`replica` 包）的时候，命令行的写入和服务的一样被暂存、上传，不会触发整库拷贝。会妨碍复制的语句会被拒绝，报的是驱动的错误，比如 `PRAGMA wal_checkpoint`。
- **函数都在。** 用了 `regexp_like`、`uuid`、`unicode_lower` 或 `ext/` 里其他函数的视图和索引，读写都和在程序里一样。程序自己注册的函数，只有在程序自己跑起来的命令行里才有（见下文）。[全文检索](full-text-search.zh-CN.md)的分词器 `multilingual1` 和带词典的 `chinese1` 也都在，但程序自己写的分词器没有。程序给 `chinese1` 加的词要从文件给，一行一个：`sqlite -words app=words.txt app.db`，名字就是程序给 `chinese.Words` 的那个。

## 和 sqlite3 有什么不同 {#what-differs-from-sqlite3}

名字和用法都是 `sqlite3` 的。输出看起来一样，有些细节不同，要么是驱动做了决定，要么是功能还没做：

- **没有的：** `.import`、`.open`、`.backup`、`.restore`、`.save`、`.recover`、`.system`、`.shell`、`.edit`、`.load`、`.width`、`.eqp`、`.parameter`、`.excel` 和其他更少用的命令，`-init`、`-ascii`、`-html` 这一类选项，以及 `~/.sqliterc`。用到它们时会说这里没有、请用 `sqlite3`，不会悄悄什么都不做。
- `.output` 和 `.once` 只写文件，不接管道（`|command`）。
- `BEGIN`、`BEGIN DEFERRED` 和 `BEGIN TRANSACTION` 按 `BEGIN IMMEDIATE` 执行（见上文），用了 `-readonly` 时按 `BEGIN` 执行。
- 新文件用 WAL 模式建。`sqlite3` 建的新文件用回滚日志。
- 只有输出到终端时，默认格式才是 `qbox`。`sqlite3` 3.54.1 只要输入是终端也用它，会把方框写进文件。
- `.dump` 以及 `json`、`insert` 格式写出的每个实数读回来都是原来的值，而且位数尽量少。`sqlite3` 3.54.1 只写 16 位，所以 `0.30000000000000004` 读回来是 `0.3`，在没有类型的列里，`-2.0` 读回来是整数 `-2`。
- 导出整个数据库时，`.dump` 会带上 `PRAGMA user_version` 和 `application_id`，`sqlite3` 3.54.1 不带。这样靠它们判断跑过哪些迁移的程序，恢复之后看到的还是原来的值。
- 在会话里按 Ctrl-D 时，还没用 `;` 结束的语句不会执行。`sqlite3` 会执行它，所以一条还没写上 `WHERE` 的 `DELETE` 会删掉所有行。
- 报错会说出错的位置（`Parse error near line 3: ...`），但下面没有那行指出具体位置的标记。
- `DATE`、`DATETIME` 和 `TIMESTAMP` 列显示存的原样，和 `sqlite3` 一样。
- `.databases` 不显示 `r/w`，`.timer` 只显示实际经过的时间，`.show` 和 `.help` 只列这里有的东西。
- 驱动拒绝的语句会报驱动的错误：复制自己要跑的 `PRAGMA`，或者 `ATTACH` 一个开着复制的数据库。

## 给你的程序配上同样的命令行 {#give-your-program-the-same-shell}

`shell` 包就是整个命令行，给自己打开数据库的程序用。程序的函数、排序规则和模块都在，用到它们的视图和索引也都能用：

```go
// myapp db shell [OPTIONS] [SQL...]
db, err := sqlite.Open("app.db", sqlite.WithFunction("slug", 1, slug, sqlite.Deterministic))
if err != nil {
	log.Fatal(err)
}
err = shell.Run(ctx, db, os.Args[3:], os.Stdin, os.Stdout, os.Stderr)
var exit *shell.ExitError
if errors.As(err, &exit) {
	os.Exit(exit.Code)
}
```

`args` 是 `sqlite3` 命令行里文件名后面的那些参数：先是选项，然后是要执行的 SQL 或点命令，有了它们就不读 `stdin`。会话整个过程中占着 `db` 的一个连接，所以事务、临时表和 `PRAGMA` 从一行到下一行一直有效。会话结束时关掉这个连接，不还给连接池。

- `shell.WithInterrupt(ctx, c)`：每往 `c` 发一个值，就停下正在执行的语句和它所在的 `.read`，和 Ctrl-C 一样。可以用 `signal.Notify` 往里送。
- 如果 `stdin` 是一个 `shell.LineReader`（`ReadLine(prompt string) (string, error)`），提示符交给它，行编辑也由它来做。`shell.NewTerminal` 就是一个，用于连接另一头的终端（见下文）。
- 退出码不是 0 时，`Run` 返回 `*shell.ExitError`：不在终端里时出错后是 1，写出的内容没能全部写进去时也是 1，或者是 `.exit` 给的码。

这个命令行会执行给它的任何 SQL，和程序自己的代码一样。只给可以改这个数据库的人用。

## 从另一台机器打开 {#open-it-from-another-machine}

只要是能双向传字节的连接，你的程序都可以在上面开放这个命令行：当作字节流用的 WebSocket、SSH 通道、TCP 或 Unix socket。用什么协议、谁能登录、怎么登录，都由你的程序决定。驱动不开任何端口，也不检查来的是谁。你的程序放人进来之后，调用这个函数：

```go
// session gives the person at the other end of conn a SQL shell on db.
func session(ctx context.Context, conn io.ReadWriteCloser, db *sql.DB) error {
	defer conn.Close()
	// A person who reads nothing leaves the session in a write that only this ends.
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	t := shell.NewTerminal(conn)
	return shell.Run(shell.WithoutFiles(ctx), db, nil, t, t, t)
}
```

`shell.NewTerminal(conn)` 给对方提示符、行编辑、历史记录和 Ctrl-C。另一头要是一个终端，每按一个键就发过来：你的服务端接受了 `ssh` 的终端请求之后，它就是这样，网页里的终端也是。协议告诉你窗口大小时，用 `SetSize` 传进来，在那之前宽度按 80 算。

- **`shell.WithoutFiles(ctx)` 让会话碰不到服务器上的文件。** 不加它，拿到命令行的人能读写这个进程能读写的任何文件。加上以后，`.read`、带文件名的 `.output` 和 `.once`、`ATTACH`、`VACUUM` 和 `VACUUM INTO` 都会失败。你的程序自己加的函数和模块照常工作：加了 `ext/csv` 的模块，SQL 就能读它指定的文件。
- **它不限制 SQL。** 会话能读、能改整个数据库。只许读，或者只许碰某些表，见[在 SQLite 里安全运行 LLM 或用户写的 SQL](untrusted-sql.zh-CN.md)。
- **人走了，就结束会话。** 没结束的 `BEGIN` 会让其他所有写入一直等着，包括你程序自己的，直到会话结束。读连接出错，或者 `ctx` 结束，会话就结束，没提交的事务会回滚。`ctx` 结束时要像上面那样把连接也关掉，不然对方一直不读数据，会话就卡在写上。对方的电脑睡眠或断网时，连接可能并不会关，所以要由你的程序检查对方还在不在应答（WebSocket 的 ping、SSH 的 keepalive 请求），不应答就关掉连接，再给每个会话设一个最长时间。
