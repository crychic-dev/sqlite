---
summary: '运行中的程序是哪条 SQL 拖慢的：怎么打开按 SQL 文本的计数，每个数字数的是什么，怎么读，开着和关着各花多少，以及它不包括什么'
description: '找出哪条 SQL 让运行中的程序变慢：打开按 SQL 文本的计数，读懂它们，并知道代价和没有包含的内容。'
audience: app
order: 2
translatedFrom: 4b5e516d7548
read_when:
  - 程序慢了，不知道是哪条 SQL 拖慢的
  - 被问到一条语句是自己慢，还是在等别的写入者
  - 想把 sqlite.SQLStats 放到调试页上
  - 被问到 sqlite.TrackSQL 开着和关着各花多少
  - 改驱动按 SQL 文本计数的地方（sqlstats.go，以及 stmt.go、conn.go、writer.go 里的计数）
---

# 找出 Go SQLite 程序里的慢 SQL 查询 {#find-the-slow-sql-queries-in-a-go-sqlite-program}

程序慢了，又不知道是哪条 SQL 拖慢的，就打开按 SQL 文本的计数，让程序在真实负载下跑一会儿，再读这张表：

```go
sqlite.TrackSQL(true)   // 进程里所有数据库，从现在开始
// ... 跑几分钟真实流量 ...
r := sqlite.SQLStats()  // 最费时间的 SQL 排在最前
sqlite.TrackSQL(false)
```

每一项是一个数据库文件上的一条 SQL 文本：跑了几次，花了多久，其中多少时间在等别的写入者，SQLite 为它干了多少活。这张表回答的是哪条 SQL 最费时间，以及它是自己慢，还是在等。

放到自己的调试页上：

```go
http.HandleFunc("GET /debug/sqlite/sql", func(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(sqlite.SQLStats())
})
```

**SQL 按程序发出的原样显示。** 程序如果把值直接写进 SQL 文本里，比如邮箱或 token，这个页面上就看得到它们。这个页面要放在登录验证后面，绝不能放在公开地址上。

## 打开和关掉 {#turning-it-on-and-off}

- `sqlite.TrackSQL(true)` 给进程里驱动打开的所有数据库打开计数，程序运行中就能开：不用重启，不用 DSN 选项，不用 build tag。关过之后再打开，计数从零开始，`Since` 写着是什么时候开始的。
- `sqlite.TrackSQL(false)` 立刻停止给新的调用计数。打开期间已经开始的调用，会一直数到它结束。数字一直能读，直到下一次 `TrackSQL(true)` 或 `ResetSQLStats`。
- `sqlite.ResetSQLStats()` 让计数从零重新开始，开着关着都行。

关着时，每次调用多一次原子读，每读一行多查一次字段，不分配内存。见[花多少](#what-it-costs)。

## 每个数字是什么意思 {#what-each-number-means}

`SQLStats` 返回一个 `SQLReport`：`On`（现在是否在计数），`Since`（这批计数从什么时候开始），`Evicted`（为了腾地方放掉的文本数，见[上限](#the-bound)），以及 `Statements`，各项按 `Time` 从多到少排。它是给 `encoding/json` 直接用的普通数据，时长在 JSON 里是纳秒数，和 [sqlite.Stats](stats.zh-CN.md) 一样。

一项是一个数据库文件上的一条 SQL 文本。文本是这条语句自己的文本：一次 `Exec` 里有几条语句，就各记在各自的文本下，从它前面那个 `;` 之后的第一个字符算起。

| 字段 | 数的是什么 |
| --- | --- |
| `Path` | 数据库文件，用 SQLite 给它的名字。内存数据库是 `""`。 |
| `SQL` | 文本，和程序给的一模一样。 |
| `Calls` | 跑了这条文本的调用：`Query`、`QueryRow`、`Exec`、`*sql.Stmt`，单独跑的和被合并提交合并的都算。合并执行的写只算一次，算在发起它的调用上。预编译就失败的文本（比如语法错误）不算。 |
| `Errors` | 这些调用里返回了错误的，什么错误都算：SQLite 的错误，结束了的 context，busy timeout。 |
| `RowsReturned` | 程序从查询里读到的行数。没读的行不算。 |
| `RowsChanged` | 每次写入的 `RowsAffected`，以及用 `Query` 跑的 `INSERT ... RETURNING` 改了的行数。 |
| `Time` | 从驱动收到调用到调用返回。查询要算到它的 rows 读完或者关闭，所以程序在两行之间花的时间也算在里面。查询的时间包括找到或预编译语句的时间，写入的时间从语句预编译好之后才开始算。 |
| `MaxTime` | 最长的一次调用。 |
| `LockWaitTime` | `Time` 里等文件写锁的那部分，写锁在这个进程的另一个写入者手里。被合并的写，是在队列里等到有一批把它取走的时间。读是 0。 |
| `BatchTime` | 被合并进别的连接跑的一批里的写：`Time` 里从这一批取走它，到这一批提交的那部分。它包括这一批里排在它前面的写、它自己的运行，以及大家共用的 `COMMIT`。 |
| `FullScanSteps` | 全表扫描时在表里往前走的步数（`SQLITE_STMTSTATUS_FULLSCAN_STEP`）。 |
| `Sorts` | SQLite 做的排序次数（`SQLITE_STMTSTATUS_SORT`）。 |
| `AutoIndexRows` | SQLite 为连表临时建的自动索引里放进的行数（`SQLITE_STMTSTATUS_AUTOINDEX`）。 |
| `VMSteps` | SQLite 虚拟机走的步数（`SQLITE_STMTSTATUS_VM_STEP`）：语句自己干的活，等待不会改变它。`EXPLAIN` 一步也不走。 |
| `Reprepares` | SQLite 重新预编译这条语句的次数，原因是表结构变了，或者某个参数需要换一个执行计划（`SQLITE_STMTSTATUS_REPREPARE`）。 |

超过 4 KiB 的文本，显示为它的前 4 KiB，后面跟一段注释，写着它的长度和整段文本的哈希，比如 `/* 52311 bytes, hash 9f3c1a77d2e0b845 */`。两段只在结尾不同的长文本，还是两项。

## 怎么读 {#reading-it}

- `Time / Calls` 是一次调用的平均时间。没有分布图：`MaxTime` 只是最长的那一次。
- `Time - LockWaitTime - BatchTime` 是这些调用自己花的时间。单独跑的写，自己的提交也算在这里面。一个写入在交还写锁之前，会先把排在它后面的写合成一批跑完并提交，这段时间也算在它的 `Time` 里。
- `LockWaitTime` 高而 `VMSteps` 少，是一条本身很快的语句在等别人。原因在别的项上：按 `Time` 排序，看 `VMSteps` 最多的写，或者长时间拿着锁的事务。
- `FullScanSteps` 跟着 `Calls` 一起涨，说明每次调用都在全表扫描。热门查询的 `Sorts` 或 `AutoIndexRows` 大于 0，是加个索引就能省掉的活。驱动只给数字，怎么改由程序决定。`EXPLAIN QUERY PLAN` 能看到执行计划。
- `Reprepares` 一直涨，是表结构一直在变，或者参数让 SQLite 重新规划查询（`LIMIT ?`、部分索引）。
- 很多项只差一个值，`Evicted` 也一直涨，是因为值被直接写进了 SQL 文本。改成参数（`?`）传进去，每个查询就只有一项。

## 上限 {#the-bound}

- 最多 5000 条文本，SQL 文本加起来最多 4 MiB。
- 满了以后，大约十分之一的文本会被放掉来腾地方：挑调用次数最少、而且没有还开着的语句在往里记的。`Evicted` 数的就是这些。
- 满了又没腾出地方时，新的文本记到它所在文件的 `"(other)"` 下，直到它的语句关闭，所以总数还是对的。这会在三种时候发生：一条文本也放不掉，`SQLStats` 或者驱动正在那一刻汇总计数（调用从不等它们），以及这个连接拿着写锁，也就是在事务里，或者正在写。在那里腾地方，会让等写锁的写入者跟着一起等。另外，一条语句开始计数时，如果它的文本正好在被清出列表，这条语句也记到 `"(other)"` 下，直到它关闭，哪怕这条文本之后又重新记上。
- 被合并进一批的写，它的步数记在它自己的文本下，哪怕这一批是它所在连接上第一次跑它：发起它的调用占着这条文本的条目。只有它的调用本身也记到 `"(other)"` 下时，它的步数才会记到那里。
- 程序如果把值写进 SQL，会先把表填满，然后不停地换：内存不会超过上限，`Evicted` 一直涨，留下来的是调用最多的那些文本。
- 内存：5000 项大约 1 MiB，文本最多 4 MiB，再加上开着计数时跑过的每个预编译语句大约 180 字节。一个连接自己最多留 192 个预编译语句（见 [query-cache.zh-CN.md](../how-it-works/query-cache.zh-CN.md)），每个开着的 `*sql.Stmt` 再加一个。

## 花多少 {#what-it-costs}

- **关着：** 每次调用多一次原子读，每读一行多查一次字段，不分配内存。调用返回什么、拿哪些锁、等多久，都不变。
- **开着：** 每次调用读两次时钟，读五个 SQLite 的计数。在 Apple M4 上，按主键读一行多花大约 65 ns（6%），读 10 万行看不出多花。写入除了它自己的 I/O，看不出多花了什么。每读一行多一次加一。一个语句在开着计数后第一次跑时分配 176 字节，之后不再分配：`*sql.Stmt` 和驱动留着的语句（见 [query-cache.zh-CN.md](../how-it-works/query-cache.zh-CN.md)）每次调用都不分配。每次调用都重新预编译的语句，每次调用都要分配这 176 字节：一次 `Exec` 里带的多条语句（每条都算），改过自己的连接上的每次写入，以及驱动不留的其他语句。
- 计数从不改变任何结果，不拿任何读或写会等的锁，也不跑 SQL。很多连接的调用之间不共享任何东西：每个连接只写它自己那些语句的计数。
- `SQLStats` 把所有文本加起来，用的是它自己的一把锁，没有任何读写会等这把锁。5000 条文本时在 Apple M4 上大约要 1.4 ms。它是给人看、给调试页用的，不要放在循环里调。

## 它不包括什么 {#what-it-leaves-out}

- **只差一个值的文本。** 驱动从不解析 SQL，所以 `WHERE id = 5` 和 `WHERE id = 6` 是两条文本。
- **执行计划和建议。** 想看 SQLite 怎么跑一个查询，用 `EXPLAIN QUERY PLAN`。
- **驱动自己跑的语句：** `sql.Tx` 的 `BEGIN` 和 `COMMIT`（它们的时间在 [sqlite.Stats](stats.zh-CN.md) 的 `Writes.CommitTime` 里），每个被合并的写外面的 `SAVEPOINT`，DSN 里的 PRAGMA，以及检查点。
- **被合并的写自己运行的时间。** `BatchTime` 把它和排在前面的写、`COMMIT` 算在一起。要分清是写本身重，还是在等，看 `VMSteps`。
- **最小值、百分位数和标准差。** 只有总数和最长的一次。
- **其他进程**，以及别的驱动打开的数据库。
- **Windows 上很短的时间。** 那里的时钟一步最长 15.6 ms：加起来的总数接近实际，`MaxTime` 和很短的调用不准。
- **一次调用超过 40 亿步。** SQLite 用 32 位存这些计数，驱动每次调用后都会读一遍：只有跑几分钟的调用才可能超过。
