---
summary: '驱动替调用方留下的预编译语句的全部规则：留哪些、什么时候扔、哪些写语句留、为什么只留这些，以及改这部分代码时必须守住什么'
description: '了解驱动替你保留哪些预处理语句、什么时候放掉它们，以及保留哪些写入、为什么只保留这些。'
audience: app
order: 3
translatedFrom: d58a9b5b837e
read_when:
  - 改 cache.go、conn.go 的 prepare、QueryContext 和 ExecContext、rows 的 Close
  - 改 writer.go 的 cached、execCached 或 execControl，或者 conn.go 开始和结束事务的写法
  - 改 engine/os.c 的 goClassify，或者新加一种会改连接的语句
  - 被问到 Query 为什么比别的驱动快，或者缓存会不会读到旧的东西
---

# Go 里 SQLite 预处理语句的缓存 {#sqlite-prepared-statement-cache-in-go}

准备一条语句（`sqlite3_prepare`）要解析 SQL、查 schema、生成程序，一条简单的查询里它常常比执行本身还贵。调用方用 `db.Query`、`db.Exec` 而不是 `*sql.Stmt` 时，`database/sql` 每次都要驱动重新准备。驱动在连接上留下准备好的语句，下次同样的 SQL 直接用。

这也是驱动替调用方做的决定。下面的规则守住一件事：**用留下的语句执行，结果和当场准备一条完全一样。** 拿不准的语句不留，只会慢，不会错。

## 一、驱动留下的四种语句 {#1-the-statements-the-driver-keeps}

| 缓存 | 在哪 | 留什么 | 每个连接最多 |
| --- | --- | --- | --- |
| 查询缓存 | `cache.go`，`conn.queries` | `Query`、`QueryRow` 的读语句 | 64 条 |
| 写语句缓存 | `cache.go`，`conn.writes` | 从没改过自己的连接上 `Exec` 的写语句 | 64 条 |
| 批语句缓存 | `writer.go` 的 `cached`，`conn.cache` | 这个连接替别人跑的合并写语句 | 64 条 |
| 控制语句 | `writer.go` 的 `execControl`，`conn.control` | 批里那几条固定的 SQL（`BEGIN IMMEDIATE`、`SAVEPOINT merge`、`COMMIT` 等），和 `database/sql` 事务的 `BEGIN`、`COMMIT`、`ROLLBACK` | 不限（就那几条） |

`database/sql` 的事务只在从没改过自己（规则 6）、也没有 authorizer 的连接上用控制语句开始和结束。SQLite 准备 `BEGIN IMMEDIATE` 时就把连接当时有哪些数据库写进了语句，所以 `ATTACH` 之后，之前留下的那条锁不住新挂上的文件：这样的连接每次都重新准备 `BEGIN`、`COMMIT`、`ROLLBACK`。有 authorizer 的连接也一样，每条都要问它。

调用方自己的 `*sql.Stmt` 不归驱动管：它留多久由调用方决定，和其他驱动一样。

## 二、查询缓存留哪些语句 {#2-what-the-query-cache-keeps}

1. **只留只读、而且只读 main 库的语句。** `sqlite3_stmt_readonly` 必须为真，`goClassify` 不能标 `GO_PRIVATE`（不碰 temp 库、ATTACH 进来的库、Go 虚表、名字以 `pragma_` 开头的表或 PRAGMA），也不能是 `EXPLAIN`。SQLite 不为 `USING` 和 `NATURAL JOIN` 比较的列调用授权回调，只在那里出现的表 `goClassify` 看不到。Go 虚表由 Go 模块的 `xBestIndex` 补报，照样不留。temp 库和 attach 进来的库在那里会漏掉，留下也无害：用到它们之前的 ATTACH 和建临时对象，以及之后的 DETACH 和删临时对象，都会清空缓存（第 6 条）。只在那里出现的 pragma 表，驱动在 SQLite 为这条语句编译出的程序里找到它，所以读它的语句也不留。
2. **按完整的 SQL 文本查找。** 文本差一个空格就是另一条。
3. **行还开着时，语句不共用。** 第二次查询同样的 SQL 会自己准备一条，用完就扔，不进缓存。
4. **缓存满了，就扔最久没用、且没有行开着的那条。** 留满 64 条，或者连同 SQL 一共占到 512 KiB，就算满。如果不扔行开着的语句腾不出足够地方，新语句不留。单条超过 64 KiB 的语句也不留，比如 SQL 里写了一长串值的：它准备的开销和执行比起来很小。
5. **留下的语句在关行时放掉文本和 BLOB 参数**（给它们绑 NULL），不替调用方攥着参数的内存。SQLite 绑定时已经复制了参数，所以这条只影响内存。数字参数留着：它们不占内存，换成 NULL 反而可能让 SQLite 重新准备这条语句（见第七节）。

## 三、什么时候扔掉 {#3-when-statements-are-let-go}

6. **连接准备了会改自己的语句：留下的全部扔掉。** 这包括 ATTACH、DETACH、建或删临时对象，以及带参数的 PRAGMA，[group-commit.zh-CN.md](group-commit.zh-CN.md) 第 6 条列出的几个除外（只读表或索引的那些、`optimize`，以及 main 库上的 `wal_checkpoint` 和 `table_list`）。从准备那一刻算，不管它执行没有、准备成没成功（`conn.prepare` 看 `JustChanged`）。SQLite 准备设值的 PRAGMA 时就生效了，之前留下的语句是按旧设置准备的。
7. **语句被 SQLite 重新准备过（schema 变了，或者新参数需要另一个执行计划）：关行时扔掉。** 它读的东西可能变了，比如一张表变成了 Go 虚表，下次查询会重新分类。
8. **语句执行出错：关行时扔掉。** 下一次从头准备，不带着出错后的残留状态。
9. **查询在第一步就失败：立刻扔掉。**
10. **连接关闭：留下的全部扔掉。** 行还开着的语句在行关闭时释放。

## 四、留哪些写语句 {#4-which-writes-are-kept}

11. **只有从没改过自己的连接才留写语句。** SQLite 准备写语句时会把一些连接设置编进程序，比如 `foreign_keys` 和 `defer_foreign_keys`，这些设置变了也不一定重新准备。准备过但没执行的 PRAGMA 已经改了设置，`defer_foreign_keys` 则会在每个事务结束时被 SQLite 自动关掉，留下的写语句就可能跳过外键检查。从没改过自己的连接（第 6 条），这些设置从打开时就由 DSN 定死，之后不变。DSN 打开了 `defer_foreign_keys` 的连接、被 SQLite 以只读打开的连接，以及 connector 带 authorizer 或 `LimitVDBEOp` 的连接，都不留写语句。批语句缓存也是同一条规则（第 14 条）。连接一旦准备了会改自己的语句，留下的写语句全部扔掉，之后也不再留。
12. **写语句缓存只留单条语句的 `Exec`，要求写 main 库且不碰只属于该连接的东西**，也就是合并提交能合并的写（`Mergeable`）。触发器写 main 库的写也会留。以下情况每次都重新准备：多条语句的 `Exec`、触发器读了只属于这个连接的东西的写（`last_insert_rowid()`、Go 表）、写 temp 库、attach 进来的库或 Go 虚表的写、DDL，以及 PRAGMA（SQLite 每次执行 PRAGMA 都会重新准备）。留下的写语句跑完就放掉文本和 BLOB 参数。在这条连接上被 SQLite 重新准备过的写语句不留，计划看参数的写语句在这里第一次执行时就会这样（`LIMIT ?`、部分索引）。留下的写语句执行出错或被 SQLite 重新准备过就会扔掉，下次调用重新分类（同查询的第 7、8 条）。留满 64 条或连同 SQL 占到 512 KiB 时，扔掉最久没用的那条。超过 64 KiB 的写语句不留，比如 SQL 里写了很多行数据的：它准备的开销和执行比起来很小。
13. **`EXPLAIN` 从不留下，而且每次执行前都重新准备**（`stmt.prepareAgain`），调用方的 `*sql.Stmt` 也一样。SQLite 执行 `EXPLAIN` 时不检查 schema，旧程序会列出旧 schema 的计划和已经释放的表名。

## 五、批语句缓存为什么可以留写语句 {#5-why-the-batch-cache-can-keep-writes}

14. **只有从没改过自己的连接才替别人跑批**（见 [group-commit.zh-CN.md](group-commit.zh-CN.md) 第 6 条）。在这些连接上，第 11 条说的设置只来自 DSN，而 DSN 是合并 key 的一部分。同一个 key 的连接因此设置完全一样，也不会变。打开了 `defer_foreign_keys` 的 DSN 本来就不合并。连接一旦改了自己，就永远不再跑批，它的批语句缓存也不再被用到。
15. **批语句缓存满了，里面任意一条都可以扔掉。** 这时没有哪条在跑：跑过的都已经 reset，马上要跑的这条还没放进来。控制语句单独存放，连接关闭前从不扔掉，所以腾地方不会扔掉请求的 `SAVEPOINT` 或 `COMMIT`。
16. **schema 变了，SQLite 重新准备批语句，`goClassify` 重新分类。** 不能再合并的，按 group-commit 第 4 条退回调用方的连接。SQLite 只在执行语句时才重新准备它，而这条连接跑不了的批语句在它上面从来不执行。所以批里来了一条这条连接分类为不能合并的语句，退回之前会按它的 SQL 重新分类一次：schema 变了以后它又能合并（比如读 `changes()` 的触发器被删了），就在这一批里跑。

## 六、和每次准备的区别 {#6-how-a-kept-statement-differs-from-one-prepared-each-time}

17. **结果没有区别。** schema 变化后，SQLite 会自动重新准备留下的语句，驱动随后重读列名和声明类型（`stmt.columns`）。
    留下的语句再跑时不会再问程序的 authorizer（`WithAuthorizer`）：规则属于 connector，不会变，所以它拿到的回答和准备时一样。
    有两处例外，都发生在语句读的表被删之后。（a）一条语句同时有两个错误（参数个数不对，表也没了）时，留下的语句可能报另一个错误：它先检查参数。两种情况都失败。（b）留下的语句因为表被删，在第一步就失败，但 SQLite 已经开了读事务。同一连接上还有别的语句开着时，SQLite 会把这个事务留到它们全部结束，期间这个连接上的 `PRAGMA wal_checkpoint` 返回 `SQLITE_LOCKED`。现场准备的语句更早就失败，不会开事务。
18. **内存**：每个连接最多多留 64 条查询语句和 64 条写语句（各自缓存最多 512 KiB），外加 64 条批语句。行关闭后，留下的语句不持有读快照，也不持有锁。

## 七、改这部分代码时必须守住的 {#7-what-a-change-to-this-code-must-keep}

- **调用方的 SQL 一律经 `conn.prepare` 准备**，这样会改连接的语句一定会清空查询缓存和写语句缓存。新加准备路径要么走 `conn.prepare`，要么证明那条 SQL 不会改连接。
- **只留程序完全取决于 SQL 文本和 schema 的语句。** 如果程序还取决于能在 SQLite 不知情时改变的连接设置，就不能留。新加一种可留的语句之前，先证明这一点，再加测试。
- **授权回调有看不到的读**（`USING` 和 `NATURAL JOIN` 比较的列）。Go 虚表靠 `xBestIndex` 补报，temp 库和 attach 进来的库靠第 6 条兜住，pragma 表在语句的程序里找。改授权回调、Go 模块或第 6 条时，四处要一起想。
- **留下的语句被 SQLite 重新准备后，不能沿用旧的分类。** 查询缓存和写语句缓存扔掉它，批语句缓存重新分类。
- **SQLite 从没重新准备过的语句，绑定前不调 `sqlite3_clear_bindings`。** 每次执行都会绑上所有参数、少给就拒绝，所以语句不会带着旧值跑。如果执行计划看过参数值（列用 `=` 比较又带 `ORDER BY` 或 `min()`、`LIKE` 模式、部分索引、`LIMIT`），SQLite 3.54.1 在 `sqlite3_clear_bindings` 之后的下一次执行都会重新准备它，值没变也一样。只做绑定只在 SQLite 标记过「新值可能需要换计划」的地方才触发重新准备。原来清空的做法让这类查询每次调用都准备两遍，也永远留不进缓存。
- **SQLite 重新准备过的语句，每次绑定前先清空。** SQLite 3.54.1 重新准备语句时，会把旧程序的标记带到新程序上，而这些标记对新程序可能是错的，之后的绑定就可能跑为旧值做的计划，比如走一个根本不含新值那些行的部分索引（3.54.1 之后已修，SQLite check-in 836eec040f）。清空之后，计划看参数的语句每次执行都重新准备，和以前一样。查询缓存和写语句缓存不会绑定这样的语句，因为 SQLite 一重新准备它们就扔掉（第 7、12 条）。
- **每条规则都要有测试。** 测试在 `query_cache_test.go`、`query_cache_public_test.go`、`write_cache_test.go`、`merge_test.go` 和 `internal/csqlite` 里。`cache_diff_test.go` 用一长串混合的 SQL 检验整个承诺：同样的调用在两个数据库上各跑一遍，一个走 `db.Query` 和 `db.Exec`，另一个每条语句都现场预编译，两边的结果必须一样。
- **改规则时同步更新所有写到它的地方**：这份文档的中英两版、[architecture.zh-CN.md](architecture.zh-CN.md) 的摘要，以及受影响的测试。
