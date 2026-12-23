---
summary: '合并提交（group commit）的全部规则：哪些语句能合并、一批怎么跑、每个阶段失败时谁拿到什么错误、和单独执行有什么不同，以及改这部分代码时必须守住什么'
description: '了解合并提交的全部规则：哪些语句会合并、一批怎么跑，以及某一步失败时谁收到什么错误。'
audience: app
order: 2
translatedFrom: 631b5f5b3618
read_when:
  - 改 writer.go、stmt.go 里提交写入的路径，或 engine/os.c 的 goClassify
  - 改 Go 函数、聚合、窗口函数、排序规则、虚表的注册或回调
  - 改复制的 committed 回调、队列的信号，或写锁的交接
  - 被问到并发写入为什么会拿到 SQLITE_ABORT_ROLLBACK，或者合并提交保证什么
---

# Go 里并发写 SQLite：合并提交 {#concurrent-writes-to-sqlite-in-go-group-commit}

很多 goroutine 各自用自动提交写一行时，每一行都要付一次提交的代价，SQLite 同一时刻又只有一个写入者，大家只能排队。驱动把这些写入放进同一个事务，只提交一次。

这是驱动替调用方做的决定，调用方并不知道自己被合并了。下面的规则守住两件事：一条语句执行过就不再执行第二次，被合并的语句除了第五节列出的不同，结果和它单独执行时一样。改这部分代码之前，先把这份文档读完。

## 让写入一直能合并 {#keep-your-writes-merging}

- **设置写在 DSN 里**，比如 `sqlite.Open("app.db?_pragma=foreign_keys(1)&_pragma=busy_timeout(10000)")`。池里每个连接打开时都会带上它们，也都能一直合并。`db.Exec("PRAGMA foreign_keys=ON")` 只改池里执行它的那一个连接：之后恰好拿到这个连接的调用带着这个设置，别的连接没有。这个连接也不再合并，直到池把它关掉。`sqlite.Open` 会关掉空闲满 5 分钟的连接，需要时再按 DSN 开新的。
- **不用自己跑 `PRAGMA wal_checkpoint` 或 `PRAGMA journal_mode=WAL`。** DSN 没写日志模式时，驱动打开文件就把它设成 WAL，检查点也由驱动自己跑（[wal-growth.zh-CN.md](../guides/wal-growth.zh-CN.md)）。跑过 `wal_checkpoint` 的连接仍能合并，跑过 `journal_mode=WAL` 的就不能了。
- **会改连接的事，放在单独的 `sql.Conn` 上做，做完把它移出连接池。** 比如要 `PRAGMA foreign_keys=OFF` 的迁移、临时表、`ATTACH`。`conn.Close()` 会把连接原样还回池里。最后改调 `conn.Raw(func(any) error { return driver.ErrBadConn })`，它会关掉这个连接（例子见 [migrations.zh-CN.md](../guides/migrations.zh-CN.md)）。
- **离开合并的连接付出什么：** 它的写入一条一条单独提交，不和别人一起提交，很多 goroutine 同时写时会慢一些。别的都不变：它的写入照样排队等写锁，和别的写入一样安全。

## 一、哪些语句能合并 {#1-which-statements-merge}

1. **只合并写 main 库的自动提交 INSERT、UPDATE 和 DELETE**（含 REPLACE、UPSERT 和以 WITH 开头的写语句）。只有 `Exec` 会合并，`Query` 不会。`EXPLAIN` 不写任何东西，所以不合并。别的语句（DDL、PRAGMA、ATTACH）会改连接或 schema，换个连接执行结果就不一样。
2. **用户事务里的语句永远不合并。** 在 `stmt.go` 的 `exec` 里，语句可以合并，而且连接不在事务中、没持有写锁、没改过自己，这几个条件都满足才进队列。用户事务的边界是调用方定的：驱动不能把别人的语句塞进去，也不能把它的语句拿出来。
3. **语句不能碰只属于自己连接的东西**，在准备语句时由 `engine/os.c` 的授权回调 `goClassify` 判断：
   - 不碰 temp 库和 ATTACH 进来的库
   - 连接上有临时触发器时，不经触发器写表。临时触发器只在建它的连接上有，名字还可以和 main schema 里的触发器一样。所以经触发器的写，只在连接上一个临时触发器都没有时才合并：这时它的触发器全是 main schema 的，连这个文件的每个连接都有，触发器体里也只能写 main 库的表。语句和它的触发器写的东西都在它自己的 `SAVEPOINT` 里跑，所以触发器出错，或者用 `RAISE` 拦下语句，结果都和单独执行一样（第 4 节）。建过临时触发器的连接也算改过自己（第 6 条），根本不合并
   - 不写也不读 Go 虚表（Go 状态 SQLite 撤不回来，每个连接的表实例也可能不同）
   - 不调用 `last_insert_rowid()`、`changes()`、`total_changes()`（它们读的是连接自己的计数）
   - 不读名字以 `pragma_` 开头的表，比如 `pragma_data_version`。SQLite 的 pragma 表在跑这条语句的连接上执行它的 PRAGMA，而两个连接的 `data_version` 不一样。`pragma_optimize` 会跑 ANALYZE，所以它也和 `PRAGMA optimize` 一样先等写锁。读你自己建的、叫这种名字的表的写，也不合并

   这些检查对语句触发的每个触发器体同样有效：触发器里调用了 `last_insert_rowid()` 或读了 Go 表，语句就留在自己的连接上跑。合并的语句的 `RowsAffected()` 和 `LastInsertId()` 不算触发器写的行，和单独执行一样。

   SQLite 不为 `USING` 和 `NATURAL JOIN` 比较的列调用授权回调，只在那里出现的表会被漏掉。Go 虚表由 Go 模块的 `xBestIndex` 补报，SQLite 给每张要读的虚表做计划时都会调用它，重新准备时也一样。temp 库和 attach 进来的库在那里仍会漏掉，但用到它们的连接已经改过自己（第 6 条），永远不合并。只在那里出现的 pragma 表，驱动在 SQLite 为这条语句编译出的程序里找到它（程序要打开它），所以这条语句留在自己的连接上跑，`pragma_optimize` 也先等写锁。驱动只在自己准备语句时读这个程序，schema 变了之后 SQLite 重新准备时不读（第 4 条）。外部内容 FTS5 表读的 pragma 表仍会漏掉，因为 FTS5 要到语句执行时才去读它。pragma 表里，`pragma_data_version`（值是连接自己的）、`pragma_optimize`（它会写）和 `pragma_module_list`（连接列出它自己用过的 pragma 表）这时可能给出不同的结果。

   SQLite 在准备期间嵌套准备的语句（比如 R*Tree 第一次被连接用到时准备的影子表语句）也会经过这个回调。它们可以让外层语句不能合并，但永远不会让外层语句变成「写 main 库」。
4. **schema 变了，语句可能变得不能合并。** SQLite 会在 `sqlite3_step` 开头重新准备它，这时它还什么都没做。如果这发生在替别人跑批的连接上，而语句已经不能合并，`goClassify` 让这次准备失败，语句回到调用方自己的连接执行并重新分类。拒绝如果落在准备期间嵌套准备的语句上（比如虚表连接时准备的语句），会记在外层语句的 Parse 上，让外层的准备也失败。不这样的话，虚表可能吞掉嵌套语句的错误继续执行（带辅助列的 R*Tree 就会），让被拒的语句真的跑起来。

   SQLite 重新准备时 `goClassify` 照样在场，但驱动不会去读这时编译出的程序，不像它自己准备语句时那样（第 3 条）。这只影响 schema 变之前准备、变之后才执行的语句：连接留着的写（[query-cache.zh-CN.md](query-cache.zh-CN.md) 里的写缓存）、连接留着的查询，或者一个 `*sql.Stmt`。由此有两种情况：
   - 合并的语句，新程序经由准备之后才建的视图或触发器，读了只在 `USING` 或 `NATURAL JOIN` 里出现的 pragma 表，这时不会被拒。它在批里跑，`pragma_data_version` 和 `pragma_module_list` 给出的是跑批那个连接的值。
   - 驱动当作读来准备的语句，新程序以任何形式读了 `pragma_optimize`（比如视图改成了读它），会不拿写锁就跑 ANALYZE。进程里另一个连接正在写时，它报 `database is locked`，没人在写时，它不排队就直接写。`*sql.Stmt` 在关掉之前每次都这样跑。驱动留着的查询只这样跑一次，下一次查询会重新准备，并先等写锁（query-cache.zh-CN.md 第 7 条）。

   SQLite 重新准备语句之后、执行之前，不会调用驱动的任何代码。要在那里检查，只有两条路。一条是在 `engine/os.c` 里抄一份 `sqlite3_step`，每条语句都要走它。另一条是用旧接口 `sqlite3_prepare`：要重新准备时它的 `sqlite3_step` 会直接失败，驱动可以自己去准备，但它对大多数错误只返回 `SQLITE_ERROR`，SQLite 也不会再按绑定到参数上的值重新做计划（比如 `LIKE ?`、部分索引）。为了视图里的 pragma 表，两条路都不值得。

## 二、哪些连接能互相代跑 {#2-which-connections-run-statements-for-each-other}

5. **只有同一个文件、同一个合并 key 的连接才会合批代跑。** key 由规范化后的文件名和 URI 参数、按顺序的 `_pragma` 设置，以及 Go 函数、FTS5 分词器和虚表模块的那一组构成（`sqlite.go` 的 `NewConnector`）。DSN 相同、用同一批 `Register` 建的两个连接器共用一个 key。用 `NewConnector(dsn, opts...)` 自带选项的连接器有自己的 key。注册在建连接器那一刻读取，之后的 `Register` 不改变已有的连接器。代跑的连接必须有调用方连接的一切，语句才能得到同样的结果。连接器的上限和 defensive 模式（`WithLimit`、`WithDefensive`）是它自己的选项，所以合并的语句碰到的和单独跑时一样，它的连接照样合并。
6. **永久退出合并的连接**（不把语句交进队列，也不替别人跑）：
   - 准备过会改连接的语句：ATTACH、DETACH、建或删临时对象，或者带参数的 PRAGMA。带参数的 PRAGMA 即使只写文件也算，比如 `user_version=1`、`journal_mode=WAL`。例外是只读表或索引的那些（`table_info`、`table_xinfo`、`index_info`、`index_xinfo`、`index_list`、`foreign_key_list`、`foreign_key_check`、`integrity_check`、`quick_check`），`optimize`，以及不带 schema 或带 `main.` 的 `wal_checkpoint` 和 `table_list`。从准备那一刻算，不管它有没有执行、准备有没有成功
   - 以只读方式打开
   - DSN 里打开了 `defer_foreign_keys`（SQLite 每个事务结束会关掉它，同一 DSN 的连接因此不一样）
   - 连接器带 authorizer（`WithAuthorizer`），它可能拒绝一批里的语句，或者带 `LimitVDBEOp`，超过它 SQLite 会把语句当成内存不足报错，结束别人的那一批
   - `WithInit` 还在跑、规则还没设好的连接
7. **暂时不能合并的连接**，状态结束后恢复：在事务中的连接（包括只读事务，以及还没读完的查询持有的读快照）。有语句没跑完的连接（行还没读到底，包括不读表、不持有事务的查询，比如 `SELECT 1`）照样把自己的语句交给队列，但不替别人跑。这些行的 context 一结束就会打断这个连接，而 SQLite 要等连接上没有语句在跑才清掉这个中断，在那之前它会打断别人的语句，哪怕那些调用方自己的 context 没有结束。已关闭、已出错或已失效的连接不替别人跑，返回过 `SQLITE_NOMEM`、`SQLITE_IOERR` 或 `SQLITE_FULL` 的连接也不替别人跑（见 [architecture.zh-CN.md](architecture.zh-CN.md#after-out-of-memory-an-io-error-or-a-full-disk)）。

## 三、一批怎么跑 {#3-how-a-batch-runs}

8. **每个数据库文件在本进程里只有一把写锁**（按底层文件本身找，不按路径名）。内存数据库没有写锁，也不合并。别的进程只通过 SQLite 自己的文件锁交互。
9. **调度**：
   - 锁空闲时，语句拿锁直接执行，不等着凑批。只有一个写入者时没有额外开销。
   - 锁被占着时，语句进队列，保留它的排队序号。
   - 持锁的连接还锁之前，从队列里取出和自己同一 key 的语句（最多 256 条），在自己身上跑：`BEGIN IMMEDIATE`，每条语句各套一个 `SAVEPOINT` 和 `RELEASE`，最后 `COMMIT`。还锁的那次调用（一次写入，或一个事务的 `Commit`）要等这一批跑完才返回，尽管它自己的工作早已提交。这是合批的代价：把这一批交给排队的请求去领实测更慢，因为每批多一次唤醒和换连接。
   - 接着，如果刚结束的写入里有一条给队列打了标记（`queue` 包给让消息变成可领的写入打标记：`Publish`、待重试的消息和交回的消息），或者往本进程打开的队列的表里插入了行（语句自己插，或者在触发器里插），驱动就叫醒本进程里在这个文件上等着的 `Consume` 和 `Follow`（见 [architecture.zh-CN.md](architecture.zh-CN.md#queues)）。这只是提醒，不是结果：它们都会去读表，只信表里的内容。本进程里别的写入不叫醒任何人。别的进程的提交，靠有人等的时候驱动读一次 `PRAGMA data_version` 发现。
   - 接着，连接在交锁前做提交后的收尾。开了复制的文件会调用复制的 committed 回调，不管这一批成没成功，因为持锁者自己之前提交的事务可能还没通知。没开复制的文件会在 WAL 超过 `_wal_limit` 时让它从头开始（见 [architecture.zh-CN.md](architecture.zh-CN.md#a-limit-on-the-length-of-the-wal)），并做到期的自动检查点（见 [architecture.zh-CN.md](architecture.zh-CN.md#automatic-checkpoints)）。最后，把锁交给等锁写者和队首语句里先到的那个。
   - 拿到锁的排队语句会在自己的连接上领一批：自己排第一，再捎上同一 key 的排队语句。它还锁前还可能再跑一批。

   序号保证的是排队位置和交锁先后，不保证所有 SQL 按全局到达顺序执行。取批时会捎上同一 key 里比某个等锁写者晚到的语句。按 key 取批是合并能快的前提，按序号交锁保证了没有谁会一直轮不到。
10. **调用了没标 `Innocuous` 的 Go 函数，这一批就到这条为止。** 标量函数被调用时、聚合或窗口函数每组建状态时，在连接上做标记（`markEffects`）。这条语句跑完（不管成功还是单条失败）就提交，后面还没执行的语句放回队列，保留原来的序号。触发器、CHECK、生成列、DEFAULT 里的调用也算，没真正调用就不算。这种函数可能在数据库之外产生副作用，回滚撤不回来，所以不能让后面的语句把它回滚掉，批越小，失败时被连累的语句也越少。代价是调用这种函数的写入基本得不到合并的好处。排序规则不做标记，因为它必须没有副作用。
11. **有虚表参与事务时（比如 FTS5），每条语句后面都在它自己的 `SAVEPOINT` 里再跑一对 `SAVEPOINT` 和 `RELEASE`。** FTS5 要到下一个 `SAVEPOINT` 或 `COMMIT` 才写索引。不这样做，写索引的失败会落到下一条语句或整批头上。

## 四、每个阶段失败时谁拿到什么 {#4-who-gets-what-when-each-step-fails}

**一律不重跑。** 驱动不知道一条语句在数据库之外还做了什么（Go 函数的副作用、虚表的外部状态），重跑可能让这些事发生两次。整批一起失败是合并提交的代价。

2026-11-08 之前驱动确实会重跑：一次失败结束这一批的事务时，它会拿掉出错的那条，把其余的放进新事务再跑一遍。后来的测试查出三个错：

- 一条语句里有副作用的 Go 函数跑了两次。最常见的原因是同批另一个调用方的 context 结束：它的语句被打断，SQLite 回滚整个事务，排在前面、已经调过这个函数的语句又跑了一遍。
- 每多一条结束事务的语句，其他语句就要多跑一轮。128 条普通插入夹着 128 条会冲突的 `INSERT OR ROLLBACK`，普通插入一共跑了 8 384 次，写锁一直被占着。
- 一条语句第二次跑什么都没写，报的 `LastInsertId` 却是第一次已回滚那次的，这一行根本不存在。

所以，靠重跑来挽救失败批次里其他请求的改动，不管快多少都不采纳。这些请求拿到 `SQLITE_ABORT_ROLLBACK`，告诉调用方写入已回滚，由调用方决定要不要重试。

每个取进批的请求，最后只会有一种结局，且只发生一次：拿到结果，或者放回队列。下面「执行过」指它的 `sqlite3_step` 被调用过。

| 阶段 | 结果 |
| --- | --- |
| 还在队列里，context 结束或等锁超时 | 从队列里拿掉，拿到 context 的错误或 `SQLITE_BUSY`。没执行，不影响别人。调用方已经不再在队列里等、之后才放回队列的请求不会再被拿掉：它等下一批或拿到锁时给它的结果 |
| 已取进批，语句开始执行前 context 结束 | 不执行，单独拿到 context 的错误，不算进这一批。调用在 context 结束时立刻返回，不用等轮到它 |
| 已取进批，绑定参数失败 | 没执行，单独拿到自己的错误，不算进这一批 |
| 已取进批，准备失败 | 没执行。SQLite 准备它时内存不足、IO 出错或磁盘满了，它就单独拿到这个错误，不算进这一批。别的错误不是它自己的：调用方自己的连接准备它时没出错，所以跑批的连接可能还看着旧的 schema：连接在 step 下一条语句之前，一直用它上次读到的 schema，而 SQLite 对旧 schema 准备某些语句时会直接报错，不再重读 schema（比如 INSERT 给的值个数对得上旧表、对不上新表）。它放回队列，轮到它时在调用方自己的连接上执行，结果和单独执行一样。准备也可能结束整个事务：SQLite 准备语句时自己会跑语句（读 schema，虚表读它自己的表），其中一条内存不足就会把事务回滚。其中一条发现数据库坏了，SQLite 就拒绝这个事务里别的写入和它的 `COMMIT`，所以驱动把事务回滚。这两种情况下，这一批都按下面「结束了整个事务」那一行收场 |
| 重新准备时被拒（第 4 条） | 回滚它的 `SAVEPOINT` 成功后放回队列，轮到它时在调用方自己的连接上执行。它什么都没做过，不算重跑。回滚 `SAVEPOINT` 失败按下面「结束了整个事务」处理 |
| `BEGIN IMMEDIATE` 失败 | 没有语句执行过。整批都拿到 BEGIN 的错误 |
| 语句失败，事务继续，SQLite 留下它写的东西（`ON CONFLICT FAIL` 会留下失败之前写的行，表上约束写的 FAIL 和 `RAISE(FAIL)` 也一样） | 记下它自己的错误和这些行，和它单独在自动提交事务里会提交的一样。最终结果看这一批的结局 |
| 语句失败，事务继续，单独跑时 SQLite 会把它回滚（其他所有失败） | 用 `ROLLBACK TO` 撤掉，和它单独在自动提交事务里跑一样，再记下它的错误。属于这两行的哪一行，驱动问 SQLite，按 SQLite 结束一条语句时自己的判断，不从错误码去猜。在事务里，SQLite 只靠语句日志撤掉失败的语句，而有些写了之后才会失败的写入，它并不开语句日志：STRICT 表的类型错误发生在前面几行写完之后，FTS5 或 R*Tree 的写入在写完自己的表之后才失败（FTS5 的分词器出错或者没有，或者被触发器拦下）。留着这些，就会提交半条语句，或者一个坏掉的 FTS5 索引。最终结果看这一批的结局 |
| 语句留下没解决的延迟外键 | 用 `ROLLBACK TO` 回滚，记下单独提交时会拿到的外键错误。最终结果看这一批的结局 |
| 虚表写索引失败，事务继续 | 回滚这条语句，它拿到写索引的错误，即使它本来就失败了、SQLite 留下了它的行也一样：单独跑时，它的 COMMIT 会因为这个错误失败。最终结果看这一批的结局 |
| 一条语句或驱动的 `SAVEPOINT`、`ROLLBACK TO`、`RELEASE`、写索引结束了整个事务（中断、IO 错误、磁盘满、内存不足、`OR ROLLBACK`、`RAISE(ROLLBACK)`、排序规则 panic，或者一条语句发现数据库坏了：这之后 SQLite 拒绝这个事务里别的写入和它的 `COMMIT`，所以驱动把事务回滚） | 当时在执行的请求拿到结束事务的错误。它之前执行过的请求，不管成功还是单条失败，全部改拿 `SQLITE_ABORT_ROLLBACK`（516），`Unwrap()` 返回那个错误。它之后还没执行的请求放回队列，保留原来的序号 |
| 驱动的 `ROLLBACK` 也失败，事务还开着 | 结果同上一行。这个连接标为作废，事务开着期间一直拿着写锁。`database/sql` 丢弃它时会关闭它，关闭会回滚事务并交还写锁。在此之前，落到它上面的语句、prepare、`BeginTx` 或 `Commit`（程序自己留着的 `sql.Conn`）什么都不执行，直接返回 `driver.ErrBadConn`，让 `database/sql` 关掉这个 `sql.Conn`（否则写入会先在那个事务里报成功，关闭时又被回滚）。如果这个 `sql.Conn` 还有没关的 rows，调用会拿到说明 rows 还开着的错误，因为 `database/sql` 关 `sql.Conn` 时会等这些 rows 关闭，调用就永远返回不了。这时 `sql.Conn` 一直开着并拿着写锁，这个文件的所有写入都要等，直到程序关掉 rows 和这个 `sql.Conn`。领这一批、自己没执行的持锁请求拿到 `driver.ErrBadConn`，让 `database/sql` 换个连接执行 |
| 语句返回 `SQLITE_NOMEM`、`SQLITE_IOERR` 或 `SQLITE_FULL` | 结果按上面各行，看事务是结束了还是继续。这个连接把这一批跑完，之后不再领别的批。领这一批、自己没执行的持锁请求拿到 `driver.ErrBadConn`，让 `database/sql` 换个连接执行 |
| 第 10 条切批 | 已执行的部分照常提交，没执行的放回队列 |
| `COMMIT` 成功 | 每个执行过的请求拿到自己记下的结果：成功的拿 `RowsAffected` 和 `LastInsertId`，单条失败的拿自己的错误 |
| `COMMIT` 失败 | 这一批执行过的请求全部拿到 COMMIT 的错误，包括之前单条失败的。一律不重跑 |

补充说明：

- **事务有没有结束，看连接上的 `AutoCommit()`，不看错误码。** 同一个错误码有时只回滚单条语句，有时回滚整个事务，取决于 SQLite 当时的状态。
- **「还没执行」是精确的。** 失败那条之后的请求，在这一批里只是从队列挪进了一个 Go 切片：跑批的连接没给它们准备、没绑定参数、没 step、没套 `SAVEPOINT`，Go 函数一次都没调用。重新准备被拒的请求不一样：它准备过、step 过，只是 `sqlite3_step` 在干任何活之前就失败了。
- **执行中 context 结束，驱动会尝试中断。** 如果 SQLite 返回中断错误并结束了事务，就按「整个事务结束」处理：这一批里它之前的写拿到 516（见第五节）。如果语句在中断拦住它之前已经跑完，就当它正常执行过。context 从不打断 `BEGIN`、`SAVEPOINT`、`COMMIT`，也不能撤销已经提交的写入。
- **领头的请求也不重跑。** 拿到锁的请求自己领批并执行过，结果就按上表给，不会退回自己的连接重跑。只有重新准备被拒，或在批里准备失败的请求，才退回自己的连接。
- **语句一旦开始执行，调用就要等这一批结束。** `busy_timeout` 只限制在队列里等的时间。语句开始执行之前，context 一直限制着这次调用：在那之前结束，调用立刻带着 context 的错误返回，语句不会执行，不管上表之后给这个请求什么结果。开始执行之后，context 只能打断这条语句，如上所述。有一种调用走不了：拿到锁领批的调用必须把这一批跑完，不过它自己的语句在 context 结束后不会执行。
- **last_insert_rowid**：每个请求记下自己执行后的值，再写回调用方的连接。没执行、放回队列或被拒的请求不改调用方原来的值。拿到错误的请求，调用方连接上的值和单独执行时一样，反映 SQLite 已经做过的操作（SQLite 回滚时不恢复这个值）。

## 五、和单独执行的区别 {#5-how-a-merged-statement-differs-from-one-run-alone}

**别人的 context 结束，可能让你的写失败。** 另一个调用方的语句在批里执行时，如果它的 context 结束了，驱动就会打断这条语句。SQLite 打断写语句时会回滚整个事务，因为它没法只停一条、留下别的。这一批里在它之前执行过的写，全都拿到 `SQLITE_ABORT_ROLLBACK`（516），本来成功的也一样。它们一条都不在库里，当时不在，崩溃后也不在：没有一条提交过，驱动也不会重跑。要不要重试由你决定（见第 12 条）。排在后面的写还没执行，回到队列，而 context 结束的调用方拿到自己 context 的错误。单独执行时，一条写永远不会因为别人的 context 结束而失败。在服务器上，一个断开的客户端就能让同批别人的写失败。不想受这种牵连的写，放进自己的事务里（`db.BeginTx`）：用户事务从不合并。

12. **一条本来会成功的语句，可能因为同批别人的失败拿到 `SQLITE_ABORT_ROLLBACK`。** SQLite 用这个码表示语句所在的事务被回滚了，驱动把它返回给被失败批次连累的每个请求。自动提交的语句单独执行时永远拿不到这个码，看到它就说明同批有别的语句失败了。
    - 它表示这次数据库写入被回滚了。它不表示数据库之外什么都没发生（这一批里的 Go 函数可能已经跑过），也不表示重试就一定成功。要不要重试，调用方自己决定。
    - `Unwrap()` 返回 SQLite 报出的原因。别人的 context 结束、中断了这一批时，原因是 `SQLITE_INTERRUPT`，不是 `context.Canceled`：`errors.Is(err, context.Canceled)` 只在你自己的 context 结束时成立。
13. **单条失败的语句，最终也可能拿到 516 或 COMMIT 的错误**，而不是它自己的错误，因为它留下的东西随整批一起回滚了。结束事务的那条语句，也可能是因为同批前面一条后来被回滚的写入才失败的：比如报 UNIQUE 冲突，冲突的那行最终却不在库里。
14. **`changes()` 和 `total_changes()` 属于实际执行语句的连接。** 被别的连接代跑时，调用方连接上的这两个计数不算它，代跑的连接却算上了别人的语句。`RowsAffected()`、`LastInsertId()` 和调用方连接上的 `last_insert_rowid()` 按请求单独记，都是准的。
15. **一批的写入在 `COMMIT` 时一起可见。** 一批里靠前的语句，要等整批提交后才对提交之后开始的读可见。已经打开的读事务继续看旧快照，和单独执行一样。
16. **复制不提供批内单条语句的恢复点。** 一批是一个 SQLite 事务。复制的一个 TXID 是一次暂存，可能包含好几批或别的事务（见 [replication.zh-CN.md](../backup/replication.zh-CN.md)）。

## 六、错误怎么判断 {#6-reading-the-errors}

驱动导出 `sqlite.Error`：`Code()` 返回主错误码，`ExtendedCode()` 返回扩展码，`Unwrap()` 返回原因。每个错误码都有同名常数（`sqlite.BUSY`、`sqlite.CONSTRAINT`、`sqlite.ABORT_ROLLBACK` 等）。

```go
var e *sqlite.Error
if errors.As(err, &e) && e.ExtendedCode() == sqlite.ABORT_ROLLBACK {
	// 被同批别的语句连累，这次写入已回滚
}
```

驱动从不把这类错误转成 `driver.ErrBadConn`，因为 `database/sql` 会自己重试，又成了重跑。唯一返回 `driver.ErrBadConn` 的，是连接作废或不再使用、自己又什么都没做的请求（见第四节）。即便如此，如果这个请求是多语句 `Exec` 里靠后的语句，或者连接上还有没关的 rows 或没结束的 `database/sql` 事务，驱动也改返回自己的错误。在那里返回 `driver.ErrBadConn`，会让 `database/sql` 把前面的语句重跑一遍，或者在关掉 `sql.Conn` 时永远等那些 rows 或那个事务（见第四节）。

## 七、改这部分代码时必须守住的 {#7-what-a-change-to-this-code-must-keep}

- **不重跑执行过的语句。** 这条约束 `runBatch`、`lead` 和它退回调用方连接的分支，以及连接作废的路径。任何新的失败路径都要写明每个执行过的请求拿到什么。
- **只有这几种请求能放回队列**：失败点或切批点之后没碰过的请求、重新准备被拒且回滚成功的请求、在跑批的连接上准备失败（不是内存不足、IO 出错或磁盘满）且事务还开着的请求，以及跑批的连接已经知道不能合并的语句（没有 `SAVEPOINT`，没有 step）。它们都保留原来的序号、context、参数和 last_insert_rowid，`done` 保持打开。
- **每个请求只结束一次**，`done` 只关闭一次。`request.state` 只判定一次以下哪件事先发生：调用方因 context 结束离开、驱动开始执行这条语句，或驱动把锁交给调用方。调用方离开后，请求不再执行，参数不再读取，锁也不再交给它：轮到交锁时它就在那里结束。领头请求的路径和放回队列的路径都要保证锁最终交出去，复制的 committed 回调在交锁前调用。
- **让新一种语句合并之前**，先在 `goClassify` 里证明它不碰连接自己的东西，再加测试。拿不准就不合并，只会慢，不会错。
- **新加一种 Go 回调**（比如函数或虚表方法），要写明它在批里出错、有副作用、被调用多次时会怎样，以及它是否按第 10 条做标记。
- **每条规则都要有测试。** 测试在 `merge_test.go`、`fault_test.go`、`wallimit_test.go`、`checkpoint_test.go`、`functions_test.go`、`builtin_test.go`、`vtab_test.go`、`group_test.go`、`replhook_test.go`、`readtx_test.go` 和 `internal/csqlite` 里。测试要按错误类型检查每个请求的结局，并核对最终的行，不能只数成功的行。
- **改规则时同步更新所有写到它的地方**：这份文档的中英两版、[AGENTS.md](../../AGENTS.md) 的硬约束、[architecture.zh-CN.md](architecture.zh-CN.md) 的摘要、`functions.go` 等公开文档，以及受影响的测试。
