---
summary: '驱动向程序保证什么，两个目标冲突时按什么顺序取舍，哪些事更快也不做，以及改动按什么评判'
description: '了解驱动对你的程序承诺什么、两个目标冲突时先选哪个，以及即使更快也不做的事。'
audience: app
order: 1
translatedFrom: a7c774fe3b79
read_when:
  - 决定要不要用这个驱动在服务器上跑 SQLite
  - 提一个让驱动更快或更省内存的改动
  - 被问到驱动为什么不做别的驱动做的事（给读让路、等着凑批、让 C 在自己的栈上跑）
---

# 在生产环境跑 SQLite：这个驱动保证什么 {#running-sqlite-in-production-what-this-driver-promises}

## 它为谁 {#what-it-is-for}

SQLite 只有一个写入者，这一点不会变。变的是谁在等：同一个程序里的写入者在 Go 里按先来后到排队，一个写只等排在它前面的写，不会因为旁边的写拿到 `database is locked`。在应用和设备上，同一时刻只有一个用户在写，SQLite 到处都是。到了服务器上，很多请求同时写，很多 Go 开发者不敢把 SQLite 放上服务器，正是因为这个错误。这里并发的自动提交写还会共用一次提交，所以多个写入者一起写比一个写入者更快。程序可以从很多 goroutine 同时写，数据放在一个文件里，和一个静态 Go 二进制放在一起，全程是纯 Go。

## 取舍顺序 {#the-order}

两个目标冲突时，顺序是：

1. **稳定和安全。** 不丢写，不给错结果，不削弱提交，不新增任何拿到 `database is locked` 或 `SQLITE_BUSY` 的途径。
2. **快。**
3. **省内存。**

更快但损失任何稳定或安全的改动不做。省内存但损失速度或安全的改动也不做。保守是有意的设计，不是等着放开的第一版。

## 程序可以依赖什么 {#what-a-program-can-count-on}

- **调用返回时已经提交。** 合并提交不拿持久性换速度：合并执行的写和单独执行一样持久，按程序选的 `synchronous` 级别。
- **合并执行的写和单独执行结果一样。** 每条语句都在自己的 SAVEPOINT 里跑，有自己的 LastInsertId 和 RowsAffected。单条语句自己失败不连累别的语句。例外是 `changes()`、`total_changes()`，以及结束整个事务的失败（比如别的调用方的写正在跑时它的 context 结束了）。发生这种失败时，在它之前跑过的写拿到 `SQLITE_ABORT_ROLLBACK`（见 [group-commit.zh-CN.md](../how-it-works/group-commit.zh-CN.md#5-how-a-merged-statement-differs-from-one-run-alone)）。
- **跑过的写不会再跑。** 一次失败结束整批时，已经跑过的写拿到 `SQLITE_ABORT_ROLLBACK`。只有还没进 SQLite 的写回到队列。
- **同一个程序的写入者之间不会拿到 `database is locked`**，只要事务一开始就拿写锁（这是默认行为，除非打开时指定了 `_txlock=deferred`）。它们按到达顺序排队。实测次数见 [benchmarks.zh-CN.md](../performance/benchmarks.zh-CN.md#many-writers-at-once)。
- **并发写不会让 WAL 一直涨。** 驱动在持有写锁时做检查点，所以没有活跃读者时，不管多少 goroutine 在写，WAL 默认每 1000 页从头开始写，崩溃后数据库也打开得快（见 [architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#automatic-checkpoints)）。如果读事务挡着它从头写，且 WAL 达到 64 MiB 及以上，驱动每次最多等 100 ms 让读者结束。一个永远不结束的读仍然会让 WAL 变长，和 SQLite 一样（见 [architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#a-limit-on-the-length-of-the-wal)），很多短的读事务首尾重叠、中间没有空隙时也会。怎么让它保持小，见 [wal-growth.zh-CN.md](../guides/wal-growth.zh-CN.md)。
- **任何地方都不需要 C 编译器。** SQLite 原版的 C 一字不改，编译成入库的 Go 汇编。用 `CGO_ENABLED=0` 就能为 linux、darwin、windows 的 amd64 和 arm64 构建。
- **看驱动的数字花不了多少，按 SQL 计数关着时几乎不花。** `sqlite.Stats` 读的是驱动本来就在记的数，从不等写入（[stats.zh-CN.md](../reference/stats.zh-CN.md)）。按 SQL 文本计数的 `sqlite.TrackSQL` 关着时，每次调用多一次原子读，每读一行多查一次字段，不分配内存。开着时它不改变任何结果，也不拿任何读或写会等的锁（[sql-stats.zh-CN.md](../reference/sql-stats.zh-CN.md)）。

## 它保证不了什么 {#what-it-cannot-promise}

- 先读后写的 deferred 事务，如果中间有别的写提交了，仍然会拿到 `database is locked`。这是 SQLite 为保证读一致定下的规则，哪个驱动都去不掉。所以驱动默认用 `BEGIN IMMEDIATE` 开始事务，只有在打开时指定 `_txlock=deferred` 才用 deferred。
- 主数据库在 WAL 模式时，一次写了多个附加数据库（`ATTACH`）的提交，在每个文件内部是要么全有要么全无，跨文件则不是。断电以后，可能一个文件有这次提交，另一个没有。这是 SQLite 对 WAL 定下的规则。需要跨文件全有或全无的程序，用 `_pragma=journal_mode(delete)` 打开其中每一个数据库。
- 在你自己开的事务里，失败的写入可能留下它做了一半的东西，之后 `Commit` 会把这一半一起提交。SQLite 只在预料到语句可能写了之后才失败时，才会在事务里撤掉失败的语句，而有些写入不在它预料之内：往 STRICT 表一次插入多行，碰到类型不对的值失败时，前面的行留着。往 FTS5 表插入一行，如果这个连接没有这张表的分词器，或者分词器出错，这一行已经写进了内容表，报错之后再 `Commit`，FTS5 的索引就坏了。SQLite 本来就是这样，换哪个驱动都一样。事务里出了错，就调 `Rollback`。驱动自己合并的写入没有这个问题（[group-commit.zh-CN.md](../how-it-works/group-commit.zh-CN.md#4-who-gets-what-when-each-step-fails)）。
- 另一个进程写同一个文件，不在驱动的队列里。两边在 SQLite 的锁上相遇，和任何驱动一样。
- 磁盘跟不上就是跟不上。写会等更久，等过 `busy_timeout` 的写会失败：那是过载，不是运气差。
- 很多 PRAGMA 在 SQLite 读到时就生效了，不等语句执行（[SQLite 文档](https://sqlite.org/pragma.html)）。所以写错的 PRAGMA 即使报错，也可能已经改了连接。比如：给它传了参数（PRAGMA 没有参数可绑），后面跟着语法错误，或者在一次查询里后面还跟着别的语句（查询只收一条语句）。改了设置的 `PRAGMA temp_store` 还会清掉这个连接的临时表。交给 `Prepare` 的 PRAGMA，在 `Prepare` 返回时就已经生效。SQLite 本来就是这样，换哪个驱动都一样。

## 刻意不做的事 {#what-it-will-not-do}

每一条都试过或掂量过，有意不做：

- **在读和写之间分配 CPU 核。** 谁下一个跑由 Go 调度器决定。帮写的让出或配额，会以驱动看不到的方式伤到读（一次实验让读慢了 180 倍）。驱动改为去掉自己的开销（锁上的睡眠、多余的系统调用、假的 `SQLITE_BUSY`），并且读写数字一起报（见 [busy-cores.zh-CN.md](../performance/busy-cores.zh-CN.md)）。
- **为凑满一批而等待。** 提交本身就是等待：fsync 期间到达的写会进下一批。
- **把检查点挪到写锁外面。** 那样慢刷盘时写入者能继续写，但程序自己的 `PRAGMA wal_checkpoint` 可能因此返回 busy，而且快磁盘上反而变慢。
- **改 SQLite 的 C，或手改生成的汇编。** 编译选项都写明理由。SQLite 需要的外部东西由一个小 libc 或 Go 宿主提供。
- **碰 Go 的内部实现，或让 C 在自己的栈上跑。** 两者都会随 Go 版本坏掉，而且在单独的 C 栈上出错会结束整个进程，不只是一次调用。
- **只凭一个构建判断提速。** 代码落在内存哪里，既能把真实的提速藏起来，也能凭空造出一个。在 AMD EPYC 7B13 上，编译引擎用的 profile 在发布的那个构建里让 `Scan` 快了 1.7%，换成 16 种代码布局一起看是 10.5%。一个提速只有在这些布局上都成立才收（[measuring.md](../internals/measuring.md)）。
- **自己切换机器，或者跨机器保持不停机。** 复制只管一份永远不坏的备份。机器丢了，由人在另一台机器上启动程序，程序从备份恢复。自己切换机器的设计，要像共识协议那样在每种时序下都证明是对的，一旦出错就会弄坏备份。不能丢一条写、也不能等人来处理的程序，需要的是分布式数据库（[replication.zh-CN.md](../backup/replication.zh-CN.md#what-it-is-for-and-what-it-is-not)）。
- **带着已知 bug 上新功能。** bug 发现就修，再罕见也修，除非每种修法都损失稳定。

## 怎么评判一个改动 {#how-a-change-is-judged}

- 列出调用方可能新拿到 `database is locked` 或 `SQLITE_BUSY` 的每一个地方。每一个都算这个改动的代价。
- 在不止一台机器上把读和写一起量。一边的提速由另一边买单，不算提速。
- 新行为先写失败的测试。bug 先找根因，不用兜底值盖住它。
- 每部分必须守住的规则在 [group-commit.zh-CN.md](../how-it-works/group-commit.zh-CN.md)、[query-cache.zh-CN.md](../how-it-works/query-cache.zh-CN.md) 和 [busy-cores.zh-CN.md](../performance/busy-cores.zh-CN.md)。
