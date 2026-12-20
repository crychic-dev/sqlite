---
summary: 'sqlite.Stats 能告诉你运行中程序的数据库过得怎么样，每个数字数的是什么，怎么读，以及它不包括什么'
description: '把驱动的数字放进状态页或监控指标，并知道 sqlite.Stats 的每个数字数的是什么、怎么读、没有包含什么。'
audience: app
order: 1
translatedFrom: e82a3ec24115
read_when:
  - 想把驱动的数字放到状态页上，或者接进监控
  - 被问到 sqlite.Stats 的某个数字数的是什么，或者为什么归零了
  - 被问到 sqlite.Stats 有没有开销，会不会等写入
  - 想看 queue 包的 Consume 能不能连上数据库，有没有卡住的名额
  - 改驱动计数的地方（stats.go，以及 writer.go、conn.go、stmt.go 里的计数）
---

# 在 Go 程序里监控 SQLite {#monitor-sqlite-in-a-go-program}

`sqlite.Stats()` 告诉你进程里的数据库过得怎么样：多久提交一次，写入之间互相等了多久，返回了哪些错误，WAL 有多长，SQLite 占了多少内存，每个队列积压了多少，`Consume` 连不连得上数据库，复制追到了哪里。它就是给状态页准备的：

```go
http.HandleFunc("GET /debug/sqlite", func(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(sqlite.Stats())
})
```

它不用传参数，管整个进程。它不跑 SQL，也从不等写入：驱动在运行时顺手计数，`Stats` 只是把数读出来。想调多频繁都行，不会拖慢任何读写。

## 里面有什么 {#what-is-in-it}

字段在 JSON 里还是 Go 的名字。时长是 `time.Duration`，在 JSON 里是纳秒数，名字以 `Time` 结尾。在 Windows 上，读这些时长用的时钟跟着系统定时器一步一步走，一步最长 15.6 ms：单次提交、等待或检查点可能差出最多一步（很短的一次常常记成 0），只有很多次加起来的时间才接近实际。大小以 `Bytes` 结尾。计数器从进程启动开始数，只增不减。下面标了「当前值」的，是此刻的值。

`Memory` 是 SQLite 的内存，整个进程只有一份：

| 字段 | 是什么 |
| --- | --- |
| `InUseBytes` | SQLite 的堆此刻占着的内存：缓存的页、语句，以及其他。释放了的块，只要堆还留着备用，也算在内。当前值。 |
| `HighWaterBytes` | 进程启动以来它占得最多的时候。 |

`Files` 里，驱动此刻打开着的每个数据库文件各有一项，按 `Path` 排序。每一项有：

| 字段 | 数的是什么 |
| --- | --- |
| `Writes.Commits` | 改了行并且提交了的事务：合并提交的每一批，以及每个单独跑的写入或事务。只改了表结构的不算。行数按 SQLite 给这个连接数的算（`total_changes()`），它既不分行在哪个数据库里，也不管有没有被 `ROLLBACK TO` 撤销：只写了临时表的事务也算，行全被 `ROLLBACK TO` 撤销了的事务也算。 |
| `Writes.Merged` | `Commits` 算进去的那些合并提交批次里，没出错的写入。 |
| `Writes.CommitTime` | 这些提交花的时间：一批或一个事务的 `COMMIT`，以及单独跑的写入的全部时间，因为提交就在里面。 |
| `Writes.LockWaits` | 写入、事务或者复制器发现文件的写锁被占着、于是去等的次数。 |
| `Writes.LockWaitTime` | 它们等了多久：等到拿到锁，或者等到某一批把它的写入接走，或者等到放弃。 |
| `Writes.Busy` | 返回 `database is locked`（`SQLITE_BUSY`）的调用。它们也算在 `Errors.Other` 里。 |
| `WAL.Checkpoints` | 驱动做的检查点，失败的也算：每 `wal_autocheckpoint` 页一次的，期间有别的进程写过、WAL 没能从头写时再补的一次，以及 WAL 超过 `_wal_limit` 时让它从头写的。 |
| `WAL.CheckpointTime` | 它们花的时间。这期间文件的写者都在等。 |
| `WAL.SizeBytes` | 最后一次写入留下的 WAL 有多长，驱动让它从头写之后是 0。当前值。 |
| `Errors.Full`、`IO`、`Corrupt`、`Constraint` | 调用返回的错误，按错误码分：磁盘满了，文件读不了或写不了，文件坏了，约束没通过。 |
| `Errors.Other`、`OtherCodes` | 其他所有错误，以及每种错误码各有多少，用 `codes.go` 里的名字：`{"BUSY": 2, "ERROR": 5}`。 |
| `Statements.Hits`、`Misses` | `Query` 和 `Exec` 的调用里，找到连接留着的语句的次数，和重新预编译的次数（[query-cache.zh-CN.md](../how-it-works/query-cache.zh-CN.md)）。 |
| `Queues` | 这个进程用某个 `*sql.DB` 在这个文件上打开的 `queue` 包的队列，只列此刻还有连接连着这个文件的 `*sql.DB` 的，先按表再按名字排序。两个 `*sql.DB` 都打开了的同一个队列只列一次，用较晚的那次计数。 |
| `Replica` | 这个文件的复制情况，和 `replica.Status` 说的一样：`Phase` 是现在在做什么（`"replicating"`，本机另一个进程上传时是 `"following"`，别的机器接手副本后是 `"stopped"`，等等），`Replicator` 是负责上传的进程的 pid（没有时为 0），`LatestTXID` 和 `LatestTime` 是副本里最新的状态和它暂存的时间，`LagTime` 是还没进副本的最早那次提交等了多久（当前值，没有时为 0），`PendingBytes` 是已暂存还没上传的字节数（当前值），`Error` 是拖住副本的原因（没有时为 `""`），`Restores` 和 `FullCopies` 以及 `LastRestore` 和 `LastFullCopy` 是 `replica.Start` 以来的恢复次数和整库次数（累计值），`Replica`、`Epoch`、`Lineage` 和 `HeadVersion` 是副本、这个进程写它用的代号、这台机器暂存目录的编号和最后确认的头对象版本（跟随的进程里都是零值），`Fork` 是别的机器接手副本后这台机器的历史在哪里离开副本（之前为 `""`）。在跟随的进程里，这些数字是负责上传的进程的，从库旁边的状态文件读出。进程没有为这个文件调 `replica.Start` 时是 `null`。 |

`Errors` 只数 SQLite 的错误。context 结束导致的错误不算，驱动自己的错误也不算，比如事务已经结束了，或者参数绑不上。

队列的数字来自它最近一轮清理，清理最多一分钟一次（[queue.zh-CN.md](../queue-and-changes/queue.zh-CN.md#stats)）。`AsOf` 是这些数字是什么时候数的，还没跑过一轮时是零值时间：一个只发布的进程，要等它在打开队列一分钟以后又发布时才第一次数，所以如果它在那之前就不再发布，就一直不会数。`Subs` 里每个订阅有一项，内容和 `q.Stats` 给的一样。想要此刻的数字，调 `q.Stats(ctx)`。

`Consumes` 里，这个进程里正在跑的每个 `queue` 包的 `Consume` 各有一项，按启动的先后排。它和 `Files` 无关：`Consume` 跑着就一直列着，数据库出错、文件一个连接都开不了的时候也一样，比如磁盘满了。每项有：

| 字段 | 说的是什么 |
| --- | --- |
| `Path`、`Table`、`Queue` | 队列所在的文件、存消息的表、队列的名字。 |
| `Sub`、`Dead` | 这个 `Consume` 处理的订阅，默认订阅是 `""`，以及它是不是在处理死信。 |
| `Workers`、`StuckWorkers` | 它有几个名额，其中几个被超过 `MaxRun`、context 被取消 30 秒后还没返回的处理函数占着。当前值。 |
| `LastError`、`LastErrorAt`、`Errors` | 它遇到的最近一次数据库错误、这个错误出现的时间，以及它启动以来有多少条数据库语句失败了，把取走了还没跑的消息还回去失败也算。第一次出错之前 `LastError` 是 `null`，在 JSON 里是错误的文字，数据库恢复正常后也还留着。每次出错 `Consume` 都会自己重试（见 [queue.zh-CN.md](../queue-and-changes/queue.zh-CN.md#errors)）。 |


## 怎么读 {#reading-it}

- 速率就是两次读到的计数器之差，除以两次之间隔了多久。
- 每个字段都是单独读的，所以同一份数据里的字段不是同一时刻的。`Stats` 运行时正好结束的一次提交，可能已经算进 `Commits`，还没算进 `Merged`。
- `CommitTime / Commits` 大约就是一次提交的成本。它变大，说明磁盘变慢了。
- `LockWaitTime / LockWaits` 是一个写入要等其他写入多久。`Busy` 不是 0，说明有调用拿到了 `database is locked`：要么锁被占着超过了 `busy_timeout`，要么 SQLite 当场就放弃了，比如 `busy_timeout` 是 0 的时候。见 [database-is-locked.zh-CN.md](../guides/database-is-locked.zh-CN.md)。
- 拿 `Merged` 和 `Commits` 比，能看出合并提交分摊了多少：每次只有一个写者时它一直是 0。
- `Misses` 和 `Hits` 涨得一样快，说明查询的 SQL 每次都不一样，比如长度不同的 `IN` 列表。
- `WAL.SizeBytes` 一直在涨，说明有读占着 WAL：见 [wal-growth.zh-CN.md](../guides/wal-growth.zh-CN.md)。
- 队列的 `OldestWaitTime` 一直在涨，说明没有哪个 `Consume` 跟得上这个订阅。
- 一个 `Consume` 的 `Errors` 在两次读数之间涨了，说明它连不上数据库，或者有些语句执行不了：它自己会一直重试，`LastError` 说了原因。`StuckWorkers` 等于 `Workers` 时，它要等到有处理函数返回才会再取消息（[queue.zh-CN.md](../queue-and-changes/queue.zh-CN.md#errors)）。
- 副本的 `LagTime` 和 `PendingBytes` 一直在涨，说明连不上存储，或者上传比数据库写入慢：是存储的问题时 `Error` 会说原因。

## 它不包括什么 {#what-it-leaves-out}

- **已经不开着的文件。** 文件的最后一个连接关闭后，它就从列表里消失，数字也一起没了，再打开时计数器从零开始。开了复制的文件，复制器还在跑就一直在列表里。`sqlite.Open` 的连接池会关掉闲置 5 分钟的连接，所以 5 分钟没人用的数据库不会出现在列表里。一个队列在它的 `*sql.DB` 连着这个文件的最后一个连接关闭时消失。
- **其他进程。** 只数这个进程的调用。
- **一部分检查点。** 开了复制的文件由它的复制器做的检查点，SQLite 给附加了数据库的连接做的检查点，以及程序自己发的 `PRAGMA wal_checkpoint`，都不算。
- **少数提交的时间。** 用 `Query` 跑的写入，是在 `Query` 或者读 rows 的过程中提交的：`COMMIT` 在 `Query` 里就提交了，`INSERT ... RETURNING` 在 rows 读完或者关闭时提交。它在 rows 关闭时算进 `Commits`，但不算时间。
- **两次写入之间的 WAL。** 进程第一次往 WAL 模式的文件里写之前，`WAL.SizeBytes` 是 0，之后只在写入结束时才变：复制器做的检查点要到下一次写入才反映出来，文件离开 WAL 模式后保留最后的长度。
- **预编译的语句。** 程序自己的 `*sql.Stmt` 不算进 `Statements`：它本来就只预编译一次。
- **只是被附加的文件。** 用 `ATTACH` 附加到某个连接上的文件，附加期间会出现在列表里，写它的操作算在那个连接自己的文件上。
- **按 SQL 文本的计数。** `Stats` 按文件计数。想找出是哪条 SQL 费时间，用 `sqlite.TrackSQL` 和 `sqlite.SQLStats`，它们按每条 SQL 文本记下调用次数、行数、时间、等待，以及 SQLite 为它干了多少活（[sql-stats.zh-CN.md](sql-stats.zh-CN.md)）。
