---
summary: 'SQLite 为什么会报 database is locked，驱动为此做了什么，事务怎么写才不会碰上它，什么情况下还会碰上，碰上了怎么办'
description: '避免 database is locked 错误：写出不会撞上 SQLITE_BUSY 的事务，并知道它仍然出现时怎么办。'
audience: app
order: 1
translatedFrom: 419c35f072f5
read_when:
  - 碰到 database is locked 或 SQLITE_BUSY
  - 想决定要不要改事务开始的方式（_txlock）
  - 要写一个先读后写的事务
  - 被问到 SQLite 能不能承受很多写者同时写
---

# Go 里 SQLite 报 database is locked：原因和解决办法 {#sqlite-database-is-locked-in-go-why-it-happens-and-how-to-stop-it}

用这个驱动，你的 Go 程序里的写者会排队等，不会报 `database is locked`。驱动打开数据库时已经为此设好了：WAL 模式，事务在 `BEGIN` 时就拿写锁。留给你做的是：只读的事务标明只读，写事务尽量短。下面讲为什么，以及还剩哪些情况。

## SQLite 为什么会报这个错 {#why-sqlite-says-it}

SQLite 同一时刻只让一个连接写数据库。别的连接想写时，如果已经有人在写，就会拿到 `SQLITE_BUSY`，错误信息就是 `database is locked`。设了 `busy_timeout` 的话，它会先睡一会儿再试，最多试这么久。别的驱动里，你程序的每个连接都这样抢锁，负载一高，一直抢不到的那个会等满整个超时然后失败，而别的连接只等了几毫秒。

还有一种情况，等多久都没用。WAL 模式下，事务读的是数据库的一个快照。如果事务先读了，然后要写，而在它读之后别的连接提交过，它的快照就过时了。SQLite 会马上拒绝这次写（`SQLITE_BUSY_SNAPSHOT`），因为照着旧数据写下去，可能会把别人的提交覆盖掉。再等也改变不了这一点。

## 驱动做了什么 {#what-the-driver-does}

同一个进程里的写者在 Go 里排队，按到达的先后，一个写完马上把写锁交给下一个。一次写只等排在它前面的写，最多等 `busy_timeout`（默认 5 秒），不会因为运气不好多等。事务外同时到达的写会一起提交（[合并提交](../how-it-works/group-commit.zh-CN.md)），所以队伍走得比一次写一次提交快。DSN 里会写文件的 `_pragma`（`user_version`、`application_id`）在连接打开时执行，也在这个队伍里等。

别的进程不在这个队伍里。进程之间只有 SQLite 的锁，锁放开时不会告诉谁。SQLite 自己的 busy handler 每次试之间睡 1、2、5 ms，最长 100 ms，旁边的进程要是一直在写，它醒来时多半又碰上那个进程拿着锁。所以别的进程拿着锁时，这个进程的下一个写者每毫秒试一次，在那个进程下一次停顿时进去。按钟表上过去的时间算，`busy_timeout` 一到，它照样报错。连接开的是别的数据库、只是 ATTACH 了这个文件的话，它也不在这个队伍里，照 SQLite 的方式等。

## 你的代码怎么写 {#what-your-code-does}

打开数据库：

```go
db, err := sqlite.Open("app.db")
```

驱动把文件设成 WAL 模式，事务用 `BEGIN IMMEDIATE` 开始，用 `sql.Open("sqlite", "app.db")` 打开也一样。名字里写了 `_pragma=journal_mode(delete)` 或 `_txlock=deferred` 的，按写的来。

**单独一句写**（用 `db.Exec` 执行 `INSERT`、`UPDATE` 或 `DELETE`），不用再做什么。

**先读后写的事务**在 `BEGIN` 时先排队拿到写锁，读和写之间别人提交不了，所以不会写到一半失败：

```go
func buy(ctx context.Context, db *sql.DB, item, qty int) error {
	tx, err := db.BeginTx(ctx, nil) // 在这里排队拿写锁
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var stock int
	if err := tx.QueryRowContext(ctx, `SELECT stock FROM items WHERE id = ?`, item).Scan(&stock); err != nil {
		return err
	}
	if stock < qty {
		return errSoldOut
	}
	if _, err := tx.ExecContext(ctx, `UPDATE items SET stock = stock - ? WHERE id = ?`, qty, item); err != nil {
		return err
	}
	return tx.Commit()
}
```

写了 `_txlock=deferred` 的话（SQLite 自己就是这样开始事务的），这个事务会被当成读者开始。到 `UPDATE` 时，只要别的连接正拿着写锁，或者在 `SELECT` 之后提交过，它就会马上失败。64 个 goroutine 同时调用时，大多数调用都会失败，哪个驱动都一样（见 [benchmarks.zh-CN.md](../performance/benchmarks.zh-CN.md#many-writers-at-once)）。所以驱动不这样开始事务。第一句就是写的事务两种方式都安全，因为它在读任何东西之前就拿到了锁。

**只读的事务**要标明只读：

```go
tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
```

它不拿写锁，也不用等任何写者。普通的 `db.Begin()` 在 `BEGIN` 时就会拿写锁，即使后面只读。它结束之前，所有写者都要等它，别的这样开始的事务也要等它。这样的读是一个接一个跑的。其中一个跑得比 `busy_timeout` 还久（比如报表或导出），等它的写者就会拿到 `database is locked`。

**写事务尽量短。** 事务从 `BEGIN` 到 `COMMIT` 一直拿着写锁，别的写者都要等它。调用别的服务、做慢的事，放在 `BEGIN` 之前或 `COMMIT` 之后。会写入又会返回行的语句（`INSERT ... RETURNING`）也一样拿着写锁，从调用开始，到它的行读完或关掉为止：拿到就读完，然后关掉。跑得很久的改表结构和回填也是这样的事务：哪些是，怎么跑，见 [migrations.zh-CN.md](migrations.zh-CN.md)。

**需要的话给等待设个截止时间。** 调用的 context 结束时，等写锁的那次等待也会结束，返回 context 的错误。等别的进程占着的锁也一样。

## 什么情况下还会碰上 {#when-it-can-still-come}

照上面做了以后，`database is locked`（`sqlite.BUSY`）只会是下面几种情况之一：

- **写入快过磁盘能提交的速度**，而且持续得比 `busy_timeout` 还久。这是真的过载了：给请求回一个「稍后再试」的错误，或者少放一些写进来。把 `busy_timeout` 调长（`_pragma=busy_timeout(10000)`），也只是对着同一块磁盘等得更久。但它仍要远大于几次检查点加起来的时间，因为磁盘慢也会拉长等锁的时间：一个写要等正在跑的检查点、排在它前面的写，以及这些写带来的检查点，而检查点会给库文件刷盘。一次慢的提交就够了：负载高的共享磁盘上，一次刷盘可能要好几秒，排在这次提交后面的写，如果这次刷盘用了和 `busy_timeout` 一样久，就会失败，哪怕只有另外一个写者。用 `sqlite.Stats()` 里的 `WAL.CheckpointTime` 除以 `WAL.Checkpoints`，就知道一次检查点要多久（见 [wal-growth.zh-CN.md](wal-growth.zh-CN.md)）。
- **别的进程也在写同一个文件**，比如定时任务、迁移或 `sqlite3` 命令行。驱动是按一个数据库文件只由一个进程使用来设计的，写者的队伍只排在这个进程里面。两个进程都用这个驱动、数据库是 WAL 模式时，一边全速写，另一边的短事务也不到一秒就能拿到锁，以前可能要等几秒，甚至等满整个 `busy_timeout`：两边被挡住时都每毫秒试一次。磁盘刷盘慢的话，两边的写仍可能要等上一两次检查点，因为检查点要给库文件刷盘：在有些 Windows 机器上，一次就接近一秒。用 `sqlite.Stats()` 里的 `WAL.CheckpointTime` 除以 `WAL.Checkpoints`，就知道一次检查点要多久。两个进程都长时间不停地写，不是这个驱动适合的用法：这时 WAL 可能一直回不到开头，越来越长（[wal-growth.zh-CN.md](wal-growth.zh-CN.md#when-it-still-grows)），等待也跟着变长。长事务是另一回事。迁移拿着写锁的时候，比如在一个事务里建索引、改一张大表，你服务里的每个写都要等它，等满自己的 `busy_timeout` 就报 `database is locked`。把迁移拆成短事务，每个几千行，或者挑服务不写的时候跑。用别的驱动的进程、`sqlite3` 命令行或其他工具，每次试之间照 SQLite 的方式睡：这个进程全速写的时候，它可能要等满自己的 `busy_timeout`，也不保证不报 `database is locked`。SQLite 的锁仍然保证数据安全。给这样的进程也设上 `busy_timeout`，命令行里是 `.timeout 5000`：不设的话，只要服务正拿着锁，命令行马上就报 `database is locked`。在一台机器上，服务每秒写 1 万行时，命令行的写不加 `.timeout` 大约三次失败一次。加了 `.timeout 5000`，从低负载到服务全速写一共试了 700 次，一次没失败，最长等了 2.4 秒。事务也要写短。
- **数据库是用 `_txlock=deferred` 打开的，又有事务先读后写。** 要从 `BEGIN` 起把整个事务重跑，不能只重跑失败的那一句。更好的办法是去掉 `_txlock=deferred`。
- **没标只读的事务跑得比 `busy_timeout` 还久**，比如用普通的 `db.Begin()` 开始的报表或导出。它从头到尾拿着写锁。用 `sql.TxOptions{ReadOnly: true}` 开始它。
- **一个 goroutine 开着事务，却用 `db` 而不是 `tx` 去写。** 这次写走的是另一个连接，等的是自己那个事务拿着的锁。事务结束之前，每条语句都用 `tx` 执行。
- **连接上附加了别的数据库**（`ATTACH`）。它的事务（标了只读的除外）一开始就拿每个附加文件的写锁，所以那些文件的写者也要等它。
- **`busy_timeout` 是 0。** 这时只要别人拿着锁，写就会马上失败。

判断是不是这个错误：

```go
var e *sqlite.Error
if errors.As(err, &e) && e.Code() == sqlite.BUSY {
	// 过载了，或者是别的进程
}
```

## 不用 WAL 的时候 {#without-wal}

用 `_pragma=journal_mode(delete)` 时，也就是 SQLite 自己的日志模式（回滚日志）下，有别的连接在读时，写者提交不了，有写者在提交时，读者也读不了。在同一个进程里，写者一写完驱动就叫醒读者，最后一个读者一读完就叫醒写者，所以两边等的都是对方干活的时间，不是等一觉睡完。如果写者还是每次都抢在前面（每个核都忙的时候会这样），已经等掉一半 `busy_timeout` 的读会排到下一个写者前面。写事务或别的进程占着文件超过 `busy_timeout` 时，读仍然会报 `database is locked`。WAL 模式（名字里没另外写的话驱动设的就是它）让一个连接写的时候，读照样能进行。日志模式会存在数据库文件里。

## 差别有多大 {#how-much-it-changes}

[benchmarks.zh-CN.md](../performance/benchmarks.zh-CN.md#many-writers-at-once) 里，每个驱动都让 64 和 256 个 goroutine 同时写 30 秒，给出最慢的一次写、多少次报了 `database is locked`，linux 和 Windows 上都有。
