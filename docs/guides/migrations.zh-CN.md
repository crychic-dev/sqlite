---
summary: '哪些改表结构和回填数据的操作是瞬间完成的，哪些会在整个执行期间占着写锁，怎么跑它们才不会出 database is locked'
description: '在线上的 SQLite 数据库里运行 ALTER TABLE、CREATE INDEX 和数据回填，不出现 database is locked，也不停应用。'
audience: app
order: 2
translatedFrom: e24173a33089
read_when:
  - 要改一个正在被服务使用的数据库的表结构（ALTER TABLE、CREATE INDEX、重建表）
  - 要回填一个列，或者删很多行
  - 被问到迁移会不会让应用停下来，或者让写入失败
  - 要用迁移工具（goose、golang-migrate）去改 SQLite 文件
  - 刚迁移完，INSERT 报 "table has N columns but M values were supplied"
---

# Go 里做 SQLite 迁移，不再报 database is locked {#sqlite-migrations-in-go-without-database-is-locked-errors}

SQLite 同一时刻只让一个连接写数据库文件，也没有行锁。一个跑一分钟的写事务，会让其他所有写者等这一分钟，等得比 `busy_timeout`（默认 5 秒）还久的写者会报 `database is locked`。SQLite 没有 `CREATE INDEX CONCURRENTLY`，`BEGIN CONCURRENT` 只在 SQLite 的一个分支里，没有进正式版本。所以慢迁移没办法藏起来。你能做的是：知道哪些迁移慢，把慢的放到没有写者会等它的地方去跑。整个过程中读照常进行，因为文件是 WAL 模式：一个读循环在一张 100 MiB 的表被重写、又在它上面建索引的同时一直在跑，没有等过其中任何一个（102,880 次读，最慢 0.55 毫秒）。

## 哪些迁移慢 {#which-migrations-are-slow}

| 迁移 | 占着写锁多久 | 怎么做 |
| --- | --- | --- |
| `CREATE TABLE`、`CREATE VIEW`、`ALTER TABLE ... RENAME TO`、`RENAME COLUMN` | 一瞬间，和表有多大无关 | 随时可以跑 |
| `ADD COLUMN` | 一瞬间，和表有多大无关，除非新列带 `CHECK`，或者是 `NOT NULL` 的生成列 | 随时可以跑。带 `CHECK` 或 `NOT NULL` 生成列的，按重建表对待 |
| `DROP INDEX`、`DROP TABLE` | 很短，会随大小增长，因为要把页还给文件：200 万行的表用 12 到 60 毫秒 | 随时可以跑，特别大的表先计个时 |
| `DROP COLUMN` | 重写整张表要多久就是多久：200 万行 0.6 秒 | [在服务开始前跑](#rebuilds-and-big-index-builds) |
| 重建表（改类型、加约束、调列顺序） | 复制整张表要多久就是多久 | [在服务开始前跑](#rebuilds-and-big-index-builds) |
| 大表上的 `CREATE INDEX` | 读表加排序建索引要多久就是多久：200 万行 0.5 到 1.2 秒 | [在服务开始前跑](#rebuilds-and-big-index-builds) |
| 很多行的 `UPDATE` 或 `DELETE` | 如果是一条语句，就是它整个跑的时间 | [拆开跑](#backfills) |

这些时间来自驱动在一台 Mac 上的一次运行，行里是一个数字加一个 40 字符的字符串。它们说明的是规律，不是你的磁盘会给的数字。表大十倍，时间大约也是十倍。

前两行是 SQLite 在[它的 ALTER TABLE 页面](https://www.sqlite.org/lang_altertable.html)里说的：`ADD COLUMN` 和改名只改存在 schema 里的 SQL 文本，所以在 1000 万行的表上和在 1 行的表上一样快。`ADD COLUMN` 仍然不接受 `PRIMARY KEY` 或 `UNIQUE` 列、没有默认值的 `NOT NULL` 列，以及不是常量的默认值。

## 回填 {#backfills}

一条 `UPDATE` 或 `DELETE` 改几百万行，就是一个事务，到结束都占着写锁。把它拆成每片约 1000 行，每片一条自己的语句，循环到有一片什么都没改为止。写锁在两片之间换手，程序里其他的写者就能插进来：

```go
// backfill 把 price_cents 填上，这一列是用 ADD COLUMN 加的，一次 1000 行。
func backfill(ctx context.Context, db *sql.DB) error {
	for {
		res, err := db.ExecContext(ctx, `UPDATE items SET price_cents = CAST(price * 100 AS INTEGER)
			WHERE id IN (SELECT id FROM items WHERE price_cents IS NULL LIMIT 1000)`)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}
```

用 `sqlite.Open("app.db")` 得到的数据库来跑，放在程序的一个 goroutine 里，或者启动时跑。每一片都是普通的 `Exec`，所以会和程序里其他的写按顺序排队，驱动也可能把它们和那些写一起提交（[合并提交](../how-it-works/group-commit.zh-CN.md)）。

要注意两点：

- **`WHERE` 要能便宜地找到剩下的行。** 这里找的是还是 `NULL` 的行。没有索引能找到它们的话，每一片都要从头扫整张表，循环会越跑越慢。这时改成按主键往前走（`WHERE id > ? ORDER BY id LIMIT 1000`，一片的最后一个 `id` 是下一片的起点）。
- **每一片是自己的一次提交。** 程序在中途停了，做完的行就是做完了，下次运行时循环接着做剩下的。写成重跑也无害的样子，这个例子就是。

## 重建表和大索引 {#rebuilds-and-big-index-builds}

`DROP COLUMN`、重建表、大表上的 `CREATE INDEX`、带 `CHECK` 的 `ADD COLUMN` 都没法拆成小片。它们每个都占着写锁直到做完，所以要在没人会等它的地方跑：

- **程序启动时，开始服务之前。** 在 `main` 里、用同一个 `*sql.DB` 跑迁移，跑完再启动服务。这时还没有别的写者，没人会等。这是最稳的地方，部署时迁移就是这么做的。
- **维护窗口里，**把写者停掉。
- **不要在服务运行时从另一个进程跑。** 在 `sqlite3` 命令行、定时任务或者你程序的第二个副本里做迁移，是另一个进程：它只有 SQLite 自己的锁，服务的写会等它，等到 `busy_timeout` 就失败（[database-is-locked.zh-CN.md](database-is-locked.zh-CN.md#when-it-can-still-come)）。滚动发布也一样：新进程迁移时旧进程还在服务，就先把旧的停掉。实在要让另一个进程跑，就让服务带着比迁移更长的 `busy_timeout` 启动（`_pragma=busy_timeout(120000)`），它的写会等着而不是失败。不过这么长时间里它们还是慢的。

先在副本上计时。`VACUUM INTO` 能在程序不停的情况下写出一份一致的数据库副本：

```sql
VACUUM INTO '/tmp/app-copy.db'
```

在副本上跑迁移，就知道真正的迁移会占多久锁。在副本上计时给出的是数量级，不是准确的时间。

goose、golang-migrate 这类工具把每个文件放在一个事务里跑。迁移本身这样是对的，但关外键这件事不行，见下一节。

### 重建一张表 {#rebuilding-a-table}

SQLite 对 `ALTER TABLE` 做不到的改动，给的办法（[12 个步骤](https://www.sqlite.org/lang_altertable.html#otheralter)）是：建新表，复制行，删旧表，把新表改名，重建索引，全在一个事务里。第一步是 `PRAGMA foreign_keys=OFF`，它在事务里不起作用。如果外键开着（`_pragma=foreign_keys(1)`），删旧表时，所有带 `ON DELETE CASCADE` 指向它的表里的行都会被删掉，而且没有任何错误。

所以要在一个专属的连接上、`BEGIN` 之前把外键关掉，`COMMIT` 之前检查，最后把这个连接扔掉：

```go
// rebuildUsers 把 users.age 从 TEXT 改成 INTEGER，照 SQLite 的
// ALTER TABLE 页面里写的做。
func rebuildUsers(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	// 返回 driver.ErrBadConn 会关掉 conn，把它从连接池里拿走。
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{
		`CREATE TABLE users_new (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER)`,
		`INSERT INTO users_new SELECT id, name, CAST(age AS INTEGER) FROM users`,
		`DROP TABLE users`,
		`ALTER TABLE users_new RENAME TO users`,
		`CREATE INDEX users_name ON users (name)`,
	} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	broken := rows.Next()
	if err := rows.Close(); err != nil {
		return err
	}
	if broken {
		return errors.New("the rebuild broke a foreign key")
	}
	return tx.Commit()
}
```

为什么要把连接扔掉：跑过会改设置的 `PRAGMA` 的连接，驱动不再拿它去合并写入（[group-commit.zh-CN.md](../how-it-works/group-commit.zh-CN.md)），而且它会带着关掉的外键回到连接池。最后关掉它，连接池就会给出一个按你的设置新建的连接。同样的代码也在驱动的[包文档](../../sqlite.go)里。

SQLite 的同一页还列了各步骤的顺序，以及之后要重建什么：旧表的索引、触发器和视图。删表之前，用 `SELECT type, sql FROM sqlite_schema WHERE tbl_name = 'users'` 把它们读出来。名字以 `_liustack_cdc_` 开头的触发器要排除在外，它们是 [cdc](../queue-and-changes/cdc.zh-CN.md) 放在被监视的表上的：别手工重建。`cdc.Watch`，或者这张表的 `Consume` 或 `Follow` 的下一次检查，会把它们建回来，并先写一条说改动可能丢了的消息，因为从删表到那时的写入都没有改动。

## 迁移之后报 "table has N columns but M values were supplied" {#table-has-n-columns-but-m-values-were-supplied-after-a-migration}

另一个连接或另一个进程改了一张表之后，不带列名的 `INSERT INTO t VALUES (...)` 可能报 `table t has 5 columns but 2 values were supplied`，可这张表现在只有 2 列。每个 SQLite 连接都一直用它上次读到的 schema，直到它再执行一条语句。准备语句时，SQLite 只在 `no such table` 这类错误之后才会重读 schema。`UNION` 里的 `SELECT *` 列数对不上了，或者往一个已经从视图改成表的对象里 `INSERT`，也是同样的情况。这是 SQLite 本身的行为，换哪个驱动都一样，而且在那个连接再执行一条别的语句之前，每次都会报这个错。

在事务之外，驱动会兜住它：准备语句这样失败时，驱动会看这个连接的 schema 是不是比文件里的旧，是的话就读新的 schema，再准备一次。驱动只对 main 库这样做，在事务里、对 `PRAGMA` 都不做：这些情况下错误照旧。写明列名在哪儿都能避开它：`INSERT INTO t (a, b) VALUES (...)`。缺了某个列名时 SQLite 会自己重读 schema，语句执行时 SQLite 也会照新表重新准备它。

## WAL 和副本 {#the-wal-and-the-replica}

作为一个事务跑的迁移，会先把它改的每一页写进 `-wal` 文件，数据库才拿到它们，所以 WAL 会随迁移重写的数据一起涨。给一张 100 MiB 的表的每一行做一次 `UPDATE`，留下了 110 MiB 的 WAL。提交之后驱动会让 WAL 从头开始，但文件的大小要等 `journal_size_limit` 把它截短才会变小（[wal-growth.zh-CN.md](wal-growth.zh-CN.md)）。磁盘上要同时留出这张表和它的副本的空间，因为重建在提交之前两份都占着。

[做了复制](../backup/replication.zh-CN.md)的数据库会把每一页改动发到存储里。重建一张 5 GiB 的表，就是上传大约 5 GiB，它的暂存目录也要留出这些空间（等待上传的文件超过 `StagingLimit` 时暂存会停下，但跨过这条线的那一个事务会整个暂存下来）。拆成小片的回填发出的页是一样多，只是时间拉得更长。
