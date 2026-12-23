---
summary: '怎样用 replica 包把数据库复制到 S3 协议存储，怎样在新机器上或回到更早的时间把它取回来，怎样从另一台机器接手，机器没了或者不照规则用时会怎样、存储花多少钱，复制给程序带来的变化，以及它的边界'
description: '把数据库的实时副本放进兼容 S3 的存储，在新机器上或回到更早的时间点恢复，并知道存储宕机时会怎样。'
audience: app
order: 1
translatedFrom: 57020620429c
read_when:
  - 给数据库配复制，或者恢复数据库
  - 被问到复制器保证什么，或者存储断开时会怎样
  - 被问到机器没了数据会怎样，或者复制在 R2 或 S3 上花多少钱
  - Start 或一次写报了 ErrOtherWriter、ErrNeedsRestore、ErrTakenOver、ErrHeadMissing、ErrBroken、ErrStopped、ErrOutcomeUnknown 或 ErrNotCommitted
  - 一次写必须先进存储，程序才能回复（SyncCommit）
  - 看坏发布之前的数据，把库退回到更早的状态，换掉本地的库，或者把复制中的数据库搬到另一台机器
  - 改 replica 面向用户的行为
---

# 用 Go 程序把 SQLite 备份到 S3 或 Cloudflare R2，并恢复 {#back-up-sqlite-to-s3-or-cloudflare-r2-from-a-go-program-and-restore-it}

`replica` 包把数据库复制一份到 S3 协议存储（AWS S3、Cloudflare R2、MinIO 等），比线上文件晚一秒左右。机器丢了，丢的是几秒的写入，不是整个库。它跑在你的程序里，不用另外部署进程。

## 它管什么，不管什么 {#what-it-is-for-and-what-it-is-not}

它管的是一份永远不坏的备份。它承诺：

- 恢复出来的是数据库真实有过的某个状态，只来自一条历史，绝不是两条历史拼起来的。
- 开了 `SyncCommit()`，一次写没报错地返回，它就已经在存储里的这条历史中了。
- 机器丢了，只丢大约最后一秒的写，`SyncCommit()` 下没报错返回的写一条不丢。

它不管自动切换机器，也不管跨机器不停机。机器丢了，由人在另一台机器上启动程序，程序从备份恢复。复制器永远不拿备份的正确去换不停机或不用人管。如果程序要在丢一台机器时也一条写都不丢，而且不要人插手，它需要的是分布式数据库，不是备份。

照本页的规则用，驱动守住上面的承诺。不照规则用，后果由你自己处理，驱动只守两件事：备份不坏，出了什么事大声告诉你。每种情况会怎样、一步一步怎么处理，见[不照规则用时](#when-the-rules-are-not-followed)。

## 开始 {#start}

照常打开数据库，然后在任何东西写它之前调用 `replica.Start`：

```go
db, err := sqlite.Open("app.db")
if err != nil {
	return err
}
defer db.Close()
if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
	return err
}
```

推荐用 `sqlite.Open`。用 `database/sql` 打开的数据库一样能用：

```go
db, err := sql.Open("sqlite", "app.db")
if err != nil {
	return err
}
defer db.Close()
if err := sqlite.OptimizePool(db); err != nil { // 可选：连接池设成 sqlite.Open 那样
	return err
}
if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
	return err
}
```

就这些：比不复制只多一行。库名只出现在打开它的那一行里，`db.Close()` 结束复制。打开数据库后马上调用 `Start`，放在迁移和 `queue.New` 之前：如果本进程的语句在它之前经这个驱动写过这个库文件，`Start` 会报错，这样顺序写错在程序第一次运行时就会暴露。算进去的是进程第一次打开这个文件以来、没在复制时的每一次写入，经任何一个 `*sql.DB`，包括已经关掉的，也包括 `db.Close` 结束复制之后、某个还在用的连接又写的：之后同一进程里再 `Start` 就会报错。DSN 里的 `PRAGMA` 设置，比如 `_pragma=user_version(3)`，不算写入。别的数据库的连接用 `ATTACH` 挂上这个文件、写完又 DETACH 的写入，检查不到。这个检查是为了在开发时抓住写错的顺序，不是用来保护数据的：一个进程只记得它见过被写的最近 1024 个文件，而在不记录文件创建时间的文件系统上（Linux 上有一些），改了名的文件，或者删掉后在原路径重建的文件，可能被当成另一个。`Start` 照样会核对它在库里看到的内容（[新机器](#a-new-machine)）。

每次 `Start` 都会核对存储守不守副本需要的条件写入（见[存储](#stores)），读一次副本的头对象（`<path>/head`，唯一一个说明副本里有什么的对象），再写它，从此这个进程就是它唯一的写者。存储连不上（指负责上传的进程，见[几个进程](#several-processes-on-one-machine)）、最后写这份副本的是别的机器（`replica.ErrOtherWriter`，见[新机器](#a-new-machine)）、在写这份副本的机器上库是空的而副本里有数据（`replica.ErrNeedsRestore`，见[新机器](#a-new-machine)）、库不在 WAL 模式（比如用 `_pragma=journal_mode(delete)` 打开的，`sqlite.Open` 和 `sql.Open` 默认用 WAL）、内存库或只读打开的库，`Start` 都会报错。连接器被别的包包过一层（调用追踪类的包会这样做）的 `*sql.DB`，`Start` 也会报错，和 `sqlite.OptimizePool` 一样。`Start` 的每个错误都是 `*replica.StartError`，它的 `Fenced` 说这台机器有没有改过副本的头对象：`replica.HeadNotWritten` 是没有发出过还可能落地的头对象写，读到的头对象也不是它自己写的，`replica.HeadWritten` 是有一次落地了，这次 `Start` 写的，或者以前一次启动写的、这次读到了（之前写这份副本的机器在它下一次写时停下），`replica.HeadMaybeWritten` 是有一次可能落地了，或者之后还可能落地，比如以前一次启动发出、没等到回应的写。`errors.Is` 和 `errors.As` 照样能找到里面的错误，比如 `replica.ErrOtherWriter`。因为最后写副本的是别的机器、或者因为库是空的而副本里有数据而被拒的 `Start`，不发出头对象的写，盘上什么都不挪。

`Start` 返回之前什么都不要写。本进程在调用它之前写，它会报错。它把副本恢复进新库的过程中有写入，它也会报错，不会把任何东西拷到这次写入上面。它把恢复好的副本拷进新库时持有写锁，每 GB 大约一秒：别的进程这时的写入要等它，等得比自己的 busy timeout 还久就会报 `database is locked`。

`Store.URL` 的格式是 `s3://bucket/path`，每个数据库一个路径。查询参数支持 `endpoint`（默认 `https://s3.<region>.amazonaws.com`）和 `region`（默认取 `AWS_REGION`，没设就用 `us-east-1`）。R2 用 `region=auto`：

```
s3://my-bucket/app.db?endpoint=https://<account>.r2.cloudflarestorage.com&region=auto
```

明文 `http://` 地址在 `localhost`、`127.0.0.1` 和 `::1` 上直接能用，比如你笔记本上的 MinIO。别的主机，比如另一个容器里的 `http://minio:9000`，要设 `Store.AllowHTTP`。`Store.URL` 为空会报错，而不是关掉复制：不想复制就别调用 `replica.Start`。

凭证默认从 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和 `AWS_SESSION_TOKEN` 读取，也可以设 `Store.Credentials`：固定密钥用 `replica.StaticCredentials`，或者自己实现 `CredentialsProvider`（比如把 AWS SDK 的实例角色凭证包一层）。复制器的任何错误、状态和事件里都不会出现密钥或会话令牌。

`Start` 可能要改的选项：

| 选项 | 默认 | 作用 |
| --- | --- | --- |
| `replica.SyncInterval(d)` | 1s | 多久把已提交的变更复制进暂存目录并上传一次。越长上传越少，机器没了丢的写入也越多 |
| `replica.Retention(d)` | 24h | 恢复至少能回到多久以前。每隔 `Retention` 或者每天一次（取更频繁的那个）上传一份数据库快照，比「`Retention` 以前或更早做的最新一份快照」还旧的东西，跟着那之后的下一版头对象离开副本。最新的快照永远留着 |
| `replica.StagingLimit(n)` | 1 GiB | 已暂存但没上传的变更超过这个大小时停下暂存（比如存储断开时）。其中最后一份整库不算在内 |
| `replica.OnEvent(f)` | 无 | 在发生的当下接收复制自己做的事（一次恢复、一份整库、一次停下）和后台工作的错误（见[健康](#health)） |
| `replica.RestoreIfEmpty()` | 关 | 库是空的而副本里有数据时，把副本恢复进库，并从最后写副本的机器手里接过来：只给没有持久盘的机器用（见[下文](#a-machine-with-no-disk-that-lasts)） |

## 花多少钱 {#what-it-costs}

存储按请求和存储量收钱。账单的大头是请求，请求跟着库写得多勤走，和库多大无关。

### 最多花多少 {#the-most-it-costs}

一个每天每秒都在写的库，单独用一个 R2 账户（或者一个 S3 桶），每月为请求付这么多：

| | 每月的请求 | R2 | S3 |
| --- | --- | --- | --- |
| 默认：每秒一份拷贝 | 约 270 万次写和 260 万次读 | 约 9 美元 | 约 14.50 美元 |
| `SyncCommit()`：每次提交都等存储 | 约 650 万次写和 650 万次读 | 约 27 美元 | 约 38 美元 |

`SyncCommit()` 这一行说的是提交从不停的情形，从一台云服务器到 R2 实测：每秒约 2.5 次上传，64 个 goroutine 提交和一个提交时一样多。一次上传进行中做的提交共用下一次上传，所以写的人多了上传不会变多，离存储越远的服务器上传得越少，花得也越少。

存储另算。R2 免费 10 GB，S3 每 GB 每月约 0.023 美元，1 GB 的库在桶里约占 2 到 3 GB。

### 什么会让它更贵 {#what-makes-it-cost-more}

上表是小写入通常最多的花费，不是硬上限。下面这些会更贵：

- 两次上传之间 WAL 长了超过约 16 MB：每 16 MB 单独算一次上传。
- 一次改动超过 64 MiB：分块上传，要四个或更多请求。
- 合并用不上还在盘上的文件时，比如重启之后：每次上传要再下载一遍，每次上传多一次读。按默认设置，每月一共最多约 520 万次读，在 R2 上仍然免费，在 S3 上多约 1 美元。开了 `SyncCommit()`、来回 0.1 秒时约 2600 万次读，R2 多约 4.30 美元，S3 多约 5.20 美元。
- 同一个账户里还有别的库，或者 R2 的别的用途：R2 的免费请求按账户算，不按桶算。
- 每次 `Start`：多几个请求，用来核对存储、读副本。

### 你的库花多少 {#what-your-database-costs}

多数库不是每秒都在写。账单跟着有提交的秒数走：

    每月的写 = 约 有提交的秒数 + 2 x 有提交的分钟数 + 6,000
    每月的读 = 约 有提交的秒数

有提交的每一秒是一次上传，加上传完之后读一次头对象。有提交的每一分钟多一个合并出的文件和一次写头对象，每小时的合并、1 GB 库的快照和列副本的文件每月再加约 6,000 次。合并读的是还在盘上的文件，平常什么都不下载。

R2 每月前 100 万次写免费，之后每一百万次写 4.50 美元，不满一百万也按一百万算。读前 1000 万次免费，之后每一百万次 0.36 美元，同样不满按一百万算（[R2 价格](https://developers.cloudflare.com/r2/pricing/)）。S3 每一百万次写 5 美元，每一百万次读 0.40 美元，没有免费额度。

| 库怎么写 | 每月的写 | R2 | S3 |
| --- | --- | --- | --- |
| 整月每秒都写 | 约 270 万 | 约 9 美元 | 约 14.50 美元 |
| 工作日每天 8 小时、每秒都写 | 约 66 万 | 0 美元 | 约 3.60 美元 |
| 整月每分钟里有 5 秒在写 | 约 31 万 | 0 美元 | 约 1.60 美元 |

开了 `SyncCommit()` 时，把有提交的秒数换成上传的次数来算：每次提交单独一次上传，只是一次上传进行中做的提交共用下一次。一分钟只写几次的库，花的钱和默认差不多。

### 怎么选 {#choosing}

| | 机器没了会带走的写 | 一次提交等什么 | 每秒都写时的花费 |
| --- | --- | --- | --- |
| 默认 | 约最后一秒 | 本地盘 | R2 约 9 美元，S3 约 14.50 美元 |
| `SyncInterval(10 * time.Second)` | 约最后 10 秒 | 本地盘 | R2 0 美元，S3 约 1.90 美元 |
| `SyncCommit()` | 返回了的提交一条都不带走 | 本地盘，然后通常是一个接一个的两到四个存储请求，约 0.4 秒，100 次里 99 次不到 1.2 秒 | R2 约 27 美元，S3 约 38 美元 |

`SyncCommit()` 等多久和花多少，是从一台云服务器到 R2 用 `TestSyncCommitWait` 实测的（[bench/README.md](../../bench/README.md)），见[等到写入进了存储](#waiting-until-a-write-is-in-the-store)。

每一行恢复的方式都一样，`db.Close` 在每一行下都会把最后的写传上去。这些数按每次上传发出的请求数算，价格是 2026 年 12 月的。

## 新机器 {#a-new-machine}

一份副本只有一台机器在写：最后一次写头对象的暂存目录（`app.db-replica/`）所在的那台。另一台机器拿同一个 URL 启动，会被 `replica.ErrOtherWriter` 拒绝，什么都不写，这样拷了生产配置的笔记本永远不会写坏备份。要把副本交给一台新机器，或者原来的机器没了要接着用：

1. 旧机器上的程序还在跑就先停掉。它的 `db.Close` 会把最后的写入传完。
2. 在新机器上，程序停着、库的路径上没有库时，带 `replica.TakeOver()` 跑 `replica.Restore`。从一条单独的命令里跑，不要放在程序启动的代码里：

   ```go
   p, err := replica.Restore(ctx, "app.db", store, replica.TakeOver())
   ```

   给它的 `Store.URL` 要和程序用的一字不差：写法不同的 URL（查询参数的顺序不同，末尾多一个斜杠），下一次 `Start` 会当成另一份副本，报 `ErrOtherWriter`。

3. 启动程序。`Start` 从 `Restore` 放好的库接着走：不再恢复，也不上传它的整库。

不带 `TakeOver()` 时，`Restore` 报 `ErrOtherWriter`，什么都不写，它的 `*replica.OtherWriterError` 写明最后写副本的是哪台机器、副本停在哪里。带上它，`Restore` 先在存储里接手：从此由这台机器写副本，旧机器要是还在跑，下一次写时就会停下（见[被接手](#taken-over)）。`TakeOver()` 不绑定头对象的某一版：旧机器在那之前写的都在副本里，之后写的只在它自己的盘上。所以先把它停掉。接着 `Restore` 恢复最新状态，或者 `replica.At`、`replica.AtTXID` 选的状态，做恢复会做的每一项核对（见[下文](#restoring-to-a-file)），再放到位。带 `TakeOver()` 的 `Restore` 的每个错误都是 `*replica.StartError`，它的 `Fenced` 说有没有改过头对象。接手之后的错误都说 `replica.HeadWritten`，比如下载时存储断了：旧机器下一次写时停下，不带 `TakeOver()` 再跑一次 `Restore`，就从那里接着走。

库的路径上已经有库、`-wal` 或 `-journal`，或者有进程在复制这个库，`Restore` 都会拒绝：停掉程序，把库和它的 `-wal`、`-shm` 移到旁边（不要删），再跑一次。它从不覆盖文件。存储里没有副本时，它报 `replica.ErrNoReplica`，头对象没了而副本的对象还在时，报 `replica.ErrHeadMissing`。这块盘以前为被换掉的库暂存的文件挪进 `app.db-replica/aside/<时间>-restore/`，从不上传。

副本里有数据而库是空的，库不会自己恢复，`Start` 什么都不写。在新盘上，比如新机器上 `sqlite.Open` 建出的库，`Start` 报 `replica.ErrOtherWriter`，和任何不是最后写副本的机器一样。在写这份副本的机器上，库丢了而暂存目录 `app.db-replica/` 还在时，它报 `replica.ErrNeedsRestore`。跑 `Restore`（最后写副本的是别的机器时带上 `TakeOver()`），或者带 `replica.RestoreIfEmpty()` 启动（见[下文](#a-machine-with-no-disk-that-lasts)）：这时 `Start` 在返回之前把最新状态恢复进库，做恢复会做的每一项核对。`replica.OnEvent` 会收到一个带 TXID 的 `EventRestored`，`Status` 的 `Restores` 也会加一。

「空」指这是一个新库，连同 WAL 里的内容一起看：`sqlite_schema` 里什么都没有（没有表、索引、视图或触发器），除第一页外没有别的页，而且它的 schema 从没改过（schema cookie 是 0，`PRAGMA schema_version` 读的就是它）。表全删光的库不算空：那是它自己的一个状态，`Start` 绝不会用副本盖掉它。`user_version` 和 `application_id` 不算，所以 DSN 可以设它们，每个连接打开时都设也行：恢复出的库用副本里的值。用副本替换它不会丢任何东西。不过 `Start` 开始之后，库里只要有一次提交，哪怕只改了 `user_version`（比如连接池这期间新开的连接，DSN 里设了它），或者别的程序做了一次让 WAL 从头开始的检查点，`Start` 就在往库里拷任何东西之前失败：先开好连接、调 `Start`，程序再写。SQLite 会让恢复出的库带上新库的 schema 版本和修改计数，所以它的第一页和副本的不同：`Start` 把这一页作为副本的下一个状态上传，而不是整个库。

第一次启动、URL 下还没有副本时，`Start` 建一份：一份整库快照，加上头对象。URL 的路径写错了会指向一个空路径，`Start` 分不清这和第一次启动，会在那里开一份新副本。写过另一份副本的机器会用 `EventNewReplica` 说出来，里面写明旧 URL、旧副本，以及它停在哪个 TXID 或者更晚。桶、endpoint 或凭证写错都会报错。

迁移在每台机器上都放在 `Start` 返回之后跑：先跑的迁移会在新库里建表，库就不再是空的，`Start` 不会把副本恢复进去。它报 `ErrOtherWriter`，或者在写副本的那块盘上，把迁移过的库作为最新状态上传。另一个进程跑的迁移也一样，比如服务启动前先跑的一条命令：它也要同样打开数据库并先调用 `replica.Start`，再迁移、再关掉，或者等服务的 `Start` 返回之后再跑。

如果副本的页大小和新库不同（比如 8192 字节对默认的 4096），`Start` 报错，什么也不拷。WAL 模式的库改不了页大小，而用另一种页大小重建副本（`VACUUM`）可能给没有 `INTEGER PRIMARY KEY` 的表重新编行号，那就不是副本里的状态了。错误里写明怎么办：停掉所有打开这个库的进程，确认库还是空的（没等 `Start` 返回的进程可能已经写进去了），把库和它的 `-wal`、`-shm` 移到旁边留着，再用副本的页大小打开库，即 `_pragma=page_size(8192)`，重新启动。每台机器都用同样方式打开数据库的程序不会碰到这种情况。

### 没有持久盘的机器 {#a-machine-with-no-disk-that-lasts}

有的平台每次都用一块空盘启动实例，而且同一时刻只跑一个实例（没挂卷的 Fly Machines、Cloud Run 一类，发布时先停旧的再起新的）。在这种平台上，每次启动都是一台新机器。`replica.RestoreIfEmpty()` 在库是空的而副本里有数据时把副本恢复进来，并从最后写副本的机器手里接过来：

```go
err := replica.Start(ctx, db, store, replica.RestoreIfEmpty())
```

有数据的库不会这样被接手：它照样得到 `ErrOtherWriter`，和不带这个选项一样。已经是副本最新状态的库不会再恢复一次。这块盘以前暂存的文件挪到旁边，从不上传。只在平台保证同一时刻只跑一个实例时用它。如果发布时先起新实例、后停旧实例，新实例会马上接手，旧实例停写，它最后一轮的写（大约一秒）不在副本里。带着这套配置、库又是空的笔记本，会把生产换下（见[下面的表](#when-the-rules-are-not-followed)）。

## 库和副本走岔了时 {#when-the-database-and-the-replica-went-apart}

在写这份副本的机器上，`Start` 只在能证明库是从副本末尾接着往下走的时候，才从末尾接着传：暂存文件从末尾一路接下来，每个都整个读过、核过，WAL 从最后一个接着往下，或者库就是副本末尾的那个状态。证明不了，就以库为准：`Start` 把库作为一份整库接在副本末尾之后，`OnEvent` 收到一个 `EventFullCopy`，它的 `Err` 写明原因。这会发生在：程序停着时有人改了库（用 `sqlite3` 命令行或别的工具，它的检查点让 WAL 从头开始了，命令行关库时就会这样），库被替换，或者放回了一份旧拷贝，`synchronous=NORMAL` 下断电剪掉了副本里已经有的提交，或者 WAL 同步失败剪掉了它们、复制器还没发现进程就结束了，以及暂存目录丢了或坏了。什么都不丢：副本原来停在的那个状态，在 `Retention` 留着它的期间都能按 TXID 恢复，更早的状态照[存储里有什么](#what-the-store-holds)说的那样留着。

`Start` 不上传、副本里又没有同样字节的暂存文件（在末尾之后、又不在通往这个库的路上的，另一条分支的，坏了的，别的副本的），从不删除。`Start` 把它们挪进一个单独的目录 `app.db-replica/aside/<时间>-start/`，`OnEvent` 收到一个 `EventMovedAside`，写明目录和每个文件的原因。`Start` 新建副本时，同样把之前暂存的所有文件挪进 `app.db-replica/aside/<时间>-new/`。之后没有东西再读它们：想看就看一眼，然后删掉这个目录。末尾之前的暂存文件，如果因为存储没有回应它对应的对象，`Start` 没法拿它和副本比对，它就原样留着，下一次 `Start` 再比。

要留副本的状态、不要库的（`synchronous=NORMAL` 下断电后，副本里可能有库丢掉的提交）：从事件里取整库之前的那个 TXID，把它当作分叉点，照[退回分叉点](#going-back-to-the-fork-point)做。

最后写副本的不是这台机器时不一样：不管库里有什么，`Start` 都报 `ErrOtherWriter`，什么都不写，比如从旧盘镜像起了机器。然后：

- **要本地的库**，停掉程序，把库和它的 `-wal`、`-shm` 移到旁边，带 `TakeOver()` 跑 `Restore`，再把这三个文件放回去，盖过恢复出的库，然后启动程序。`Start` 证明不了库从副本接着走：它把库作为一份整库上传（`EventFullCopy`），成为最新状态，副本原来停在的那个状态仍能按 TXID 恢复。三个文件要一起放回，或者先把恢复出的库的 `-wal`、`-shm` 移到旁边：SQLite 会把较新的 `-wal` 应用到较旧的库上，结果是坏的。
- **要副本的**，照[从备份重来](#starting-over-from-the-replica)做。

改数据通过程序本身，就不会碰到这种情况。在有人做出选择之前，库不会被复制。让程序带着这个错误退出，服务管理器会显示那一行，不要在没有备份的情况下接着跑。那一行写着最后写副本的是哪台机器、副本停在哪里，以及该跑什么。

## 对你的程序有什么变化 {#what-changes-for-your-program}

- **写入从不等 S3**，除非用 `SyncCommit()` 启动（见[下文](#waiting-until-a-write-is-in-the-store)）。提交先复制进数据库旁边的暂存目录（`app.db-replica/`），再在后台上传。存储慢了或断了，写入既不变慢也不会失败。
- **数据库保持 WAL 模式，检查点由复制器来做。** 复制运行期间，`PRAGMA wal_checkpoint`、设置 `wal_autocheckpoint`、WAL 以外的 `journal_mode` 和 `locking_mode=EXCLUSIVE` 都会报错，`Start` 之前就打开的连接和之前准备好的语句也一样。WAL 每增长 4000 帧（4 KiB 页约 16 MB），复制器做一次检查点。WAL 超过 `_wal_limit`（默认 64 MiB）后，检查点最多等读者 100 ms，好让 WAL 从头开始，和驱动对没开复制的数据库做的一样（[architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#a-limit-on-the-length-of-the-wal)）。读事务还在用的帧会留着，所以一个永远不结束的读会让 WAL 变长。复制器自己从这一次读 WAL 到下一次读之间一直开着一个读事务，这样帧在暂存之前不会离开 WAL。WAL 超过 `_wal_limit`、要等读者时，等所有帧都写回库文件，它把这个读事务换成一个只读库文件的读事务，暂存停下期间也不开，所以它不会挡着 WAL 从头开始。做整库拷贝时复制器会像别的读者一样把整个库读一遍，这期间的写入会让 WAL 变长。
- **别的程序做检查点也丢不了变化。** 别的进程（比如 sqlite3 命令行或别的程序）的写入会和别的一起暂存、上传。因为复制器开着那个读事务，它们做的检查点只能把复制器已经暂存的帧写回库文件，WAL 也只有在里面的内容全都暂存过时才能从头开始。所以在那边跑 `PRAGMA wal_checkpoint(TRUNCATE)` 或 `(RESTART)` 通常会报 busy。只有复制器刚把整个 WAL 写回库文件、之后还没有新的写入时它才会成功，这时什么都不会丢：WAL 里的每个变化都已经暂存过了。如果复制器还是发现 WAL 的变化有它没看到的，它会暂存一份整库，并报告出来（`EventFullCopy`）。数据不会丢，但整个文件得重新上传一次。即便这样，也不要让别的程序对复制中的库做检查点：在一种很少见的先后顺序下，别的进程的检查点可能让复制器暂存一个从没存在过的状态。
- **WAL 或数据库同步失败要传一份整库。** 在 linux 和 darwin 上，两种失败都会停掉 WAL（[architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#when-a-sync-of-the-wal-or-the-database-fails)）。`synchronous=NORMAL` 下 WAL 同步失败时，驱动把上次同步成功之后的提交从 WAL 里截掉，和断电一样：`synchronous=NORMAL` 允许丢掉最后几次提交，`FULL` 不会，因为每次提交返回前都已经同步过。库现在的样子仍然算数：WAL 恢复后，复制器把它作为一份整库暂存在已经暂存的文件后面，写入和复制照常继续。截掉了提交时，`OnEvent` 收到 `EventFullCopy`，带一个 `*replica.CutError`，`Status.Err` 也给出它，直到下一次上传。它的 `Staged` 说截掉的提交里有没有已经暂存的：有的话副本里有它们，在 `Retention` 保留期内可以按 TXID（`From` 到 `To`）恢复。它的 `Unstaged` 说有没有截掉还没暂存的提交，这些哪个副本里都没有。哪一项驱动分不出截掉了什么，哪一项就是 `replica.MaybeLost`。`Replica` 和 `Generation` 说这些 TXID 是哪个副本、哪一套编号的：暂存文件坏了、驱动把它和之后的 TXID 重新分给新暂存的内容时（见下一条），`Generation` 加一。它只在进程的一次运行里数：进程启动时是 0，所以两次运行各自的报告可能 `Generation` 相同，同样的 TXID 却是不同的状态。windows 上驱动保留 SQLite 自己的做法，不会停掉 WAL。
- **暂存文件在本机磁盘上坏了要传一份整库。** 每个暂存文件读出来上传时，都要和写它时算的校验和对一遍。对不上的从不上传：库现在的样子作为整库拷贝顶替它传上去，`OnEvent` 收到带原因的 `EventFullCopy`（`Status.FullCopies` 也会计数）。坏了的文件和它之后暂存的文件挪进 `app.db-replica/aside/`（`EventMovedAside`），从不删除，它们的 TXID 重新分给之后暂存的内容。如果 WAL 同步失败截掉过这些文件里暂存的提交，整库的原因里会带着编号写明它们：库丢了它们，只有挪到旁边的文件里还有。数据不会丢，但会改动文件字节的磁盘已经在坏了：换掉它。
- **别的机器接手了副本**（见[被接手](#taken-over)），或者副本的头对象没了，写入就永久停下：这个进程里对这个库的每次写都报 `replica.ErrStopped`，读照常。只有新进程才能再写。
- **同一时刻只有一个进程上传同一个数据库文件**（见[几个进程](#several-processes-on-one-machine)），一个进程里每个文件也只能 `Start` 一次：同一进程里的第二次会失败。
- **复制中的文件不能被 ATTACH。** 无论是从别的数据库的连接还是这个文件自己的连接，对它执行 `ATTACH` 都会失败，负责上传的进程和跟着它的进程里都是，因为通过 `ATTACH` 写入会绕过复制器。只要它的暂存目录（`app.db-replica/`）在，任何进程对它执行 `ATTACH` 都会失败，从不调 `Start` 的进程也一样：它的 WAL 要留给下一次 `Start`，只有把它作为主库打开的连接才会在 WAL 超过 `_wal_limit` 时让 WAL 从头开始。请把它作为主库打开。反过来，有连接 ATTACH 着这个文件时，`Start` 会失败。
- **复制中的文件只有一个名字。** 数据库文件有多个名字（硬链接）时，`Start` 会失败：SQLite 按名字各开一个 WAL，用两个名字打开的进程会各自复制这个文件。
- **磁盘：**暂存目录放着没上传的变更和最后一个暂存文件。上传以后，最近一两分钟的暂存文件和最近一小时合并出的文件（最多 120 个、`StagingLimit` 字节）还留在磁盘上，合并直接读它们，不用下载。要为 `StagingLimit`、最大的事务、一份整库和副本上的后台工作留出空间：一份快照是多一份整库，一次合并要在它合并的文件旁边写出合并后的文件，手上没有的还要先下载，所以一个每分钟改写大部分页面的库，在每小时那次合并时可能要好几份整库的空间。等待上传的数据超过 `StagingLimit` 后暂存才停下，所以最后那次暂存（比如一个大事务）可能会超出上限，而且最后一份整库不算在上限里。新机器上的恢复在进行时还要多一份整库的空间，外加它下载的文件。
- **CPU：**复制每次提交，会在写入方这边多花一点。数字见[基准测试](../performance/benchmarks.zh-CN.md#replication)。

## 副本落后多少 {#how-far-behind-the-copy-is}

存储正常、没有积压时，副本通常比最后一次提交晚 `SyncInterval` 加一轮上传。一轮把上一轮之后暂存的每个文件传到它自己的键上，每传一个就读一次头对象：读到的头对象还是这台机器写的那一版，这个文件才算进了副本。头对象本身大约每分钟随合并写一次，把这之间传上去的收进去。

`replica.Status(db).Latest` 是副本里最新的状态，一个 `Point`。`Point` 有 `TXID` 和 `Time`。TXID 给副本里的文件编号：每复制进暂存目录一次就占一个 TXID，装着上一次复制之后的全部提交。恢复点落在文件边界上，不是逐次提交。`replica.AtTXID(p.TXID)` 至少在 30 分钟内能精确恢复一个 `Point` 的状态。过了这段时间，副本只留每分钟的末尾，再往后只留每小时的末尾，对落在中间的状态调用 `AtTXID` 会报错，错误里给出它之前最近的、能恢复的那个（见[存储里有什么](#what-the-store-holds)）。之后的每个状态照样都含有它的提交。

## 等到写入进了存储 {#waiting-until-a-write-is-in-the-store}

要让每次写都先进存储再回复请求，用 `replica.SyncCommit()` 启动复制：

```go
err := replica.Start(ctx, db, replica.Store{URL: url}, replica.SyncCommit())
```

这样每次提交的调用（`Exec`、`tx.Commit`、会写的 `Query`）返回之前，都先等它的提交进了副本。一次调用返回什么：

- **nil**：这次调用提交的，和它开始等之前任何提交，都已经在副本里。这台机器丢了，恢复出来的库里有它。
- **事务之外跑过的写自己的错误**，比如约束冲突，原样返回。它也等过同样的一轮，对它之前提交了的那些，承诺一样成立。
- **满足 `errors.Is(err, replica.ErrNotCommitted)` 的错误**：这次调用什么都没提交。它在跑之前就被拒了，或者在能提交之前就失败了：SQL 编译不过，等写锁时 context 结束了或者 busy timeout 到了，或者事务里的一条语句失败了。它自己的错误在下面，`errors.Is` 和 `errors.As` 照样找得到。可以重试。最老的那个在等的调用等满 10 秒，或者暂存停在 `StagingLimit` 时，写会这样被拒（`replica.ErrBackupUnavailable`），复制停下或结束之后也一样（`replica.ErrStopped`）。
- **驱动给的其余错误都满足 `errors.Is(err, replica.ErrOutcomeUnknown)`**，是一个 `*replica.OutcomeUnknownError`：这次调用可能整个或者部分提交了，也可能还不在存储里。可能是等的时候它的 context 结束了，别的机器接手了副本，复制结束了，或者 SQLite 自己说不清一次提交成没成（提交时的 IO 错误）。没有哪个错误同时满足这两个。
- **`database/sql` 自己的错误**，原样返回：调用拿到连接池里的连接之前 context 就结束了，或者事务的 context 在 `Commit` 之前结束了，得到 `sql.ErrTxDone`。这次调用没到驱动，什么都没跑。

结果不知道的调用，不要盲目重试：可能写两次。重试一个跑两次也无妨的写，比如 `INSERT ... ON CONFLICT DO NOTHING`：重试返回 nil 时，第一次如果提交了，也已经在存储里。或者对这个错误调用 `Wait`，它在这次调用提交的内容进了存储时返回 true，这台机器被接手或者复制结束时返回 false。不要用读去查：读可能看到还没进存储的提交。错误里留着 SQLite 的错误，`errors.Is` 和 `errors.As` 照样找得到。驱动能证明这次调用有一部分在本机盘上提交了时，`Committed` 为 true，只是一部分，不是全部。为 false 什么都说明不了。等待结束之前已经有一次暂存盖住了这次调用时，`TXID` 是它可能提交进的最后一个状态：`Status(db).Latest.TXID` 到了它，这次调用就在副本里了。没有暂存盖住这次调用时，`TXID` 是 0：用 `Wait`。被接手以后，`Fork` 是分叉点，`Lo` 和 `Hi` 框住这次调用的提交的 TXID：大于 `Lo`，不超过 `Hi`。分叉点不是下界时，分叉点在 `Hi` 或之后，这次调用就在副本里，在 `Lo` 或之前就不在。别的情况，恢复分叉点那个状态去查（见[被接手](#taken-over)）。

它带来的变化：

- 一次提交先等本地盘，然后通常是一个接一个的两到四个存储请求：从一台云服务器到 R2 实测，一半的提交等不到 0.42 秒，100 次里 99 次不到 1.2 秒，最长 1.5 秒。它在写锁交还之后才等：别的写这期间照常提交，一次上传进行中做的提交共用下一次上传。两次上传之间 WAL 长了超过约 16 MB、上传落在后面、一次改动超过 64 MiB 时，等得更久。一次超过 64 MiB 的改动上传要超过 10 秒时，上传期间别的写会报 `replica.ErrBackupUnavailable`，和存储断了时一样。
- 每个在等的调用占着连接池里的一个连接，直到它返回。
- 带行的写（`INSERT ... RETURNING`）在等之前先把所有行读进内存。
- 读从不等，可能看到还在等的调用提交的内容。读（不写任何东西的查询）的错误原样返回。
- 它要求 `synchronous=FULL`，也就是驱动的默认：低于它 `Start` 会失败，之后被设得低于它的连接上的写也会失败。
- 它要求这台机器上只有一个进程复制这个库：别的进程在复制这个库时，带它的 `Start` 报 `replica.ErrNotReplicator`，这个进程在复制时，别的进程的 `Start` 也一样报错（见[几个进程](#several-processes-on-one-machine)）。
- `db.Close` 结束复制以后，这个进程里还开着的这个文件的连接拒绝写。
- 每次提交单独一次上传，只是一次上传进行中做的提交共用下一次（见[花多少钱](#what-it-costs)）。

## 健康 {#health}

`replica.Status` 返回一个 `replica.State`，说明数据库的复制到了哪里：现在在做什么（`Phase`），本机负责上传的进程（`Replicator`），副本里最新的状态（`Latest`），这个进程写的副本、代号和头对象版本，已暂存、还没进副本的最早那份变更等了多久（还没暂存的提交，也就是最近一个 `SyncInterval` 里的，不算），等着上传的字节数，是什么让副本落后，被接手后这台机器的历史在哪里离开副本（`Fork`），以及 `Start` 以来的恢复次数和整库次数。健康检查这样写：

```go
s, err := replica.Status(db)
if err != nil || s.Err != nil || s.Lag > time.Minute {
	w.WriteHeader(http.StatusServiceUnavailable)
}
```

没有东西拖住副本时 `s.Err` 是 nil。否则它是最近一次上传的错误，暂存停下时是匹配 `replica.ErrStagingFull` 的错误，复制永久停下时是一个 `*replica.StoppedError`（这时 `Phase` 是 `replica.PhaseStopped`，错误同时匹配停下的原因：`replica.ErrTakenOver`、`replica.ErrHeadMissing`），或者最近一次往暂存目录复制失败的错误（比如目录写不进去），直到有一次成功。`sqlite.Stats()` 在 `Replica` 里给出同样的数字，适合整页的状态页（[stats.zh-CN.md](../reference/stats.zh-CN.md)）。

这个包什么都不打印，也不写日志。复制自己做的事，在你给了 `replica.OnEvent` 时，发生的当下交给它：一次恢复（`EventRestored`），一份整库和原因（`EventFullCopy`），上传失败（`EventUploadFailed`，第一次失败一条，之后每分钟最多一条）和上传恢复（`EventUploadsResumed`），暂存停下（`EventStagingFull`），别的机器接手了副本（`EventTakenOver`），复制因别的原因停下（`EventStopped`），写过另一份副本的机器在空路径上开了新副本（`EventNewReplica`），从本机另一个进程接手（`EventTookOver`），这种接手失败（`EventTakeoverFailed`，第一次失败一条，之后每分钟最多一条），以及挪到旁边的暂存文件，写明目录和每个文件的原因（`EventMovedAside`）。`OnEvent` 在它自己的 goroutine 里运行，一次一个事件，调用时不持有复制的任何锁，所以它可以调 `Status`。它没返回时，每种事件只留最新的一条等它，但 `EventRestored`、`EventFullCopy`、`EventNewReplica` 和 `EventMovedAside` 每条都留着，因为每条说的都是只发生一次的事，`db.Close` 等它收完这些才返回。`Event` 能作为一组属性交给 `log/slog`，想要日志的程序写一行就够：

```go
replica.Start(ctx, db, store, replica.OnEvent(func(e replica.Event) {
	slog.Info("replica", "event", e)
}))
```

这个函数在复制器的 goroutine 里运行，或者在 `Start` 和 `db.Close` 里：它应当很快返回，不能调 `db.Close`，也不能等某次写入。`Start`、写入和 `db.Close` 返回的错误把细节放在字段里，用 `errors.As` 取：`*replica.OtherWriterError`、`*replica.TakenOverError`、`*replica.HeadMissingError`、`*replica.StoppedError`、`*replica.OtherReplicaError`、`*replica.OutcomeUnknownError` 和 `*replica.CloseError`。

## 关停 {#shutting-down}

`db.Close()` 结束复制：它把剩下的暂存起来、做检查点、上传，上传最多给 10 秒。先停止接请求，让最后的写入都进来：

```go
srv.Shutdown(ctx) // 先停止接请求
db.Close()        // 复制跟着结束，上传剩下的
```

来不及上传的留在暂存目录，`db.Close` 的错误会写明还剩多少字节，下次 `Start` 先传它们。如果暂存曾因 `StagingLimit` 停下，`db.Close` 先上传已暂存的文件，再把之后提交的内容作为整库暂存，并在这同样的 10 秒内上传。如果存储仍然连不上，错误匹配 `replica.ErrStagingFull`，下次 `Start` 再暂存并上传这份整库。`db.Close` 时还在用的连接照常能用，但它们之后提交的内容不在复制之内。`db.Close` 运行时其中有连接拿着写事务的，下一个调用 `Start` 的进程会上传一份整库，里面有这些提交。否则 SQLite 把这些提交挪进库文件以后（最后一个连接关闭时就会这样做），下次 `Start` 也上传一份整库。在 `db.Close` 之前用完每一个连接。开了 `SyncCommit()` 时，`db.Close` 运行之后这些连接拒绝写，`db.Close` 运行时提交的调用，只有它最后一次上传收下了这次提交才得到 nil，否则得到 `ErrOutcomeUnknown`。

关掉同一个文件的另一个 `*sql.DB` 不会结束复制：只有交给 `Start` 的那个会。

## 机器没了的时候 {#when-the-machine-is-lost}

坏单块盘，有 VPS 底下的 RAID 或多副本云盘兜着。副本防的是更少见的情况：整台机器连同它的盘一起没了。新机器接手副本（见[新机器](#a-new-machine)），恢复出直到大约最后一秒的每一次提交。最后那一秒里如果有提交，就是还没来得及上传的那些。

用 `TestLostOnKill` 实测（[bench/README.md](../../bench/README.md)）：一个进程用默认设置复制到 Cloudflare R2，同时多个 goroutine 插入行，然后发 SIGKILL 让上传立刻停住，和机器突然没了一样。之后在同一台机器上恢复副本，和进程已确认的每条写入对比。环境：Google Cloud 里的一台服务器（us-west1，4 核）连 R2，每次杀之前写 10 秒再多等 1 秒以内的随机时间，每档杀 10 次。窗口大约是 `SyncInterval` 加两次对存储的请求：

| 每秒写入 | 杀的次数 | 已确认但不在副本里的写 | 副本里最新一条写在杀之前多久 | 恢复 |
| --: | --: | --: | --: | --: |
| 100 | 10 | 32 到 111 | 0.33 到 1.13 秒，平均 0.80，10 次都在 1.2 以内 | 1.2 到 1.5 秒 |
| 1,000 | 10 | 331 到 1,055 | 0.34 到 1.07 秒，平均 0.69，10 次都在 1.1 以内 | 1.2 到 1.6 秒 |

一秒窗口成立的前提是上传跟得上写入：每秒 1,000 行小数据时，WAL 每秒只长约 0.1 MB。64 个 goroutine 全速写时是 30 到 40 MB/s。到存储的带宽小于 WAL 增长的速度时，等着上传的数据越积越多，机器一丢，这些全丢。

作为对比，托管 Postgres 的默认配置：

- **Amazon RDS 单可用区**每 5 分钟上传一次事务日志，所以实例没了通常最多丢 5 分钟的写入。恢复要手动触发，耗时约 10 分钟到几小时（[AWS](https://aws.amazon.com/blogs/database/amazon-rds-under-the-hood-single-az-instance-recovery)）。
- **Supabase** 每天备份一次，除非另付钱开时间点恢复，那时最坏丢 2 分钟（[Supabase](https://supabase.com/docs/guides/platform/backups)）。
- **同步备机**（RDS 多可用区）需要多一台实例且提交更慢，复制退回异步或者等待被中途打断时仍然会丢提交（[MySQL](https://dev.mysql.com/doc/refman/8.4/en/replication-semisync.html)、[PostgreSQL](https://postgresql.org/message-id/FDE157D7-3F35-450D-B927-7EC2F82DB1D6%40amazon.com)）。

某次写入连这种情况也不能丢时，用 `replica.SyncCommit()` 启动复制（见[上文](#waiting-until-a-write-is-in-the-store)）：没报错地返回的写已经在存储里了。

## 存储断开时 {#while-the-store-is-down}

写入照常进行，变更在暂存目录里累积。遇到临时错误（无响应、5xx、429）的请求会在一两秒内最多重试两次，存储偶尔断连接或短暂回 503 不会让任务失败。写头对象的请求不这样重试：复制器读一次头对象，看它写进去没有，下一版放到之后的一轮再写。只有新建副本的那次写会原样再发，存储最多收下一次。之后整项任务会拉长间隔重试，每次失败后等得更久，最长间隔一分钟。第一次失败时 `OnEvent` 收到 `EventUploadFailed`，之后每分钟最多一条，上传恢复时收到 `EventUploadsResumed`。

开了 `SyncCommit()` 时，提交了的调用这期间都在等，各自等到自己的 context 结束。最老的那个等满 10 秒后，新的写在跑之前就被拒，错误满足 `replica.ErrNotCommitted` 和 `replica.ErrBackupUnavailable`。存储收下这些提交以后，写照常进行。

机器的时钟和存储差得太远时，存储也会拒绝每个请求：上传照样失败，`Status.Err` 写明原因。让机器的时钟由 NTP 校准。

已暂存的变更超过 `StagingLimit`（最后一份整库不算）后，暂存停下，`OnEvent` 收到 `EventStagingFull`，`Status.Err` 匹配 `replica.ErrStagingFull`。检查点照做，所以 WAL 不会因为存储断开而变长。等存储恢复、暂存文件传完，复制器会上传一份整库，然后从它接着暂存。暂存停下期间写入的变更没有各自独立的恢复点。如果存储断开期间机器也丢了，没传上去的变更就跟着丢了：存储连不上时，任何设计都保不住它们。

`Start` 要读写头对象，所以离不开存储。本机另一个进程从负责上传的进程手里接手时也一样（见[几个进程](#several-processes-on-one-machine)）：存储回应之前它会一直重试，这期间的写入留在 WAL 里等着。

## 看之前某个时候的数据 {#looking-at-an-earlier-state}

数据库只向前走：任何更早的状态都不会再成为副本的状态。想看坏发布之前数据是什么样，或者要回一部分数据，就把那个状态拷成一个单独的文件：

```go
p, err := replica.RestoreFile(ctx, "before.db", store, replica.At(t))
```

`replica.At(t)` 选在 `t` 或更早最后暂存的那个状态，`replica.AtTXID(p.TXID)` 选一个 `Point` 的状态（比如 `Status(db).Latest`），前提是副本还留着它（见[存储里有什么](#what-the-store-holds)）。用任何 SQLite 工具读这份拷贝，把要的数据经程序作为新的写入写回数据库。对这份拷贝调用 `Start` 会报 `ErrOtherWriter`。

要让库回到更早的一个状态（回退），在写副本的那台机器上：停掉程序，把库和它的 `-wal`、`-shm` 移到旁边，跑 `replica.Restore(ctx, "app.db", store, replica.AtTXID(n))`，再启动程序。`Start` 把恢复出的状态作为副本的最新状态上传，接在副本已有的每个状态之后，这些状态仍能按 TXID 恢复。

## 换机器 {#moving-to-another-machine}

先停掉旧机器上的程序：它的 `db.Close` 会把最后的写入传完。然后在没有这个库的新机器上带 `TakeOver()` 跑 `Restore`，再启动程序，和[新机器](#a-new-machine)一样。

如果新机器接手时旧程序还在跑，旧的会在它下一次上传时停写（见[被接手](#taken-over)）。它最后的写留在它自己的盘上：照[补回](#bringing-writes-back)找回来。

## 被接手 {#taken-over}

别的机器接手了副本时，这台机器在它下一次上传时得知：复制以 `replica.ErrTakenOver` 停下，`OnEvent` 收到 `EventTakenOver`，从此这个进程里对这个库的每次写都报 `replica.ErrStopped`。读照常。开了 `SyncCommit()` 时，在等的调用得到 `ErrOutcomeUnknown`，`Fork` 里是分叉点，之后的写也满足 `ErrNotCommitted`。`*replica.TakenOverError` 写明现在是哪台机器在写副本，以及分叉点：副本里有这台机器到那个 TXID 为止的状态，它之后写的只在它自己的盘上。`Status` 也给出分叉点（`Fork`）。

分叉点可能只是一个下界（`ForkPoint.LowerBound`）。运行中的机器在这两种时候拿到下界：别的机器还没启动完，它就得知被接手了，或者别的机器收进了一个它传上去、自己还没算数的文件。带内存克隆出来、用同一个代号写的机器也是这样，被接手之后停下的机器也是，它的盘上记的是它最后一次写头时已经传上去的最后一个 TXID（头对象大约每分钟写一次）。副本里可能有它之后的一些写。这样的下界比副本留着的最老的快照还早时（`ForkPoint.BeforeOldest`），分叉点可能在那份快照之前，也可能在它之后，分不出来：错误里两个都给。

分叉点也可能是不知道（`ForkPoint.Unknown`，TXID 是 0）。机器的盘上看不出它的库曾经有过副本的任何一个状态时就是这样：一台机器接手了副本（新机器，或者以前写过这个副本的机器），在恢复拷进库之前，或者整库副本传上去之前，又被别的机器接手。副本里没有这台机器接手之后写的任何东西。它的库里有数据时，拿它和副本的最新状态比，找出它写了什么。

分叉点说的是副本的历史在哪里和这台机器分开，不说它的库现在在哪。`synchronous=NORMAL` 下断电、WAL 同步失败、或者换上了另一个库之后，库可能在分叉点之前，这时它和副本比出来的差异里会有反向的改动。每个分叉点的文字里都写了这一句。

停写的只有负责上传的那个进程。这台机器上跟着它的其他进程（见[几个进程](#several-processes-on-one-machine)）和别的程序，比如 `sqlite3` 命令行、没调 `Start` 的定时任务，还能写这个库，它们从这时起写的东西也只在这块盘上：把它们也停掉，和其他写一起补回。

先停掉这台机器上的程序。然后三选一：[补回](#bringing-writes-back)它的写，[从备份重来](#starting-over-from-the-replica)，或者要留这台机器的库、丢掉另一台写的东西：停掉另一台，用 `Restore` 和 `TakeOver()` [留下本地的库](#when-the-database-and-the-replica-went-apart)。这样另一台写的东西不在最新状态里，只在副本的历史里，按 TXID 恢复得出来。

### 补回 {#bringing-writes-back}

找出被接手的机器在分叉点之后写的东西，再写回去：

1. 停掉那台机器上的程序。
2. 在那台机器上跑 `RemoveLocal`（见[下文](#replacing-the-local-database)）。库里有副本没有的写时，它连同暂存目录一起被挪进 `app.db.removed-<时间>`，不删，也不上传，结果里带着分叉点（`Removal.Fork`）。它直接删掉了库，说明这台机器没有副本之外的东西，到此为止。
3. 把副本恢复到分叉点，再恢复一份最新状态：

   ```go
   if _, err := replica.RestoreFile(ctx, "base.db", store, replica.AtTXID(fork.TXID)); err != nil {
   	return err
   }
   if _, err := replica.RestoreFile(ctx, "latest.db", store); err != nil {
   	return err
   }
   ```

   分叉点在 `RemoveLocal` 的结果里，也在那台机器的 `ErrTakenOver`、它再启动时得到的 `ErrOtherWriter` 和它的 `Status` 里，哪个在手就用哪个。分叉点是下界时，它之后的一段可能已经在副本里：第 5 步会认出来。
4. `sqldiff base.db app.db.removed-…/app.db` 列出那台机器在分叉点之后改了什么。
5. 一条一条对着 `latest.db` 看。已经在里面的不写（可能是克隆替它传上去的，或者程序已经重试过），新写者之后又改过的那一行由人决定。剩下的，通过现在在跑的程序当作新的写写回去。

分叉点比最老的快照还早时（`ForkPoint.BeforeOldest`），它已经恢复不出来：用那份快照的 TXID（`ForkPoint.Oldest`）当 `base.db`。这时第 4 步列出的还混着新写者在分叉点之后的改动，方向是反的（新写者把余额从 100 改成 200，差异里会出现改回 100）。不能照着差异原样写回：只写回能从别处（程序的日志、时间列）确认是这台机器做的改动。

### 从备份重来 {#starting-over-from-the-replica}

不要这台机器本地的库，换成副本最新的状态，并让这台机器做写者：

1. 停掉这台机器上的程序。确认没有别的机器在写这份副本，有就先停掉。
2. 跑 `RemoveLocal`。库里有副本没有的写时，它把库挪开而不是删掉。
3. 带 `TakeOver()` 跑 `Restore`，再启动程序：之后由它写副本。用了 `RestoreIfEmpty()` 时，`Start` 自己恢复、自己接手。

### 退回分叉点 {#going-back-to-the-fork-point}

让副本最新的状态回到某台机器被接手的那一刻，之后别的机器写的东西不要（它们还在副本的历史里，按 TXID 恢复得出来）：

1. 停掉所有机器上的程序。
2. 在要做写者的那台机器上跑 `RemoveLocal`。
3. `Restore(ctx, "app.db", store, replica.AtTXID(fork.TXID), replica.TakeOver())`。
4. 启动程序。它把恢复出的状态作为副本的最新状态上传，接在副本已有的每个状态之后。

分叉点是一份副本刚建好、还没写过就被接手时的空库（TXID 1）时，没有要退回的数据，而空库从不接在副本之后：`Start` 报 `ErrNeedsRestore`。给副本换一个新路径，旧路径用存储的工具删掉。

## 确认备份能恢复 {#checking-that-the-backup-restores}

从没恢复过的备份，不知道算不算备份。`replica.Verify` 把副本的最新状态恢复到一个临时文件，做恢复会做的每一项核对，然后删掉它。接着它核对副本点名的其余每个文件都在存储里：

```go
p, err := replica.Verify(ctx, store)
```

它只读副本，所以可以在任何地方、任何时候、程序照常运行时跑。它要在 `os.TempDir()` 里有一份整库的空间，外加它下载的文件。时不时跑一次，放在单独的任务里。

## 恢复成文件 {#restoring-to-a-file}

`replica.RestoreFile(ctx, "copy.db", store)` 从副本重建出一个新文件：最新的状态，或者 `replica.At`、`replica.AtTXID` 选的状态。它读头对象和头对象点名的文件清单，不列举桶里的对象，下载最新的合适快照以及它之后的每个文件，并逐个核对：文件的 SHA-256，应用之前库的状态，应用之后库的状态。接着它对结果跑 `PRAGMA integrity_check`，全部通过后才把文件放到位。它从不覆盖文件，在已有的 WAL 或日志旁边也不写，文件旁边也不留任何东西。它从不接手副本，带 `TakeOver()` 会被拒绝：要把库放回去，用 `Restore`。

头对象不再点名一个文件 10 分钟后，副本的后台工作会删掉它。恢复发现计划里的某个文件没了，或者新的头对象不再点名它读过的某个文件，就从新的头对象重新规划，最多再来三次，然后报错。恢复最新状态时，它接着去恢复更新的那个状态，只有连着四次都这样才失败，这要一次很长的恢复，副本这期间又在写。按 TXID 或按时间恢复时，如果它要的状态在恢复过程中被合并掉了，它就报错，错误里给出之前最近的、能恢复的 TXID。

副本的日志接不上它的头对象，再读一次头对象还是同一个时，`Start`、`Restore`、`RestoreFile` 和 `Verify` 报 `replica.ErrBroken`：驱动以外的东西写了或删了副本的对象。它们在写之前就停下，只有一种例外：`Start`，或者带 `TakeOver()` 的 `Restore`，刚写完头对象才发现日志接不上，这时它的 `Fenced` 说 `replica.HeadWritten`。`Start`、`Restore`、`Verify`，以及恢复最新状态或按时间恢复的 `RestoreFile`，都会读头对象之后的日志，再跑还是报错。`RestoreFile` 带 `AtTXID`、TXID 不超过头对象的末端时不读它：用它把那个状态拷出来，放到库的位置上，再从它在新路径上开一份新副本。

如果有索引用到你程序里的排序规则或函数（`x COLLATE fold`，或者建在调用这种函数的表达式上的索引），`PRAGMA integrity_check` 就需要它们，就像 SQLite 读这个索引时也需要一样。用你程序里的分词器（`sqlite.WithTokenizer`）建的搜索表也一样，需要那个分词器。用了自己的词的 `chinese1` 表，要先用同一批词调一次 `chinese.Words`。`Start` 从交给它的数据库那里拿。`Restore`、`RestoreFile`、`Verify` 和 `RemoveLocal` 要用 `replica.DriverOptions` 把它们交过去，也就是你传给 `sqlite.Open` 的那些选项（`sqlite.Register` 注册的不用传也算）。不给的话，核对会失败，错误里会提到 `DriverOptions`：

```go
p, err := replica.RestoreFile(ctx, "copy.db", store, replica.DriverOptions(sqlite.WithCollation("fold", fold)))
```

## 换掉本地的库 {#replacing-the-local-database}

`replica.RemoveLocal` 安全地拿走本地的库：副本有它的全部时删掉，否则挪开。先停掉所有开着这个库的进程：

```go
rm, err := replica.RemoveLocal(ctx, "app.db", store)
```

它从头到尾锁着这个库，这期间没有进程能读写它。它带着恢复时的全部检查把副本的最新状态恢复出来，和本地的库逐页比对。它从不上传任何东西。它把每个暂存文件整个读一遍。只有完全一样，并且每个暂存文件都核得上、是这个副本的、不在副本末尾之后、内容和副本里这个 TXID 的对象一样时（按 SHA-256 比，和 `Start` 一样），才删掉库和它的 `-wal`、`-shm`，以及 `-replica` 里驱动自己写的文件。`-replica` 里别的东西，比如 `aside/` 或者你放进去的文件，挪进库旁边一个新目录 `app.db.removed-<时间>`，`MovedTo` 和 `Why` 会说明。否则（库和副本走岔了，库里有从没上传过的写，有暂存文件坏了、是别的副本的，或者和副本里这个 TXID 的对象不一样，启动新副本时在 `app.db-replica/new/` 留下了第一个文件，副本恢复不出来，或者存储连不上），就把它们挪进库旁边一个新目录 `app.db.removed-<时间>`，并在返回的 `replica.Removal` 里说明：`MovedTo`，原因（`Why`），副本停在哪里（`End`），在这里暂存了、副本里没有的 TXID（`UnsentFrom` 到 `UnsentTo`），以及这台机器写过副本、又被别的机器接手时的分叉点（`Fork`）。什么都不会丢。

删或挪任何东西之前，它先把这个目录名写进 `app.db.removing`，并把 WAL 里的提交全部写进库文件。从这时起直到它结束，用这个驱动的进程都打不开这个库：`sqlite.Open` 会报错，让你再跑一次 `RemoveLocal`。在这之前一瞬间（`RemoveLocal` 核对副本期间）打开了文件的连接会等锁，拿到锁时就报错：`RemoveLocal` 还在跑时说明文件在，文件删掉或挪走之后，这个路径也不再是它打开的那个文件，哪怕之后原路径上又建了新库。它写的东西一样都提交不了。所以检查和删除之间没有东西能写进库，删或挪到一半停下时（比如进程被杀），也不会有程序在原路径上建出一个新库。下一次 `RemoveLocal` 接着往同一个目录挪。有进程开着这个库或在复制它时，或者有暂存文件、或者启动新副本时放第一个文件的目录 `app.db-replica/new/` 读不了时，它会报错，什么都不动。它跟 SQLite 一样顺着符号链接走，路径里链接过去的文件夹后面跟着 `..` 也一样，所以它处理的就是 SQLite 按这个名字打开的那些文件，返回的文件夹也在它们旁边。

暂存目录跟着库一起走了，所以这台机器下次 `Start` 时认不出这份副本：它报 `ErrOtherWriter`。要在这台机器上重新开始，带 `TakeOver()` 跑 `Restore`，或者带 `RestoreIfEmpty()` 启动，照[从备份重来](#starting-over-from-the-replica)说的做。

## 同一台机器上的几个进程 {#several-processes-on-one-machine}

每个打开这个库的进程都在打开后马上调 `Start`：服务，以及它旁边的命令，比如服务启动前跑的迁移、定时任务。同一时刻只有一个进程上传，就是持有暂存目录那把锁（`app.db-replica/lock`）的进程。这个进程结束时内核会放开锁，被杀掉也一样。

- **拿到锁的进程**照本页说的做：核对副本，带 `RestoreIfEmpty()` 时把副本恢复进新库，上传。它把自己的情况写进 `app.db-replica/state`，给别的进程看。启动期间它还持有 `app.db-replica/start`，就绪后持有 `app.db-replica/ready` 直到放锁，所以别的进程不会把之前某个进程留下的状态文件当成它的，正在启动的进程失败或被杀时也不会。
- **没拿到锁的进程**不向存储发任何请求，也不读凭证，`Start` 里、写入时、`db.Close` 时都是。`Start` 核对持锁进程复制到的是同一个桶和路径（不是就报 `replica.ErrOtherReplica`，写明那个进程和两个 URL），等那个进程就绪（新机器上带 `RestoreIfEmpty()` 时，就是等它把副本恢复完），然后返回。之后这个进程的连接不做检查点，会做检查点的 PRAGMA 也被拒绝，所以它的写入留在 WAL 里，由持锁进程连同自己的一起上传。锁空出来后一秒之内，它在后台拿到锁，从此由它上传，从暂存目录接着走，不传整库。它的接手就是这台机器的一次 `Start`：读头对象，再写一次。这期间别的机器写过副本，它什么都不传，`Status.Err` 和 `OnEvent`（`EventTakeoverFailed`）会说明原因。存储连不上时它过一会再试。`Start` 在这种进程里也会核对不用发请求就能核对的设置，比如另一台主机上的 `http://` 端点没设 `AllowHTTP`，这类设置马上报错，而不是等到接手时。
- **这种进程里的 `Status`** 只读状态文件：给出持锁进程的数字，`Phase` 是 `replica.PhaseFollowing`，`Replicator` 是它的 pid。带 `SyncCommit()` 的 `Start` 不跟随：它立即报 `replica.ErrNotReplicator`。有进程带 `SyncCommit()` 复制时，任何进程的 `Start` 也这样报错。
- **本驱动的连接不会对别的进程正在复制的文件做检查点**，在哪个进程里都一样：驱动自己的检查点、`PRAGMA wal_checkpoint`（会返回 busy）、经 ATTACH 的数据库做的检查点，以及库的最后一个连接关闭时 SQLite 做的检查点，都不会：只要有进程持锁（复制器自己的进程也算），这个连接就把 WAL 原样留下，由复制器之后暂存。所以从不调 `Start` 的进程在别的进程持锁时同样不做检查点地写，之前就打开的连接也一样。暂存目录在的时候，它也不做检查点，直到 WAL 超过 `_wal_limit`，所以停服务和启动服务之间跑的迁移不用调 `Start`：下一次 `Start` 从 WAL 里暂存它的写入。WAL 一超过 `_wal_limit` 就从头开始，下一次 `Start` 会上传一份整库（见[上文](#when-the-database-and-the-replica-went-apart)）：大的迁移在它的 DSN 里把 `_wal_limit` 调大，或者在迁移里调 `Start`。暂存目录在的时候，`_wal_limit=0` 按 64 MiB 算，因为没有别的东西会让 WAL 从头开始。
- **服务在跑时启动的定时任务或迁移**跟着服务走。如果服务先停（比如发布），任务接手上传，直到它的 `db.Close`，然后新服务再接手。新机器上先跑 `Restore`，再启动它们（见[新机器](#a-new-machine)）。改用 `RestoreIfEmpty()`、任务里也调了 `Start` 时，不用管启动顺序：谁先启动谁恢复副本，别的进程等它。

sqlite3 命令行和别的程序不在此列：它们的帧会和别的一起上传，复制器运行期间它们的检查点没法让 WAL 从头开始。

## 几个库 {#several-databases}

每个文件一次 `Start`，各用自己的路径：这里 `urlOf` 给出路径，比如 `events.db` 对应 `s3://my-bucket/events.db`。

```go
for _, name := range []string{"app.db", "events.db"} {
	db, err := sqlite.Open(name)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := replica.Start(ctx, db, replica.Store{URL: urlOf(name)}); err != nil {
		return err
	}
}
```

每个复制器有自己的 goroutine、暂存目录和存储连接。机器没了之后，每个文件各自恢复，所以几个文件之间可能差最多一秒。

## 不照规则用时 {#when-the-rules-are-not-followed}

每种情况会怎样、怎么处理。每一行里备份都是完好的。

| 你做了什么 | 会发生什么 | 怎么处理 |
| --- | --- | --- |
| 旧机器还在跑，就在新机器上带 `TakeOver()` 跑 `Restore` | 接手成功：新机器从副本最新的状态接着写，旧机器下一次往副本写时报 `ErrTakenOver`，之后它的写都失败（`ErrStopped`），读照常。副本完好，有接手那一刻之前的一切。旧机器在那之后提交的写只在它自己的盘上（通常是最后一秒左右，这些写的调用方拿到过 nil） | 停掉旧机器，照[补回](#bringing-writes-back)找回它最后的写。不要再在旧机器上 `Start` |
| 在一个空路径上，两台新机器同时启动 | 一台建成副本。另一台得到 `ErrOtherWriter`，或者在第一台的头对象出现之前就看到了它的快照，得到 `ErrHeadMissing`，之后什么都不再写。它已经上传的快照可能留在一个没有头对象点名的副本编号目录里 | 留第一台。另一台再启动一次就会得到 `ErrOtherWriter`，和任何一台多出来的机器一样处理（停掉它，或者给它一个自己的路径）。另一个副本编号的目录用存储的工具删掉 |
| 从盘镜像（云盘快照、拷出来的磁盘）起了一台机器，指着同一份副本，原来那台在镜像之后一直在用 | 新机器得到 `ErrOtherWriter`，什么都不写。原来那台和副本都不受影响 | 测试用的：给它换一个副本路径，或者不开复制。要它接替原来那台：先停原来那台，再照[从备份重来](#starting-over-from-the-replica)做（镜像里的库比副本旧，不要留它） |
| 同上，但原来那台在镜像之后一次都没往副本写过，或者只写成了镜像那一刻正在写的那一版头（库几乎没动过） | 两块盘一模一样，新机器被当成原来那台重启，直接接手。原来那台下一次往副本写时报 `ErrTakenOver`，之后拒绝写，读照常。副本完好。原来那台最后的写只在它自己的盘上，镜像那一刻已经暂存的几笔可能已由新机器传进了副本 | 留新机器：停掉原来那台，照[补回](#bringing-writes-back)做（第 5 步会认出已经传进去的那几笔）。留原来那台，有两种做法：一是停掉新机器，在原来那台上用 `Restore` 和 `TakeOver()` [留下本地的库](#when-the-database-and-the-replica-went-apart)，原来那台接着用自己的库，新机器写的东西不在最新状态里（还在历史里，按 TXID 恢复得出来）。二是停掉新机器，在原来那台上照[从备份重来](#starting-over-from-the-replica)做，留下新机器写的，丢掉原来那台在分叉点之后的。原来那台的库还是空的时第一种做法走不通（放回去的空库会得到 `ErrNeedsRestore`），要丢掉新机器写的就照[退回分叉点](#going-back-to-the-fork-point)做 |
| 把生产的配置（`.env`）拷到笔记本上跑程序 | 一般是笔记本得到 `ErrOtherWriter`，什么都不写，生产和副本不受影响。程序里写了 `RestoreIfEmpty()` 而笔记本上的库是空的：笔记本会把生产换下，生产报 `ErrTakenOver`，之后拒绝写（读照常）。副本完好，笔记本之后写的东西也进了副本。生产被换下前最后的写只在生产机上 | 第一种：给笔记本换一个副本路径。不要在笔记本上带 `TakeOver()` 跑 `Restore`。第二种：马上停掉笔记本上的程序，再在生产上用 `Restore` 和 `TakeOver()` [留下本地的库](#when-the-database-and-the-replica-went-apart)，生产接着用自己的库，什么都不丢，笔记本写的东西不在最新状态里。例外：生产的库还是空的（刚部署、还没建表）时，放回去的空库会得到 `ErrNeedsRestore`，那就改成恢复，笔记本写的东西成了生产的最新状态。不要它们就照[退回分叉点](#going-back-to-the-fork-point)做，分叉点是新建的空库时换一个新的副本路径 |
| 程序停着时，用 `sqlite3` 命令行改了库（或者用别的工具写过） | `sqlite3` 退出时通常会把改动写进库文件，下次 `Start` 证明不了库是从副本接着往下走的：把它作为一份整库传上去，它成为副本最新的状态（`EventFullCopy`）。副本在它之前停在的那个状态，仍能按 TXID 恢复。改动还没写进库文件、只在 `-wal` 里时，`Start` 把它当作一次普通的写传上去 | 不想留这个改动：取整库之前的那个 TXID，把它当作分叉点，照[退回分叉点](#going-back-to-the-fork-point)做。以后改数据通过程序本身 |
| 程序停着时换了库文件（把别的文件挪到这个名字上，放回一份旧拷贝，或者往已有的文件里写了别的字节） | 下次 `Start` 证明不了库是从副本接着往下走的：把它作为一份整库传上去，它成为副本最新的状态（`EventFullCopy`）。副本在它之前停在的那个状态，仍能按 TXID 恢复。旧库的暂存文件挪进 `app.db-replica/aside/`（`EventMovedAside`） | 不想让那个库成为最新的状态：取整库之前的那个 TXID，把它当作分叉点，照[退回分叉点](#going-back-to-the-fork-point)做 |
| 删了暂存目录（`app.db-replica/`） | 下次 `Start` 认不出这台机器和副本的关系，得到 `ErrOtherWriter`，什么都不写。本机的库还在，什么都不丢，只是要人确认 | 确认没有别的机器在写这份副本，再用 `Restore` 和 `TakeOver()` [留下本地的库](#when-the-database-and-the-replica-went-apart)：它作为一份整库接在副本之后 |
| `RestoreIfEmpty()` 用在发布时新旧实例会同时在线的平台上 | 新实例一起来就把还在跑的旧实例换下。旧实例报 `ErrTakenOver`，流量切走之前打到它上面的写都失败。副本完好。旧实例被换下前最后一轮的写（约一秒，调用方拿到过 nil）不在副本里，旧实例的盘一删就没了 | 把发布改成先停旧的再起新的，或者改用持久盘、去掉 `RestoreIfEmpty()`。旧实例的盘还在时照[补回](#bringing-writes-back)找回最后的写 |
| 用带内存的虚拟机快照克隆出第二台（两个一模一样的进程同时跑） | 两台都以为自己是写者。第一次写出不同的东西时，其中一台（也可能两台）报 `ErrTakenOver` 并拒绝写。副本完好，里面只有一台的写。输的那台在那之后的写只在它自己的盘上。两台是同一个代号，副本里没有标出它们在哪分开，错误里的分叉点是输的那台最后确认的 TXID，注明是下界 | 停掉不要的那台。要留的那台也停了，就用 `Restore` 和 `TakeOver()` [留下它本地的库](#when-the-database-and-the-replica-went-apart)。不要的那台照[补回](#bringing-writes-back)做，用注明是下界的分叉点 |
| 有人删了桶里的头对象（`<path>/head`） | 写者报 `ErrHeadMissing` 并拒绝写，本机的库完好。这份副本不能再恢复（这个版本没有从剩下的文件里救的工具） | 写者机器还在：本机的库就是最新的，换一个新的副本路径启动，开一份新副本。旧路径先别删 |
| 桶上配了按天删除旧对象的生命周期规则 | 平时看不出来。被删的文件在恢复和 `Verify` 时报错，规则删得早时最新的状态也可能恢复不出来 | 去掉这条规则（只清理没完成的分块上传的可以留）。跑一次 `Verify`，报错就换一个新的副本路径启动写者，从它本机的库开一份新副本 |
| 把副本路径改了（有意换路径，或者写错了），新路径是空的 | 驱动当作你要开一份新副本，从本机的库开始传，不拦。`Start` 发一个 `EventNewReplica`，写明旧路径、旧副本、旧副本停在或晚于哪个 TXID、新副本。旧路径上的副本停在那一刻，完好，之后的写只进新副本 | 本来就想换路径：什么都不用做，旧路径留着当历史或用存储的工具删掉。想继续旧副本：把路径改回来再启动。这台机器这时认不出旧副本，会得到 `ErrOtherWriter`：用 `Restore` 和 `TakeOver()` [留下本地的库](#when-the-database-and-the-replica-went-apart)，本机这段时间的写作为一份整库接进旧副本。开错了的新副本用存储的工具删掉 |
| 副本路径指向了另一份已有的副本，或者原来那个路径里的东西被人清空了 | 指向别的副本：`ErrOtherWriter`，什么都不写，两份副本都不受影响。原来的路径被清空：`ErrHeadMissing`，并拒绝写，本机的库完好 | 指错了：改回正确的路径再启动。被清空了：同上面「有人删了桶里的头对象」那一行 |
| 打开库后先写了，再调 `Start` | `Start` 报错，不开始复制。暂存目录在的时候，程序退出时这些写留在 WAL 里，改好顺序以后的下一次 `Start` 把它们当作普通的写上传，同迁移的写一样（见[几个进程](#several-processes-on-one-machine)） | 把程序改成打开库后先 `Start`，返回后再对外服务、再启动队列和 cdc |

## 边界 {#limits}

### 一个副本只有一个写者 {#one-writer-per-replica}

一份副本只有一台机器在写，由存储来保证。每个文件只在它的键还空着时才上传（`If-None-Match`），传完读一次头对象，读到的还是这台机器上次写的那一版，它才算数。头对象只用条件写改（`If-Match`，对的就是那一版）。别的机器接手时写头对象，并在下一个键上放一个标记：这台机器的下一次上传撞上标记，或者下一次读头对象发现它变了，就停下。别的机器写了头对象之后它再传的，都不算数。在那之前传上去的留在副本里。另一台机器拿同一个 URL 启动，在写任何东西之前就被 `ErrOtherWriter` 拒绝。

- **同一台机器上，按单个数据库文件**，持有暂存目录那把锁的进程上传，别的进程跟着它（见[几个进程](#several-processes-on-one-machine)）。
- **把数据库搬到另一台机器时**，先停掉旧程序，新的再接手（见[上文](#moving-to-another-machine)）。

`Start` 会核对存储守不守条件写入（PUT 和分块上传都要守 `If-None-Match`，`If-Match` 对没有对象的键要失败）。不守的话，`Start` 报 `replica.ErrNoConditionalWrites`，写明哪一步没过。核对会在 `path/probe/` 下写几个很小的对象，然后删掉。R2 上同一个键每秒只能写一次，所以每次 `Start` 多花一两秒。进程被杀时核对留下的对象，同一台机器之后的 `Start` 在一小时后删掉。再也不回来的机器留下的，每个几十字节，用存储的工具删。

### 按时间恢复 {#restoring-to-a-time}

`At` 按状态暂存的时间选，时间来自暂存它的那台机器的时钟：最近 30 分钟里大约每秒一个状态，更早的少一些（见[存储里有什么](#what-the-store-holds)）。它给出的是恢复运行时副本还能恢复的、那个时间以前的最后一个状态：副本随着时间把旧状态合并掉，所以同一个时间过一阵再恢复可能得到更早的状态，恢复进行中文件恰好被合并时，甚至比片刻之前的一次恢复还早。返回的 `Point` 说明得到的是哪个状态：它的 TXID 和时间。暂存的状态可能缺那个时间之前最后一秒左右的提交。那台机器的时钟错了时，按时间恢复可能得到比要的时间早或晚的状态。时钟往回拨时，状态的时间不会往回走：一个状态记的是时钟和上一个状态的时间中较晚的那个（接手的机器则和副本末尾的时间比）。时间停在原处，直到时钟追上它，`At` 给出时间不晚于所要时间的最后一个状态。按 TXID 恢复和恢复到最新状态不看时间。

### 没有做的 {#what-is-left-out}

- 没有客户端加密。数据走 HTTPS，静态加密用存储桶自己的。
- 没有只读副本，不支持别的存储类型，没有命令行工具。
- 没有自动故障转移：在另一台机器上接手副本的是人，用 `Restore` 和 `TakeOver()`。
- 复制默认是异步的：提交在到达存储之前就返回了，除非用 `SyncCommit()` 启动复制。
- 别的程序关掉锁打开这个库（比如 SQLite URI 里的 `nolock=1`、`immutable=1`）时不设防：它绕过了驱动和复制器去写。
- 对有桶写权限的人不设防。恢复读到的文件被删了、或者里面的字节被改了，它会靠 SHA-256 和前后的状态发现并报错，但找不回来。`Verify` 只读最新状态要用的文件，其余的只核对它们在不在，所以一个只有更早的状态才用到的文件，里面被改了也能通过它。整个换成另一个能接上的 0 级文件，两者都可能发现不了。桶的密钥只给程序用。
- 核对库能不能接上副本，是为了发现意外和 bug，不防有意的攻击：能写库文件的人可以做出另一个能通过核对的库。

## 存储里有什么 {#what-the-store-holds}

恢复最新状态是基本的保证。按时间或按 TXID 恢复，最近 30 分钟里能回到任何一个暂存过的状态（大约每秒一个），最近 24 小时里能回到每分钟的末尾，再早能回到每小时的末尾，至少能回到 `Retention` 以前。

复制器在后台把每分钟的文件合并成一个，再把每小时的文件合并成一个。每次复制进暂存的那个文件，在一个合并出的文件包含它 30 分钟后离开副本，只有最新状态的那个文件和它那一分钟的文件例外，留到更新的状态传上去为止，一个小时里每分钟的文件，在那个小时的文件包含它们以后，等其中最后做出的那个过了 24 小时一起离开。数据库自上一份快照以来有变化时，每隔 `Retention` 或者每天一次（取更频繁的那个）做一份快照。副本留着「`Retention` 以前或更早做的最新一份快照」和它之后的每一份，更旧的快照连同只有它们用得到的文件一起放掉。最新的快照永远留着。这些时间是文件最早离开的时间：文件跟着下一版头对象离开，而新的一版跟着写入和写入留下的后台工作来，所以不再写入的数据库可能一直留着它，直到下一次写入。这些时间都按写副本的那台机器的时钟算：时钟错了，只影响按时间恢复能回到多早。

文件先离开副本：下一版头对象不再点名它。10 分钟后才删，让之前读了上一版的恢复有时间读完它。一个写者停下时留下的东西（做好了还没点名的文件，拿掉了还没删的文件），由下一个写者在它 `Start` 10 分钟后删，之后每小时一次。

`s3://bucket/path` 的副本用自己的格式存文件：

- `path/head`：头对象。它写明副本的编号（一个随机 ID）、各写者的代、每一代的文件段、每个写者开始的标记，恢复的起点：文件清单，以及这份清单写下之后新点名和不再点名的文件。每个写者都用条件写来写它，版本每次加一。
- `path/<副本编号>/log/`：日志，每个序号一个对象，所有代共用：每复制进暂存一次的那个文件，原样放进来，还有每个写者每次启动开头的一个小对象。
- `path/<副本编号>/e/<代>/`：一代（也就是一个写者的一次启动）做出的文件。`1/` 是每分钟合并出的文件，`2/` 是每小时合并出的文件，`9/` 是快照，`m/` 是文件清单。
- `path/probe/`：核对存储时留下的对象，只留一会儿。

每个文件只写一次，每个对象只带一项元数据：它的 SHA-256。第一次 `Start` 在写头对象之前崩溃，会留下一个没有头对象点名的副本目录。驱动不删它（它分不清那是没建成的，还是从这块盘的镜像起来的另一台机器正在建的）。头对象里的副本编号不是它时，用存储的工具删掉。

空闲的数据库只发很少的请求：最后几次写入留下的后台工作（最后几次合并、到期的快照和之后的删除），和每小时两次列出副本的文件，清理之前的写者留下的东西。这些工作做完之后才到了该离开副本的时间的东西，留到下一次写入。有写入的数据库每个 `SyncInterval`、WAL 每增长 4000 帧、每次调用 `Sync` 时，都上传一个文件，再读一次头对象。头对象大约每分钟写一次，和合并、快照一起。

## 存储 {#stores}

复制器要求：PUT 和分块上传完成时的 `If-None-Match: *`，PUT 的 `If-Match` 对没有对象的键要失败，同一个键上的条件写线性一致，写成功后立刻能读到。前两条每次 `Start` 都会核对。存储对条件读给出旧版本（前面挡着缓存时就会这样），`Start` 报 `replica.ErrStaleReads`。存储收下 SHA-256 不对的正文，`Start` 报 `replica.ErrNoBodyHash`。这两种存储都放不了副本。

| 存储 | 能用吗 |
| --- | --- |
| AWS S3 | 能 |
| Cloudflare R2 | 能。R2 上同一个键每秒只能写一次：头对象大约每分钟写一次，每个文件各用自己的键 |
| MinIO 单机 | 能，要包含 #21526 修复（2025-09-06）的版本，`Start` 会核对 |
| MinIO 分布式 | 要包含 #21603 修复（2025-10-24）的版本。之前的版本在读法定人数不够时不守条件写，`Start` 核对不出来：不支持 |
| MinIO 多站点复制 | 不能 |
| Tigris | 只支持单区桶，全球和双区桶不支持 |
| Google Cloud Storage | 不能：它的 XML API 条件写要用 `x-goog-if-generation-match`，核对会失败 |
| 别的不支持 `If-Match` 的存储 | 不能 |

复制器在 MinIO 上测试过。
