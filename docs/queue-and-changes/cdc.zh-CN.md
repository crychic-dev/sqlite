---
summary: '怎么用 cdc 包把一张表每个提交了的改动交给你的代码：Watch 给你什么、一个改动里有什么、保证什么、选项、订阅和 Follow、多个进程、Unwatch 和 List、死掉的改动、要留意什么，以及代价'
description: '让表的每次已提交变更交到你的代码手里，不论是哪个进程写的，并知道丢失、重复和顺序有什么保证。'
audience: app
order: 2
translatedFrom: 92ef3bcbf957
read_when:
  - 想让搜索索引、缓存或别的服务跟一张表保持一致
  - 想在一张表每次插入、更新、删除之后跑代码，不管是谁写的
  - 被问到改动会不会丢、会不会来两次、会不会乱序
  - 迁移重建了或改名了一张被监视的表，或者 OnError 收到了 ErrChangesLost
  - 想让程序的每个进程都拿到一张表的每个改动（Follow）
  - 改 cdc/ 或 internal/queuecdc
---

# Go 里的 SQLite 变更数据捕获（CDC） {#sqlite-change-data-capture-cdc-in-go}

`cdc` 包（change data capture，改动捕获）把一张表每个提交了的改动交给你的程序：每一行的插入、更新、删除，不管是谁写的。用它让搜索索引、缓存或别的服务跟这张表保持一致，不用去找、去改每一处写这张表的代码，进程死了也不丢一次写入。

想把改动推给浏览器、让索引或缓存跟上，或者在状态变化时发邮件，见[让变化实时显示](realtime.zh-CN.md)。

改动由触发器写下，和这一行在同一条语句里。所以改动在不在，和这次写入完全一致：提交了，改动就在。写入没提交，就没有改动。改动在数据库里等着，直到你的处理函数处理完，没有进程在处理的时候也一样等着。

`cdc.Watch` 给你这张表的队列。改动就是队列里的消息，用 [queue 包](queue.zh-CN.md)已有的办法去读：每个改动都要做且只做一次的活，用订阅加 `Consume`，要让每个进程都拿到每个改动，用 `Follow`。

## 用法 {#use}

```go
q, err := cdc.Watch(ctx, db, "orders")
if err != nil {
	return err
}
sub, err := q.Subscribe(ctx, "index")
if err != nil {
	return err
}

// 在程序的整个生命周期里，放在单独的 goroutine 里跑：
err = sub.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
	c, err := cdc.Decode(m)
	if errors.Is(err, cdc.ErrChangesLost) {
		return rebuild(ctx) // 改动可能缺了：从表里把索引重建一遍
	}
	if err != nil {
		return err
	}
	return reindex(ctx, c) // nil：处理完了。返回错误或 panic：过一会儿再来
}, queue.OnError(func(err error) { slog.Error("watch orders", "err", err) }))
```

`db` 是用 `sqlite.Open("app.db")` 打开的数据库，`"orders"` 是其中一张表。用到的包是 `github.com/liustack/sqlite/cdc` 和 `github.com/liustack/sqlite/queue`。

`Watch` 给表装上触发器，装好了才返回：它返回之后提交的每次写入都有改动。从这时起，这张表一直被监视到 `Unwatch`，程序重启也一样。每次程序启动都调它，每个进程都调。

**这个队列没有默认订阅。** 一个改动发给它写下时队列已有的订阅，一个订阅都没有时就不发给任何人。每个想要改动的服务用 `q.Subscribe` 建自己的订阅，`sub.Consume` 把改动交给它的处理函数，最多同时 10 个，直到 ctx 结束。它返回的情形和队列的 `Consume` 一样（[让 Consume 跟着程序跑](queue.zh-CN.md#run-consume-with-the-program)），另外表不再被监视时也会返回（见 [Unwatch 和 List](#unwatch-and-list)）。订阅只收到它建好之后写下的改动，所以要先建订阅，再去读表来填索引，[queue 那一页](queue.zh-CN.md#keep-messages-and-read-them-in-order)讲了为什么。直接在队列上调 `q.Consume` 会报错，因为它没有默认订阅。

## 一个改动里有什么 {#what-a-change-holds}

`cdc.Decode(m)` 把队列的一条消息读成一个改动：

```go
type Change struct {
	Op  cdc.Op          // cdc.Insert、Update 或 Delete
	New json.RawMessage // INSERT 或 UPDATE 之后的行，DELETE 时为 nil
	Old json.RawMessage // UPDATE 或 DELETE 之前的行，INSERT 时为 nil
}
```

其余的在消息里：`m.ID` 是这个改动，每次来都一样，`m.PublishedAt` 是这一行写入的时间（精确到毫秒），`m.Attempt` 第一次是 1，`m.Error` 是上一次尝试的错误。

`New` 和 `Old` 是 JSON 对象，带着主键的列，比如 `{"id":42}`，再加上你用 `Columns` 加的列。多数处理函数会按主键把这一行重新读一遍，按它现在的样子来做。

值和 SQLite 里存的一样，只有两种 JSON 装不下：BLOB 写成 `{"$blob":"<hex>"}`，无穷大的 REAL 写成 `{"$real":"inf"}` 或 `{"$real":"-inf"}`。`cdc.Values(c.New)` 把一行解成 `map[string]any`，值是 `int64`、`float64`、`string`、`[]byte` 和 `nil`。要解到结构体里，这类列用 `cdc.Blob` 和 `cdc.Real`：

```go
var row struct {
	ID    int64
	Photo cdc.Blob // 用 []byte 字段的话会要 base64
	Score cdc.Real // 用 float64 字段的话会拒绝 {"$real":"inf"}
}
err := json.Unmarshal(c.New, &row)
```

## 保证什么 {#what-it-guarantees}

- **提交了的写入一定有改动，没提交的写入一定没有。** 触发器在写这一行的同一条语句里写下改动，SQLite 把两者一起提交、一起回滚：事务回滚、语句失败、`ROLLBACK TO`、崩溃、掉电，两样都不会留下。用 `OR FAIL` 或 `RAISE(FAIL)` 失败的语句，会照 SQLite 的规矩留下失败那一行之前写好的行，这些行的改动也留下。
- **除非你自己的触发器拦住了这个包的触发器。** SQLite 对一行的 AFTER 触发器一个接一个地跑，最新建的先跑，其中一个用了 `RAISE(IGNORE)`，这一行后面的触发器就都不跑了：行写进去了，却没有改动。`RAISE(FAIL)` 对它失败的那一行也一样，而语句会留下这一行。被监视的表上，AFTER 触发器里别用 `RAISE(IGNORE)` 和 `RAISE(FAIL)`：改用 `RAISE(ABORT)` 或 `RAISE(ROLLBACK)`，它们会撤掉这一行，或者把检查放进 BEFORE 触发器，它在行写进去之前跑。
- **谁写的都算：** 本进程、驱动的别的进程，还有别的程序，比如 `sqlite3` 命令行。
- **至少一次。** 一个改动可能来两次，比如处理函数做完了活，进程却死了。用（`m.Sub`，`m.ID`）这一对保证活只做一次。
- **一个订阅里不保证顺序。** 有多个 worker、多个进程，加上重试，两个改动可能按任意顺序来，同一行的两个改动也一样。按主键重新读这一行，或者比较 `m.PublishedAt`。`Follow` 按提交的顺序读。
- **改动在等订阅处理的时候，什么都不会悄悄丢掉。** 没有 `Consume` 在跑，改动就一直等。只有死掉的改动会走，在它死掉 30 天后（[死掉的改动](#dead-changes)），还有根本没有订阅的改动，在提交 10 分钟后走。
- **改动是提示，表才是真相。** 要展示或复制的东西从表里来，改动只告诉你什么时候该再读、读哪一行。只靠改动维护的副本，迟早会跟表对不上（[让页面、缓存和索引跟表保持一致](realtime.zh-CN.md#keep-the-page-the-cache-and-the-index-consistent-with-the-table)）。

## Watch 的选项 {#options-of-watch}

```go
q, err := cdc.Watch(ctx, db, "orders",
	cdc.On(cdc.Insert, cdc.Update), // 只要这几种写入，不写就是三种都要
	cdc.UpdateOf("status"),         // UPDATE 设了 status 才算
	cdc.When("NEW.total > 0"),      // 这条 SQL 成立才算
	cdc.Columns("status", "total"), // 主键之外还带上这些列
)
```

- **`When`** 就是触发器的 `WHEN`：可以用 `NEW`（INSERT 和 UPDATE 里）和 `OLD`（UPDATE 和 DELETE 里）。里面用了 `NEW`，就用 `On` 把 DELETE 去掉。它不能多用你程序里的东西：交给驱动的函数、排序规则、虚拟表模块都不行（`sqlite.WithFunction`、`WithAggregate`、`WithWindow`、`WithCollation`、`WithModule`）。别的程序写这张表时（比如 `sqlite3` 命令行）没有这些，它的写入会失败。表本身已经在用的（生成列、CHECK、索引、你自己的触发器里用到的）可以用：那样的程序本来就得有它们。`When` 写错了，`Watch` 报错，什么也不改。`Watch` 是按函数名判断 `When` 多用了什么，所以有两种情况查不出来：你自己的触发器在这张表上已经调用了的程序函数，哪怕只有部分写入才会跑到它，比如 `UPDATE OF` 另一列的触发器，以及和 SQLite 自带函数同名的程序函数，别的程序跑的是 SQLite 自带的那个。`When` 里只用 SQLite 自带的函数。
- **`Watch` 的选项和表现在的一样时，什么都不写。** 选项不一样，它在一个事务里换掉触发器，最后一次 `Watch` 说了算。所有进程都用同样的选项，出自同一份代码。
- **它不收队列的选项。** 队列的设置由这个包定：每个改动从提交起留 10 分钟给 `Follow` 读，没有默认订阅。程序不往里发布消息：`Publish` 会失败。
- **表**必须是 main 库里的表，并且声明了主键。rowid 不算主键：`VACUUM` 可能改掉它，改动就指到别的行上去了。视图、虚拟表和临时表都会被拒绝。主键列可以存 NULL，除非它是 `INTEGER PRIMARY KEY` 或者表是 `WITHOUT ROWID`，这是 SQLite 允许的：这时两行可以有同样的主键，比如两行都是 `(NULL, 'b')`，改动就指不到唯一的一行。把这样的列声明成 `NOT NULL`。

## 多个进程，以及每个进程都拿到每个改动 {#several-processes-and-every-process-getting-every-change}

同一台机器上任意多个进程都可以 `Consume` 同一个订阅，比如部署时新旧两份服务器。每个改动同一时刻只交给其中一个。订阅是一份活：两个程序各自要用改动做自己的事，就各建一个订阅。

自己就需要每个改动的进程，比如要清自己的缓存、或者推给自己的浏览器的进程，不能分着拿。它在队列上用 `Follow`，每个进程都按提交的顺序拿到每个改动：

```go
// invalidate 对被监视的表的每个改动调 drop，每个跑它的进程都调，
// 改动可能丢了时调 clear。
func invalidate(ctx context.Context, q *queue.Queue, drop func(*cdc.Change), clear func()) error {
	pos, err := q.Last(ctx)
	if err != nil {
		return err
	}
	return q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error {
		for _, m := range ms {
			c, err := cdc.Decode(m)
			if errors.Is(err, cdc.ErrChangesLost) {
				clear()
				continue
			}
			if err != nil {
				return err
			}
			drop(c)
		}
		return nil
	})
}
```

读的人落后太多，或者数据库回到了更早的状态时，`Follow` 返回 `queue.ErrGap`：取一个新位置，再从表里重新填一遍，做法见 [queue 那一页](queue.zh-CN.md#keep-messages-and-read-them-in-order)。队列把每个改动留 10 分钟，所以停机超过 10 分钟的读者会拿到 `ErrGap`。本进程的改动马上到 `Follow` 和 `Consume`，别的进程的改动约 0.1 秒内到。

## Unwatch 和 List {#unwatch-and-list}

```go
err := cdc.Unwatch(ctx, db, "orders")
```

`Unwatch` 对所有进程、所有服务停止监视这张表。它在一个事务里删掉表的触发器，这样它之后提交的写入就没有改动了，同时把表标成正在停止。然后删掉还没处理的改动，死掉的也删，最后在一个事务里删表的记录和**这个队列的每个订阅，别的服务的订阅也一起删。** 只想自己不再处理改动的程序，改调 `sub.Unsubscribe`，表仍然被监视。

`Unwatch` 之后，这个队列的 `Consume`、`Follow`、`Last` 和 `Subscribe` 返回 `queue.ErrStopped`，这张表之后又被监视了也一样：那是另一个队列，之前读到的位置属于旧的那个。正在跑的 `Consume` 或 `Follow` 一分钟内会发现。`Unwatch` 中途停下（比如 ctx 结束或进程挂了），表就一直处在正在停止的状态：`List` 能看到它，再调一次 `Unwatch` 或者对这张表 `Watch`，会把剩下的删完。没在被监视的表，它不碰。

被监视的表会一直攒着改动，直到处理掉。删掉了监视这张表的代码却忘了 `Unwatch`，每个订阅的改动就越攒越多。`cdc.List(ctx, db)` 列出每张被监视的表，它的队列的 `q.Stats(ctx)` 说明每个订阅有多少改动在等：

| `cdc.Watched` 的字段 | 含义 |
| --- | --- |
| `Table` | 表名，和 schema 里的一样。 |
| `Since` | 自上次 `Unwatch` 以来它第一次被监视的时间。 |
| `Stopping` | `Unwatch` 删了触发器，但还没把改动删完。再调一次 `Unwatch` 或者 `Watch` 就能收尾。 |

## 死掉的改动 {#dead-changes}

处理函数失败了 `MaxAttempts` 次，或者返回了 `queue.NoRetry`，这个改动对这个订阅来说就死掉了。它不再交给处理函数，保留 30 天。在订阅上列出、放回、删除，和任何队列一样（[死信](queue.zh-CN.md#dead-messages)）：

```go
dead, err := sub.Dead(ctx, 100)                 // 按 ID 列出前 100 个
n, err := sub.Requeue(ctx, []int64{dead[0].ID}) // 修好处理函数之后
n, err = sub.Delete(ctx, []int64{dead[1].ID})   // 不要了：删的是改动，不是表里的行
```

和普通队列不同，一张表的队列从不因为没有 `Consume` 来取就让改动死掉，而且会留着每个死掉的改动直到到期。死掉的改动到期后被删掉，这个订阅正在跑的 `Consume` 会把一个是 `cdc.ErrChangesLost` 的错误交给它的 `OnError`。这件事至少告诉一次：进程在 `OnError` 返回之前死了，这个订阅的另一个 `Consume` 会再告诉一次。

## 什么时候会丢改动 {#when-changes-may-be-lost}

有两种情况会让这个包丢改动。遇到了就从表里把你要保持一致的东西重建一遍。

- **触发器没了。** SQLite 的 `ALTER TABLE` 做不了的迁移，会建一张新表，把行拷过去，删掉旧表，再把新表改名。删表会连带删掉它的触发器，之后的写入就没有改动了。表的记录还说它在被监视：下一次 `Consume` 或 `Follow` 的检查（启动时和之后每分钟），或者程序重新启动时的 `Watch`，会把触发器建回来，并在新的改动之前写一条消息，说改动可能丢了。每个订阅各收到这条消息一次，就在那些改动该在的位置，`Follow` 也在那里读到它。`cdc.Decode` 对它返回一个是 `cdc.ErrChangesLost` 的错误，第一个例子就是这么处理的。迁移分几个事务做的话，中间会有一段时间根本没有这张表：这时的检查不会让 `Consume` 或 `Follow` 结束。`Consume` 通过 `OnError` 告诉你表不在，表回来后两者都会把触发器建回来。没有订阅也没有人在 `Follow` 时，这条消息和别的改动一样，10 分钟后删掉。
- **SQLite 改了触发器。** 对触发器读到的列做 `ALTER TABLE ... RENAME COLUMN`，SQLite 会把触发器改成按新名字读这一列，改动里却还用旧名字，`When` 也读这一列。之后再加一个旧名字的列，改动带的就是另一列，`When` 也会漏掉写入。下一次检查或者 `Watch` 会把触发器重建，在新的改动之前写同样那条消息。
- **死掉的改动到期了**，在它死掉 30 天后。这个订阅的 `Consume` 的 `OnError` 会收到 `cdc.ErrChangesLost`（[死掉的改动](#dead-changes)）。

用 `ALTER TABLE ... RENAME TO` 改名的表会把触发器一起带走，这些触发器会继续把它的改动写进旧名字的队列，直到这个包发现它们：任何一张表的 `Watch`，以及任何 `Consume` 或 `Follow` 的检查，都会删掉它们。从那以后，只要没有表叫旧名字，旧名字的 `Consume` 和 `Follow` 就返回一个错误，说这张表可能改了名，对旧名字调 `Watch` 也一样，直到对旧名字 `Unwatch`，把旧名字剩下的东西删掉。用新名字 `Watch` 来监视这张表。如果在那之前已经用旧名字重新建了表（有的迁移会这么做），就接着监视它，并写那条说改动可能丢了的消息。

## 要留意的地方 {#what-to-watch-out-for}

- **`REPLACE` 产生一个 Insert。** `REPLACE` 和 `INSERT OR REPLACE` 撞上已有的行（撞主键、撞任何唯一约束或唯一索引都一样），会删掉旧行再插入新行，但 SQLite 不为这次删除触发 DELETE 触发器，除非写入的连接开了 `PRAGMA recursive_triggers`：那样的话，Insert 之前还有一个被删那一行的 Delete。所以只有一个 Insert，没有 Update，被删的那一行也没有 Delete，除非开了这个 pragma。处理 Insert 时当作「这一行现在是这样」。用了 `On(cdc.Update)` 或 `UpdateOf` 的，这种写入一个改动都收不到：改用 `INSERT ... ON CONFLICT DO UPDATE`，它会产生 Update。
- **`New` 是这条语句刚写完时这一行的样子**，同一个事务里后面的语句或你自己的触发器可能还会改它。一个在每次 UPDATE 后设置 `updated_at` 的触发器会再产生一个改动，第一个改动里的 `updated_at` 还是旧的。按主键重新读这一行，并用 `UpdateOf` 把这类列排除掉。
- **处理函数自己写这张表，会给自己产生改动。** 用 `UpdateOf` 或 `When` 把它们排除掉，否则处理函数会处理它自己写的东西。
- **一次写很多行，就有同样多的改动。** 一条 `UPDATE` 改一百万行，就在它的事务里写一百万个改动。用 `UpdateOf` 和 `When` 缩小范围。
- **触发器嵌套两层。** 这张表的触发器发布一条消息，队列的触发器再把它交给各个订阅。用 `sqlite.WithLimit(sqlite.LimitTriggerDepth, 1)` 设置过的连接，写被监视的表会因为触发器嵌套太深而失败。给这样的连接设 2 或更大。
- **带 authorizer 的连接**写被监视的表时，要放行触发器做的那些事：见[运行 LLM 或用户写的 SQL](../guides/untrusted-sql.zh-CN.md#writes-that-fire-the-triggers-of-the-queue-and-cdc)。
- **超过 2^53 的整数**解到 `float64` 或 `any` 里会丢掉位数。解到 `int64` 里，或者用 `cdc.Values`，或者用 `json.Decoder.UseNumber`。
- **不是合法 UTF-8 的 TEXT**，坏掉的字节会变成 U+FFFD，Go 的 JSON 就是这么解的。
- **BLOB 写成 hex 长度翻倍。** 用 `sqlite.WithLimit` 限制了 `LENGTH` 时，一个大 BLOB 可能让改动太长，这次写入也就失败了。
- **写这张表的别的程序需要 SQLite 3.38 或更新的版本，** 因为要用 `json_object`。更老的版本写这张表会失败。**写入方是 SQLite 3.54.0 或更新的版本时，改动里的 REAL 才保留全部位数。** 3.38 到 3.53 的 `json_object` 写 REAL 只保留 15 位有效数字，所以这种程序（包括 macOS 自带的 `sqlite3` 命令行）写入的改动里，REAL 可能和行里的略有不同。要精确的值就按主键读这一行。
- **整库替换**，比如从副本恢复或者用备份 API，不为替换进来的行产生改动。
- **和复制一起用时**，在 `replica.Start` 之后再调 `Watch`，因为 `replica.Start` 要求在它之前数据库没被写过。
- **`Follow` 需要能写的数据库。** 它要跑清理和检查触发器，这些都要写：用 `mode=ro` 打开的数据库不能 `Follow`。

## 这些表 {#the-tables}

改动是一个名为 `cdc:<表名小写>` 的队列里的消息，存在队列的表 `_liustack_queue` 里（[这几张表](queue.zh-CN.md#the-tables)）。`queue.New` 拒绝以 `cdc:` 开头的名字。每张被监视的表的记录是 `_liustack_cdc` 里的一行。触发器的名字是 `_liustack_cdc_<表名的 hex>_ins`、`_upd` 和 `_del`。想看可以读，但只通过这个包去改。迁移如果先存下表的触发器再重建，要把这几个排除在外：`Watch` 或下一次检查会把它们建回来，并写那条说改动可能丢了的消息，而手工重建会把中间那段写入没有改动这件事藏起来。

## 代价 {#what-it-costs}

每个改动是在写入的事务里多写一条消息，每个订阅再多一小行记录：一条语句写了被监视的表多少行，就再多写多少条消息。每个改动在每个订阅都处理完之前都存在数据库里，至少留 10 分钟，大小约是它带的那些列。不管有多少订阅，正文只存一份。

写一张被监视的表，和别的写入一样会被[合并提交](../how-it-works/group-commit.zh-CN.md)合并。

测量用的是 `cdc/` 里的 `BenchmarkWrite` 和 `BenchmarkDelivery`，机器是 Google Cloud 上一台 4 核 AMD EPYC 7B13 的虚拟机，刷一次盘 0.45 ms。数据库是 `synchronous=FULL`，表有五列，队列有一个订阅，每次调用插入一行。每个数是 3 次、每次 3 秒的运行里居中的那次（[原始输出](../../bench/published/cdc/linux-amd64.txt)）。

| 每秒写入的行数 | 不用 `Watch` | 用了 `Watch`，没人消费 | 用了 `Watch`，一个 `Consume` 在跑 |
| --- | ---: | ---: | ---: |
| 1 个 goroutine | 1,650 | 1,694 | 828 |
| 64 个 goroutine | 48,154 | 27,031 | 24,551 |

- **一个 goroutine 写的时候，改动本身不花什么。** 它和那一行在同一次提交里写下去，所以被监视但没人消费的表，写得和没被监视的一样快。
- **跟得上的 `Consume` 会让它慢一半。** 写入一条一条来的时候，每写一行，消费者还要多提交一次，用来取走这个改动并记下结果。
- **64 个 goroutine 时，被监视的表每秒少写大约 44% 的行。** 这些行还是一起提交，和不用 `Watch` 时一样大约 30 行一次提交，但每一行现在还要写它的改动。再跑一个 `Consume`，会再少大约 9%。
- **同一个进程里的 `Follow` 在插入返回 0.09 ms 之后拿到改动，** 这是一条一条插入 4,000 多次的中间值，一百次里有九十九次在 0.14 ms 之内。从插入开始算，也就是连它那次提交的刷盘一起算，是 0.67 ms 和 1.6 ms。
