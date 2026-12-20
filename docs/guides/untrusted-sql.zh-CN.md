---
summary: '怎么给程序没写过的 SQL（LLM、agent 或用户写的）打开数据库，每个 option 让 SQLite 做什么，还留着哪些口子，代价是什么，外面还要加什么'
description: '为 LLM、智能体或用户写的 SQL 打开数据库，了解每个选项挡住什么、留下什么，以及还要在外面加什么。'
audience: app
order: 5
translatedFrom: b48b0ca8e18d
read_when:
  - 要跑 LLM、带 SQL 工具的 agent 或用户写的 SQL
  - 要打开用户上传的数据库文件
  - 要用 WithAuthorizer、WithLimit、WithDefensive 或 WithInit
  - 被问到经过这个驱动的 SQL 能不能读别的文件、改数据或者一直跑下去
  - 经过带 authorizer 的数据库写一张用 cdc 监视的表或队列的表失败了，或者设了 LimitTriggerDepth
---

# 在 SQLite 里安全运行 LLM 或用户写的 SQL {#run-sql-from-an-llm-or-a-user-safely-in-sqlite}

你的程序要跑不是它自己写的 SQL：LLM 回答关于你数据的问题，agent 手里有个 SQL 工具，用户自己敲查询。这样的 SQL 可能会用 `ATTACH` 去打开别的文件，改数据或删数据，或者想跑多久就跑多久。这一页讲怎么用这个驱动给它打开数据库，每个 option 让 SQLite 做什么，还有哪些没管住，以及外面还要加什么。

驱动不承诺任何安全。这里的 option 都是 SQLite 自己的接口，设在数据库的每条连接上。你给它们的规则是你程序自己的，规则放过了什么也是。依赖它们之前，先读 SQLite 对不可信 SQL 的建议：[sqlite.org/security.html](https://sqlite.org/security.html)。

## 只读的 SQL {#sql-that-only-reads}

多数程序要的就是这个：对数据提问，什么都不写。把文件再打开一次，只给这类 SQL 用，只读，不许 `ATTACH`，每次调用都给一个截止时间：

```go
// openForQuestions 给程序没写过的 SQL 打开 path 处的文件。
// SQLite 以只读方式打开它，不挂任何别的文件。
func openForQuestions(path string) (*sql.DB, error) {
	return sqlite.Open("file:"+filepath.ToSlash(path)+"?mode=ro",
		sqlite.WithLimit(sqlite.LimitAttached, 0))
}

// ask 跑 query，最多给 5 秒，最多读 1000 行。
func ask(ctx context.Context, db *sql.DB, query string) ([][]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for len(out) < 1000 && rows.Next() {
		row := make([]any, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
```

- **它自己的一个 `*sql.DB`。** `sqlite.Open("app.db")` 得到的那个 `*sql.DB` 留给程序自己的读和写，留给 `replica.Start` 和 `queue.New`。`openForQuestions` 得到的这个只给不是你写的 SQL 用，别的都不用它。
- **`mode=ro`** 让 SQLite 以只读方式打开文件。`INSERT`、`UPDATE`、`DELETE` 或 `CREATE TABLE` 都会报 `attempt to write a readonly database`，任何 PRAGMA 都改不回来。`BEGIN IMMEDIATE` 会当成只读的事务跑，所以不拿写锁，程序自己的写不用等它。`mode=ro` 要写在 URI 里，所以名字以 `file:` 开头（[sqlite.org/uri.html](https://sqlite.org/uri.html)）。路径里有 `?`、`#` 或 `%` 的，要分别写成 `%3f`、`%23` 和 `%25`。
- **`WithLimit(LimitAttached, 0)`** 让 SQLite 拒绝每一个 `ATTACH`，报 `too many attached databases - max 0`。`mode=ro` 管不到 SQL 挂上的文件：一个 `ATTACH` 能以读写方式打开别的文件，或者换个名字以读写方式再打开这个文件。这个上限也会拒绝 `VACUUM` 和 `VACUUM INTO`，因为它们在 SQLite 内部也要挂一个数据库。
- **截止时间。** context 结束时，驱动打断 SQLite，调用返回 `context deadline exceeded`。永远不会结束的递归查询也停在这里。
- **用 `*sql.DB` 的调用，不用你自己拿着的 `sql.Conn`。** 这样 SQL 开的事务，在它的调用返回或者它的行关闭时就结束了：连接带着事务回到连接池时，驱动会把事务回滚。
- **最多 1000 行。** 一个查询返回的行，可能比你的程序想拿的多，也可能比 LLM 能读的多。`ask` 读到这里就停，`rows.Close` 丢掉剩下的。

这样还没管住的：

- SQL 能读这个文件的每张表、每一列。
- 它能建临时表，也能用 PRAGMA 改它这条连接的设置（`PRAGMA cache_size=-500000` 要大约 500 MB 的缓存）。这些设置会留在这条连接上，下一条在它上面跑的 SQL 也受影响。
- 到截止时间之前，它能一直占着一个核，也能为一次大排序或一张临时表用掉内存。

想再收窄，就给数据库加一个 authorizer。

## 用 authorizer 定更细的规则 {#finer-rules-with-an-authorizer}

authorizer 是一个函数，SQLite 准备每条语句时调用它：语句读的每张表、每一列，写的每张表，用到的每个函数、每个 PRAGMA 之类，都问一次。每一次它都回答放行、拒绝或忽略。有了 `WithInit`，程序可以在规则生效之前先把每条连接设好：

```go
// openForAgent 给 agent 的 SQL 打开 app.db。SQLite 让它读
// app.db 和 aux.db，拒绝写、ATTACH 和 PRAGMA。
func openForAgent() (*sql.DB, error) {
	return sqlite.Open("app.db?_pragma=query_only(1)",
		sqlite.WithInit(attachAux),                // 你自己的设置，在规则之前跑
		sqlite.WithAuthorizer(reads),              // sqlite3_set_authorizer
		sqlite.WithLimit(sqlite.LimitAttached, 0), // sqlite3_limit
		sqlite.WithDefensive())                    // SQLITE_DBCONFIG_DEFENSIVE
}

func attachAux(ctx context.Context, c sqlite.InitConn) error {
	_, err := c.ExecContext(ctx, "ATTACH ? AS aux", "aux.db")
	return err
}

func reads(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch {
	case action == sqlite.ActionSelect, action == sqlite.ActionRead, action == sqlite.ActionFunction,
		sqlite.NeededByDriver(action, arg3, arg4):
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

- `_pragma=query_only(1)` 让 SQLite 拒绝这条连接上每个数据库的写，`aux` 也算在内，还拒绝 `BEGIN IMMEDIATE`、`BEGIN EXCLUSIVE` 和临时表。`mode=ro` 管不到 `aux`。SQL 本来可以用 `PRAGMA query_only=0` 把 `query_only` 关掉，但 `reads` 拒绝所有 PRAGMA。只有在 authorizer 也这样拒绝时，才用 `query_only`。`BeginTx` 照样能用，带不带 `ReadOnly` 都行。
- `WithInit`：每条新连接上跑一次 `attachAux`，时间在驱动设好连接之后、下面三项生效之前，所以它跑的东西既不问规则，也不受上限管。这里它挂上第二个文件，之后上限不许 SQL 再挂别的。它返回错误、panic 或者留下没结束的事务，这条连接就打不开。它不是一个事务：出错之前已经写入并提交的东西会留下。它拿到的 `InitConn` 只能在它里面用，它返回以后再调用都会失败。
- `WithAuthorizer`：语句做的每件事，SQLite 都拿去问 `reads`。`reads` 放行 `SELECT`、任何一列的读、任何函数的调用，以及驱动需要的东西（`NeededByDriver`，见下文），其余一律拒绝：写、`CREATE`、`DROP`、`ATTACH`、`DETACH`、所有 PRAGMA。一个数据库只收一个 authorizer，给第二个 `WithAuthorizer` 会失败。
- `WithLimit`：SQLite 的一项[运行时上限](https://sqlite.org/limits.html)，这里是完全不许 `ATTACH`。其他上限的建议值，比如字符串或语句的长度，见 SQLite 的安全页。
- `WithDefensive`：SQL 不能再故意弄坏数据库，比如 `PRAGMA writable_schema=ON`，开了以后它什么都不做。

想再收窄，就看参数。`ActionRead` 的 `arg3` 是表，`arg4` 是列，`schema` 是 `main`、`temp` 或挂上的数据库的名字。只放行你想让它读的表，其余拒绝。对 `ActionRead` 回答 `AuthIgnore`，这一列就读成 NULL。`ActionFunction` 的 `arg4` 是函数名。用 `sqlite.Register` 加的函数在这个数据库上也有，所以有副作用的，按名字拒绝。每个 `Action` 常量的注释写着它的参数是什么。

authorizer 返回错误或者 panic 时，这条语句失败，报一个 `AUTH` 码的错误，里面包着原来的错误，连接照样能用。SQLite 要是在这之后又在这条语句里找到别的错误，语句就报那个错误，和原版 SQLite 一样。

## 会改数据的 SQL {#sql-that-changes-data}

允许 SQL 写的时候，由规则说它能写哪里：

```go
// notesOnly 让 SQL 读每张表，只能改 notes 的行。
func notesOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "notes" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

把它交给 `sqlite.Open("app.db", sqlite.WithAuthorizer(notesOnly), sqlite.WithLimit(sqlite.LimitAttached, 0), sqlite.WithDefensive())`。`notes` 上的触发器要是写了别的表，这次写也要问，`trigger` 里是触发器的名字，按这套规则会失败。SQL 可以改数据的时候，让它改一份副本往往更合适：见[外面还要加什么](#what-to-put-around-it)。

### 会触发队列和 cdc 触发器的写入 {#writes-that-fire-the-triggers-of-the-queue-and-cdc}

用 [`cdc.Watch`](../queue-and-changes/cdc.zh-CN.md) 监视的表带着触发器，它们往队列的表里写一条消息，队列的触发器再写出把消息交给各个订阅的那些行。SQLite 会就这一切问 authorizer，`trigger` 里是触发器的名字。所以像 `notesOnly` 这样只允许写一张表的规则，会让对被监视的表的每次写入都以 `not authorized` 失败。你自己写的、用 `INSERT INTO _liustack_queue` 发布消息的触发器也一样。

最省事的规则，是按名字放行驱动的触发器做的一切。这些名字都以 `_liustack_` 开头：

```go
// ordersOnly 让 SQL 读每张表，只能改 orders 的行，orders 是用 cdc.Watch
// 监视的表。cdc 和队列的触发器写的东西也会被问到，规则让它们通过。
func ordersOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	if strings.HasPrefix(trigger, "_liustack_") {
		return sqlite.AuthAllow, nil
	}
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "orders" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

规则要把放行的东西一样样点名时，对被监视的表的一次写入，用默认表名（`queue.Table` 会改它们）需要这些：

| 什么 | 名字 |
| --- | --- |
| 触发器 | cdc 的 `_liustack_cdc_<表名的 hex>_ins`、`_upd` 和 `_del`，队列的 `_liustack_queue_fanout` 和 `_liustack_queue_logged`。删消息或删它们的行时，还会触发 `_liustack_queue_done`、`_liustack_queue_gone` 和 `_liustack_queue_keyfreed`。 |
| 写的表 | `_liustack_queue`（插入，以及更新 `logged` 和 `nonce`）和 `_liustack_queue_deliveries`（插入）。 |
| 读的表 | `_liustack_queue`（`id`、`queue`、`run_at`）、`_liustack_queue_subs`（`queue`、`sub`）、`_liustack_queue_queues`（`queue`、`retain`、`no_default`），以及被监视的表。 |
| 函数 | cdc 的触发器里的 `json_object`、`hex`、`typeof`、`julianday` 和 `round`，以及触发器 `_liustack_queue_logged` 里的 `random`。 |

这样的数据库还有两点：

- **触发器嵌套两层，** 所以 `sqlite.WithLimit(sqlite.LimitTriggerDepth, n)` 的 `n` 要 2 或更大。是 1 的话，对被监视的表的写入会因为触发器嵌套太深而失败，`queue.New` 也会拒绝这个数据库（见[这几张表](../queue-and-changes/queue.zh-CN.md#the-tables)）。
- **队列本身跑在你程序自己的 `*sql.DB` 上：** `Consume`、`Follow` 等等都不用带 authorizer 的数据库（见[每个 option 的代价](#what-each-option-costs)）。

## 每个 option 的代价 {#what-each-option-costs}

- **有 authorizer，这个数据库就不再合并提交。** 它的连接从不和别的连接合并写（[合并提交](../how-it-works/group-commit.zh-CN.md)）：每个写照样排队等写锁，然后各自提交，很多写同时来的时候会慢一些。驱动也不替它们留着准备好的写（[语句缓存](../how-it-works/query-cache.zh-CN.md)）。读的开销不变。
- **上限和 defensive 模式不影响合并，** `LimitVDBEOp` 除外：超过它，SQLite 会把语句当成内存不足报错，这会让同一批里别的写一起失败，所以设了它的数据库从不合并。
- **`replica.Start` 和 `queue.New` 不收带 authorizer 的数据库，** 在这种数据库的事务里调 `PublishTx` 也会被拒绝。给它们程序自己的那个 `*sql.DB`。这个文件照样在复制，经过带 authorizer 的数据库写的东西也在内。
- **`sqlite.Register` 不收这几个 option。** 给了，它们就会管程序打开的每个数据库。这样的 `Register` 之后建的 connector 会失败。把它们交给 `sqlite.Open` 或 `sqlite.NewConnector`。
- **`WithLimit` 有下限，** 因为驱动自己要跑一些语句，SQLite 还要为这些语句读 schema。低于下限的值它不收：

  | 上限 | 最低值 |
  | :-- | --: |
  | `LimitSQLLength` | 71 |
  | `LimitVDBEOp` | 42 |
  | `LimitLength` | 30（更低的值 SQLite 会提到 30），文件里的数据库还要到它完整路径的长度加 21（见下） |
  | `LimitColumn` | 5 |
  | `LimitExprDepth` | 1 |
  | `LimitSchema` | 1 |

  别的上限就算设成 0，也挡不住这些语句。

- **`LimitAttached` 设成 0，会拒绝 `VACUUM` 和 `VACUUM INTO`。** `LimitLength` 设得小，`VACUUM INTO` 也会失败，报 `out of memory` 或 `string or blob too big`，因为 SQLite 为它自己跑的语句比这个上限长。报了 `out of memory` 以后，驱动会让这条连接退役。它会明明白白地报错，从不把一份不完整的副本说成做完了。`VACUUM` 和 `VACUUM INTO` 在程序自己的 `*sql.DB` 上跑。
- **文件里的数据库，`LimitLength` 至少要到它完整路径的长度加 21。** 一个事务要是占着两个以上不在 WAL 模式的数据库（主数据库也算），提交时 SQLite 要按这个路径起一个文件名，比路径长 20 字节，超过 `LimitLength`，`COMMIT` 就报 `out of memory`。驱动跑的 `BEGIN IMMEDIATE` 会占着每个挂载的数据库，所以任何事务都可能碰上，什么都没写的也一样。事务会不会占着两个这样的数据库，要看 SQL 怎么写，所以只要数据库在文件里，驱动就不收更低的 `LimitLength`：连接打不开，不管它挂了什么。

## SQLite 留着的口子 {#what-sqlite-leaves-open}

下面这些来自 SQLite 本身，驱动不改它们。有 option 能帮上忙的，条目里会说是哪个：

- **`mode=ro` 挡不住 `ATTACH`。** 只读的连接照样能以读写方式打开别的文件，或者它自己的文件。把 `LimitAttached` 设成 0，或者拒绝 `ActionAttach`。只设上限、不设 authorizer，这个数据库的写还能合并。
- **SQL 自己能关掉 `query_only`，** 用 `PRAGMA query_only=0`，除非 authorizer 拒绝这个 PRAGMA。
- **不管哪种 `BEGIN`，SQLite 告诉 authorizer 的都是 `BEGIN`。** 放行普通 `BEGIN` 的规则，也就放行了 `BEGIN IMMEDIATE` 和 `BEGIN EXCLUSIVE`。在能写的连接上，它们马上拿走文件的写锁，一直拿到事务结束。在你自己拿着的 `sql.Conn` 上，就是拿到它关闭或者回到连接池为止，这期间程序自己的写只能等，等不到就报 `database is locked`。`query_only` 和 `mode=ro` 能挡住这个（见上文）。
- **`ATTACH` 只有在文件名是 SQL 里写死的字符串时，才把文件名告诉 authorizer。** 文件名是参数或者表达式（`'/data/' || 'x.db'`）时，`arg3` 是空的。所以不要按文件名放行 `ATTACH`。
- **`USING` 或 `NATURAL JOIN` 里比较的列不会报给 authorizer。** 被你的规则拒绝、或者读成 NULL 的列，join 照样能拿来比较。
- **生成列里的函数调用，只在建这张表的 `CREATE TABLE` 跑的时候问。** 表已经存在时 SQLite 读它的 schema 不问，语句读这一列不问，`ALTER TABLE ... ADD COLUMN` 加一列生成列也不问。所以规则之前建的表，或者别的程序建的表，不管你的规则怎么说都会调用它的函数。规则放行了 `ActionAlterTable`，用它加出来的列也一样。`PRAGMA trusted_schema=OFF`（名字里写 `_pragma=trusted_schema(0)`）照样会拒绝 schema 里没标 `Innocuous` 的函数，但拒绝的是整个数据库：SQLite 读不了 schema，用到这个库任何一张表的语句都会报 `malformed database schema`。
- **规则要是拒绝了 FTS5 或 R\*Tree 在自己的表上跑的一部分东西，可能弄坏这些索引。** R\*Tree 内部的一次写被拒绝，比如删它 `%_node` 表里的行，可能让它只做了一半，之后往里 `INSERT` 不报错，索引却是错的（`rtreecheck` 能查出来）。直接用 SQLite 也一样。用这样的规则时，放行这些模块在每个虚拟表旁边建的那些表，或者不让 SQL 用 FTS5 和 R\*Tree 的表。
- **SQLite 用多少内存没有上限。** SQLite 自己的堆上限在这个构建里不起作用，SQLite 的内存又在 Go 堆之外，所以 `GOMEMLIMIT` 不算它。`LimitLength` 管的是一个字符串或 BLOB，不是一次查询。

## SQLite 和驱动怎么问 {#how-sqlite-and-the-driver-ask}

- **SQLite 在一条语句底下准备的东西也都要问：** 写触发的触发器、视图读的表、FTS5 和 R\*Tree 在自己的表里读写的东西。FTS5 计算 `MATCH` 时自己会跑 `PRAGMA data_version`，所以拒绝所有 PRAGMA 的规则会让每个 `MATCH` 都失败。`NeededByDriver` 放行这次读。
- **`BeginTx`、`Commit` 和 `Rollback` 也要问，** 动作是 `ActionTransaction`，`arg3` 是 `BEGIN`、`COMMIT` 或 `ROLLBACK`。拒绝它们，事务就用不了。`sqlite.NeededByDriver` 说该放行什么：事务，还有读 `data_version`。放行事务，SQL 自己也能开始和结束事务。它跑的普通 `BEGIN` 在事务写之前不拿写锁，`BEGIN IMMEDIATE` 则马上拿（见上文）。
- **事务没结束时，驱动用一个不问 authorizer 的 `ROLLBACK` 结束它：** 带着事务回到连接池的连接、失败的 `Commit`、被规则拒绝的 `Rollback`（这次调用照样拿到拒绝的错误）。只有这一条语句不问，所以任何规则都拦不住它。规则忽略的 `COMMIT` 什么都不做，`Commit` 会失败并回滚。SQL 自己跑的 `COMMIT` 或 `RELEASE` 被规则忽略，就什么都不做，和直接用 SQLite 一样。
- **同一条语句，authorizer 可能被问不止一次。** schema 变了以后 SQLite 会重新准备语句，驱动也会把有些语句准备两次。驱动留着的语句（[语句缓存](../how-it-works/query-cache.zh-CN.md)）再跑的时候不再问。所以同样的参数要一直给同样的回答。它会在数据库的任何一条连接上跑，可能好几个 goroutine 同时跑，而且不能用这个数据库。
- **SQLite 读每个 schema 用的是它自己拼的 SQL，这些 SQL 也受上限管。** 读挂上的数据库时，这条 SQL 是 42 字节加上数据库的名字。超过 `LimitSQLLength` 就读失败，超过 `LimitLength` SQLite 干脆什么 schema 都不读，也不报错，它的表就找不到了，`CREATE TABLE` 还会在文件里再建一张同名的表。设了这两个上限之一，驱动就拒绝名字长到超出上限的挂载：在 `WithInit` 里，这条连接打不开，在你的 SQL 里，`ATTACH` 会失败，数据库会被重新卸下。名字不超过 27 字节、又不含引号的，一定够短。SQLite 拼 SQL 时会把每个引号写成两个。
- **管 schema 里能放多少东西的上限**（`LimitSchema`、`LimitTriggerSteps`，以及 `CREATE` 语句会碰到的上限）在 SQLite 读 schema 时检查：文件超过了，这个数据库的每条语句都会失败。

## 外面还要加什么 {#what-to-put-around-it}

option 决定的是 SQLite 怎么处理一条语句，决定不了这个进程还能碰到什么。在它们外面，按你的程序挑合适的：

- **一个只看得见这个文件的进程或容器。** 让 SQL 在单独的进程或容器里跑，里面只有这个文件，没有你别的东西，并且限制它的内存和 CPU。内存的上限可以从这里来（见上文）。
- **每次调用都有截止时间，** 像 `ask` 那样，读的行数也要有上限。一次很长的读还会让 WAL 没法从头开始写，这期间它会一直变大（[WAL 越涨越大](wal-growth.zh-CN.md)）。
- **合适的时候，给它数据的副本，而不是正在用的文件。** 在程序自己的 `*sql.DB` 上跑 `VACUUM INTO 'copy.db'`，不用停下程序就能写出一份完整的副本。把副本打开给 SQL 用，它做了什么都只留在副本里。用户上传的文件，就打开那个文件，不要打开程序在用的文件，而且放在那个单独的进程里，再读一读 SQLite 对不是你建的数据库文件的建议（[sqlite.org/security.html](https://sqlite.org/security.html)）。
- **其余的事用程序自己的 `*sql.DB`：** 它自己的写、复制和队列。
