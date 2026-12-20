---
summary: '怎么让 Laravel for Go 应用跑在这个驱动上：替换 go.laravel.com/db/sqlite 的 db.Driver、应用会有什么变化、Laravel 的 database 队列跑在它上面、在 Web 进程里跑 queue 包、测试、和 Laravel 自带的 SQLite 驱动比有多快，以及限制'
description: '让 Laravel for Go 应用改用这个驱动而不是 go.laravel.com/db/sqlite，并在它的数据库队列和 queue 包之间做选择。'
audience: app
order: 6
translatedFrom: ed12e5b0e6b7
read_when:
  - 用 SQLite 做 Laravel for Go（go.laravel.com）应用
  - 想把 Laravel for Go 应用从 go.laravel.com/db/sqlite（modernc）换到这个驱动
  - 在 Laravel for Go 应用里，要在 Laravel 的 database 队列和 queue 包之间选一个
  - Laravel for Go 应用启动时 panic，报 "sql: Register called twice for driver sqlite"
  - 被问到 Laravel for Go 应用用这个驱动有多快，或者其中多少是连接池的功劳
---

# 让 Laravel for Go 跑在这个驱动上 {#laravel-for-go-on-this-driver}

[Laravel for Go](https://laravel.com/go/docs)（`go.laravel.com`）自带一个 SQLite 驱动，底下是 modernc.org/sqlite。这一页用你自己写的大约 70 行代码，把它换成这个驱动。你的查询、模型、迁移和测试都不用改。会变的是：

- 多个请求同时在事务外做的写会一起提交（[合并提交](../how-it-works/group-commit.zh-CN.md)），每次调用照样等自己的提交完成才返回。
- 服务里的写者排队等，不会报 `database is locked`（[database-is-locked.zh-CN.md](database-is-locked.zh-CN.md)）。
- 后台任务可以留在同一个文件里。Laravel 的 `database` 队列原样就能跑在这个驱动上，[queue 包](../queue-and-changes/queue.zh-CN.md)可以直接在 Web 服务里跑，不用 Redis，也不用单独的 worker 进程。
- 应用照样能用 `CGO_ENABLED=0` 编成一个静态二进制文件，也照样能交叉编译。

这里的每一项都在一个真实的应用里验证过：应用从 [laravel/go](https://github.com/laravel/go) 建出来，`go.laravel.com` 用的是它锁定的 v0.2.0，Go 1.27.4，linux/amd64，驱动分别用 v0.5.0 和提交 `068fecc`。验证了迁移、查询构造器、应用自带的测试、用 `queue:work` 跑的 Laravel 队列，以及在服务里跑的 queue 包。这一页的每段代码都出自那个应用。

## 换驱动 {#swap-the-driver}

不要 import `go.laravel.com/db/sqlite`。它 import 了 modernc.org/sqlite，后者注册的名字和这个驱动一样，也叫 `sqlite`，两个都 import 的程序一启动就 panic，报 `sql: Register called twice for driver sqlite`。改成给 Laravel 一个你自己的 `db.Driver`：

```sh
go get github.com/liustack/sqlite
```

```go
// bootstrap/sqlite.go
package bootstrap

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/liustack/sqlite"
	"go.laravel.com/db"
)

// sqliteDriver 用 github.com/liustack/sqlite 打开 sqlite: 开头的 URL。
type sqliteDriver struct{}

func (sqliteDriver) Schemes() []string { return []string{"sqlite"} }

// Open 打开 cfg.URL 指的文件（相对路径按应用根目录算），并打开外键。
// 别的 PRAGMA 写在 URL 里，比如
// sqlite:storage/database.sqlite?_pragma=synchronous(normal)。
func (sqliteDriver) Open(cfg db.Config) (*sql.DB, db.Dialect, error) {
	if len(cfg.Init) > 0 {
		return nil, 0, errors.New("sqlite: put PRAGMAs in the URL as _pragma=name(value), not in Init")
	}
	path, query, _ := strings.Cut(strings.TrimPrefix(cfg.URL[len("sqlite:"):], "//"), "?")
	if path != ":memory:" && !filepath.IsAbs(path) && cfg.BasePath != "" {
		path = filepath.Join(cfg.BasePath, path)
	}
	dsn := path + "?_pragma=foreign_keys(1)"
	if query != "" {
		dsn += "&" + query
	}
	pool, err := sqlite.Open(dsn)
	if err != nil {
		return nil, 0, err
	}
	return pool, db.SQLite, nil
}

func (sqliteDriver) Failure(err error) db.Failure {
	var e *sqlite.Error
	if !errors.As(err, &e) {
		return db.OtherFailure
	}
	switch e.ExtendedCode() {
	case sqlite.CONSTRAINT_UNIQUE, sqlite.CONSTRAINT_PRIMARYKEY:
		return db.UniqueViolation
	case sqlite.CONSTRAINT_FOREIGNKEY:
		return db.ForeignKeyViolation
	case sqlite.CONSTRAINT_CHECK:
		return db.CheckViolation
	}
	switch e.Code() {
	case sqlite.BUSY, sqlite.LOCKED:
		return db.LockTimeout
	case sqlite.CANTOPEN:
		return db.ConnectionFailure
	}
	return db.OtherFailure
}

func (sqliteDriver) Code(err error) string {
	var e *sqlite.Error
	if !errors.As(err, &e) {
		return ""
	}
	return strconv.Itoa(e.ExtendedCode())
}
```

在 `bootstrap/app.go` 里用它替掉 `postgres.Driver`（那个 import 也删掉）：

```go
Drivers: []db.Driver{sqliteDriver{}},
```

把 `.env` 里的 `DATABASE_URL` 指向一个文件，文件所在的目录要已经存在，然后跑迁移：

```ini
DATABASE_URL=sqlite:storage/database.sqlite
```

```sh
go run . migrate
```

Laravel 自带驱动建出来的数据库文件，原样就能打开，不用转换。

## 驱动给应用带来的变化 {#what-the-driver-changes-for-the-app}

- **设置和 Laravel 的驱动一样。** Laravel 的驱动会打开 WAL，用 `BEGIN IMMEDIATE` 开始事务，等锁最多 5 秒，双引号只当名字用。这些这个驱动自己就会做。外键在 SQLite 和这个驱动里默认都是关的，所以 `Open` 在 URL 里把它打开，和 Laravel 的驱动一样。Laravel 把时间写成 UTC 的文本，这个驱动把 `DATETIME` 和 `TIMESTAMP` 列按 UTC 读，所以用不着 Laravel 的 `_timezone` 和 `_time_format` 参数。这个驱动不认识的参数会直接拒绝。
- **连接池用驱动的，不用 Laravel 的。** `sqlite.Open` 最多留 128 个连接。Laravel 默认 10 个，由 `DB_MAX_CONNECTIONS` 设，这个 `Open` 不读它。同时到达的写，要每个都拿到一个连接才能一起提交，所以连接池只有 10 个的话，一次最多合并 10 个。
- **PRAGMA 写在 `DATABASE_URL` 里**，比如 `sqlite:storage/database.sqlite?_pragma=synchronous(normal)`，每个新连接都会执行。一个连接执行了会改设置的 PRAGMA，余下的一辈子都不再参加合并提交。`cfg.Database.Init` 正是这样在每个连接上执行它的语句，所以 `Open` 拒绝它。
- **每个 `db.Transaction` 在 `BEGIN` 时就拿写锁。** Laravel 开的每个事务都按会写来开，所以它要等排在前面的写，并且一直拿着锁到 `COMMIT`。用 Laravel 的驱动时也是这样。事务要短，不要只为了读去开事务。事务外的单条语句，比如查询构造器的 `Update` 或 `InsertGetID`，正是合并提交会合并的那种。
- **错误。** `db.FailureOf(err)` 给出的类别和用 Laravel 的驱动时一样：`UniqueViolation`、`ForeignKeyViolation`、`CheckViolation`，`database is locked` 是 `LockTimeout`。`Code` 给出 SQLite 的[扩展结果码](https://sqlite.org/rescode.html)，比如违反唯一索引是 `2067`。

查询照 Laravel 的写法写，什么都不用加：

```go
// Show 响应 GET /api/notes/{id}。
func Show(r *web.Request) *web.Response {
	id, err := r.PathInt("id")
	if err != nil {
		return web.Fail(err)
	}
	note, err := db.Table("notes").Find[Note](r, id)
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(note)
}
```

## 后台任务 {#background-jobs}

有两种做法，两种都把任务留在数据库文件里。

| | Laravel 的 `database` 队列 | queue 包 |
| :-- | :-- | :-- |
| 任务在哪跑 | `queue:work`，单独一个进程 | Web 服务里的一个 goroutine |
| 空闲的 worker 多快看到任务 | 下一次去看的时候，默认每 3 秒看一次（`--sleep`） | 同一个进程里马上看到 |
| 和你的写绑在一起 | 在 `db.Transaction` 里调 `queue.Dispatch`，任务在提交之后推进队列 | 提交之后 `Publish`，或者用 `PublishTx` 和写放在同一个事务里 |
| 任务是什么 | 一个带 `Handle` 方法的 Go 类型，有任务链、批次和中间件 | 一段字节，加上你交给 `Consume` 的处理函数 |
| 以后换成 Redis 或 SQS | 代码不用改 | 换不了：队列就在 SQLite 里 |

想用 Laravel 的任务链、批次和中间件，或者以后可能换 Redis，选 Laravel 的队列。想让任务在服务里处理、不要第二个进程，或者想让消息和你的写在同一个事务里提交，选 queue 包。

### Laravel 的 database 队列 {#laravels-database-queue}

原样就能跑在这个驱动上。一个任务，和派发它的处理函数：

```go
// jobs/notify_note.go
type NotifyNote struct {
	NoteID int64
}

func (j NotifyNote) Handle(ctx context.Context) error {
	_, err := db.Table("notes").WhereEq("id", j.NoteID).Update(ctx, db.Values{"notified_at": time.Now()})
	return err
}
```

```go
id, err := db.TransactionValue(r, func(ctx context.Context) (int64, error) {
	id, err := db.Table("notes").InsertGetID(ctx, db.Values{"body": form.Body, "created_at": time.Now()})
	if err != nil {
		return 0, err
	}
	// 在事务里，Laravel 等事务提交了才把任务推进队列。
	_, err = queue.Dispatch(ctx, jobs.NotifyNote{NoteID: id})
	return id, err
})
```

把 `NotifyNote{}` 加进 `jobs.All`，在服务旁边跑 `go run . queue:work`。worker 是写同一个文件的第二个进程，所以它不在这个驱动在每个进程里排的写者队伍里。两个进程在 SQLite 自己的锁那里碰头：见下面的[多个进程](#several-processes)。

### 在 Web 服务里跑 queue 包 {#the-queue-package-in-the-web-server}

队列把消息存在两张表里，`_liustack_queue` 和 `_liustack_queue_subs`，第一次用的时候建。不要用 `queue.Table` 把它们叫成 `jobs`，那是 Laravel 的表。

在你的 services 上，每个名字留一个 `*queue.Queue`，第一次要的时候建：

```go
// services/services.go
package services

import (
	"context"
	"errors"
	"sync"

	"github.com/liustack/sqlite/queue"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
)

type Services struct {
	queues *queues
}

type queues struct {
	mu   sync.Mutex
	open map[string]*queue.Queue
}

func New(env *config.Env, app *laravel.App) Services {
	return Services{queues: &queues{open: map[string]*queue.Queue{}}}
}

func From(ctx context.Context) *Services {
	return laravel.ServicesOf[*Services](ctx)
}

// Queue 给出应用数据库文件里叫 name 的队列，第一次时建好它的表。
func (s *Services) Queue(ctx context.Context, name string) (*queue.Queue, error) {
	if db.From(ctx).InTransaction() {
		// 队列在它自己的连接上写，会一直等这个事务的写锁。
		return nil, errors.New("services: use the queue outside a transaction, as in db.AfterCommit")
	}
	s.queues.mu.Lock()
	defer s.queues.mu.Unlock()
	if q, ok := s.queues.open[name]; ok {
		return q, nil
	}
	q, err := queue.New(ctx, db.From(ctx).Pool(), name)
	if err != nil {
		return nil, err
	}
	s.queues.open[name] = q
	return q, nil
}
```

`db.From(ctx).Pool()` 就是 `Open` 建的那个 `*sql.DB`。检查事务是因为队列在它自己的连接上写：在 `db.Transaction` 里面，这次写会等事务拿着的写锁，一直等到 `busy_timeout`。

**事务提交了再发布**，用 `db.AfterCommit`：

```go
id, err := db.TransactionValue(r, func(ctx context.Context) (int64, error) {
	id, err := db.Table("notes").InsertGetID(ctx, db.Values{"body": form.Body, "created_at": time.Now()})
	if err != nil {
		return 0, err
	}
	return id, db.AfterCommit(ctx, func(ctx context.Context) error {
		q, err := services.From(ctx).Queue(ctx, "notes")
		if err != nil {
			return err
		}
		return q.Publish(ctx, []byte(strconv.FormatInt(id, 10)))
	})
})
```

进程要是在提交之后、`Publish` 之前死掉，这条消息就丢了，`queue.Dispatch` 的任务也一样。`Publish` 失败的话，笔记照样已经提交，`db.Transaction` 会把错误报告出去，而不是返回它。不在事务里时，直接调 `Publish`。

**消息必须和写一起提交时**，在 `database/sql` 的事务里用 `PublishTx`。它加入不了 `db.Transaction`，因为 Laravel 不把它的 `*sql.Tx` 给出来，所以这个事务里的写是直接写 SQL：

```go
q, err := services.From(r).Queue(r, "notes")
if err != nil {
	return web.Fail(err)
}
tx, err := db.From(r).Pool().BeginTx(r, nil)
if err != nil {
	return web.Fail(err)
}
defer tx.Rollback()
var id int64
err = tx.QueryRowContext(r, `INSERT INTO notes (body, created_at) VALUES (?, CURRENT_TIMESTAMP) RETURNING id`, form.Body).Scan(&id)
if err != nil {
	return web.Fail(err)
}
if err := q.PublishTx(r, tx, []byte(strconv.FormatInt(id, 10))); err != nil {
	return web.Fail(err)
}
if err := tx.Commit(); err != nil {
	return web.Fail(err)
}
return web.Created(map[string]int64{"id": id})
```

这样就不会有笔记没有消息，也不会有消息对应一条回滚掉的笔记。

**在服务里处理消息**，做成一个只有服务才跑的 tick：

```go
// outbox/outbox.go
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/liustack/sqlite/queue"
	"go.laravel.com/db"

	"app/services"
)

// Consume 处理消息，直到进程被要求停下。它作为服务的一个 tick 跑，
// 所以它返回一秒后，Laravel 会再启动它。
func Consume(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// 第一个信号之后，第二个信号直接结束进程，和 serve 一样。
	context.AfterFunc(ctx, stop)

	q, err := services.From(ctx).Queue(ctx, "notes")
	if err != nil {
		return err
	}
	err = q.Consume(ctx, notify, queue.OnError(func(err error) {
		slog.ErrorContext(ctx, "queue notes", "err", err)
	}))
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil // 被要求停下
	}
	return err
}

func notify(ctx context.Context, m *queue.Message) error {
	id, err := strconv.ParseInt(string(m.Body), 10, 64)
	if err != nil {
		return queue.NoRetry(err)
	}
	_, err = db.Table("notes").WhereEq("id", id).Update(ctx, db.Values{"notified_at": time.Now()})
	return err
}
```

```go
// bootstrap/app.go，写在 laravel.Options 里
Ticks: []laravel.Tick{{
	Name:        "outbox",
	Every:       time.Second,
	Immediately: true,
	When:        laravel.Host.IsServer,
	Run:         outbox.Consume,
}},
```

处理函数拿到的 context 里带着你的应用，所以它像任务一样用 `db.Table`。Laravel 要等关停超时用完（默认 20 秒）才取消 tick 的 context，所以 `Consume` 自己听停止信号。收到 `SIGTERM` 后，它不再取新消息，给正在跑的处理函数最多 8 秒，把手里拿着的消息还回去，然后返回。之后 Laravel 关掉数据库。处理失败的消息过一会儿再跑，取了 20 次还没处理掉就成为死信：规则见 [queue.zh-CN.md](../queue-and-changes/queue.zh-CN.md)。

## 测试 {#tests}

应用的测试照常跑。Laravel 的 `RefreshDatabase` 给每个测试打开一个 `sqlite::memory:`，这个 `Open` 给它一个一直开着的连接。每个测试在一个事务里跑，跑完回滚。

queue 包在那里跑不了：它要一个文件，而且它的写会等那个事务。在测试里，`Services.Queue` 马上返回它的错误，在 `db.AfterCommit` 里发布的路由照样会响应，错误被报告出去。没有那个检查的话，这样的请求会一直等到路由超时。要测处理函数做了什么，直接调用它背后的代码。新应用的测试里，Laravel 的队列是 `sync`，任务一派发就跑。

## 多个进程 {#several-processes}

Laravel 把 `queue:work`、调度器和 `migrate` 作为服务旁边的进程来跑。驱动不报 `database is locked` 的保证，只在一个进程里成立：进程里的写者按顺序排队。进程之间只有 SQLite 的锁。当每个进程都是这同一个二进制文件时，碰到锁被占着的写者每毫秒试一次，在对方下一次停顿时进去，所以每个进程里的短事务都能过去。一个进程里的长事务，比如重建一张大表的迁移，会让别的进程的写一直等，等过 `busy_timeout` 的就报 `database is locked`。怎么让它们短，见 [database-is-locked.zh-CN.md](database-is-locked.zh-CN.md#when-it-can-still-come) 和 [migrations.zh-CN.md](migrations.zh-CN.md)。用 queue 包在服务里处理任务，就少了一个写这个文件的进程。

## 速度 {#speed}

在一个和上面一样的应用里测，编两次，只换驱动：一次用 Laravel 自带的驱动（modernc.org/sqlite v1.62.0，连接池用 Laravel 的 10 个），一次用上面的 `Open`（这个驱动的提交 `068fecc`，128 个连接）。两个驱动打开文件时都是 WAL 模式、`synchronous=FULL`。机器是 GCP 的 AMD EPYC 7B13，4 个 vCPU，Go 1.27.4，Laravel for Go v0.2.0。服务绑在 2 个核上，压测程序绑在另外 2 个核上，用长连接，先热身 2 秒，再测 10 秒。每格是 5 轮的中位数，每轮两个驱动轮流先测，没有一个请求失败。

每秒请求数，括号里是响应时间的 99 分位，单位 ms：

| 请求 | 连接数 | 这个驱动 | Laravel 自带的驱动 |
| :-- | --: | --: | --: |
| `GET`，按主键读一行（`Find`） | 1 | 5,166 (0.35) | 4,333 (0.41) |
| | 64 | 17,407 (30) | 13,001 (35) |
| | 256 | 17,408 (192) | 13,428 (259) |
| `POST`，插入一行（`InsertGetID`） | 1 | 1,356 (1.1) | 671 (2.0) |
| | 64 | 13,830 (9.9) | 750 (429) |
| | 256 | 12,430 (48) | 760 (1,490) |
| 混合，9 个 `GET` 配 1 个 `POST` | 1 | 4,067 (0.85) | 2,787 (1.7) |
| | 64 | 13,775 (37) | 6,371 (48) |
| | 256 | 14,540 (158) | 6,449 (177) |

从 16 个连接起，不管用哪个驱动，读都让服务的 2 个核忙到 97% 到 99%，所以连接再多也不会更快。混合请求在 64 个连接时，用这个驱动服务用掉 85% 的核，用 Laravel 自带的驱动只用掉 52%：那边是插入在互相等。

**连接池和合并提交。** 另外测了 5 轮，每个驱动各用 10 个和 128 个连接。64 个连接插入时，这个驱动 10 个连接每秒 7,146，128 个连接 13,538，Laravel 自带的驱动 10 个连接 768，128 个连接 731。所以连接池一样都是 10 个时，这个驱动每秒插入的行数是对方的 9 倍。其中 2 倍在只有一个连接时就有（上面的 1,356 对 671），剩下的大约 4.6 倍是合并提交：同时在等的插入一起提交。128 个连接再让它翻一倍（1.9 倍），因为一批里只能装拿到了连接的写。Laravel 自带的驱动连接多了也不会更快：用 128 个连接时，5 轮里 64 个连接的插入有 5 个、256 个连接的插入有 142 个、256 个连接的混合请求有 8 个报了 `database is locked`。混合请求用这个驱动时，连接池大小没有影响（10 个连接每秒 13,560，128 个连接 13,806）。

**任务。** 5,000 个什么都不做的任务，先用 16 个 goroutine 发布，再用 10 个 worker 处理。下表是从第一个发布到最后一个任务处理完，每秒处理的任务数，Laravel 的队列算上了启动 `queue:work` 的时间：

| 队列 | `synchronous=FULL` | `synchronous=NORMAL` |
| :-- | --: | --: |
| Laravel 的 `database` 队列，用 Laravel 自带的驱动 | 176 | 1,902 |
| Laravel 的 `database` 队列，用这个驱动 | 735 | 4,035 |
| queue 包 | 2,341 | 13,252 |

在 URL 里设 `synchronous=NORMAL` 时，256 个连接插入，这个驱动每秒 12,495，Laravel 自带的驱动 6,954。在 2 个核上，连接数到 64 及以上时，这个驱动用 `NORMAL` 插入并不比用 `FULL` 快：提交不再等磁盘，等着合并的插入就少了（64 个连接时一次提交大约 1.4 个插入，`FULL` 时是 18 个），每个插入花的 CPU 更多，而 CPU 正是瓶颈。

两个驱动在 Laravel 之外比起来怎么样，见 [README](../../README.zh-CN.md#基准测试) 和 [benchmarks.zh-CN.md](../performance/benchmarks.zh-CN.md)。

## 限制 {#limits}

- **Laravel for Go 还在 beta。** 1.0 之前的版本可能改 API，上面的 `db.Driver` 是照着 v0.2.0 写的。以后的版本可能要跟着改。
- **`PublishTx` 加入不了 `db.Transaction`。** 要么提交之后再发布，要么像上面那样在 `database/sql` 的事务里写。
- **`DB_MAX_CONNECTIONS` 和 `cfg.Database.Init` 不起作用。** 连接池在 `Open` 里的 `*sql.DB` 上改，PRAGMA 写在 URL 里。
- **只读副本用不上。** SQLite 是一台机器上的一个文件，打开它的每个进程都要在那台机器上。
- **queue 包不是 Laravel 的队列。** 它的消息不是 `jobs.All` 里的任务，`queue:failed` 等队列命令看不到它们，它的死信要用它自己的 `Dead`、`Requeue` 和 `Delete` 来看。
