---
summary: '怎么用 queue 包把消息队列放在数据库里：和你自己的写入一起发布、用 Consume 处理消息、处理失败或进程死掉时消息会怎样、死信、订阅、处理完后继续留着消息、用 Follow 按位置顺序读、队列留什么留多久，以及它的限制'
description: '在 SQLite 数据库里保存消息队列：用自己的写入发布，用 Consume 处理，并知道处理函数失败时消息会怎样。'
audience: app
order: 1
translatedFrom: 52ef62b39d69
read_when:
  - 想把活儿丢到后台去做（发邮件、调 webhook、调别的服务），又不想上 Redis 或消息中间件
  - 想等程序的某次写入提交了才开始干活
  - 想把一个事件发给程序里的好几个部分
  - 想让缓存、索引或副本跟着一串消息保持一致，或者想从某个位置起按顺序读消息（Retain、Last、Follow、ErrGap）
  - 想让程序的每个进程都收到每条消息，而 Consume 只把每条消息给其中一个进程
  - 被问到队列保证什么，或者进程死掉时消息会怎样
  - 想更快清掉一大批积压的消息（Prefetch）
  - 要处理 Consume 的错误（OnError），或者被问到 Consume 什么时候返回、返回了该怎么办
  - 改 queue/、internal/queuehook 或 writer.go 里的信号
---

# Go 里用 SQLite 做任务队列：不用 Redis 的后台任务 {#a-job-queue-in-sqlite-for-go-background-jobs-without-redis}

`queue` 包把消息存在你的数据库里，用来做那些不该让请求等着的活儿：发邮件、调 webhook、调别的服务。你发布一条消息，你给的处理函数在后台把它做掉。处理函数失败了，队列过一会儿再跑一遍。进程死了，下一个进程接着处理。一直失败的消息会被放到一边成为死信，等你来看。

发布了的消息和你数据库里任何一次提交一样牢靠：崩溃和发版都不会丢它，`synchronous=FULL`（默认值）时断电也不会丢。它可以和你自己的写入在同一个事务里发布，所以你的写入在，它就在，你的写入不在，它也不在。不用另外跑一个消息中间件，队列和你的数据在同一个文件里，所以也在同一份备份和同一份[副本](../backup/replication.zh-CN.md)里。

队列还可以在消息处理完以后再留一阵子，任何进程都能从自己手里的位置起按顺序读它们，让缓存或索引跟着消息保持一致（见[留着消息，按顺序读](#keep-messages-and-read-them-in-order)）。

## 用法 {#use}

```go
q, err := queue.New(ctx, db, "emails")
if err != nil {
	return err
}

// 在某个请求里：
if err := q.Publish(ctx, []byte("ada@example.com")); err != nil {
	return err
}

// 在一个和程序同寿命的 goroutine 里：
err = q.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
	return send(ctx, string(m.Body)) // nil：处理完了。error 或 panic：过一会儿再来
})
```

`db` 是用 `sqlite.Open("app.db")`（或 `sql.Open("sqlite", "app.db")`）打开的数据库，`"emails"` 是队列的名字。包是 `github.com/liustack/sqlite/queue`。`New` 第一次用的时候建好队列的表。`Consume` 把每条消息交给处理函数，最多同时 10 条，每条一个 goroutine，直到 ctx 结束。

大多数程序要的就这些。这一页剩下的部分讲它周围会发生什么。

## 让 Consume 跟着程序跑 {#run-consume-with-the-program}

`Consume` 会一直阻塞到 ctx 结束。把它放进一个 goroutine 里跑，程序关数据库之前先等它返回：

```go
// run 用 h 处理 q 里的消息，直到 ctx 结束，比如程序被要求停下的时候
// （signal.NotifyContext）。
func run(ctx context.Context, q *queue.Queue, h func(context.Context, *queue.Message) error) error {
	consumed := make(chan error, 1)
	go func() {
		consumed <- q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
	}()

	// 程序的其余部分，比如一个会发布消息的 HTTP 服务，
	// 在它们自己的 goroutine 里跑。

	select {
	case err := <-consumed:
		return err // Consume 没法接着干了：数据库被关了，或者订阅被删了
	case <-ctx.Done():
		<-consumed // 处理函数用完了给它们的时间
		return nil
	}
}
```

ctx 结束时，`Consume` 不再取新消息，给处理函数留出做完的时间（见[程序停下的时候](#when-the-program-stops)），然后返回 `ctx.Err()`。它返回以后就不再写任何东西，所以程序可以关数据库了。

`Consume` 只在没法接着干的时候才返回，而且从不返回 nil：

- **ctx 结束了。** 它返回 `ctx.Err()`。
- **选项不对，或者指定了队列没有的订阅。** 它当场返回。改掉这次调用。
- **程序把数据库关了**，而 ctx 还没结束。它返回 `database/sql` 的错误（`sql: database is closed`）。关掉的 `*sql.DB` 上什么都做不了：重新打开它，再起一个 `Consume`，或者停下。
- **它的订阅没了。** 订阅被 `Unsubscribe` 删了，之后又重新声明了也一样。或者 `Consume` 处理的是默认订阅，而队列有了命名订阅，这时的错误和那时新启动一个默认订阅的 `Consume` 得到的一样。不管哪种，`Consume` 都像 ctx 结束时那样停下，然后返回这个错误。它已经没有要处理的东西了：需要的话，给队列现有的订阅起一个 `Consume`。

别的情况都不会让它停下。数据库出错时，比如磁盘满了、读写文件出错、写锁被占太久，`Consume` 过 100 毫秒再试，之后每次等的时间翻倍，最长 5 秒，数据库好了它自己接着干。每个名额都被一个超过 `MaxRun` 还不返回的处理函数占着时，它什么都不取，等到有一个返回再接着干。这两种情况它都通过 [`OnError`](#errors) 和 [`sqlite.Stats`](#stats) 告诉你，不用重启程序。


## 和你自己的写入一起发布 {#publish-with-your-own-write}

`PublishTx` 在你的一个事务里发布。事务提交了消息才在，事务回滚了就永远不会有：

```go
// signUp 存下一个用户和要发给他的欢迎邮件，要么都存下，要么都不存。
func signUp(ctx context.Context, db *sql.DB, q *queue.Queue, email string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() // Commit 之后它什么都不做
	if _, err := tx.ExecContext(ctx, `INSERT INTO users(email) VALUES (?)`, email); err != nil {
		return err
	}
	if err := q.PublishTx(ctx, tx, []byte(email)); err != nil {
		return err
	}
	return tx.Commit()
}
```

不会有存进去了却没有欢迎邮件的用户，也不会有邮件发给一个根本没存进去的用户。数据库外面的队列给不了这一点：程序可能死在两次写入之间。

**在事务里用 `PublishTx`，不要用 `Publish`。** `Publish` 在另一条连接上写，不在这个事务里，所以它要等这个事务结束，而这个事务又在等它。等到数据库的 busy timeout（DSN 没设 `busy_timeout` 时是 5 秒）它就放弃，返回的错误里写着该用 `PublishTx`。这个错误，以及 `Requeue`、`Delete` 和 `Unsubscribe` 等这么久后返回的错误，都能用 [database-is-locked.zh-CN.md](../guides/database-is-locked.zh-CN.md) 里检查过载的办法认出来：用 `errors.As` 取出 `*sqlite.Error`，再看 `Code() == sqlite.BUSY`。

不在事务里的时候，就用 `Publish`：驱动会把它和别的 goroutine 的写入合在一起提交（[合并提交](../how-it-works/group-commit.zh-CN.md)）。它返回 nil 时，消息已经提交了。

## Publish 的选项 {#options-of-publish}

| 选项 | 作用 |
| --- | --- |
| `queue.Delay(d)` | 过了 `d` 这条消息才会被发出去。 |
| `queue.At(t)` | 到了 `t` 这条消息才会被发出去。已经过去的时间就是现在。 |
| `queue.Dedup(key)` | 带这个 key 的消息只有一条进得了队列。队列里已经有这个 key 时，`Publish` 什么都不做，返回 nil。队列从消息发布起就占着这个 key，一直到没有任何订阅还要处理它之后再过 24 小时：它处理完了，或者成了死信被删了，或者它的订阅被删了。 |

```go
// 一天后发提醒，同一个订单不管请求来几次都只发一次：
err = q.Publish(ctx, []byte(orderID), queue.Delay(24*time.Hour), queue.Dedup("remind "+orderID))
```

要让一条死掉的消息再跑一遍，把它放回队列（见[死信](#dead-messages)）。队列还占着它的 key 时，带同一个 key 再发布一次什么都不做。

消息正文最多 1 MiB，超过的话 `Publish` 当场报错。大的数据存进你自己的表，和消息用同一个事务写（`PublishTx`），消息里只放那一行的 ID。

## 一条消息会经历什么 {#what-happens-to-a-message}

`Consume` 把到点的消息发出去，先到点的先发。处理函数运行期间，它的消息为它占着：本进程和别的进程里的 `Consume` 都不会取走它。处理函数返回什么，决定接下来怎样：

| 处理函数 | 这条消息 | 这次取走算不算数 |
| --- | --- | --- |
| 返回 nil | 处理完了，删掉（带 key 的去掉正文，为它的 key 留着）。 | |
| 返回 error，或者 panic | 等一会儿再来。错误会留下，panic 连堆栈一起留。 | 算 |
| 返回 `queue.RetryIn(d)` | 过了 `d` 再来。给暂时没法干活的处理函数用，比如对方服务让它等一等。 | 不算 |
| 返回 `queue.NoRetry(err)` | 马上成为死信，`err` 就是它的错误。给怎么都不会成功的消息用，比如解析不了的。 | |
| 跑过了 `MaxRun`（30 分钟） | 它的 context 被取消。之后它返回什么，照上面几行算，只是 `RetryIn` 也算一次失败。占用到期后（30 秒之内），这条消息可以再被取走。 | 算 |
| 一直没做完：进程死了或者被杀了 | 占用到期后再来，30 秒之内。用了 [`Prefetch`](#prefetch) 时，它结果还没写的消息也一样，先拿着的消息最多再晚 `n` 毫秒。 | 算 |

**等多久。** 第 n 次取走失败以后，消息等 n⁴ 秒，上下浮动 10%，最多 24 小时：第一次后等 1 秒，第二次后 16 秒，第五次后 10 分钟，第十次后 2.8 小时，从第 18 次起每次 24 小时。**取走 20 次都没处理完，消息就成了死信。** 中间 19 次等待加起来大约 5.8 天，所以对方服务停几天，等着它的消息也不会死。

**每次取走都算数**，进程在处理函数返回之前死了也算：每次处理都让进程崩溃的消息，取走 20 次后就不会再来。处理函数一次都没跑过的消息也可能这样，比如每次进程死掉时它都正被 [`Prefetch`](#prefetch) 先拿着：它成了死信，没有丢，`Requeue` 能把它放回来。`m.Attempt` 是这是第几次取走，第一次是 1。被 `RetryIn` 还回来的，停机时还回来的，以及用 [`Prefetch`](#prefetch) 先拿着、没处理就还回来的，都不算。这样还回去只写一次，也只试一次：写失败了（比如数据库正出错的时候），这条消息等占用到期再来，这次取走算数。这次写到占用到期之后才落地（比如磁盘刷盘慢，或者等写锁等了很久），而别的 Consume 已经取走了这条消息时，也是这样：这次取走算数，晚到的这次写什么也不改，那个 Consume 照常处理这条消息。`m.Error` 是上一次取走时的错误，第一次是 `""`。

**一条消息可能被处理不止一次。** 处理函数写的东西，和队列记下「这条处理完了」，不在同一个事务里。处理函数把活儿干完了，队列还没记下，进程就死了，这条消息会再来一次。结果写进去之前，数据库出错的时间比这条消息的占用还长（占用从最近一次续上起算 30 秒，数据库出错时续占用也会失败），这条消息也会再来：队列会一直试着写结果，数据库好了就写进去，前提是这条消息在那之前没被再取走。处理函数的 context 结束了它还接着跑（见下面），这条消息也会再来。处理函数要写成跑第二遍也没有坏处：同一条消息每次来，`m.ID` 都一样。消息只存一份，队列的每个订阅拿到它时 ID 都相同，队列第一次有了命名订阅以后也一样（见[订阅](#subscriptions)）。所以一条消息在一个订阅里的 key 是（`m.Sub`，`m.ID`）这一对。拿这一对当处理函数所写内容的 key，或者当所调服务的幂等 key。只用 ID 不够：两个订阅写同一张表、调同一个服务时，各自会把对方的 key 当成自己已经做完的活儿。

一个会给出上面每种结果的处理函数：

```go
// notify 发出 m 里的 webhook。
func notify(ctx context.Context, m *queue.Message) error {
	var hook struct{ URL, Body string }
	if err := json.Unmarshal(m.Body, &hook); err != nil {
		return queue.NoRetry(err) // 怎么都解析不了：马上成为死信
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, strings.NewReader(hook.Body))
	if err != nil {
		return queue.NoRetry(err)
	}
	req.Header.Set("Idempotency-Key", m.Sub+"/"+strconv.FormatInt(m.ID, 10)) // m 每次来都一样
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err // 等一会儿再来
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		return queue.RetryIn(time.Minute) // 对方让等一等：这次取走不算数
	case resp.StatusCode >= 500:
		return errors.New(resp.Status) // 等一会儿再来
	case resp.StatusCode >= 400:
		return queue.NoRetry(errors.New(resp.Status)) // 同样的请求还会同样失败
	}
	return nil
}
```

**处理函数的 context** 在这些时候结束：

- 到了 `MaxRun`，还有程序要停下的时候。
- 它的消息不再为它占着之后 10 秒之内，也就是消息交给了队列新有的订阅，它的订阅被 `Unsubscribe` 删了，或者它被 `Delete` 删了。这时处理函数返回什么都不会写进去，[`OnError`](#errors) 会收到一个 `*queue.MessageError` 说明这件事。
- 占用到期前 10 秒，如果到那时占用还没能续上，比如数据库出错，或者别的事务占着写锁的时候。续占用失败了会马上再试，之后隔得越来越久，所以程序里占着写锁不到 10 秒的事务不会让它结束。更长的可能会，20 秒以上的一定会。

不管哪种，context 都比占用至少早 10 秒结束，而别的处理函数要等占用到期才会取走这条消息。所以只要处理函数在 context 结束时停下，一条消息就不会被两个处理函数同时处理：把处理函数的 context 传给它调用的每样东西。

## Consume 的选项 {#options-of-consume}

| 选项 | 作用 | 不给时 |
| --- | --- | --- |
| `queue.Workers(n)` | 同时处理几条消息，每条一个 goroutine。不用 `Prefetch` 时，有空名额 `Consume` 才去取消息，所以它手上最多 `n` 条。 | 10 |
| `queue.Prefetch(n)` | 除了 worker 正在处理的，`Consume` 手上最多还能多拿几条消息：先拿着等 worker 的，和处理完了结果还没写的。最多 1000。见 [Prefetch](#prefetch)。 | 0 |
| `queue.MaxAttempts(n)` | 一条消息最多能被取走几次，之后成为死信。 | 20 |
| `queue.MaxRun(d)` | 处理函数最多跑多久，到了就取消它的 context。 | 30 分钟 |
| `queue.OnError(f)` | 一个 `func(error)`，`Consume` 碰到、然后接着往下干的每个错误都交给它：处理函数每次失败和 panic、每条消息成为死信、每个没写进去的结果、数据库每条失败的语句、每个卡住的处理函数。见[错误](#errors)。 | 什么都不报，也不打日志：消息最近一次的错误照样留在表里，其余的 `sqlite.Stats` 里能看到 |

同一个订阅的每个 `Consume` 都给一样的 `MaxAttempts`。要处理某个命名订阅，就在 `q.Subscribe` 给出的 `*queue.Subscription` 上调 `Consume`（见[订阅](#subscriptions)）。`ConsumeDead` 收一样的选项，发出去的是[死信](#dead-messages)，不是活的消息。

## Prefetch {#prefetch}

默认情况下，一个 worker 要等上一条消息的结果落盘了才取下一条，`Consume` 也只替空着的 worker 取消息。所以一个 worker 处理两条消息之间要等两次提交，每次提交都要等一次刷盘。处理函数不花时间的时候，积压清得多快，就看磁盘有多快。

`queue.Prefetch(n)` 让 `Consume` 在 worker 正在处理的消息之外，最多再多拿 `n` 条，`n` 最大 1000：先拿着等 worker 的消息（按到期的先后排队），和处理函数已经返回、结果还没写的消息，两种加起来算。这样 worker 不等上一条的结果写完就去处理下一条，而下一条已经替它取好了。先拿着的消息，消息体加起来最多 16 MiB，它们的占用和正在处理的消息一样会续上。为了保住先后顺序，每条的占用比前一条晚 1 毫秒到期：先拿着的消息，第一次占用最多比 30 秒长 `n` 毫秒，不会更短。

清一批积压、处理函数什么都不做时，每秒处理的消息数（`queue/` 里的 `BenchmarkConsume`），机器是[对比](../performance/queue-compared.zh-CN.md)用的那台：Google Cloud 上 4 核的虚拟机，刷一次盘 0.45 ms。每个数是轮流跑的 10 次里居中的那次：

| Workers | 不用 `Prefetch` | `Prefetch(10)` | `Prefetch(100)` | `Prefetch(1000)` |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 822 | 4,090 | 18,928 | 31,055 |
| 16 | 5,266 | 7,852 | 21,327 | 31,196 |
| 64 | 15,645 | 16,472 | 26,430 | 30,644 |

代价是：

- **崩溃后再来的消息更多。** 进程死了，先拿着的消息和结果还没写的消息，会和跑过处理函数的消息一样，等占用到期再来，30 秒之内（先拿着的最多再晚 `n` 毫秒）。每一条都算一次取走。处理函数已经返回的那些会再跑一遍。所以和不用 `Prefetch` 比，最多多 `n` 条消息再来，最多多 `n` 条被处理两次。
- **别的进程帮不上忙。** 消息在一个进程里等着的时候，别的进程的 worker 闲着也拿不到它们。
- **慢的处理函数会拖住别的消息。** 先拿着的消息要排在正在跑的处理函数后面。
- **让进程崩溃的消息会拖累更多消息。** 每崩一次，进程手上的每条消息都算一次取走，先拿着、一次都没跑过的也算。一条消息每次处理都让进程崩溃的话，和它一起被取走的消息可能每次都跟着它一起再来，崩到第 20 次，和不用 `Prefetch` 比，最多多 `n` 条消息跟着它成为死信。

[`Stats`](#stats) 把这些消息算在 `Held` 里。先拿着等 worker 的消息，在这期间被 `Delete` 删了、随订阅被删了，或者交给了队列新有的订阅，到下一次续占用之前（10 秒之内）仍可能交给处理函数。那个处理函数的 context 随后会结束，它返回什么都不会写进去，和消息走了时正在跑的处理函数一样（[一条消息会经历什么](#what-happens-to-a-message)）。

要清掉一大批积压、而处理函数每条远不到一毫秒时用它。`Prefetch(100)` 是个好起点。worker 越少，快得越多：1 个 worker 时，`Prefetch(10)` 就快了 5 倍，而 64 个 worker 时，不到 100 快不了多少。最大的 1000 还能更快，代价是崩溃后最多 1000 条消息再来。处理函数每条要花几毫秒时，提交只占它们时间的一小部分，多加几个 `Workers` 更管用。

## 程序停下的时候 {#when-the-program-stops}

ctx 结束时，`Consume` 不再取新消息，给正在跑的处理函数最多 8 秒返回（Docker 叫容器停下 10 秒后就强杀）。这段时间里处理函数返回什么，都和平时一样算。之后 `Consume` 取消它们的 context，再给它们 1 秒：

- 这时返回 error 的处理函数，马上把它的消息还回去，返回 `RetryIn(d)` 的过了 `d` 再还。这两种都不算一次取走：是处理函数被叫停了，不是消息失败了。
- `NoRetry` 和 panic 和平时一样算，返回 nil 就是处理完了。
- 一直不返回的处理函数，它的消息继续为它占着，直到占用到期，最多 30 秒，这样就不会有两个处理函数同时处理它。它的 goroutine 会一直留到它返回为止。

用了 `Prefetch` 时，ctx 一结束，先拿着的消息马上用一次写入还回去，这次取走不算数。这次写失败的话，这些消息要等占用到期才会再来，这次取走算数，虽然没有处理函数跑过它们，`OnError` 会为每一条收到一个 `NotGivenBack` 为真的 `*queue.MessageError`。正在写的结果和正在跑的处理函数一样算：`Consume` 在同样的 8 秒和之后的 1 秒里等它们。

然后 `Consume` 返回 `ctx.Err()`。它返回以后，不再往数据库写任何东西：返回得晚的处理函数，它的结果不会写进去，它的消息会再来，这次取走算数。所以 `Consume` 一返回，程序就可以关数据库了。

ctx 结束时，`Consume` 自己正在跑的语句不会被打断：驱动可能把它和别的 goroutine 的写入一起提交，打断它，那些写入也会跟着回滚。ctx 结束时还在等写锁的语句不会再跑，`Consume` 也不等它。ctx 结束时正在跑的取消息会跑完，取到的消息马上还回去，这次取走不算数。还回去这一步写失败的话，这些消息要等占用到期才会再来，这次取走算数，`OnError` 会为每一条收到一个 `NotGivenBack` 为真的 `*queue.MessageError`。另外，队列的语句会调用程序的 Go 函数（程序用 `sqlite.WithFunction` 换掉了 SQLite 的时钟时），它跑多久，`Consume` 就等多久。

## 错误 {#errors}

`queue.OnError(f)` 把 `Consume` 碰到、然后接着往下干的每个错误都交给 `f`。想打日志的话：

```go
err = q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
```

每个错误是下面三种类型之一，用 `errors.As` 区分。每种都带 `Queue` 和 `Sub`，也就是这个 `Consume` 的队列和订阅：

| 类型 | 什么时候来 | 带着什么 |
| --- | --- | --- |
| `*queue.MessageError` | 处理函数返回了错误或者 panic 了，一条消息成了死信，取走了还没跑的消息还不回去，或者结果没写进去：消息不再为处理函数占着，或者数据库还没收下结果，`Consume` 就停了。 | 消息的 `ID` 和 `Attempt`。`Err`，也就是处理函数返回的错误，panic 时是一个带着 panic 的值和调用栈的 `*queue.PanicError`，没有处理函数跑过就成了死信时是它的死因。消息现在是死信时 `Dead` 为真，结果没写进去时 `NotWritten` 为真，取走了还没跑的消息还不回去时 `NotGivenBack` 为真：它要是还占着，占用到期后会再来，这次取走算数，但它也可能已经不在了，比如这期间被 `Delete` 删了。`RetryAt` 是失败后消息再来的时间。`NotGivenBack` 为真时，`ID` 为 0 代表读不出 ID 的消息：它排在别的消息后面来，就说明前面那些不是全部。 |
| `*queue.DatabaseError` | 数据库的一条语句失败了，`Consume` 会自己重试。每类语句每 5 秒最多来一个，从 `f` 收到上一个时算起。 | `Op`，失败的是哪类语句：`read`（找消息或者找订阅）、`take`（取消息）、`renew`（续占用）、`result`（写处理函数的结果）或 `cleanup`（一轮清理）。`Err`，这次的错误。`Skipped`，在 `f` 收到的上一个同类错误和这一个之间，同一个 `Op` 又失败了几次、没交给 `f`。 |
| `*queue.StuckError` | 一个处理函数超过了 `MaxRun`，context 被取消 30 秒后还没返回：这时来一次，它返回了再来一次。 | 消息的 `ID` 和 `Attempt`，`Started`，处理函数开始的时间，两次来时一样，同一条消息 `Attempt` 相同的两次运行（比如 `Requeue` 以后）靠它分开，第二次来时 `Returned` 为真。 |

- **不给 `OnError`，就什么都不报，也不打日志。** 表里照样留着每条消息最近一次的错误，`sqlite.Stats` 照样能看到每个 `Consume` 最近一次的数据库错误、一共出了几次错，以及卡住的名额（见 [Stats](#stats)）。
- **数据库的错误报得不多，`Consume` 也不报它什么时候好了。** 每类语句的第一个错误马上交给 `f`，之后每 5 秒最多一个，从它收到上一个时算起，`f` 收到的下一个用 `Skipped` 说明中间又失败了几次、没给它。数据库一直出错的话，不管 `Consume` 重试得多勤，每类失败的语句大约每 5 秒给 `f` 一个错误。数据库好了，`f` 什么都听不到：这时 [`sqlite.Stats`](#stats) 的 `Errors` 不再涨。
- **`f` 不会拖住 `Consume` 自己的活儿。** 调 `f` 时不持有 `Consume` 的任何锁，`f` 可能同时在好几个 goroutine 里跑。`*MessageError` 在名额自己的 goroutine 里来，时间是这条消息的结果写进去以后、这个名额取下一条消息之前，取消息时发现成了死信的消息，则在 `Consume` 的 goroutine 里、这次取到的消息的处理函数都开始以后来。`f` 慢，处理消息就慢，但它不会让任何消息的占用到期。`*DatabaseError` 和 `*StuckError` 在一个单独的 goroutine 里来，一次一个，按 `Consume` 碰到它们的顺序，所以续占用从来不用等 `f`。
- **`f` 不返回的时候，等着交给它的错误也很少：** 每类语句最多 1 个，每个名额最多 2 个，所以 `f` 拖多久内存都不涨。同一类还有一个在等着时，新来的就不交给 `f`，记进这一类下一个错误的 `Skipped` 里。`f` 还没听说时就卡住又返回了的处理函数，干脆不告诉它。
- **`f` 里可以取消 `Consume` 的 ctx**，`Consume` 就像 ctx 结束时那样停下。但 `f` 不能等 `Consume` 返回。`Consume` 返回时，会等正在跑的那次 `f` 返回，不再从它自己的 goroutine 调新的：还在等着的 `*DatabaseError` 和 `*StuckError` 就丢掉了，`f` 永远收不到。`Consume` 返回时放弃写入的每个结果，各有一个 `NotWritten` 为真的 `*queue.MessageError`。`f` 永远不返回，`Consume` 就停不下来。
- **取消息时发现成了死信的消息，可能不告诉 `f`。** `Consume` 是在取消息之后紧接着读这次取消息让哪些消息成了死信，这样取消息仍是一次能和别的写合并提交的写。要是正好在这中间，一个 `ConsumeDead` 处理并删掉了这样的消息，`f` 就听不到它成了死信。消息不会丢：它照常成了死信，那个 `Consume` 也像处理别的死信一样处理了它。
- **`f` 里的 panic 不会被接住。** 它会让程序退出，和任何 goroutine 里的 panic 一样。

## 死信 {#dead-messages}

一条消息被取走了 `MaxAttempts` 次还没处理完，或者它的处理函数返回了 `NoRetry`，或者到点 7 天了还没有 `Consume` 取走它，它就成了死信。死信不会再被发出去。它连同死因一起留 30 天，你可以在这之前把它放回队列或者删掉。

```go
// requeueAll 把 q 里所有的死信一页一页地放回队列，让它们再处理一遍：
// 比如害死它们的 bug 修好了以后。
func requeueAll(ctx context.Context, q *queue.Queue) (int, error) {
	var total int
	var after int64
	for {
		dead, err := q.Dead(ctx, 100, queue.After(after))
		if err != nil || len(dead) == 0 {
			return total, err
		}
		ids := make([]int64, len(dead))
		for i, m := range dead {
			ids[i] = m.ID
		}
		n, err := q.Requeue(ctx, ids)
		total += n
		if err != nil {
			return total, err
		}
		after = dead[len(dead)-1].ID
	}
}
```

| 调用 | 做什么 |
| --- | --- |
| `q.Dead(ctx, n, opts...)` | 按 ID 列出最多 `n` 条死信，每条带 `Body`、`Attempt`（死之前被取走了几次）、`Error`（死因）、`PublishedAt` 和 `DeadAt`。`queue.After(id)` 列出某条消息之后的那一页，命名订阅的死信，在它的 `*queue.Subscription` 上调 `Dead` 来列。 |
| `q.Requeue(ctx, ids)` | 把死信放回队列，像刚发布的一样马上处理：取走次数从 0 重新算，错误清掉。不是这个队列死信的 ID 会跳过，被 `ConsumeDead` 占着的死信也跳过，直到占用到期。 |
| `q.Delete(ctx, ids)` | 删掉死信。带 key 的再占着 key 24 小时。不是这个队列死信的 ID 会跳过。被 `ConsumeDead` 占着的死信它也删：那个处理函数的 context 会结束，它返回什么都不会写进去。这个 `ConsumeDead` 用 `Prefetch` 先拿着的死信，到下一次续占用之前仍可能交给处理函数（[Prefetch](#prefetch)）。 |

`Requeue` 和 `Delete` 只作用于它们所在订阅的死信：一条消息在每个订阅里的 ID 相同，但一个订阅的死信不会动到别的订阅的。两者每次写处理 1,000 个 ID，返回它们改了几条消息，中途某次写失败时也返回。

**用程序处理死信。** `ConsumeDead` 把一个订阅的死信交给处理函数，和别的 `Consume` 发活的消息一样：

```go
// 把每条死信存进程序自己的一张表，让人去那里看，再让队列把它删掉。
err = q.ConsumeDead(ctx, func(ctx context.Context, m *queue.Message) error {
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO failed_emails(id, body, error, died_at) VALUES (?, ?, ?, ?)`,
		m.ID, m.Body, m.Error, m.DeadAt)
	return err
})
```

- 处理函数返回 nil，这条死信就删掉。带 key 的再占着 key 24 小时。
- 处理函数失败了，这条消息照同样的间隔再来，取走次数从 0 重新算：`m.Attempt` 数的是它死了以后被取走的次数。
- 每次来，`m.Error` 都是这条消息的死因，`m.DeadAt` 是它死的时间。处理函数自己的失败不会改掉留下的错误：给了 `OnError` 的话，这些失败交给它。
- 这样被取走 `MaxAttempts` 次还没处理完的死信，或者处理函数返回了 `NoRetry` 的，就被放弃了。`Dead` 照样列出它，`Stats` 照样数它，但再也没有 `Consume` 会发出它，它死了 30 天后照样被删掉。`Requeue` 能把它找回来。

你不去看，就没有东西告诉你有消息死了：给 `Consume` 一个 `OnError`，每条消息成为死信，它都会收到一个 `Dead` 为真的 `*queue.MessageError`，或者查 `Stats`。

## 订阅 {#subscriptions}

有命名订阅的队列，把每条消息发给每个订阅，各个订阅各自处理：一个事件，好几样活儿。

```go
q, err := queue.New(ctx, db, "orders")
if err != nil {
	return err
}
receipt, err := q.Subscribe(ctx, "receipt")
if err != nil {
	return err
}
stock, err := q.Subscribe(ctx, "stock")
if err != nil {
	return err
}
errs := make(chan error, 2)
go func() { errs <- receipt.Consume(ctx, sendReceipt) }()
go func() { errs <- stock.Consume(ctx, updateStock) }()

// 每个订单两边都会收到：发一张收据，再更新库存。
err = q.Publish(ctx, order)
```

- `q.Subscribe(ctx, name)` 在队列还没有这个订阅时建好它，并给出它的 `*queue.Subscription`。订阅存在数据库里，直到 `Unsubscribe` 才删。处理某个订阅的每个进程，都用同一个名字调 `Subscribe`，只发布消息的进程不需要订阅。`q.Subscription(ctx, name)` 给出队列已有的订阅，没有就报错：给只想看看某个订阅的工具用，这样名字写错了也不会凭空多出一个没人处理的订阅。一个队列最多 64 个命名订阅。
- 一条消息发给它发布时队列已有的订阅。后建的订阅只收到它建好之后发布的消息。队列的订阅要在发布它们该收到的消息之前都建好。
- 消息正文只存一份。每个订阅对每条消息有一小行自己的记录，取走次数、重试、死各算各的，而且这条消息在每个订阅里 ID 相同。
- 队列有了命名订阅以后，`q.Consume`、`q.ConsumeDead`、`q.Dead`、`q.Requeue` 和 `q.Delete` 都会报错并说明原因：要在 `*queue.Subscription` 上调。`q.Stats` 每个订阅都给。
- `Dedup` 的 key 对整个队列算：一直占着，直到没有任何订阅还要处理这条消息。
- [`cdc.Watch`](cdc.zh-CN.md) 给出的队列完全没有默认订阅：它的消息等着你建的订阅，还没有订阅时不发给任何人。

**第一个命名订阅。** 队列一开始只有一个默认订阅，就是 `q.Consume` 处理的那个。队列第一次有了命名订阅时，默认订阅里还没处理完的消息，包括死信，带着原来的 ID 交给这个订阅，只交给它。这样，建订阅的进程启动之前，别的进程发布的消息也不会被落下。`Subscribe` 一批一批地交，中间让别的写入进来，交完了才返回。`Subscribe` 没交完就停了的话，比如它的 ctx 结束了，剩下的留给下一次 `Subscribe` 或者下一轮清理。从此以后默认订阅不再收到消息，默认订阅上正在跑的 `q.Consume` 也一条都不再取，并返回那时新启动一个 `Consume` 会得到的错误。默认订阅的处理函数正占着的消息，等占用到期再交过去，在这之前那个处理函数的 context 会先结束：这条消息可能被处理两次，一次算默认订阅的，一次算命名订阅的，但只要处理函数在 context 结束时停下，就不会被两个处理函数同时处理。

**Unsubscribe。** `sub.Unsubscribe(ctx)` 删掉一个订阅和它的消息，包括死信。带 key 的消息再占着 key 24 小时。从这以后发布的消息不会再发给它。这个订阅正在跑的 `Consume`，下一次找消息时返回错误，就算这时订阅又重新建了也一样。从这以后在它上面启动的 `Consume` 会报错。它的处理函数的 context 在 10 秒之内结束，它们返回什么都不会写进去。一个队列的命名订阅删光以后，它的消息又进默认订阅。

- 它一批一批地删消息，中间让别的写入进来。中途停下的话，比如 ctx 结束了，这个订阅还在，没删的消息也还在：再调一次 `Unsubscribe` 把它做完。
- 消息发布得比它删得快的时候，它一直删到 ctx 结束。
- 订阅已经没了时，它返回 nil，所以程序每次启动都可以调它。
- 它跑的时候，如果这个订阅被删掉又重新建了，比如别的进程干的，它不会去碰：新的那个不归它删。

**忘了 `Unsubscribe` 要花空间。** 没人处理的订阅不会让表一直变大：它的消息 7 天后成为死信，再过 30 天删掉（一个订阅最多留 10,000 条死信）。但在这之前，它的每条消息都把正文留在表里，就算别的订阅都处理完了也一样。留着消息的队列（[Retain](#keep-messages-and-read-them-in-order)）也删不掉还有订阅要处理的消息。把处理某个订阅的代码删掉时，也要调 `Unsubscribe`。想找出没人处理的订阅，就看 [`Stats`](#stats) 里的 `OldestWait`，它会一直变大。

## Stats {#stats}

```go
// check 在某条消息等了超过 10 分钟还没被取走，或者有消息死了的时候报错：
// 用来做健康检查，或者告警。
func check(ctx context.Context, q *queue.Queue) error {
	stats, err := q.Stats(ctx)
	if err != nil {
		return err
	}
	for _, s := range stats {
		switch {
		case s.OldestWait > 10*time.Minute:
			return fmt.Errorf("queue: subscription %q: a message has waited %v", s.Sub, s.OldestWait)
		case s.Dead > 0:
			return fmt.Errorf("queue: subscription %q: %d dead messages", s.Sub, s.Dead)
		}
	}
	return nil
}
```

`Stats` 每个订阅给一项（默认订阅的 `Sub` 是 `""`）：

| 字段 | 数的是什么 |
| --- | --- |
| `Waiting` | 现在就能取走的消息，占用已经到期的也算在里面。 |
| `Delayed` | 以后才到点的消息：带 `Delay` 或 `At` 发布的，被 `RetryIn` 还回来的，处理函数失败后在等的。 |
| `Held` | 为一个 `Consume` 占着的消息：它的处理函数正在处理的，以及用了 `Prefetch` 时它先拿着的和结果还没写的。 |
| `Dead` | 死信，被放弃的也算。 |
| `OldestWait` | 最先到点的那条消息，等着被取走等了多久。它一直变大，说明没有 `Consume` 处理这个订阅，或者处理得没有消息来得快。 |

它在同一时刻读出所有订阅。队列里每条消息它都要读一个索引条目，所以积压很多时会慢一些：一分钟调一次，不要每个请求都调。

每一轮清理（见下文）也会数一遍，`sqlite.Stats()` 给出最近一轮数到的结果，自己不再查询。它只列 `*sql.DB` 此刻还连着这个文件的队列，两个 `*sql.DB` 都打开了的同一个队列只列一次（[stats.zh-CN.md](../reference/stats.zh-CN.md)）。

`q.Stats` 数的是表里的消息，所有进程的都算。这个进程里每个 `Consume` 的情况在 `sqlite.Stats()` 的 `Consumes` 里。它不查询，每个 `Consume` 跑着就一直列着，所以数据库出错时也能读，连文件一个连接都开不了的时候也能：

| 字段 | 说的是什么 |
| --- | --- |
| `Path`、`Table`、`Queue`、`Sub`、`Dead` | 这个 `Consume` 的文件、表和队列，它的订阅，以及它是不是在处理死信。 |
| `Workers`、`StuckWorkers` | 它有几个名额，其中几个被超过 `MaxRun`、context 被取消 30 秒后还没返回的处理函数占着。两个数相等时，它不取任何消息。 |
| `LastError`、`LastErrorAt`、`Errors` | 它遇到的最近一次数据库错误（第一次出错之前是 `nil`）、出现的时间，以及它启动以来有多少条数据库语句失败了，把取走了还没跑的消息还回去失败也算在内，这种失败 `OnError` 收到的是 `*queue.MessageError`。数据库恢复正常后它们也还留着：两次查看之间 `Errors` 涨了，说明数据库现在正在出错（见[错误](#errors)）。 |


## 留着消息，按顺序读 {#keep-messages-and-read-them-in-order}

队列默认在每个订阅都处理完一条消息后就把它删掉。用了 `queue.Retain(d)`，队列会把每条消息从提交起至少留 `d`，不管它的订阅怎么处理了它。这样任何进程都能从自己手里的位置起，按顺序把消息读下去。想让缓存、搜索索引、另一个系统里的副本，或者一个实时显示变化的页面跟着消息保持一致，就这样用（见[实时更新](realtime.zh-CN.md)）。

```go
q, err := queue.New(ctx, db, "orders", queue.Retain(24*time.Hour))
```

- 这个设置存在数据库里，对每个进程都生效。`New` 不给 `Retain` 就不动它，`Retain(0)` 是不再留消息（清理会把已经留着的删掉），几个进程给的值不一样时，最后一个 `New` 说了算。
- 只有 `Retain` 设好之后发布的消息才会留着。之前不留消息的队列，设置之前的部分没有可读的。
- `d` 从提交算起，所以一个长事务发布的消息，从事务提交那一刻起开始留。过了 `d` 清理才删它，有 `Consume` 在跑时，一般在 `d` 之后两分钟左右以内。但超过 `d` 的消息里最新的那条会留着，等更新的一条也超过 `d` 才删（见[队列留什么，留多久](#what-the-queue-keeps-and-for-how-long)）。
- 还有订阅要处理的消息，再老也不会删。它的 key 和别的消息一样照常释放。
- 它要占空间：大约是 `d` 这段时间里发布的消息的字节数。`d` 就取读的人最多会落后多久。

`q.Last` 给出队列此刻末尾的位置，`q.Follow` 把一个位置之后的消息按从老到新交给一个函数，然后等着后面的消息：

```go
// keepInStep 让一份数据的副本跟着 q 里的消息保持一致，直到 ctx 结束。
// load 从你的表里读数据，apply 把一条消息按它那一行的 key 应用到副本上。
func keepInStep(ctx context.Context, q *queue.Queue, load func(context.Context) error, apply func(*queue.Message)) error {
	for {
		pos, err := q.Last(ctx) // 1. 位置
		if err != nil {
			return err
		}
		if err := load(ctx); err != nil { // 2. 你的数据
			return err
		}
		err = q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error { // 3. 位置之后的消息
			for _, m := range ms {
				apply(m)
			}
			return nil
		})
		if !errors.Is(err, queue.ErrGap) {
			return err // ctx 结束了，或者重新开始也解决不了的错误
		}
	}
}
```

两条规则保证它是对的：

- **先取位置，再读你的数据。** 两步之间提交的消息会出现两次：一次在你读到的数据里，一次从 `Follow` 来，所以每条消息都按它那一行的 key 应用，第二次就没有坏处。反过来先读数据再取位置，中间提交的消息两边都没有。这里的「先」按快照说：读你的数据的那一步，必须在 `Last` 返回之后才开始。SQLite 的读事务在第一次读的时候才定下快照，所以在 `Last` 之前就读过东西的事务，看到的是 `Last` 之前的状态，在 `Last` 之前填好的缓存也一样。
- **新加一个订阅，要在读你的数据之前加好。** 道理一样：订阅只收到它建好之后发布的消息。

还要知道的：

- **每个在 `Follow` 的进程都收到每条消息。** `Follow` 不从订阅那里拿走任何东西，也没有订阅要等它。`Consume` 把每条消息只给一个进程，`Follow` 给所有进程。消息按 ID 的顺序来，也就是提交的顺序。带 `Delay` 或 `At` 发布的消息，在提交时就交出去，不等到它到期。
- **本进程发布的消息马上到，** 别的进程发布的约 0.1 秒内到，和 `Consume` 一样（见[多个进程](#several-processes)）。
- **`Follow` 调你的函数时，没有开着读事务，** 所以函数慢也不会挡住 WAL 的 checkpoint。你的函数返回什么错误，它就原样返回什么，ctx 结束时返回 `ctx.Err()`。每次调用交给函数一批消息和这一批之后的位置。`Follow` 交出的每条消息还带着自己的 `m.Pos`，就是紧接在它之后的位置。`Consume` 交出的消息没有。
- **`Follow` 会写数据库，** 和 `Publish` 一样：它会跑这个队列的清理。所以用 `mode=ro` 打开的数据库不能 `Follow`。
- **位置是一个你可以存起来的值。** `pos.String()` 给出文本，`queue.ParsePos` 读回来，所以程序可以把位置存在文件或表里，也可以交给别的进程。零值 `Pos` 不是位置：第一个位置从 `Last` 拿。位置只对读它的那个队列有效，别的队列不行。
- **几个队列合成一条流。** `queue.Last(ctx, q1, q2)` 和 `queue.Follow(ctx, pos, fn, q1, q2)` 把同一个 `Table` 里的几个队列按 ID 合成一条流，用一个位置管全部。
- **队列必须留着消息。** 没有 `Retain` 的队列，`Last` 和 `Follow` 都会报错：它处理完一条就删一条，读的人会漏掉消息。

**`Follow` 没法把消息全部交给你时，返回 `queue.ErrGap`**（用 `errors.Is` 判断）。这些时候会这样：

- 读的人落后超过了队列的 `Retain`，它的位置之后的消息已经被删了，
- 数据库回到了更早的状态，比如放回了一份旧的文件（连同它的 `-wal`），副本恢复到了更早的状态，或者 `synchronous=NORMAL` 下断电丢了几次提交，
- 位置读出来以后设过 `Retain(0)`，后来又设回 `Retain(d)`，中间那段消息没有留，或者
- 跑了 `queue.ResetPositions(ctx, db)`。消息被改成了 `Follow` 看不出来的样子时就跑它：用 `sqlite3` shell 的 `.recover` 修过的数据库，从别的数据库导入或拷来消息之后。别的队列表用 `queue.Table` 指定。

读的人这时从 `Last` 重新开始，像 `keepInStep` 那样：取位置，重新加载数据，再 follow。跟得上 `Retain` 的读者，不会因为第一条原因拿到 `ErrGap`。

旧文件或恢复出来的文件，是靠位置见过的消息识别的：其中某条不在了，或者不一样了，`Follow` 就说 `ErrGap`。一次没在队列里留下消息的提交，丢了是看不出来的。用 [`cdc.Watch`](cdc.zh-CN.md) 监视的表的队列上，`Follow` 在这张表不再被监视以后，还会返回 `queue.ErrStopped`。

## 队列留什么，留多久 {#what-the-queue-keeps-and-for-how-long}

| 什么 | 留多久 |
| --- | --- |
| 处理完的消息，没有 key | 马上删掉，队列用了 `Retain` 时除外。 |
| 用了 `Retain(d)` 的队列里的消息 | 从提交起至少 `d`，并且要等每个订阅都处理完。之后清理才删它，有 `Consume` 在跑时，一般在 `d` 之后两分钟左右以内。超过 `d` 的消息里最新的那条会留着，等更新的一条也超过 `d` 才删，所以一个不再有新消息的队列，最后一条消息一直留着。 |
| 处理完的消息，有 key | 只留 key，不留正文，24 小时。消息本身按上面的办法处理。 |
| 到点了却没有 `Consume` 取走的消息 | 7 天。之后成为死信，错误是 `queue: due for 7 days and not taken: ...`。 |
| 死信 | 从死的时候起 30 天，而且每个订阅最多留最新的 10,000 条：超出的从最老的开始删。带 key 的再占着 key 24 小时。 |

用到某个队列的进程，最多每分钟清理一次这个队列，在单独的 goroutine 里做。清理的每次写最多改 1,000 行，中间让别的写入进来。`Consume` 一启动就清理一轮（最近一分钟里已经开始过一轮的话就不清），之后每分钟一轮，返回之前等它那一轮做完。`New`、`Publish`、`PublishTx` 和 `Follow` 要等进程用这个队列满一分钟以后才会起一轮，而且不等它做完：只发布消息的程序也会清理。程序关数据库时，`Publish` 起的那一轮会停下，但它正在跑的那条语句可能在 `db.Close` 返回之后才跑完。某一轮失败了就停下，下一轮再试。`Consume` 跑的那一轮失败了，对这个 `Consume` 来说就算数据库出错（见[错误](#errors)），直到有一轮成功。

删掉的行所占的页，SQLite 会再拿来用，所以队列不再变大，文件也就不再变大。文件不会自己变小。

## 定时任务 {#a-job-on-a-schedule}

队列自己没有定时。程序里的一个 ticker 来做，`Dedup` 保证不管几个进程在跑，都只有一条消息：

```go
// publishEvery 在时钟的每个周期里（比如每小时）往 q 发布一条消息，
// 每个跑它的进程都在发。它每个周期看 60 次。正文是这个周期开始的时间。
func publishEvery(ctx context.Context, q *queue.Queue, name string, period time.Duration) {
	tick := time.NewTicker(period / 60)
	defer tick.Stop()
	for {
		start := time.Now().UTC().Truncate(period).Format(time.RFC3339Nano)
		err := q.Publish(ctx, []byte(start), queue.Dedup(name+" "+start))
		if err != nil && ctx.Err() == nil {
			log.Printf("%s at %s: %v", name, start, err) // 下一次 tick 再试
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
```

用 `go publishEvery(ctx, q, "report", time.Hour)` 启动它。每次 tick 都按它落在的那个周期取名字，所以同一个周期里的每次 tick，不管在哪个进程，得到的都是同一个 key：这个周期第一次 `Publish` 让消息进去，之后的都什么也不做。进程在一个周期中间启动的话，会为这个周期发布一条，除非别的进程已经发过了。key 一直占到消息处理完之后 24 小时，所以周期最长到一天都没问题。更长的周期，把上次跑的时间记在你自己的表里。

## 多个进程 {#several-processes}

同一台机器上打开这个数据库的所有进程，都可以往同一个队列发布和处理：一个 web 服务加一个 worker，或者发版时同时在跑的新旧两个版本。一条消息不会同时为其中两个进程占着：处理同一个订阅的各进程分着这个订阅的消息，每条消息只给其中一个。调 `Follow` 的进程则不同：每个在 `Follow` 的进程都读到每条消息（见[留着消息，按顺序读](#keep-messages-and-read-them-in-order)）。

一个在等的 `Consume` 或 `Follow`，本进程发布的消息马上拿到，别的进程发布的大约 0.1 秒之内拿到：它们等着的时候，驱动每秒查 10 次别的进程有没有提交。

## 这几张表 {#the-tables}

队列把数据存在六张表里，第一次用的时候由 `New` 建好。一个数据库的所有队列共用它们。默认的表名是：

| 表 | 存什么 |
| --- | --- |
| `_liustack_queue` | 消息，一条一行：正文只存一份，还有所属的队列、发布时间、到期时间和 key。 |
| `_liustack_queue_deliveries` | 每条消息、每个要处理它的订阅各一行：在等、被占着还是已死，取走几次，上次的错误。 |
| `_liustack_queue_subs` | 每个队列的命名订阅。 |
| `_liustack_queue_keys` | 没有订阅还要处理的消息留下的 key，再占 24 小时。 |
| `_liustack_queue_queues` | 每个队列一行：它的 `Retain`，以及清理做到了哪里。 |
| `_liustack_queue_marks` | 清理用来按提交的顺序删除留着的消息的记号。 |

`queue.Table("jobs")` 换成别的名字：`jobs`、`jobs_deliveries`、`jobs_subs`、`jobs_keys`、`jobs_queues` 和 `jobs_marks`。名字只能用字母、数字和下划线，不能以数字开头。如果已经有一张同名但列不一样的表，`New` 会失败。以 `cdc:` 开头的队列名留给 [cdc](cdc.zh-CN.md) 包用，它的变更就是这些表里的消息。

这些表你想读就读，但只通过队列去改：`Stats`、`Dead`、`Requeue`、`Delete`、`Unsubscribe` 和 `ResetPositions` 就够程序用了。

消息表和投递表上的触发器负责记账，这样每个写入的人结果都一样，`sqlite3` shell 也不例外：插进一条消息，每个订阅就得到自己的一行。一条消息最后一行处理完，消息就被删掉（留着的除外），它的 key 被留住。消息被删，它的行跟着一起删。由此得出：

- **不要在这些表上建自己的触发器。** 触发器让队列的语句失败时，可能已经改了一些行，队列却当它们没改。触发器要是卡住，队列也跟着等。
- **你自己的触发器可以发布消息，** 用一条普通的 `INSERT INTO _liustack_queue (queue, body, published_at, run_at) VALUES (...)`（两个时间都是从 1970 年起的毫秒数），[cdc](cdc.zh-CN.md) 的触发器就是这样做的。别带冲突子句。程序自己写的 `INSERT OR REPLACE` 或 `INSERT OR IGNORE`，会盖掉触发器里语句的冲突子句，触发器就不再做该做的事。投递表不要用 `REPLACE` 写。
- **触发器嵌套两层**（一个结果删一行，这行删消息，消息再删剩下的）。用 `sqlite.WithLimit(sqlite.LimitTriggerDepth, n)` 的连接，`n` 要 2 或更大才能用队列，否则 `New` 拒绝它。写 [cdc](cdc.zh-CN.md) 监视的表的连接也一样：它的触发器要发布消息，多触发一层，`n` 是 1 时，这样的写入会因为触发器嵌套太深而失败。
- **带 authorizer 的连接不能用队列。** `New` 会拒绝它，`PublishTx` 也拒绝它的事务（见[运行 LLM 或用户写的 SQL](../guides/untrusted-sql.zh-CN.md)）。

## 有多快 {#how-fast}

- **`Publish` 是一次写**，驱动把它和别的 goroutine 的写入合在一起提交（[合并提交](../how-it-works/group-commit.zh-CN.md)）。所以发布的 goroutine 越多，每秒的消息越多，而每一个仍然要等它的消息提交了才返回。
- **`PublishTx` 是你事务里的一条语句**，跟着事务一起提交。
- **一条消息有几个订阅，正文也只写一次，** 再给每个订阅写一行，约 50 字节，所以多一个订阅不会把消息再复制一份。发布 10 万条消息并做完 checkpoint 之后，每条消息在文件里占多少：

  | 正文 | 1 个订阅 | 2 | 4 | 8 |
  | --- | --- | --- | --- | --- |
  | 200 B | 290 B | 345 B | 451 B | 662 B |
  | 2 KB | 4.2 KB | 4.2 KB | 4.3 KB | 4.5 KB |

  每个订阅存一份副本的队列（v0.8.0 之前的这个队列就是这样），2 KB 的消息配 8 个订阅要占 33 KB，发布时写盘的字节也多一倍左右。只有一个订阅时，现在每条消息比那时多约 28 字节（200 B 正文多 10%，2 KB 多 1%），多的是它那个订阅的那一行。
- **处理一条消息大约是两次写：** 一次取走它，空着几个名额就顺带取走几条，一次写它的结果。处理函数在跑的时候，每 10 秒一次写，替一个进程手上所有的消息续上占用。
- **处理函数不花时间时，积压清得多快看磁盘有多快：** 一个 worker 处理两条消息之间要等两次提交。[`Prefetch`](#prefetch) 省掉这段等待，代价在崩溃之后。
- **用 `sqlite.Open` 打开数据库，** 它会让连接开着。`database/sql` 自己只留 2 个空闲连接，goroutine 比这多的时候，它会不停地关连接再开连接。别人替你打开的 `*sql.DB`，用 `sqlite.OptimizePool(db)` 做同样的事。
- **留着消息的队列（`Retain`）每条消息多写一点，** 消息也会在文件里留你设的那么久。只给按位置读的队列用它。`Follow` 读消息不拿写锁。
- **远在队列成为瓶颈之前，瓶颈是你的处理函数。** 一个发邮件的处理函数要花几毫秒：处理函数在等网络的时候，给 `Consume` 多几个 `Workers`。

在同一台机器上和 RabbitMQ、BullMQ、honker 比，以及它们各自有多安全，见 [queue-compared.zh-CN.md](../performance/queue-compared.zh-CN.md)。

## 限制 {#limits}

- **只在一台机器上。** 队列在一个 SQLite 文件里。别的机器上的程序够不着它。
- **至少一次。** 一条消息可能被处理两次（见[上面](#what-happens-to-a-message)）。「至少一次」说的是取走：每条消息至少被取走一次，但它的处理函数不一定跑过。拿着这条消息的进程死掉时，取走也算数，比如它被 `Prefetch` 先拿着，旁边有条消息每次都让进程崩溃：取走 `MaxAttempts` 次后它就成了死信，哪怕没有处理函数跑过它。它是死信，没有丢：`Requeue` 能把它放回来。
- **顺序是大致的，不是严格的。** 消息先到点的先出。有好几个名额或者好几个进程的时候，以及有重试的时候，两条消息谁先处理都有可能。
- **自己没有定时。** 见[定时任务](#a-job-on-a-schedule)。
- **没有优先级。** 用两个队列，给紧急的那个多几个 `Workers`。
- **正文最多 1 MiB，一个队列最多 64 个订阅。** 正文只存一份，每个订阅对每条消息多一小行记录。
- **按位置读要有 `Retain`，位置也可能断。** 读的人落后超过 `Retain`，或者遇到回到了更早状态的数据库，会拿到 `queue.ErrGap`，要重新开始。恢复出一份旧文件，只能靠位置见过的消息识别：一次没在队列里留下消息、又跟着一起丢了的提交，是看不出来的。
- **只读的数据库不行。** `Follow` 要跑清理，清理会写，所以用 `mode=ro` 打开的数据库不能 `Follow`。
- **占用跟着机器的时钟走。** 时钟往前跳，占用可能提前到期，消息被处理两次。时钟往回跳，消息来得晚一些。
- **不理 context 的处理函数**，在它返回之前一直占着它的名额和它的 goroutine。`OnError` 和 `StuckWorkers` 会告诉你，每个名额都被这样占着时，`Consume` 什么都不取。
