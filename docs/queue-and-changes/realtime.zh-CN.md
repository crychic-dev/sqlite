---
summary: '怎么用 cdc 包从 SQLite 得到 realtime 更新和变化通知：监听一张表的改动（别的进程和 sqlite3 命令行写的也算），像 PocketBase realtime 那样让每个服务进程都通过 Server-Sent Events 推给浏览器，断线后接着上次的地方往下走，让搜索索引或缓存跟上，为什么 sqlite3_update_hook 不够用，跟 PocketBase、Supabase、Firebase 的对比，以及它的限制'
description: '数据库一变就推给浏览器，并且不用轮询就能发现其他进程或 sqlite3 命令行做的写入。'
audience: app
order: 3
translatedFrom: 0b69fbe1b0f2
read_when:
  - 想让页面、看板或角标在一行数据变化时跟着更新（realtime 更新）
  - 被问到怎么在 SQLite 里收到通知、监听改动或订阅改动
  - 被问到程序怎么知道别的进程或 sqlite3 命令行改了数据库
  - 被问到为什么 sqlite3_update_hook 不够用
  - 想让搜索索引、缓存或别的服务跟数据库保持一致
  - 想在状态变化时发邮件或调 webhook
  - 被问到这个驱动跟 PocketBase realtime、Supabase Realtime 或 Firestore 监听比起来怎么样
  - 被问到每个服务进程能不能把所有改动推给自己的浏览器，或者浏览器断线后怎么接着上次的地方往下走
---

# 用 SQLite 做实时更新和变化通知 {#realtime-updates-and-change-notifications-with-sqlite}

页面是你写的，背后的数据会变：订单付了款，来了一条消息，一个任务跑完了。SQLite 里提交的一行，应该马上到达浏览器，即使是 `sqlite3` 命令行写的（你的程序写的马上到，别的进程写的大约 0.1 秒内到），回滚了的写入永远不会到，程序停着的时候也不丢任何东西。搜索索引、缓存和该发出去的邮件也该跟上，而你不用去找每一处写这张表的代码。不需要 Postgres，不需要消息队列服务，不需要 Redis。

这就是 PocketBase 那样的 realtime，放在你自己的 Go 程序里。[`cdc`](cdc.zh-CN.md) 包监听一张表的改动，把每个提交了的改动交给你的程序，别的进程写的也一样（这也叫变更数据捕获，CDC）。你的代码拿改动做什么由你定：推给浏览器、更新索引、调一个服务。本页讲用它能做什么、一个完整的服务端、为什么 SQLite 的 update hook 不够用、跟别的产品比起来怎么样，以及它到哪里为止。

库给的是改动，和每个改动在提交顺序里的位置。其余的归应用：把改动分发出去的 hub、事件的格式、谁能看哪一行，以及浏览器回来时拿到什么。下面的例子是写这些规则的一种办法，库本身不带 hub。

## 让页面、缓存和索引跟表保持一致 {#keep-the-page-the-cache-and-the-index-consistent-with-the-table}

表是唯一的真相。改动只是一个提示，告诉你表变了，该去看哪一行，来得快。它代替不了读表，因为改动可能来两次，订阅里可能乱序，可能来晚，客户端离开的时间比队列留改动的时间长，就一个也收不到。所以这页上的做法都是推送求快，读表求对：

- **第一次连上和断线之后**，先从表里读当前状态，再把改动叠上去（[浏览器回来的时候](#when-the-browser-comes-back)）。
- **两个改动的先后有关系时**，按主键把这一行再读一遍，不信改动里带的值。
- **遇到 `queue.ErrGap` 或 `cdc.ErrChangesLost`**，丢掉用改动拼出来的东西，从表重建：浏览器重新加载，索引或缓存重新填。
- **放在数据库外面的数据**（搜索索引、缓存、另一个服务里的副本），隔一段时间跟表对一次账，比如每晚一次，改掉对不上的地方。这能抓到别的办法都抓不到的问题：处理函数的 bug，有人手改了副本，另一个系统自己丢了写入。

只靠推送，页面快，但有时是错的。只靠读表，页面对，但慢。两样一起，又对又快。

## 订阅改动之后能做什么 {#what-you-can-build-when-you-subscribe-to-changes}

每一行写了该用什么。需要的信息改动里没有时，都按主键重新读这一行，因为一个改动可能来两次，顺序也不固定（[保证什么](cdc.zh-CN.md#what-it-guarantees)）。

| 你想要 | 这样做 |
| --- | --- |
| **实时页面**：看板、订单状态、带数字的角标、聊天列表 | 每个服务进程都用 `Follow`，把每个改动推给自己已连上的浏览器（[下面的例子](#realtime-updates-in-the-browser-over-server-sent-events)）。用 `Columns` 带上页面显示的列，浏览器就不用再发第二个请求。 |
| **搜索索引保持一致** | 用订阅加 `Consume`。插入或更新时，按 `c.New` 里的主键读这一行，写进索引。删除时，按 `c.Old` 里的主键从索引里删掉。两种都可以安全地跑两次。 |
| **不会过期的缓存** | 每个进程都 `Follow` 这些改动，按 `c.New` 或 `c.Old` 里的主键删掉对应的缓存项（[`invalidate`](cdc.zh-CN.md#several-processes-and-every-process-getting-every-change)）。用 `UpdateOf` 和 `When` 收窄改动，改不了缓存值的写入就不会清掉它。 |
| **状态变化时的动作**：邮件、webhook、发到聊天里的消息 | 用订阅加 `Consume`。用 `UpdateOf("status")` 和 `When("NEW.status = 'shipped'")` 挑出改动。把（`m.Sub`，`m.ID`）当作这次调用的幂等键，用 `queue.RetryIn` 稍后再试，用 `queue.NoRetry` 处理永远不会好的错误。 |
| **另一个系统里的副本**：数据仓库、第二个服务 | 用订阅加 `Consume`。用 `Columns` 带上它要的列，把每个改动发过去（outbox 模式，outbox 由它替你保管）。失败的会隔越来越长的时间再来，彻底失败的留在 `sub.Dead` 里，直到你 `Requeue`。 |
| **派生数据**：合计、计数器、汇总表 | 按改动里的主键从表里重新算出这个值，不要在原值上加一，这样一个改动来两次也没有害处。派生数据在同一个数据库里时，自己写一个触发器更简单：它和这次写入在同一个事务里。 |

## 用 Server-Sent Events 在浏览器里做 realtime 更新 {#realtime-updates-in-the-browser-over-server-sent-events}

Server-Sent Events（SSE）就是一个一直开着的普通 HTTP 响应，浏览器用 `EventSource` 读它。它会自己重连，重连时把收到的最后一个事件的 `id` 作为 `Last-Event-ID` 送回来，两边都不用额外的库。

下面的服务端监视 `orders` 表。**每个服务进程跑一个对这张表的队列的 `Follow`**，所以每个进程都拿到每个改动，推给自己的浏览器。每个改动交给一个 hub，hub 再发给这个进程里每个已连上的浏览器。用到的包有 `context`、`database/sql`、`encoding/json`、`errors`、`log`、`net/http`、`sync`、`github.com/liustack/sqlite/cdc` 和 `github.com/liustack/sqlite/queue`，数据库是用 `sqlite.Open("app.db")` 打开的那个。

每个事件在事件的 `id` 字段里带着它的位置。重新连上来的浏览器把它收到的最后一个事件的位置送回来，hub 从自己留着的最近 1000 个事件里，把那个位置之后的给它。给不了的时候（那个位置不在其中，比如重启之后，或者浏览器落后太多），hub 用一个 `reload` 事件让浏览器重新加载状态。

hub 给每个浏览器一个带缓冲的 channel。跟不上的浏览器不能拖住 `Follow`，所以它的缓冲满了就把它丢掉：关闭它的 channel，它的流随之结束。浏览器会重新连上来，从它的最后一个事件接着走。

```go
// event 是浏览器收到的一个改动：id 是紧接在它之后的位置，
// 浏览器重新连上来时，会把它作为 Last-Event-ID 送回来。
type event struct {
	id     string
	change *cdc.Change // reload 事件时为 nil
	frame  []byte      // 在网络上传的就是这个样子
}

// client 是一个已连上的浏览器。
type client struct {
	ch   chan []byte
	keep func(*cdc.Change) bool
}

// hub 把每个改动发给想要它的客户端，并留着最近的一些，
// 重新连上来的浏览器就能接着上次的地方往下走。
type hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
	base    string  // 紧接在留着的第一个事件之前的位置
	kept    []event // 最近的事件，最老的在前
}

func newHub() *hub { return &hub{clients: map[*client]struct{}{}} }

// reloadFrame 让浏览器重新加载状态。它的 id 是 hub 现在所在的位置，
// 浏览器下一次重连就从那里开始。
func reloadFrame(id string) []byte {
	return []byte("id: " + id + "\nevent: reload\ndata: reload\n\n")
}
```

加入，以及重新连上来的浏览器怎么补上漏的事件：

```go
// after 给出位置 id 之后的事件在 kept 里从哪里开始，
// hub 没有这个位置时返回 false。
func (h *hub) after(id string) (int, bool) {
	if id == h.base {
		return 0, true
	}
	for i, ev := range h.kept {
		if ev.id == id {
			return i + 1, true
		}
	}
	return 0, false
}

// head 是 hub 手上最后一个事件的位置。
func (h *hub) head() string {
	if n := len(h.kept); n > 0 {
		return h.kept[n-1].id
	}
	return h.base
}

// join 加一个客户端。lastID 是浏览器送来的 Last-Event-ID，没有就是 ""。
// 重新连上来的浏览器拿到那个位置之后留着的事件，
// hub 已经没有那个位置时（比如重启之后）拿到一个 reload。
func (h *hub) join(keep func(*cdc.Change) bool, lastID string) *client {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := &client{ch: make(chan []byte, 64), keep: keep}
	if lastID != "" {
		i, ok := h.after(lastID)
		if !ok || len(h.kept)-i > cap(c.ch) {
			c.ch <- reloadFrame(h.head())
		} else {
			for _, ev := range h.kept[i:] {
				if keep(ev.change) {
					c.ch <- ev.frame
				}
			}
		}
	}
	h.clients[c] = struct{}{}
	return c
}

func (h *hub) leave(c *client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}
```

发给浏览器，以及让它们都重新加载状态的情形：

```go
// send 从不等客户端。缓冲满了的客户端会被丢掉，它的 channel 被关闭，
// 它的流随之结束：浏览器会重新连上来，
// 从它收到的最后一个事件接着走。
func (h *hub) send(frame []byte, change *cdc.Change) {
	for c := range h.clients {
		if change != nil && !c.keep(change) {
			continue
		}
		select {
		case c.ch <- frame:
		default:
			delete(h.clients, c)
			close(c.ch)
		}
	}
}

// broadcast 留下一个事件，最多留最近 1000 个，然后把它发出去。
func (h *hub) broadcast(ev event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.kept = append(h.kept, ev)
	if len(h.kept) > 1000 {
		h.base, h.kept = h.kept[0].id, h.kept[1:]
	}
	h.send(ev.frame, ev.change)
}

// reset 忘掉留着的事件（现在没有浏览器能接着它们往下走），
// 并让每个浏览器重新加载状态。
func (h *hub) reset(pos string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.base, h.kept = pos, nil
	h.send(reloadFrame(pos), nil)
}
```

`handle` 是 `Follow` 调用的函数，`run` 是包在它外面的循环。`Follow` 返回 `queue.ErrGap` 时，说明它没法把位置之后的每个改动都给出来：它落后超过了队列留的时间（10 分钟），或者数据库回到了更早的状态（见 [queue 那一页](queue.zh-CN.md#keep-messages-and-read-them-in-order)）。这时 hub 用 `Last` 取一个新位置，忘掉留着的事件，让每个浏览器重新加载状态。一条说改动可能丢了的消息（`cdc.ErrChangesLost`）也这样处理。

```go
// handle 是交给 Follow 的函数：它把每条消息做成一个事件。
// 一条说改动可能丢了的消息，会让每个浏览器
// 重新加载状态。
func (h *hub) handle(ms []*queue.Message, _ queue.Pos) error {
	for _, m := range ms {
		c, err := cdc.Decode(m)
		if errors.Is(err, cdc.ErrChangesLost) {
			h.reset(m.Pos.String())
			continue
		}
		if err != nil {
			return err
		}
		data, err := json.Marshal(map[string]any{"op": c.Op.String(), "new": c.New, "old": c.Old})
		if err != nil {
			return err
		}
		id := m.Pos.String()
		h.broadcast(event{id: id, change: c, frame: []byte("id: " + id + "\ndata: " + string(data) + "\n\n")})
	}
	return nil
}

// run 跟着队列读，直到 ctx 结束。Follow 没法把每条消息都给出来时
// （queue.ErrGap），它从队列末尾重新开始，
// 浏览器重新加载状态。
func (h *hub) run(ctx context.Context, q *queue.Queue) error {
	for {
		pos, err := q.Last(ctx)
		if err != nil {
			return err
		}
		h.reset(pos.String())
		err = q.Follow(ctx, pos, h.handle)
		if !errors.Is(err, queue.ErrGap) {
			return err
		}
	}
}
```

`keep` 是按浏览器决定它能看什么的地方。每个浏览器有自己的函数，`send` 在 hub 持有锁的时候对每个改动调它，所以让它快，别在里面查数据库。浏览器连上来时就查好需要的东西，比如从 session 里取用户 id，之后拿改动去和它比。

一个浏览器的流，以及把它们拼起来的服务端：

```go
// events 是一个浏览器的流。
func (h *hub) events(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming is not supported", http.StatusInternalServerError)
		return
	}
	// 在这里按用户来决定：看 session，只有用户能看这一行时
	// 才放这个改动过去。
	c := h.join(func(*cdc.Change) bool { return true }, r.Header.Get("Last-Event-ID"))
	defer h.leave(c)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	fl.Flush()
	for {
		select {
		case frame, ok := <-c.ch:
			if !ok {
				return // 因为太慢被丢掉了
			}
			w.Write(frame)
			fl.Flush()
		case <-r.Context().Done():
			return
		}
	}
}
```

```go
// serve 监视 orders 表，并给出应用的 handler。
func serve(ctx context.Context, db *sql.DB) (http.Handler, error) {
	q, err := cdc.Watch(ctx, db, "orders", cdc.Columns("status", "total"))
	if err != nil {
		return nil, err
	}
	h := newHub()
	go func() {
		err := h.run(ctx, q)
		if ctx.Err() == nil {
			log.Println("watch orders ended:", err)
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /events", h.events)
	// 应用的路由写在这里，比如 GET /orders，它给出
	// 当前的行。
	return mux, nil
}
```

浏览器这边：

```js
const es = new EventSource("/events");
let loaded = false;
es.onopen = () => { if (!loaded) { loaded = true; reload(); } };  // 第一次连上：加载状态
es.addEventListener("reload", () => reload());                    // 服务端接不上：重新加载状态
es.onmessage = (e) => apply(JSON.parse(e.data));                  // {"op":"INSERT","new":{"id":7,"status":"paid","total":12.5},"old":null}
```

事件是 `{"op", "new", "old"}`：和改动一样，`new` 和 `old` 里是监视这张表时指定的那些列。

这段代码在测试里跑（`cdc/doc_example_test.go`）：一个客户端连上来，另一个 goroutine 插入一行，客户端收到这个事件。另一个测试带着一个事件的位置重新连上来，拿到它之后的事件。

### 浏览器回来的时候 {#when-the-browser-comes-back}

断线不等于丢数据。浏览器会自己重连，并把它最后一个事件的位置送回来。hub 把这之后的事件给它，页面不用重新加载。有两种情形需要重新加载，例子里服务端用一个 `reload` 事件让浏览器去做：浏览器带着 hub 没有的位置重新连上来（服务端重启了，或者浏览器离开的这段时间里改动超过了最近 1000 个），以及 hub 的 `Follow` 没法把每个改动都给出来的时候（`queue.ErrGap`，或者迁移之后的 `cdc.ErrChangesLost`），这时每个浏览器都要重新加载。

所以客户端第一次连上来时这样做，顺序如下：先打开流，再取页面的当前状态（上面的 `reload()`，从 `GET /orders` 这样的路由取），然后应用之后来的事件。先开流再取，是为了两步之间发生的改动不会丢：它可能出现两次，按行的主键应用改动，两次也没有害处。收到 `reload` 事件时也这样做。

想在服务端重启之后也接着走，就把最后的位置存在浏览器里，让 `/events` 的处理函数在加入 hub 之前，用它自己的 `q.Follow(ctx, pos, ...)` 从那个位置读，只要队列还留着它（10 分钟）。这由应用决定：库只给位置，以及队列已经不留的位置会得到 `ErrGap` 这条规则。

会缓冲响应的反向代理，会把事件扣住，直到它的缓冲满。给这条路由关掉缓冲（nginx 里是 `proxy_buffering off`）。有些代理会关掉安静了一分钟的连接，所以每 30 秒左右往流里写一行注释（`: ping`）。

## 为什么 update hook 不够用 {#why-an-update-hook-is-not-enough}

程序想知道 SQLite 变了，第一个想到的通常是 `sqlite3_update_hook`，或者盯着文件。它有四处不够：

- **它看不到别的进程。** hook 在做出写入的那条连接上被调用。程序怎么知道别的进程或 `sqlite3` 命令行改了数据库？用 hook 就是不知道。
- **它在提交之前运行，** 所以后来回滚的写入它也会触发。页面会显示一行从没存在过的数据。
- **它给的是表、操作和 rowid，** 不是这一行，等你去读的时候这一行可能已经没了或者变了。
- **什么都不保存。** 进程在提交之后、hook 的工作做完之前死了，这份工作就丢了。

`cdc` 的改动由触发器和这一行写在同一条语句里，所以它恰好在写入提交时存在，来自任何进程，并在数据库里等着，直到处理函数处理完。

## 跟 PocketBase realtime、Supabase 和 Firebase 比 {#how-it-compares-with-pocketbase-realtime-supabase-and-firebase}

这些都是把存下来的数据的变化交给程序或浏览器。区别在改动从哪来，以及还带着什么。

| | 它给什么 | 它要什么 |
| --- | --- | --- |
| **这个驱动**（`cdc`） | 一张表每个提交了的改动，连同改动前后的行，交给你程序里的一个处理函数，或者每个进程里的一个读者。改动在写入的事务里写下，所以回滚没有改动，崩溃也不丢。改动留在数据库里直到处理完，失败会隔一段时间重试，没有进程在跑的时候也一样。别的进程和 `sqlite3` 命令行的写入也算。 | 往浏览器推送，以及谁能看到什么的规则，要你自己写。没有查询订阅，没有客户端 SDK，没有离线缓存，客户端之间没有广播和在线状态。至少一次，没有顺序。 |
| **PocketBase**（[realtime](https://pocketbase.io/docs/api-realtime/)） | 一个客户端 SDK 加一条 SSE 连接：客户端订阅一个集合或一条记录，收到它的创建、更新和删除。集合的访问规则决定客户端能收到什么。 | 它自己的服务端和数据模型。 |
| **Supabase Realtime**（[文档](https://supabase.com/docs/guides/realtime)） | Postgres Changes（表的改动，按行级安全规则过滤）、Broadcast（客户端之间的消息）和 Presence（谁在线），带客户端库。 | 一个 Postgres 数据库和 Supabase 服务。 |
| **Firebase Firestore**（[监听](https://firebase.google.com/docs/firestore/query-data/listen)） | 对一个文档或一个查询的监听：先给当前结果，再给它之后的每个变化，带客户端 SDK、离线缓存和安全规则。 | 用 Firestore 当数据库。 |
| **自己写 `update_hook`** | SQLite 的 `sqlite3_update_hook`，在做出写入的那条连接上被调用。 | 每条连接一个回调，而且只在写入发生的进程里有效。它在提交之前运行，所以会看到后来回滚的写入。它没有行的值，也不保存任何东西：崩溃会丢掉没处理的。 |

这个驱动比自己写的 hook 多做的：改动和行一起写下，保存到你的代码处理完为止，来自任何进程，处理函数失败了会再试一次。它比那三个产品少做的：处理函数和浏览器之间什么都没有。hub、事件的格式、谁能看哪一行、重连的客户端拿到什么，都要你来写，例子里就是这样。

## 限制 {#limits}

- **每个进程都拿到每个改动，但 hub 是你自己的。** 每个进程跑自己的 `Follow`，所以有两个服务进程时，各自把所有改动推给自己的浏览器，发布期间新旧两个服务同时在跑也一样。位置在每个进程里都一样，所以浏览器重连到和之前不同的进程时：那个进程留着这个事件就接着走，没留就收到一个 `reload`。
- **延迟。** 同一个进程里的写入会马上唤醒 `Follow`。别的进程或 `sqlite3` 命令行的写入，大约 0.1 秒内到达：`Follow` 等着的时候，驱动每秒查 10 次别的进程有没有提交。
- **对一个订阅来说是至少一次，而且没有顺序。** 一个改动可能给订阅来两次，同一行的两个改动可能以任意顺序到达。按行的主键应用事件，顺序要紧时重新读这一行。`Follow` 按提交的顺序给出改动。
- **历史很短。** 队列把每个改动从提交起留 10 分钟，hub 在内存里留最近 1000 个。错过得更多的客户端重新加载。
- **大批量更新。** 一条更新一百万行的 `UPDATE`，会在它的事务里写下一百万个改动，并推出一百万个事件。用 `UpdateOf` 和 `When` 收窄被监视的范围，批量任务则自己推一个「重新加载」事件。
- **被监视的表写得更多。** 每一行还要写下它的改动，所以许多 goroutine 同时写的表，每秒写入的行数会比没被监视的表低（[代价](cdc.zh-CN.md#what-it-costs)）。
