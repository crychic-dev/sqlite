---
summary: 'How to get realtime updates and change notifications from SQLite with the cdc package: listen for changes of a table (also those of other processes and the sqlite3 shell), push them to browsers over Server-Sent Events like PocketBase realtime from every server process, resume a browser after a drop, keep a search index or a cache in step, why sqlite3_update_hook is not enough, how it compares with PocketBase, Supabase and Firebase, and its limits'
description: 'Push database changes to browsers as they happen, and notice writes made by other processes or the sqlite3 shell, without polling.'
audience: app
order: 3
read_when:
  - Making a page, a dashboard or a badge update when a row changes (realtime updates)
  - Asked how to get notified, listen for changes or subscribe to changes in SQLite
  - Asked how a program knows that another process or the sqlite3 shell changed the database
  - Asked why sqlite3_update_hook is not enough
  - Keeping a search index, a cache or another service in step with the database
  - Sending mail or calling a webhook when a status changes
  - Asked how this driver compares with PocketBase realtime, Supabase Realtime or Firestore listeners
  - Asked whether every server process can push every change to its own browsers, or how a browser picks up where it left off after a drop
---

# Realtime updates and change notifications with SQLite

You wrote the page, and the data behind it changes: an order is paid, a message arrives, a job finishes. A row committed in SQLite should reach the browser at once, even when the `sqlite3` shell wrote it (at once when your program wrote it, within about 0.1 seconds when another process did), never for a write that rolled back, and with nothing lost while your program is down. The search index, the cache and the mail that goes out should follow too, without you finding every place that writes the table. No Postgres, no message broker, no Redis.

This is realtime like PocketBase's, inside your own Go program. The [`cdc`](cdc.md) package listens for changes of a table, and hands each committed one to your program, also when another process wrote it (this is also called change data capture, CDC). What your code does with the change is up to you: push it to browsers, update an index, call a service. This page shows what to build with that, one complete server, why SQLite's update hook is not enough, how it compares with other products, and where it stops.

The library gives the changes and the position of each in the order of the commits. The rest is the app's: the hub that fans them out, the format of an event, who may see which row, and what a browser gets when it comes back. The example below is one way to write those rules, and the library ships no hub.

## Keep the page, the cache and the index consistent with the table

The table is the only truth. A change is a hint that the table moved: it says, fast, which row to look at. It does not replace reading the table, because a change can come twice, out of order for a subscription, late, or not at all to a client that was away longer than the queue keeps changes. So everything on this page pushes for speed and reads the table for correctness:

- **On the first connection and after a drop,** read the current state from the table, then apply the changes on top of it ([When the browser comes back](#when-the-browser-comes-back)).
- **When the order of two changes matters,** read the row again by its key instead of trusting the values a change carries.
- **On `queue.ErrGap` or `cdc.ErrChangesLost`,** throw away what was built from changes and build it again from the table: the browser reloads, the index or the cache is filled again.
- **For data kept outside the database** (a search index, a cache, a copy in another service), compare it with the table now and then, for example each night, and fix what differs. That catches what nothing else does: a bug in a handler, a copy changed by hand, a write the other system lost.

Push alone gives a page that is fast and sometimes wrong. Reads alone give one that is right and slow. Both give one that is right and fast.

## What you can build when you subscribe to changes

Each line says what to use. All of them read the row again by its key when they need more than the change holds, because a change may come twice and in no set order ([What it guarantees](cdc.md#what-it-guarantees)).

| You want | Do this |
| --- | --- |
| **A live page**: a dashboard, the status of an order, a badge with a count, a list of chats | Push each change to the connected browsers from every server process, with `Follow` ([the example below](#realtime-updates-in-the-browser-over-server-sent-events)). Carry the columns the page shows with `Columns`, so the browser needs no second request. |
| **A search index in step** | A subscription with `Consume`. On an Insert or an Update, read the row by the key in `c.New` and write it to the index. On a Delete, remove the key in `c.Old`. Both are safe to run twice. |
| **A cache that does not go stale** | In every process, `Follow` the changes, and delete the cached entry named by the key in `c.New` or `c.Old` ([`invalidate`](cdc.md#several-processes-and-every-process-getting-every-change)). Narrow the changes with `UpdateOf` and `When` so that a write that cannot change the cached value does not clear it. |
| **An action when a state changes**: mail, a webhook, a message to a chat | A subscription with `Consume`. `UpdateOf("status")` and `When("NEW.status = 'shipped'")` pick the change. Use (`m.Sub`, `m.ID`) as the idempotency key of the call, `queue.RetryIn` to try later and `queue.NoRetry` for an error that will not go away. |
| **A copy in another system**: a warehouse, a second service | A subscription with `Consume`. Carry the columns it needs with `Columns` and send each change (the outbox pattern, with the outbox kept for you). A failure comes again with growing waits, and what failed for good waits in `sub.Dead` until you `Requeue` it. |
| **Derived data**: totals, counters, a summary table | Compute the value again from the table by the key in the change, instead of adding one to it, so that a change that comes twice does no harm. When the derived data is in the same database, a trigger of your own is simpler: it runs in the same transaction as the write. |

## Realtime updates in the browser, over Server-Sent Events

Server-Sent Events (SSE) is a plain HTTP response that stays open, and the browser reads it with `EventSource`. It reconnects by itself, sends the `id` of the last event it got back as `Last-Event-ID`, and needs no extra library on either side.

The server below watches the `orders` table. **Each server process runs one `Follow` of the queue of the table**, so every process gets every change and pushes it to its own browsers. Each change goes to a hub, and the hub gives it to every connected browser of that process. The imports are `context`, `database/sql`, `encoding/json`, `errors`, `log`, `net/http`, `sync`, `github.com/liustack/sqlite/cdc`, `github.com/liustack/sqlite/queue`, and the database is one opened with `sqlite.Open("app.db")`.

Each event carries its position in the `id` field of the event. A browser that connects again sends the position of the last event it got, and the hub gives it the events after that from the last 1000 it keeps. When it cannot (the position is not among them, as after a restart, or the browser is too far behind), it tells the browser to load the state again with a `reload` event.

The hub keeps one buffered channel for each browser. A browser that cannot keep up must not hold `Follow` back, so when its buffer is full it is dropped: its channel is closed and its stream ends. The browser connects again and goes on from its last event.

```go
// An event is one change as a browser gets it: the id is the position right
// after it, which the browser sends back as Last-Event-ID when it connects again.
type event struct {
	id     string
	change *cdc.Change // nil for a "reload" event
	frame  []byte      // the event as it goes over the wire
}

// A client is one connected browser.
type client struct {
	ch   chan []byte
	keep func(*cdc.Change) bool
}

// A hub sends each change to the clients that want it, and keeps the last
// ones so that a browser that connects again can go on where it left off.
type hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
	base    string  // the position right before the first kept event
	kept    []event // the last events, oldest first
}

func newHub() *hub { return &hub{clients: map[*client]struct{}{}} }

// reloadFrame tells a browser to load the state again. Its id is the
// position the hub is at, where the next reconnection of the browser starts.
func reloadFrame(id string) []byte {
	return []byte("id: " + id + "\nevent: reload\ndata: reload\n\n")
}
```

Joining, with the catch-up of a browser that connects again:

```go
// after gives where in kept the events after the position id begin, and
// false when the hub does not have that position.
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

// head is the position of the last event the hub has.
func (h *hub) head() string {
	if n := len(h.kept); n > 0 {
		return h.kept[n-1].id
	}
	return h.base
}

// join adds a client. lastID is the Last-Event-ID the browser sent, or "".
// A browser that connects again gets the kept events after that position,
// or a "reload" when the hub no longer has it, as after a restart.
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

Sending to the browsers, and what makes them all load the state again:

```go
// send never waits for a client. One whose buffer is full is dropped and
// its channel closed, and its stream ends: the browser connects again, and
// goes on from the last event it got.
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

// broadcast keeps an event, up to the last 1000, and sends it.
func (h *hub) broadcast(ev event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.kept = append(h.kept, ev)
	if len(h.kept) > 1000 {
		h.base, h.kept = h.kept[0].id, h.kept[1:]
	}
	h.send(ev.frame, ev.change)
}

// reset forgets the kept events, which no browser can go on from now, and
// tells every browser to load the state again.
func (h *hub) reset(pos string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.base, h.kept = pos, nil
	h.send(reloadFrame(pos), nil)
}
```

`handle` is the function `Follow` calls, and `run` is the loop around it. When `Follow` returns `queue.ErrGap`, it cannot give every change after its position: it fell behind by more than the queue keeps (10 minutes), or the database went back to an earlier state ([the queue page](queue.md#keep-messages-and-read-them-in-order)). The hub then takes a new position from `Last`, forgets what it kept, and tells every browser to load the state again. A message that says changes may be lost (`cdc.ErrChangesLost`) does the same.

```go
// handle is the function of Follow: it makes an event of each message. A
// message that says changes may be lost makes every browser load the state
// again.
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

// run follows the queue until ctx ends. When Follow cannot give every
// message (queue.ErrGap), it starts again from the end of the queue, and the
// browsers load the state again.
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

`keep` is the place to decide per browser what it may see. Each browser gets its own function, and `send` runs it for each change while the hub holds the lock, so keep it fast and do not query the database in it. Look up what you need when the browser connects, such as the user id from the session, and test the change against that.

The stream of one browser, and the server that puts it together:

```go
// events is the stream of one browser.
func (h *hub) events(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming is not supported", http.StatusInternalServerError)
		return
	}
	// Decide per user here: look at the session, and let a change through
	// only when the user may see the row.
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
				return // dropped for being too slow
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
// serve watches the orders table and gives the handler of the app.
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
	// The routes of the app go here, such as GET /orders, which gives the
	// current rows.
	return mux, nil
}
```

The browser:

```js
const es = new EventSource("/events");
let loaded = false;
es.onopen = () => { if (!loaded) { loaded = true; reload(); } };  // the first connection: load the state
es.addEventListener("reload", () => reload());                    // the server could not resume: load the state again
es.onmessage = (e) => apply(JSON.parse(e.data));                  // {"op":"INSERT","new":{"id":7,"status":"paid","total":12.5},"old":null}
```

The event is `{"op", "new", "old"}`: the same as the change, with `new` and `old` holding the columns the table was watched with.

This code runs as a test (`cdc/doc_example_test.go`): a client connects, another goroutine inserts a row, and the client gets the event. Another test connects again with the position of an event, and gets the events after it.

### When the browser comes back

A drop is not a loss. The browser connects again by itself and sends the position of its last event. The hub gives it what came after, so the page needs no reload. Two things need a reload, and the example asks the browser for it with a `reload` event: a browser that connects again with a position the hub does not have (the server restarted, or the browser was away for more than the last 1000 changes), and any browser when the hub's `Follow` could not give every change (`queue.ErrGap`, or `cdc.ErrChangesLost` after a migration).

So a client does this at each first connection, in this order: open the stream first, then fetch the current state of the page (`reload()` above, from a route such as `GET /orders`), then apply the events that follow. The stream is opened before the fetch so that a change made between the two is not lost: it may show twice, and applying a change by the key of the row makes that harmless. Do the same when a `reload` event comes.

To resume after a restart of the server, keep the last position in the browser, and have the handler of `/events` read from it with its own `q.Follow(ctx, pos, ...)` before it joins the hub, as long as the queue still keeps it (10 minutes). That is for the app to decide: the library only gives the position and the rule that a position the queue does not keep gives `ErrGap`.

A reverse proxy that buffers responses holds the events back until its buffer is full. Turn buffering off for the route (for nginx, `proxy_buffering off`). Some proxies close a connection that stays quiet for a minute, so write a comment line (`: ping`) to the stream every 30 seconds or so.

## Why an update hook is not enough

The usual first try, when a program wants to know that SQLite changed, is `sqlite3_update_hook`, or watching the file. It falls short in four ways:

- **It does not see other processes.** The hook is called on the connection that made the write. How does your program know that another process, or the `sqlite3` shell, changed the database? It does not, with a hook.
- **It runs before the commit,** so it also fires for a write that is rolled back afterwards. A page would show a row that never existed.
- **It gives the table, the operation and the rowid,** not the row, and the row may be gone or changed by the time you read it.
- **Nothing is kept.** If the process dies after the commit and before the hook's work is done, that work is lost.

A change of `cdc` is written by a trigger in the same statement as the row, so it exists exactly when the write is committed, from any process, and waits in the database until a handler has run on it.

## How it compares with PocketBase realtime, Supabase and Firebase

All of these show changes of stored data to a program or a browser. They differ in where the changes come from and what else comes with them.

| | What it gives | What it asks |
| --- | --- | --- |
| **This driver** (`cdc`) | Each committed change of a table to your program, to a handler or to a reader in every process, with the row before and after. Written in the transaction of the write, so no change for a rollback and none lost for a crash. Kept in the database until handled, retried with waits, also when no process runs. Writes by other processes and by the `sqlite3` shell count. | You write the push to browsers, and the rules of who sees what. No query subscriptions, no client SDK, no offline cache, no broadcast or presence between clients. At least once, no order. |
| **PocketBase** ([realtime](https://pocketbase.io/docs/api-realtime/)) | A client SDK and an SSE connection: clients subscribe to a collection or a record and get its creates, updates and deletes. The access rules of the collection decide what a client gets. | Its own server and data model. |
| **Supabase Realtime** ([docs](https://supabase.com/docs/guides/realtime)) | Postgres Changes (changes of tables, filtered by the row security rules), Broadcast (messages between clients) and Presence (who is online), with client libraries. | A Postgres database and the Supabase service. |
| **Firebase Firestore** ([listeners](https://firebase.google.com/docs/firestore/query-data/listen)) | Listeners on a document or a query: the current result first, then each change to it, with client SDKs, an offline cache and security rules. | Firestore as the database. |
| **`update_hook` by hand** | SQLite's `sqlite3_update_hook`, called on the connection that made the write. | One callback for each connection, in the process that writes only. It runs before the commit, so it also sees writes that are rolled back. It has no row values, and nothing is kept: a crash loses what was not handled. |

What this driver does that a hand-made hook does not: the change is written with the row and kept until your code has handled it, it comes from any process, and a failed handler is tried again. What it does not do, that the three products do: there is nothing between your handler and the browser. The hub, the format of the event, who may see which row and what a reconnecting client gets are yours to write, as the example shows.

## Limits

- **Every process gets every change, but the hub is yours.** Each process runs its own `Follow`, so with two server processes each pushes all changes to its own browsers, also during a deploy when the old and the new server run together. Positions are the same in every process, so a browser that connects again to another process than before resumes if that process kept the event, and gets a `reload` if not.
- **Latency.** A write made in the same process wakes `Follow` at once. A write made by another process, or by the `sqlite3` shell, reaches it within about 0.1 seconds: while `Follow` waits, the driver looks for commits of other processes 10 times a second.
- **At least once for a subscription, and no order there.** A change can come twice to a subscription, and two changes of one row can come in either order. Apply an event by the key of the row, and read the row again when the order matters. `Follow` gives the changes in the order of the commits.
- **History is short.** The queue keeps each change for 10 minutes after its commit, and the hub keeps the last 1000 in memory. A client that missed more reloads.
- **Large bulk updates.** An `UPDATE` of a million rows writes a million changes in its transaction and pushes a million events. Narrow what is watched with `UpdateOf` and `When`, and for a bulk job push one event that says "reload" yourself.
- **A watched table writes more.** Each row also writes its change, so a table that many goroutines write at once reaches fewer rows a second than one that is not watched ([What it costs](cdc.md#what-it-costs)).
