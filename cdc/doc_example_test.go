// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/cdc"
	"github.com/liustack/sqlite/queue"
)

// The example of docs/queue-and-changes/realtime.md and the examples of docs/queue-and-changes/cdc.md: the
// blocks below are the Go blocks of the docs, as they are.
// TestRealtimeDocExample and TestCdcDocExample check that, and the tests
// run the code.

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

// openOrders opens a database with an orders table.
func openOrders(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT NOT NULL, total REAL NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	return db
}

// sse reads the events of an open stream.
type sse struct {
	ids, events, data chan string
}

func readStream(res *http.Response) *sse {
	s := &sse{ids: make(chan string, 100), events: make(chan string, 100), data: make(chan string, 100)}
	go func() {
		defer close(s.data)
		sc := bufio.NewScanner(res.Body)
		for sc.Scan() {
			switch line := sc.Text(); {
			case strings.HasPrefix(line, "id: "):
				s.ids <- strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "event: "):
				s.events <- strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				s.data <- strings.TrimPrefix(line, "data: ")
			}
		}
	}()
	return s
}

func get(t *testing.T, ctx context.Context, url, lastID string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func next(t *testing.T, ch <-chan string, what string) string {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("not within 10s: %s", what)
		return ""
	}
}

func TestRealtimeSSE(t *testing.T) {
	db := openOrders(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handler, err := serve(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// The browser: connected once the response head is there.
	res := get(t, ctx, srv.URL+"/events", "")
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type %q", ct)
	}
	s := readStream(res)

	// The hub follows from the end of the queue once it runs: write until
	// it has seen a row.
	var line string
	for line == "" {
		if _, err := db.Exec(`INSERT INTO orders (status, total) VALUES ('paid', 12.5)`); err != nil {
			t.Fatal(err)
		}
		select {
		case line = <-s.data:
			if line == "reload" {
				line = ""
			}
		case <-time.After(50 * time.Millisecond):
		}
	}
	var ev struct {
		Op  string
		New map[string]any
		Old map[string]any
	}
	if err := json.Unmarshal([]byte(line), &ev); err != nil {
		t.Fatalf("%v: %s", err, line)
	}
	if ev.Op != "INSERT" || ev.Old != nil || ev.New["status"] != "paid" || ev.New["total"] != 12.5 {
		t.Fatalf("event %s", line)
	}
}

// ready runs the hub on the queue of the orders table and waits until it
// follows.
func ready(t *testing.T, ctx context.Context, db *sql.DB) *hub {
	t.Helper()
	q, err := cdc.Watch(ctx, db, "orders", cdc.Columns("status", "total"))
	if err != nil {
		t.Fatal(err)
	}
	h := newHub()
	go h.run(ctx, q)
	for {
		h.mu.Lock()
		up := h.base != ""
		h.mu.Unlock()
		if up {
			// Follow starts right after Last: a row written now is read.
			time.Sleep(100 * time.Millisecond)
			return h
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func all(*cdc.Change) bool { return true }

// A browser that connects again goes on from the last event it got. A
// position the hub does not have, and a Follow that returns ErrGap, make it
// load the state again.
func TestRealtimeResume(t *testing.T) {
	db := openOrders(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := ready(t, ctx, db)
	insert := func(status string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO orders (status, total) VALUES (?, 1)`, status); err != nil {
			t.Fatal(err)
		}
	}
	frame := func(c *client) string {
		t.Helper()
		select {
		case f := <-c.ch:
			return string(f)
		case <-time.After(10 * time.Second):
			t.Fatal("no event within 10s")
			return ""
		}
	}
	id := func(f string) string {
		t.Helper()
		line, _, _ := strings.Cut(f, "\n")
		return strings.TrimPrefix(line, "id: ")
	}

	c := h.join(all, "")
	insert("a")
	first := id(frame(c))
	h.leave(c)
	insert("b")
	insert("c")
	until := func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.kept) == 3 }
	for !until() {
		time.Sleep(5 * time.Millisecond)
	}

	// Connected again with the id of the first event: the other two come.
	c = h.join(all, first)
	for _, want := range []string{`"status":"b"`, `"status":"c"`} {
		if f := frame(c); !strings.Contains(f, want) || strings.Contains(f, "reload") {
			t.Fatalf("event %q, want one with %s", f, want)
		}
	}
	h.leave(c)

	// A position the hub does not have: load the state again.
	c = h.join(all, "1.2.3.f")
	if f := frame(c); !strings.Contains(f, "event: reload") {
		t.Fatalf("event %q, want a reload", f)
	}
	h.leave(c)

	// ResetPositions makes Follow return ErrGap: the hub starts again, and
	// the connected browsers load the state again.
	c = h.join(all, "")
	if err := queue.ResetPositions(ctx, db); err != nil {
		t.Fatal(err)
	}
	if f := frame(c); !strings.Contains(f, "event: reload") {
		t.Fatalf("event %q, want a reload", f)
	}
	insert("d")
	if f := frame(c); !strings.Contains(f, `"status":"d"`) {
		t.Fatalf("event %q after the hub started again", f)
	}
}

func TestRealtimeHub(t *testing.T) {
	h := newHub()
	none := func(*cdc.Change) bool { return false }
	slow, skipped := h.join(all, ""), h.join(none, "")
	for i := range 65 {
		h.broadcast(event{id: string(rune('a' + i%26)), change: &cdc.Change{}, frame: []byte{byte(i)}})
	}
	// The slow client got its 64 messages, then was dropped.
	n := 0
	for range slow.ch {
		n++
	}
	if n != 64 {
		t.Fatalf("slow client got %d messages, want 64", n)
	}
	if len(skipped.ch) != 0 {
		t.Fatal("a client that does not want the change got it")
	}
	h.leave(slow) // after a drop: nothing to do
	h.leave(skipped)
	if len(h.clients) != 0 {
		t.Fatalf("%d clients left", len(h.clients))
	}
}

// goBlocks gives the lines of each Go block of the Markdown file path,
// without the leading spaces and tabs, and without the blank lines.
func goBlocks(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var blocks [][]string
	var block []string
	in := false
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		switch {
		case !in && line == "```go":
			in, block = true, nil
		case in && line == "```":
			in = false
			blocks = append(blocks, block)
		case in && line != "":
			block = append(block, line)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return blocks
}

// code is line without its comment, or "" for a line that is a comment.
func code(line string) string {
	if strings.HasPrefix(line, "//") {
		return ""
	}
	if i := strings.Index(line, " //"); i >= 0 {
		return line[:i]
	}
	return line
}

// checkDoc checks that each Go block of docs/queue-and-changes/name.md is in this file as it
// is, with its comments, and that the blocks of the Chinese doc are the
// same code, with their comments translated.
func checkDoc(t *testing.T, name string) {
	t.Helper()
	blocks := goBlocks(t, filepath.Join("..", "docs", "queue-and-changes", name+".md"))
	if len(blocks) == 0 {
		t.Fatalf("docs/queue-and-changes/%s.md has no Go block", name)
	}
	src, err := os.ReadFile("doc_example_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, l := range strings.Split(string(src), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	for _, b := range blocks {
		found := false
		for i := range lines {
			if i+len(b) <= len(lines) && slices.Equal(lines[i:i+len(b)], b) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("this block of docs/queue-and-changes/%s.md is not in doc_example_test.go as it is:\n%s", name, strings.Join(b, "\n"))
		}
	}
	zh := goBlocks(t, filepath.Join("..", "docs", "queue-and-changes", name+".zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/queue-and-changes/%s.zh-CN.md has %d Go blocks, docs/queue-and-changes/%s.md %d", name, len(zh), name, len(blocks))
	}
	for i := range blocks {
		var en, cn []string
		for _, l := range blocks[i] {
			if c := code(l); c != "" {
				en = append(en, c)
			}
		}
		for _, l := range zh[i] {
			if c := code(l); c != "" {
				cn = append(cn, c)
			}
		}
		if !slices.Equal(en, cn) {
			t.Errorf("Go block %d of docs/queue-and-changes/%s.zh-CN.md is not the code of docs/queue-and-changes/%s.md:\n%s", i+1, name, name, strings.Join(cn, "\n"))
		}
	}
}

func TestRealtimeDocExample(t *testing.T) { checkDoc(t, "realtime") }

// The examples of docs/queue-and-changes/cdc.md.

// reindex, rebuild, drop and clear stand for the work of the program.
var (
	reindexed = make(chan *cdc.Change, 10)
	rebuilds  = make(chan struct{}, 10)
	dropped   = make(chan *cdc.Change, 10)
	cleared   = make(chan struct{}, 10)
)

func reindex(ctx context.Context, c *cdc.Change) error { reindexed <- c; return nil }
func rebuild(ctx context.Context) error                { rebuilds <- struct{}{}; return nil }
func drop(c *cdc.Change)                               { dropped <- c }
func clear()                                           { cleared <- struct{}{} }

// invalidate calls drop for each change of the watched table, in every
// process that runs it, and clear when changes may have been lost.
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

// Use: a subscription handles each change, and Follow gives each change to
// every process. A migration that drops the table gives ErrChangesLost.
func TestCdcDocUse(t *testing.T) {
	db := openOrders(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			q, err := cdc.Watch(ctx, db, "orders")
			if err != nil {
				return err
			}
			sub, err := q.Subscribe(ctx, "index")
			if err != nil {
				return err
			}

			// For the life of the program, in a goroutine of its own:
			err = sub.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
				c, err := cdc.Decode(m)
				if errors.Is(err, cdc.ErrChangesLost) {
					return rebuild(ctx) // changes may be missing: build the index again from the table
				}
				if err != nil {
					return err
				}
				return reindex(ctx, c) // nil: handled. An error or a panic: again later
			}, queue.OnError(func(err error) { slog.Error("watch orders", "err", err) }))
			return err
		}()
	}()
	// Watch with the same options writes nothing, and gives the queue.
	var q *queue.Queue
	for q == nil {
		time.Sleep(10 * time.Millisecond)
		if q2, err := cdc.Watch(ctx, db, "orders"); err == nil {
			if _, err := q2.Subscription(ctx, "index"); err == nil {
				q = q2
			}
		}
	}
	invalidated := make(chan error, 1)
	go func() { invalidated <- invalidate(ctx, q, drop, clear) }()
	time.Sleep(200 * time.Millisecond) // Follow starts from the end of the queue
	if _, err := db.Exec(`INSERT INTO orders (status, total) VALUES ('paid', 1)`); err != nil {
		t.Fatal(err)
	}
	if c := within(t, reindexed, "the change is handled"); c.Op != cdc.Insert {
		t.Fatalf("change %+v", c)
	}
	if c := within(t, dropped, "the change is followed"); c.Op != cdc.Insert {
		t.Fatalf("change %+v", c)
	}
	// A migration drops the table and makes it again.
	if _, err := db.Exec(`DROP TABLE orders; CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT NOT NULL, total REAL NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	within(t, rebuilds, "the index is built again")
	within(t, cleared, "the cache is cleared")
	cancel()
	for range 2 {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case err := <-invalidated:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("not stopped within 10s")
		}
	}
}

func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("not within 10s: %s", what)
		var zero T
		return zero
	}
}

// The Change of the docs, and Blob and Real in a struct.
func TestCdcDocChange(t *testing.T) {
	type Change struct {
		Op  cdc.Op          // cdc.Insert, Update or Delete
		New json.RawMessage // the row after an INSERT or UPDATE, nil for a DELETE
		Old json.RawMessage // the row before an UPDATE or DELETE, nil for an INSERT
	}
	var _ Change = Change(cdc.Change{})
	c := &cdc.Change{New: json.RawMessage(`{"ID":7,"Photo":{"$blob":"6869"},"Score":{"$real":"inf"}}`)}
	var row struct {
		ID    int64
		Photo cdc.Blob // a []byte field would want base64
		Score cdc.Real // a float64 field would refuse {"$real":"inf"}
	}
	err := json.Unmarshal(c.New, &row)
	if err != nil || row.ID != 7 || string(row.Photo) != "hi" || float64(row.Score) <= 1e308 {
		t.Fatalf("%+v, %v", row, err)
	}
}

// Options of Watch, Dead, and Unwatch.
func TestCdcDocAdmin(t *testing.T) {
	db := openOrders(t)
	ctx := t.Context()
	q, err := cdc.Watch(ctx, db, "orders",
		cdc.On(cdc.Insert, cdc.Update), // these writes only, all three if not given
		cdc.UpdateOf("status"),         // an UPDATE only when it sets status
		cdc.When("NEW.total > 0"),      // only when this SQL holds
		cdc.Columns("status", "total"), // carried besides the primary key
	)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := q.Subscribe(ctx, "index")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO orders (status, total) VALUES ('a', 1), ('b', 1), ('c', 1), ('d', 1)`); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go sub.Consume(cctx, func(context.Context, *queue.Message) error { return queue.NoRetry(errors.New("bad row")) })
	for {
		d, err := sub.Dead(ctx, 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(d) == 4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	time.Sleep(100 * time.Millisecond)
	func() {
		dead, err := sub.Dead(ctx, 100)                 // the first 100, by ID
		n, err := sub.Requeue(ctx, []int64{dead[0].ID}) // once the handler is fixed
		n, err = sub.Delete(ctx, []int64{dead[1].ID})   // not wanted: deletes the change, not the row
		if err != nil || n != 1 {
			t.Fatalf("Delete: %d, %v", n, err)
		}
		if left, err := sub.Dead(ctx, 100); err != nil || len(left) != 2 {
			t.Fatalf("%d dead changes after Requeue and Delete, %v, want 2", len(left), err)
		}
	}()
	if l, err := cdc.List(ctx, db); err != nil || len(l) != 1 || l[0].Table != "orders" {
		t.Fatalf("List: %+v, %v", l, err)
	}
	func() {
		err := cdc.Unwatch(ctx, db, "orders")
		if err != nil {
			t.Fatal(err)
		}
	}()
	if _, err := q.Last(ctx); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Last after Unwatch: %v", err)
	}
}

func TestCdcDocExample(t *testing.T) { checkDoc(t, "cdc") }
