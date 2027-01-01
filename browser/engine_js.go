// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build js && wasm

package browser

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"syscall/js"
)

var (
	//go:embed sqlite3.js
	engineJS []byte
	//go:embed sqlite3.wasm
	engineWasm []byte
	//go:embed bridge.js
	bridgeJS []byte
)

// engine is the module of sqlite3.js and the bridge's calls into it, loaded
// once per worker.
var engine = sync.OnceValues(func() (js.Value, error) {
	g := js.Global()
	if g.Get("importScripts").Type() != js.TypeFunction {
		return js.Value{}, errors.New("sqlite: the engine runs in a classic dedicated worker")
	}
	script := blobURL(append(append(append([]byte{}, engineJS...), '\n'), bridgeJS...), "text/javascript")
	defer revoke(script)
	if err := catch(func() { g.Call("importScripts", script) }); err != nil {
		return js.Value{}, fmt.Errorf("sqlite: load the engine: %w", err)
	}
	wasm := blobURL(engineWasm, "application/wasm")
	defer revoke(wasm)
	locate := js.FuncOf(func(js.Value, []js.Value) any { return wasm })
	defer locate.Release()
	quiet := js.FuncOf(func(js.Value, []js.Value) any { return nil })
	defer quiet.Release()
	module, err := await(context.Background(), g.Call("sqlite3InitModule", map[string]any{"locateFile": locate, "print": quiet}))
	if err != nil {
		return js.Value{}, fmt.Errorf("sqlite: start the engine: %w", err)
	}
	b := g.Call("liustackSQLiteBridge", module)
	names := make([]any, len(tokenizerNames))
	for i, n := range tokenizerNames {
		names[i] = n
	}
	makeTok, freeTok, tokenize := tokenizerFuncs()
	b.Call("setTokenizers", names, makeTok, freeTok, tokenize)
	return b, nil
})

// tokenizerFuncs makes what bridge.js calls to make, free and run a Go
// tokenizer, whose handle is the Fts5Tokenizer pointer FTS5 keeps. They are
// the engine's for as long as the worker runs, so a program that only dials
// a worker (package remote) makes none.
func tokenizerFuncs() (makeTok, freeTok, tokenize js.Func) {
	makeTok = js.FuncOf(func(_ js.Value, args []js.Value) any {
		list := make([]string, args[1].Length())
		for i := range list {
			list[i] = args[1].Index(i).String()
		}
		t, err := makeTokenizer(args[0].String(), list)
		if err != nil {
			return err.Error()
		}
		liveTokenizers.mu.Lock()
		defer liveTokenizers.mu.Unlock()
		liveTokenizers.next++
		liveTokenizers.m[liveTokenizers.next] = t
		return liveTokenizers.next
	})
	freeTok = js.FuncOf(func(_ js.Value, args []js.Value) any {
		liveTokenizers.mu.Lock()
		defer liveTokenizers.mu.Unlock()
		delete(liveTokenizers.m, args[0].Int())
		return nil
	})
	// tokenize cuts the text of args[1], a view of the engine's memory, into
	// args[3] and gives the length of the packed tokens, or minus that length
	// when args[3] is too short for them. The buffers are kept between calls,
	// as indexing a table cuts one text after another.
	tokenize = js.FuncOf(func(_ js.Value, args []js.Value) any {
		l := &liveTokenizers
		l.mu.Lock()
		defer l.mu.Unlock()
		t := l.m[args[0].Int()]
		if t == nil {
			return "no such tokenizer"
		}
		n := args[1].Length()
		if cap(l.text) < n {
			l.text = make([]byte, n, 2*n)
		}
		l.text = l.text[:n]
		js.CopyBytesToGo(l.text, args[1])
		l.out.b = l.out.b[:0]
		t.tokenize(l.text, args[2].Int(), &l.out)
		if len(l.out.b) > args[3].Length() {
			return -len(l.out.b)
		}
		js.CopyBytesToJS(args[3], l.out.b)
		return len(l.out.b)
	})
	return makeTok, freeTok, tokenize
}

// liveTokenizers are the tokenizers FTS5 made, by handle, counted from 1 as
// FTS5 takes 0 for none.
var liveTokenizers = struct {
	mu   sync.Mutex
	next int
	m    map[int]tokenizer
	text []byte // the text being cut
	out  tokens
}{m: map[int]tokenizer{}}

func blobURL(b []byte, mime string) string {
	g := js.Global()
	arr := g.Get("Uint8Array").New(len(b))
	js.CopyBytesToJS(arr, b)
	blob := g.Get("Blob").New([]any{arr}, map[string]any{"type": mime})
	return g.Get("URL").Call("createObjectURL", blob).String()
}

func revoke(url string) { js.Global().Get("URL").Call("revokeObjectURL", url) }

// catch runs f, giving back as an error what JavaScript threw.
func catch(f func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(js.Error); ok {
				err = jsError(e.Value)
				return
			}
			panic(r)
		}
	}()
	f()
	return nil
}

// jsError is a JavaScript exception as an error, its name kept for ErrBusy.
type jsError js.Value

func (e jsError) Error() string {
	v := js.Value(e)
	if v.Type() == js.TypeObject {
		if m := v.Get("message"); m.Type() == js.TypeString {
			return v.Get("name").String() + ": " + m.String()
		}
	}
	return v.String()
}

// await waits for promise p.
func await(ctx context.Context, p js.Value) (js.Value, error) {
	type result struct {
		v   js.Value
		err error
	}
	done := make(chan result, 1)
	ok := js.FuncOf(func(_ js.Value, args []js.Value) any {
		v := js.Undefined()
		if len(args) > 0 {
			v = args[0]
		}
		done <- result{v: v}
		return nil
	})
	fail := js.FuncOf(func(_ js.Value, args []js.Value) any {
		done <- result{err: jsError(args[0])}
		return nil
	})
	p.Call("then", ok, fail)
	select {
	case r := <-done:
		ok.Release()
		fail.Release()
		return r.v, r.err
	case <-ctx.Done():
		// The promise may still settle: the functions stay for it.
		return js.Value{}, ctx.Err()
	}
}

// isBusy reports whether err says another context holds the pool's files: a
// sync access handle cannot open on a file that has one open elsewhere.
func isBusy(err error) bool {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if j, ok := e.(jsError); ok {
			v := js.Value(j)
			for v.Type() == js.TypeObject {
				if v.Get("name").String() == "NoModificationAllowedError" {
					return true
				}
				v = v.Get("cause")
			}
		}
	}
	return false
}

// A Pool holds the database files of one opfs-sahpool VFS of the origin.
type Pool struct {
	bridge js.Value
	util   js.Value // the VFS's PoolUtil
	vfs    string
}

// Install loads the engine and takes the pool named name, whose files go in
// the directory ".name" of the origin private file system, with room for at
// least capacity files: a database and its journal or WAL are two. It fails
// with ErrBusy while another tab or worker of the origin holds the pool, and
// can be called again once that one lets it go. A pool whose files cannot be
// read fails and keeps them, rather than start over empty.
func Install(ctx context.Context, name string, capacity int) (*Pool, error) {
	b, err := engine()
	if err != nil {
		return nil, err
	}
	var promise js.Value
	if err := catch(func() { promise = b.Call("install", name, capacity) }); err != nil {
		return nil, err
	}
	util, err := await(ctx, promise)
	if err != nil {
		if isBusy(err) {
			return nil, fmt.Errorf("%w: %w", ErrBusy, err)
		}
		return nil, fmt.Errorf("sqlite: install pool %s: %w", name, err)
	}
	p := &Pool{bridge: b, util: util, vfs: util.Get("vfsName").String()}
	if err := p.Reserve(ctx, capacity); err != nil {
		return nil, err
	}
	return p, nil
}

// Reserve makes room in the pool for at least n files. The room stays for
// later workers.
func (p *Pool) Reserve(ctx context.Context, n int) error {
	var promise js.Value
	if err := catch(func() { promise = p.util.Call("reserveMinimumCapacity", n) }); err != nil {
		return err
	}
	_, err := await(ctx, promise)
	return err
}

// Files lists the names of the files in the pool.
func (p *Pool) Files() []string {
	names := p.util.Call("getFileNames")
	out := make([]string, names.Length())
	for i := range out {
		out[i] = names.Index(i).String()
	}
	return out
}

// Remove deletes the file name, which no open database may be using. A
// database's journal or WAL is a file of its own.
func (p *Pool) Remove(name string) error {
	var removed bool
	if err := catch(func() { removed = p.util.Call("unlink", poolPath(name)).Truthy() }); err != nil {
		return err
	}
	if !removed {
		return fmt.Errorf("sqlite: remove %s: %w", name, fs.ErrNotExist)
	}
	return nil
}

// Pause lets the pool's files go, for another tab or worker to Install it.
// It fails while a database of the pool is open.
func (p *Pool) Pause() error {
	return catch(func() { p.util.Call("pauseVfs") })
}

// Resume takes the pool's files back after Pause.
func (p *Pool) Resume(ctx context.Context) error {
	var promise js.Value
	if err := catch(func() { promise = p.util.Call("unpauseVfs") }); err != nil {
		return err
	}
	_, err := await(ctx, promise)
	return err
}

// Open opens the database of dsn in the pool.
func (p *Pool) Open(dsn string) (*sql.DB, error) { return p.open(dsn, nil) }

// OpenEncrypted opens the SQLCipher database of dsn in the pool with a raw
// 32-byte key. The caller may clear key after return, and the pool clears its
// own copy on Close.
func (p *Pool) OpenEncrypted(dsn string, key []byte) (*sql.DB, error) {
	if len(key) != 32 {
		return nil, errors.New("sqlite: expected a 32-byte database key")
	}
	k := new([32]byte)
	copy(k[:], key)
	return p.open(dsn, k)
}

func (p *Pool) open(dsn string, key *[32]byte) (*sql.DB, error) {
	c, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	c.pool, c.key = p, key
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(0)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// poolPath is name as the pool names its files: from its root.
func poolPath(name string) string {
	if !strings.HasPrefix(name, "/") {
		return "/" + name
	}
	return name
}
