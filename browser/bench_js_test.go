// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build js && wasm

package browser

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
)

// The benchmarks read and write rows shaped as a chat client's events: a
// table of 26 columns, an index of room and time, 400 bytes of content and
// a text, and a full-text index of the text. make test-browser
// ARGS="-run=^$ -bench=. -benchtime=100x" runs them.

const benchEvents = 5000

var benchPools atomic.Int64

// benchDB opens a database of its own with benchEvents rows, with key when
// it is not nil, and through a Remote when remote is set.
func benchDB(b *testing.B, key []byte, remote bool, pragmas string) *sql.DB {
	b.Helper()
	p, err := Install(context.Background(), fmt.Sprintf("bench%d", benchPools.Add(1)), 8)
	if err != nil {
		b.Fatal(err)
	}
	var o opener = p
	if remote {
		o = serve(b, p)
	}
	dsn := "/bench.db?_pragma=synchronous(NORMAL)" + pragmas
	var db *sql.DB
	if key != nil {
		db, err = o.OpenEncrypted(dsn, key)
	} else {
		db, err = o.Open(dsn)
	}
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	cols := make([]string, 20)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d TEXT", i)
	}
	if _, err := db.Exec("CREATE TABLE event (id INTEGER PRIMARY KEY, room TEXT NOT NULL, ts INTEGER NOT NULL, sender TEXT, content TEXT, body TEXT, " + strings.Join(cols, ", ") + ");" +
		"CREATE INDEX event_room_ts ON event (room, ts);" +
		"CREATE VIRTUAL TABLE event_fts USING fts5(body, content='event', content_rowid='id', tokenize='porter chinese1')"); err != nil {
		b.Fatal(err)
	}
	r := rand.New(rand.NewPCG(1, 2))
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	for i := range benchEvents {
		body := benchText(r)
		if _, err := tx.Exec("INSERT INTO event (id, room, ts, sender, content, body) VALUES (?, ?, ?, ?, ?, ?)",
			i+1, fmt.Sprintf("!room%d", r.IntN(50)), i, "@alice:example.org", strings.Repeat("x", 400), body); err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO event_fts (rowid, body) VALUES (?, ?)", i+1, body); err != nil {
			b.Fatal(err)
		}
		if i%100 == 99 {
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			if tx, err = db.Begin(); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	return db
}

var benchWords = strings.Fields("我们 今天 明天 会议 项目 服务器 消息 加密 设备 the server message key device room release build test review deploy sync search")

func benchText(r *rand.Rand) string {
	var sb strings.Builder
	for range 20 + r.IntN(20) {
		sb.WriteString(benchWords[r.IntN(len(benchWords))])
		sb.WriteByte(' ')
	}
	return sb.String()
}

type benchCase struct {
	name    string
	key     []byte
	remote  bool
	pragmas string
}

var benchCases = []benchCase{
	{name: "plain"},
	{name: "sqlcipher", key: bytes.Repeat([]byte{7}, 32)},
	{name: "sqlcipher-remote", key: bytes.Repeat([]byte{7}, 32), remote: true},
}

func BenchmarkWrite(b *testing.B) {
	for _, c := range benchCases {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				benchDB(b, c.key, c.remote, c.pragmas)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*benchEvents), "ns/event")
		})
	}
}

func BenchmarkRead(b *testing.B) {
	for _, c := range benchCases {
		b.Run(c.name, func(b *testing.B) {
			db := benchDB(b, c.key, c.remote, c.pragmas)
			r := rand.New(rand.NewPCG(3, 4))
			point, err := db.Prepare("SELECT * FROM event WHERE id = ?")
			if err != nil {
				b.Fatal(err)
			}
			defer point.Close()
			vals := make([]any, 26)
			ptrs := make([]any, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			b.ResetTimer()
			for b.Loop() {
				// A page of a room's timeline, then five events by id, and a search.
				rows, err := db.Query("SELECT * FROM event WHERE room = ? AND ts < ? ORDER BY ts DESC LIMIT 50", fmt.Sprintf("!room%d", r.IntN(50)), r.IntN(benchEvents))
				if err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
					if err := rows.Scan(ptrs...); err != nil {
						b.Fatal(err)
					}
				}
				rows.Close()
				for range 5 {
					if err := point.QueryRow(1 + r.IntN(benchEvents)).Scan(ptrs...); err != nil {
						b.Fatal(err)
					}
				}
				rows, err = db.Query("SELECT rowid FROM event_fts WHERE event_fts MATCH ? ORDER BY rank LIMIT 20", benchWords[r.IntN(len(benchWords))])
				if err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
				}
				rows.Close()
			}
		})
	}
}

func BenchmarkScan(b *testing.B) {
	for _, c := range benchCases[:2] {
		b.Run(c.name, func(b *testing.B) {
			db := benchDB(b, c.key, c.remote, c.pragmas)
			vals := make([]any, 26)
			ptrs := make([]any, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			n := 0
			b.ResetTimer()
			for b.Loop() {
				rows, err := db.Query("SELECT * FROM event WHERE room = ? ORDER BY ts LIMIT 200", fmt.Sprintf("!room%d", n%50))
				if err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
					if err := rows.Scan(ptrs...); err != nil {
						b.Fatal(err)
					}
					n++
				}
				rows.Close()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/row")
		})
	}
}

func BenchmarkIndex(b *testing.B) {
	p, err := Install(context.Background(), fmt.Sprintf("bench%d", benchPools.Add(1)), 8)
	if err != nil {
		b.Fatal(err)
	}
	db, err := p.Open("/index.db?_pragma=synchronous(NORMAL)")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE VIRTUAL TABLE t USING fts5(body, tokenize='porter chinese1')"); err != nil {
		b.Fatal(err)
	}
	r := rand.New(rand.NewPCG(5, 6))
	texts := make([]string, 1000)
	for i := range texts {
		texts[i] = benchText(r)
	}
	b.ResetTimer()
	for b.Loop() {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for _, s := range texts {
			if _, err := tx.Exec("INSERT INTO t VALUES (?)", s); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(texts)), "ns/text")
}
