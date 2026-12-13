// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// errEnough is what the fn of a test returns to end Follow.
var errEnough = errors.New("enough")

// followN reads qs from pos until it has n messages or more, and gives
// them, with the position after the last batch.
func followN(t *testing.T, pos Pos, n int, qs ...*Queue) ([]*Message, Pos) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var out []*Message
	err := Follow(ctx, pos, func(ms []*Message, p Pos) error {
		if len(ms) == 0 {
			t.Errorf("Follow called fn with no message")
		}
		out = append(out, ms...)
		pos = p
		if len(out) >= n {
			return errEnough
		}
		return nil
	}, qs...)
	if !errors.Is(err, errEnough) {
		t.Fatalf("Follow: %v, with %d of %d messages", err, len(out), n)
	}
	return out, pos
}

// followErr runs Follow on qs from pos, and gives the error it returns,
// which it must within 5 seconds.
func followErr(t *testing.T, pos Pos, qs ...*Queue) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := Follow(ctx, pos, func([]*Message, Pos) error { return nil }, qs...)
	if ctx.Err() != nil {
		t.Fatalf("Follow returned no error within 5s, then %v", err)
	}
	return err
}

// last gives the position of qs now.
func last(t *testing.T, qs ...*Queue) Pos {
	t.Helper()
	p, err := Last(t.Context(), qs...)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// followedBodies gives the bodies of ms, in order.
func followedBodies(ms []*Message) []string {
	var out []string
	for _, m := range ms {
		out = append(out, string(m.Body))
	}
	return out
}

// A Pos says itself as a string, and ParsePos gives it back. ParsePos
// refuses what no Pos says.
func TestPosString(t *testing.T) {
	for _, p := range []Pos{
		{w: 10, id: 7, nonce: -123456789, group: 0xdeadbeef01},
		{w: 0, id: 0, nonce: 0, group: 1},
		{w: 1 << 62, id: 1 << 61, nonce: 1<<63 - 1, group: 1<<64 - 1},
	} {
		s := p.String()
		got, err := ParsePos(s)
		if err != nil {
			t.Fatalf("ParsePos(%q): %v", s, err)
		}
		if got != p {
			t.Fatalf("ParsePos(%q) = %+v, want %+v", s, got, p)
		}
	}
	if s := (Pos{}).String(); s != "" {
		t.Errorf("the zero Pos says %q", s)
	}
	for _, s := range []string{"", "x", "1.2.3", "1.2.3.4.5", "1.2.3.zz", "a.2.3.4", "-1.0.0.1", "1.2.3.1", "5.0.7.1", "5.1.2.0", "05.1.2.1", "5.1.+2.1"} {
		if p, err := ParsePos(s); err == nil {
			t.Errorf("ParsePos(%q) = %+v, want an error", s, p)
		}
	}
}

// Follow from a position Last gave hands over the messages published after
// it, in the order of their IDs, each with its queue and a position right
// after it. Follow from the position of a message goes on after it.
func TestFollowFromLast(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(time.Hour))
	publish(t, q, "a")
	publish(t, q, "b")
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range []string{"c", "d", "e"} {
		publish(t, q, b)
	}
	ms, _ := followN(t, pos, 3, q)
	if got := followedBodies(ms); !slices.Equal(got, []string{"c", "d", "e"}) {
		t.Fatalf("Follow gave %v, want c, d, e", got)
	}
	for i, m := range ms {
		if m.Queue != "kept" || m.Sub != "" || m.Attempt != 0 || m.PublishedAt.IsZero() {
			t.Errorf("message %d: %+v", i, m)
		}
		if i > 0 && m.ID <= ms[i-1].ID {
			t.Errorf("IDs not increasing: %d after %d", m.ID, ms[i-1].ID)
		}
	}
	after, _ := followN(t, ms[0].Pos, 2, q)
	if got := followedBodies(after); !slices.Equal(got, []string{"d", "e"}) {
		t.Fatalf("Follow from the position of c gave %v, want d, e", got)
	}
	// q.Follow is Follow of q alone, and the position of one is the other's.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = q.Follow(ctx, ms[1].Pos, func(got []*Message, _ Pos) error {
		if b := followedBodies(got); !slices.Equal(b, []string{"e"}) {
			t.Errorf("q.Follow gave %v, want e", b)
		}
		return errEnough
	})
	if !errors.Is(err, errEnough) {
		t.Fatal(err)
	}
}

// Follow wakes as a message is published in the process, without waiting
// for its poll.
func TestFollowWakes(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(time.Hour), limited(func(l *limits) { l.poll = time.Hour }))
	pos := last(t, q)
	got := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		done <- q.Follow(t.Context(), pos, func([]*Message, Pos) error {
			got <- time.Now()
			return errEnough
		})
	}()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	publish(t, q, "x")
	at := recv(t, got, "the message published")
	if d := at.Sub(start); d > time.Second {
		t.Fatalf("Follow got the message after %v", d)
	}
	if err := <-done; !errors.Is(err, errEnough) {
		t.Fatal(err)
	}
}

// Follow returns the error of fn as it is, and ctx.Err() once ctx ends.
func TestFollowReturns(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(time.Hour))
	pos := last(t, q)
	publish(t, q, "x")
	mine := errors.New("mine")
	if err := q.Follow(t.Context(), pos, func([]*Message, Pos) error { return mine }); err != mine {
		t.Fatalf("Follow returned %v, want the error of fn", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, p := followN(t, pos, 1, q)
	if err := q.Follow(ctx, p, func([]*Message, Pos) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Follow returned %v once ctx ended", err)
	}
	if err := q.Follow(t.Context(), p, nil); err == nil {
		t.Fatal("Follow with no fn ran")
	}
}

// Follow cuts a batch at the limit of messages and of bytes, and goes on
// with the next. A batch cut ends at its last message, and one not cut at
// the last ID the table gave: every message of the queue up to it was read.
func TestFollowBatches(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(time.Hour), limited(func(l *limits) { l.batch = 3; l.followBytes = 10 }))
	pos := last(t, q)
	for i := range 7 {
		publish(t, q, strconv.Itoa(i))
	}
	big := newQueue(t, db, "big", Retain(time.Hour), limited(func(l *limits) { l.batch = 3; l.followBytes = 10 }))
	bpos := last(t, big)
	for range 4 {
		publish(t, big, "123456")
	}
	// The table gives an ID past the last message of both.
	publish(t, newQueue(t, db, "plain"), "p")
	for _, c := range []struct {
		q    *Queue
		pos  Pos
		want []int
	}{{q, pos, []int{3, 3, 1}}, {big, bpos, []int{2, 2}}} {
		var sizes []int
		var n int
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err := c.q.Follow(ctx, c.pos, func(ms []*Message, p Pos) error {
			sizes = append(sizes, len(ms))
			n += len(ms)
			if p != ms[len(ms)-1].Pos && len(ms) == 3 {
				t.Errorf("a full batch ends at %+v, its last message at %+v", p, ms[len(ms)-1].Pos)
			}
			if n == sum(c.want) && (p.w != seqOf(t, db) || p.id != ms[len(ms)-1].ID) {
				t.Errorf("the last batch, not full, ends at %+v: want the last ID given, %d, and its last message, %d", p, seqOf(t, db), ms[len(ms)-1].ID)
			}
			if n == sum(c.want) {
				return errEnough
			}
			return nil
		})
		cancel()
		if !errors.Is(err, errEnough) || !slices.Equal(sizes, c.want) {
			t.Errorf("queue %s: batches %v (%v), want %v", c.q.name, sizes, err, c.want)
		}
	}
}

func sum(xs []int) (n int) {
	for _, x := range xs {
		n += x
	}
	return n
}

// What Last and Follow refuse: no queue, the same queue twice, queues of
// other tables or databases, a queue that keeps no message (also one with
// no default subscription), the zero Pos and the Pos of other queues. None
// of them is ErrGap: a new position would not do.
func TestFollowRefuses(t *testing.T) {
	db := openDB(t)
	other := openDB(t)
	a := newQueue(t, db, "a", Retain(time.Hour))
	b := newQueue(t, db, "b", Retain(time.Hour))
	elsewhere := newQueue(t, db, "a", Table("other_table"), Retain(time.Hour))
	far := newQueue(t, other, "a", Retain(time.Hour))
	plain := newQueue(t, db, "plain")
	sys := newQueue(t, db, "sys")
	if _, err := db.Exec(`UPDATE ` + defaultTable + `_queues SET no_default = 1 WHERE queue = 'sys'`); err != nil {
		t.Fatal(err)
	}
	same := newQueue(t, db, "a")
	for name, qs := range map[string][]*Queue{
		"none": nil, "twice": {a, same}, "nil": {a, nil}, "other table": {a, elsewhere}, "other database": {a, far},
		"retain 0": {plain}, "retain 0 with another": {a, plain}, "no default subscription, retain 0": {sys},
	} {
		if _, err := Last(t.Context(), qs...); err == nil || errors.Is(err, ErrGap) {
			t.Errorf("Last of %s: %v", name, err)
		}
		if err := followErr(t, last(t, a), qs...); err == nil || errors.Is(err, ErrGap) {
			t.Errorf("Follow of %s: %v", name, err)
		}
	}
	if err := followErr(t, Pos{}, a); err == nil || errors.Is(err, ErrGap) {
		t.Errorf("Follow from the zero Pos: %v", err)
	}
	for name, qs := range map[string][]*Queue{"b": {b}, "a and b": {a, b}, "a in another table": {elsewhere}} {
		if err := followErr(t, last(t, a), qs...); err == nil || errors.Is(err, ErrGap) {
			t.Errorf("Follow of %s from a position of a: %v", name, err)
		}
	}
	// The order the queues are given in does not matter.
	pos := last(t, a, b)
	publish(t, b, "x")
	if ms, _ := followN(t, pos, 1, b, a); !slices.Equal(followedBodies(ms), []string{"x"}) {
		t.Fatalf("Follow of b and a from a position of a and b: %v", followedBodies(ms))
	}
}

// Each check of a position, made alone, gives ErrGap: messages after it
// were deleted (trimmed_to), the message it saw last is gone or another,
// it is past the last ID given, or a message turned up at or below it.
func TestFollowGaps(t *testing.T) {
	for _, c := range []struct {
		name string
		do   func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64)
	}{
		{"messages after it deleted", func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64) {
			publish(t, q, "b")
			if _, err := db.Exec(`DELETE FROM `+defaultTable+` WHERE id > ?`, a); err != nil {
				t.Fatal(err)
			}
		}},
		{"its message deleted", func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64) {
			if _, err := db.Exec(`DELETE FROM `+defaultTable+` WHERE id = ?`, a); err != nil {
				t.Fatal(err)
			}
		}},
		{"its message another", func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64) {
			if _, err := db.Exec(`UPDATE `+defaultTable+` SET nonce = nonce + 1 WHERE id = ?`, a); err != nil {
				t.Fatal(err)
			}
		}},
		{"past the last ID", func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64) {
			pos.w += 5
		}},
		{"a message turned up below it", func(t *testing.T, db *sql.DB, q *Queue, pos *Pos, a int64) {
			// The position is past a message of a queue it does not read,
			// which goes, and one of q gets its ID.
			if _, err := db.Exec(`DELETE FROM `+defaultTable+` WHERE id = ?`, pos.w); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO `+defaultTable+` (id, queue, body, published_at, run_at) VALUES (?, 'kept', x'', 0, 0)`, pos.w); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "kept", Retain(time.Hour))
			plain := newQueue(t, db, "plain")
			publish(t, q, "a")
			a := messageIDs(t, db, "kept")[0]
			publish(t, plain, "other")
			pos := last(t, q)
			if pos.id != a || pos.w != a+1 {
				t.Fatalf("Last: %+v, want the watermark at %d and the message %d", pos, a+1, a)
			}
			c.do(t, db, q, &pos, a)
			if err := followErr(t, pos, q); !errors.Is(err, ErrGap) {
				t.Fatalf("Follow: %v, want ErrGap", err)
			}
		})
	}
}

// copyFile copies the file from to to, and says whether from was there.
func copyFile(t *testing.T, from, to string) bool {
	t.Helper()
	in, err := os.Open(from)
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return true
}

// A database that goes back to an earlier state, its files copied back
// (with the WAL) or a copy restored (VACUUM INTO, as a restore from a
// replica writes an earlier state), gives ErrGap from a position read
// after that state: also once it gave the same IDs to other messages.
func TestFollowGapAfterRestore(t *testing.T) {
	for _, how := range []string{"files copied back", "copy restored"} {
		t.Run(how, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "q.db")
			backup := filepath.Join(dir, "backup")
			if err := os.Mkdir(backup, 0o755); err != nil {
				t.Fatal(err)
			}
			db := openPath(t, path)
			q := newQueue(t, db, "kept", Retain(time.Hour))
			publish(t, q, "a")
			pos0 := last(t, q)
			if how == "files copied back" {
				// Copied as they are, with the WAL, while the database is
				// open: nothing writes.
				for _, s := range []string{"", "-wal"} {
					copyFile(t, path+s, filepath.Join(backup, "q.db"+s))
				}
			} else if _, err := db.Exec(`VACUUM INTO ?`, filepath.Join(backup, "q.db")); err != nil {
				t.Fatal(err)
			}
			publish(t, q, "b")
			publish(t, q, "c")
			_, pos1 := followN(t, pos0, 2, q)
			waitRounds()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			for _, s := range []string{"", "-wal", "-shm"} {
				if err := os.Remove(path + s); err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				copyFile(t, filepath.Join(backup, "q.db"+s), path+s)
			}
			db = openPath(t, path)
			q = newQueue(t, db, "kept")
			if err := followErr(t, pos1, q); !errors.Is(err, ErrGap) {
				t.Fatalf("Follow from a position past the state restored: %v, want ErrGap", err)
			}
			// The IDs of b and c again, for other messages.
			publish(t, q, "b again")
			publish(t, q, "c again")
			if err := followErr(t, pos1, q); !errors.Is(err, ErrGap) {
				t.Fatalf("Follow once the IDs were given again: %v, want ErrGap", err)
			}
			// The position read before the state restored is good.
			if ms, _ := followN(t, pos0, 2, q); !slices.Equal(followedBodies(ms), []string{"b again", "c again"}) {
				t.Fatalf("Follow from the position of the state restored: %v", followedBodies(ms))
			}
		})
	}
}

// A position read past the state a copy restores, with the last ID given
// a message of another queue, gives ErrGap once the queue gave that ID to
// a message of its own that is then gone or was never kept: published
// while the queue kept none, handled while it kept none, or deleted by
// cleanup. The message the position saw last is still there.
func TestFollowGapAfterRestoreIDReused(t *testing.T) {
	const d = 100 * time.Millisecond
	for _, c := range []struct {
		name string
		do   func(t *testing.T, db *sql.DB, q *Queue)
	}{
		{"published while not kept", func(t *testing.T, db *sql.DB, q *Queue) {
			newQueue(t, db, "kept", Retain(0))
			publish(t, q, "b")
			newQueue(t, db, "kept", Retain(time.Hour))
		}},
		{"handled while not kept", func(t *testing.T, db *sql.DB, q *Queue) {
			publish(t, q, "b")
			newQueue(t, db, "kept", Retain(0))
			if _, err := db.Exec(`DELETE FROM ` + deliveries + ` WHERE msg = 2`); err != nil {
				t.Fatal(err)
			}
			newQueue(t, db, "kept", Retain(time.Hour))
		}},
		{"deleted by cleanup", func(t *testing.T, db *sql.DB, q *Queue) {
			newQueue(t, db, "kept", Retain(d))
			publish(t, q, "b")
			if _, err := db.Exec(`DELETE FROM ` + deliveries + ` WHERE msg = 2`); err != nil {
				t.Fatal(err)
			}
			publish(t, q, "c")
			clean(t, q)
			pastRetain(d)
			clean(t, q)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			db := openPath(t, filepath.Join(dir, "q.db"))
			q := newQueue(t, db, "kept", Retain(time.Hour))
			publish(t, q, "a")
			if _, err := db.Exec(`VACUUM INTO ?`, filepath.Join(dir, "copy.db")); err != nil {
				t.Fatal(err)
			}
			publish(t, newQueue(t, db, "other"), "o")
			pos := last(t, q)
			if pos.id != 1 || pos.w != 2 {
				t.Fatalf("Last: %v, want the watermark at 2 and the message 1", pos)
			}
			db = openPath(t, filepath.Join(dir, "copy.db"))
			q = newQueue(t, db, "kept")
			c.do(t, db, q)
			if lg := loggedOf(t, db, "kept"); lg[1][0] != 1 || lg[2][0] != 0 {
				t.Fatalf("the messages of the queue: %v, want 1 logged and 2 gone or not logged", lg)
			}
			publish(t, q, "d")
			if err := followErr(t, pos, q); !errors.Is(err, ErrGap) {
				t.Fatalf("Follow: %v, want ErrGap", err)
			}
		})
	}
}

// A position whose queue dropped messages after the last it saw, here as
// the queue began to keep them, knows that drop: Follow from it hands over
// what comes after, and gives ErrGap in a copy restored from before, where
// the queue began to keep messages again at the same ID.
func TestFollowFromDrop(t *testing.T) {
	dir := t.TempDir()
	db := openPath(t, filepath.Join(dir, "q.db"))
	publish(t, newQueue(t, db, "other"), "o")
	if _, err := db.Exec(`VACUUM INTO ?`, filepath.Join(dir, "copy.db")); err != nil {
		t.Fatal(err)
	}
	q := newQueue(t, db, "kept", Retain(time.Hour))
	pos := last(t, q)
	if pos.id != 1 || pos.w != 1 {
		t.Fatalf("Last: %v, want the watermark and the drop at 1", pos)
	}
	publish(t, q, "a")
	if ms, _ := followN(t, pos, 1, q); !slices.Equal(followedBodies(ms), []string{"a"}) {
		t.Fatalf("Follow: %v", followedBodies(ms))
	}
	db = openPath(t, filepath.Join(dir, "copy.db"))
	q = newQueue(t, db, "kept", Retain(time.Hour))
	publish(t, q, "b")
	if err := followErr(t, pos, q); !errors.Is(err, ErrGap) {
		t.Fatalf("Follow in the copy: %v, want ErrGap", err)
	}
}

// A position read right after ResetPositions knows that drop: in a copy
// restored from before, where ResetPositions ran too and moved the IDs to
// the same place, Follow from it gives ErrGap.
func TestFollowFromReset(t *testing.T) {
	dir := t.TempDir()
	db := openPath(t, filepath.Join(dir, "q.db"))
	q := newQueue(t, db, "kept", Retain(time.Hour))
	publish(t, newQueue(t, db, "other"), "o")
	if _, err := db.Exec(`VACUUM INTO ?`, filepath.Join(dir, "copy.db")); err != nil {
		t.Fatal(err)
	}
	if err := ResetPositions(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	pos := last(t, q)
	db = openPath(t, filepath.Join(dir, "copy.db"))
	q = newQueue(t, db, "kept")
	if err := ResetPositions(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if now := last(t, q); now.w != pos.w || now.id != pos.id {
		t.Fatalf("Last in the copy: %v, want the watermark and the drop of %v", now, pos)
	}
	publish(t, q, "b")
	if err := followErr(t, pos, q); !errors.Is(err, ErrGap) {
		t.Fatalf("Follow in the copy: %v, want ErrGap", err)
	}
}

// A queue that stops keeping messages (Retain(0)) and keeps them again
// gives ErrGap from a position read before: what was published and
// handled meanwhile is gone, and moved no trimmed_to. While it keeps none,
// Last and Follow refuse it. The same for a queue with no default
// subscription, whose messages are logged also while it keeps none.
func TestFollowRetainOffAndOn(t *testing.T) {
	for _, noDefault := range []bool{false, true} {
		t.Run(fmt.Sprint("no default ", noDefault), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "kept", Retain(time.Hour))
			if noDefault {
				if _, err := db.Exec(`UPDATE ` + defaultTable + `_queues SET no_default = 1 WHERE queue = 'kept'`); err != nil {
					t.Fatal(err)
				}
			}
			subscribe(t, q, "s")
			publish(t, q, "a")
			pos := last(t, q)
			newQueue(t, db, "kept", Retain(0))
			if err := followErr(t, pos, q); err == nil || errors.Is(err, ErrGap) {
				t.Fatalf("Follow of a queue that keeps none: %v", err)
			}
			publish(t, q, "b")
			// b is handled, and goes: a stays, its subscription has it.
			ids := messageIDs(t, db, "kept")
			if _, err := db.Exec(`DELETE FROM `+deliveries+` WHERE msg = ?`, ids[len(ids)-1]); err != nil {
				t.Fatal(err)
			}
			clean(t, q)
			if got := messageIDs(t, db, "kept"); len(got) != 1 || got[0] != pos.id {
				t.Fatalf("the queue has %v, want only a, %d", got, pos.id)
			}
			newQueue(t, db, "kept", Retain(time.Hour))
			if err := followErr(t, pos, q); !errors.Is(err, ErrGap) {
				t.Fatalf("Follow once the queue keeps messages again: %v, want ErrGap", err)
			}
		})
	}
}

// Follow ends its read before it calls fn: a TRUNCATE checkpoint in fn
// completes.
func TestFollowNoReadInFn(t *testing.T) {
	db := openDB(t, "_pragma=busy_timeout(300)")
	q := newQueue(t, db, "kept", Retain(time.Hour))
	pos := last(t, q)
	publish(t, q, "a")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := q.Follow(ctx, pos, func([]*Message, Pos) error {
		var busy, log, done int
		if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &log, &done); err != nil {
			return err
		}
		if busy != 0 {
			return fmt.Errorf("the checkpoint in fn did not complete: busy %d, log %d, done %d", busy, log, done)
		}
		return errEnough
	})
	if !errors.Is(err, errEnough) {
		t.Fatal(err)
	}
}

// Queues read together give one stream, by ID, each message once, each
// with its queue, and nothing of a queue not read.
func TestFollowQueues(t *testing.T) {
	db := openDB(t)
	small := limited(func(l *limits) { l.batch = 7 })
	a := newQueue(t, db, "a", Retain(time.Hour), small)
	b := newQueue(t, db, "b", Retain(time.Hour), small)
	c := newQueue(t, db, "c", Retain(time.Hour), small)
	publish(t, a, "before")
	pos := last(t, a, b)
	const n = 200
	errs := make(chan error, 3)
	for _, q := range []*Queue{a, b, c} {
		go func() {
			for i := range n {
				if err := q.Publish(t.Context(), []byte(q.name+strconv.Itoa(i))); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	ms, _ := followN(t, pos, 2*n, b, a)
	if len(ms) != 2*n {
		t.Fatalf("%d messages, want %d", len(ms), 2*n)
	}
	seen := map[string]bool{}
	for i, m := range ms {
		if i > 0 && m.ID <= ms[i-1].ID {
			t.Fatalf("message %d has ID %d after %d", i, m.ID, ms[i-1].ID)
		}
		if !strings.HasPrefix(string(m.Body), m.Queue) || m.Queue == "c" {
			t.Fatalf("message %d: queue %q, body %q", i, m.Queue, m.Body)
		}
		if seen[string(m.Body)] {
			t.Fatalf("%q twice", m.Body)
		}
		seen[string(m.Body)] = true
	}
}

// The statement that reads queues together finds each queue's messages in
// its index, in order, and merges them: it sorts nothing, however many
// messages come after the position.
func TestFollowPlan(t *testing.T) {
	db := openDB(t)
	var qs []*Queue
	for _, name := range []string{"a", "b", "c"} {
		qs = append(qs, newQueue(t, db, name, Retain(time.Hour)))
	}
	for i := 1; i <= 3; i++ {
		r, err := readerOf(qs[:i])
		if err != nil {
			t.Fatal(err)
		}
		args := []any{0, 10}
		for _, q := range qs[:i] {
			args = append(args, q.name)
		}
		p := plan(t, qs[0], r.messages, args...)
		t.Logf("%d queues:\n%s", i, strings.Join(p, "\n"))
		searches := 0
		for _, step := range p {
			switch {
			case strings.Contains(step, "TEMP B-TREE"), strings.HasPrefix(step, "SCAN "):
				t.Errorf("%d queues: %s", i, step)
			case strings.HasPrefix(step, "SEARCH "):
				searches++
				if !strings.Contains(step, "USING INDEX "+defaultTable+"_log (queue=? AND id>?)") {
					t.Errorf("%d queues: %s", i, step)
				}
			}
		}
		if searches != i {
			t.Errorf("%d queues: %d searches", i, searches)
		}
	}
	r, err := readerOf(qs)
	if err != nil {
		t.Fatal(err)
	}
	names := `["a","b","c"]`
	for _, c := range []stmt{
		{"state", r.state, []any{defaultTable, 1, 5, names}},
		{"anchor", r.anchor, []any{1}},
		{"last", r.last, []any{defaultTable, names}},
	} {
		p := plan(t, qs[0], c.query, c.args...)
		t.Logf("%s:\n%s", c.name, strings.Join(p, "\n"))
		for _, step := range p {
			// sqlite_sequence has a row for each table with AUTOINCREMENT.
			if strings.HasPrefix(step, "SCAN main.") && step != "SCAN main.sqlite_sequence" {
				t.Errorf("%s: %s", c.name, step)
			}
		}
	}
}

// ResetPositions makes every position read before give ErrGap, also one
// read right before with nothing published since, and wakes a Follow
// that waits. Last gives good positions after.
func TestResetPositions(t *testing.T) {
	db := openDB(t)
	a := newQueue(t, db, "a", Retain(time.Hour))
	b := newQueue(t, db, "b", Retain(time.Hour))
	publish(t, a, "1")
	old := last(t, a)
	ab := last(t, a, b)
	publish(t, b, "2")
	_, read := followN(t, ab, 1, a, b)
	publish(t, a, "3")
	ms, _ := followN(t, old, 1, a)
	waiting := make(chan error, 1)
	go func() {
		waiting <- a.Follow(t.Context(), ms[0].Pos, func([]*Message, Pos) error { return nil })
	}()
	now := last(t, a, b)
	time.Sleep(100 * time.Millisecond)
	if err := ResetPositions(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if err := recv(t, waiting, "the Follow that waited to return"); !errors.Is(err, ErrGap) {
		t.Fatalf("the Follow that waited: %v, want ErrGap", err)
	}
	for name, c := range map[string]struct {
		pos Pos
		qs  []*Queue
	}{"old": {old, []*Queue{a}}, "read": {read, []*Queue{a, b}}, "now": {now, []*Queue{a, b}}} {
		if err := followErr(t, c.pos, c.qs...); !errors.Is(err, ErrGap) {
			t.Errorf("Follow from the position %s: %v, want ErrGap", name, err)
		}
	}
	fresh := last(t, a, b)
	publish(t, b, "4")
	if got, _ := followN(t, fresh, 1, a, b); !slices.Equal(followedBodies(got), []string{"4"}) {
		t.Fatalf("Follow from Last after ResetPositions: %v", followedBodies(got))
	}
	// Another table, and one that is not there.
	other := newQueue(t, db, "a", Table("other"), Retain(time.Hour))
	publish(t, other, "o")
	opos := last(t, other)
	if err := ResetPositions(t.Context(), db, Table("absent")); err != nil {
		t.Fatal(err)
	}
	if got, _ := followN(t, fresh, 1, a, b); !slices.Equal(followedBodies(got), []string{"4"}) {
		t.Fatalf("Follow after ResetPositions of another table: %v", followedBodies(got))
	}
	if err := ResetPositions(t.Context(), db, Table("other")); err != nil {
		t.Fatal(err)
	}
	if err := followErr(t, opos, other); !errors.Is(err, ErrGap) {
		t.Fatalf("Follow of the other table: %v, want ErrGap", err)
	}
	if err := ResetPositions(t.Context(), db, Retain(time.Hour)); err == nil {
		t.Fatal("ResetPositions took Retain")
	}
}

// ResetPositions on a table of messages that never had one, with no row
// in sqlite_sequence, still makes the positions read before give ErrGap.
func TestResetPositionsNoMessage(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(time.Hour))
	old := last(t, q)
	if err := ResetPositions(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if now := last(t, q); now == old {
		t.Fatalf("Last gives %v before and after ResetPositions", now)
	}
	publish(t, q, "a")
	if err := followErr(t, old, q); !errors.Is(err, ErrGap) {
		t.Fatalf("Follow from the position read before ResetPositions: %v, want ErrGap", err)
	}
}

// A reader that stays at the last message while no other comes keeps its
// place past the retain: cleanup keeps the newest message it may delete.
func TestFollowIdlePastRetain(t *testing.T) {
	const d = 100 * time.Millisecond
	db := openDB(t)
	q := newQueue(t, db, "kept", Retain(d))
	pos := last(t, q)
	publish(t, q, "a")
	handleAll(t, q, 1)
	got := make(chan string, 10)
	done := make(chan error, 1)
	go func() {
		done <- q.Follow(t.Context(), pos, func(ms []*Message, _ Pos) error {
			for _, m := range ms {
				got <- string(m.Body)
			}
			if string(ms[len(ms)-1].Body) == "b" {
				return errEnough
			}
			return nil
		})
	}()
	if b := recv(t, got, "a"); b != "a" {
		t.Fatal(b)
	}
	for range 3 {
		clean(t, q)
		pastRetain(d)
	}
	clean(t, q)
	publish(t, q, "b")
	if b := recv(t, got, "b"); b != "b" {
		t.Fatal(b)
	}
	if err := <-done; !errors.Is(err, errEnough) {
		t.Fatal(err)
	}
}

// Consume and Dead give each message with its queue too.
func TestMessageQueue(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	got := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- q.Consume(ctx, func(_ context.Context, m *Message) error {
			got <- m.Queue
			return NoRetry(errors.New("dead"))
		})
	}()
	if name := recv(t, got, "the message"); name != "jobs" {
		t.Errorf("Consume gave the message of queue %q", name)
	}
	cancel()
	<-done
	dead, err := q.Dead(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 || dead[0].Queue != "jobs" {
		t.Fatalf("Dead: %+v", dead)
	}
}
