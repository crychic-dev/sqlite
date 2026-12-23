// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"fmt"

	"github.com/liustack/sqlite/internal/multilingual"
)

// Every connection has the FTS5 tokenizer of package multilingual, those the
// replica opens for itself included: without it a table made with it can be
// neither searched, nor written, nor checked (PRAGMA integrity_check).

// tokenizers holds the instances FTS5 made, one for each table that uses the
// tokenizer on each connection. FTS5 runs one from one call at a time, on
// the goroutine that runs the C.
var tokenizers table[multilingual.Tokenizer]

// FTS5_TOKENIZE_QUERY (sqlite3.h): the text is a string of a MATCH query.
const tokenizeQuery = 1

// tokenizing runs before each text is cut. It is a variable so that a test
// can make it panic.
var tokenizing func(text []byte)

// createTokenizer gives FTS5 on the connection the tokenizer.
func (c *Conn) createTokenizer() int32 {
	a := c.args()
	z := a.str(multilingual.Name)
	return int32(go_create_tokenizer(a.top, c.db, z))
}

// host_tok_create makes the instance for a table made with
// tokenize='multilingual1'. It takes no arguments yet: one it does not know
// is of a newer version of the driver, which cuts the text in another way.
// FTS5 makes the instance as a connection first needs it, which may be in the
// middle of a write, after the row is in the table and before it is in the
// index: see tokenizerFailure.
func host_tok_create(sp, argv, argc, tok uintptr) (ret uintptr) {
	defer failWith(sp, &ret, sqliteNoMem)
	if int32(argc) != 0 {
		tokenizerFailed(sp, fmt.Sprintf("this version of the driver does not know the argument %q of the tokenizer %s",
			cstring(*(*uintptr)(at(argv))), multilingual.Name))
		return tokenizerFailure(sp)
	}
	*(*uintptr)(at(tok)) = tokenizers.add(new(multilingual.Tokenizer))
	return OK
}

func host_tok_delete(sp, tok uintptr) {
	defer failQuiet(sp)
	tokenizers.remove(tok)
}

// host_tok_tokenize cuts the text of a (struct host_tok_args of
// engine/host.h) and gives FTS5 its tokens.
func host_tok_tokenize(sp, tok, a uintptr) (ret uintptr) {
	defer failWith(sp, &ret, sqliteNoMem)
	// cutting says the code that runs is the tokenizer's, and not FTS5 taking
	// a token. A panic in it leaves the C whole: it is the error of the
	// statement, which SQLite rolls back as when memory runs out.
	cutting := true
	defer func() {
		if cutting {
			tokenizerFailed(sp, fmt.Sprintf("panic in the tokenizer %s: %v", multilingual.Name, panicked(recover())))
			ret = tokenizerFailure(sp)
		}
	}()
	text := bytesAt(*(*uintptr)(at(a + 16)), int(*(*int32)(at(a + 24))))
	if tokenizing != nil {
		tokenizing(text)
	}
	t := tokenizers.get(tok)
	t.Reset(text, *(*int32)(at(a + 28))&tokenizeQuery != 0)
	for t.Next() {
		token, start, end := t.Token()
		// The shadow stack has room for a token, which is far below big.
		copy(bytesAt(sp, len(token)), token)
		cutting = false
		r := go_fts5_token(sp+stageRoom(len(token)), a, sp, uintptr(len(token)), uintptr(start), uintptr(end))
		cutting = true
		if int32(r) != OK {
			// FTS5 asks for no more: it has what it wanted, or memory ran
			// out.
			cutting = false
			return r
		}
	}
	cutting = false
	return OK
}

// tokenizerFailed keeps why the tokenizer failed for the error of the call
// (errOf).
func tokenizerFailed(sp uintptr, msg string) {
	if v, ok := stacks.Load(stackBase(sp)); ok {
		v.(*stack).tokenizerErr = msg
	}
}

// tokenizerFailure is what a failed tokenizer returns to FTS5. FTS5 may ask
// for tokens in the middle of a write, after the row is in the table and
// before it is in the index, and a statement that writes one row of a
// virtual table has no statement journal. So the failure is SQLITE_NOMEM:
// SQLite then rolls back what the statement did, or the whole transaction
// when it cannot undo the statement alone, where a plain error would leave
// the row without its index.
//
// Two cases need no such thing, and get a plain error, which fails the
// statement and nothing else. The statements of a batch each run in a
// savepoint, which the driver rolls back for one the tokenizer failed
// (Stmt.Kept), so the writes of the other callers of the batch commit. And
// a statement that writes nothing has nothing to leave half done, so a
// search that fails in a transaction leaves the transaction as it was.
func tokenizerFailure(sp uintptr) uintptr {
	if v, ok := stacks.Load(stackBase(sp)); ok {
		if st := v.(*stack); st.merges || st.reads {
			return sqliteError
		}
	}
	return sqliteNoMem
}
