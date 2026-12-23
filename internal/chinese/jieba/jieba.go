// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package jieba holds the dictionary of the tokenizer chinese1: the words and
// counts of the dictionary of jieba (github.com/fxsjy/jieba, MIT, see
// LICENSE), folded as the tokenizer folds text, without the 72 words that hold
// letters or digits. go run ./internal/chinese/gen makes it. The words never
// change: another dictionary is another tokenizer.
//
// It adds some 2.5 MB to a program that imports it, so only a package the
// program asks for by name may.
package jieba

import (
	_ "embed"
	"sync"

	"github.com/liustack/sqlite/internal/words"
)

//go:embed jieba.dict
var data string

// Dict gives the dictionary, which is opened once.
var Dict = sync.OnceValue(func() *words.Dict {
	d, err := words.Open(data)
	if err != nil {
		panic(err)
	}
	return d
})
