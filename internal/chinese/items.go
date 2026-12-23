// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import "slices"

// An Item is a part of what a person typed that is searched for as one.
type Item struct {
	// Text is the item as the index has it, folded. Cut as a string of a
	// query it gives the same characters again.
	Text string
	Kind Kind
	// Start and End are where the item is in the text, in bytes.
	Start, End int
	// Inside is the words of the dictionary inside a Word, each once: 北京,
	// 大学 and others of 北京大学. A text that holds the Word has them too.
	Inside []string
}

// A Kind is a kind of Item.
type Kind uint8

const (
	// Letters is a run of letters and digits.
	Letters Kind = iota
	// Word is a word of the dictionary. As a string of a query its text
	// finds the word. To find its characters wherever they stand in this
	// order, each is a string of its own.
	Word
	// Chars is characters after each other that are in no word, such as 微信
	// when the dictionary does not have it, or text of another script
	// written without spaces. As a string of a query its text finds the
	// characters in this order.
	Chars
)

// Items gives the parts of what a person typed, in order. The text is cut as it
// is for the index. All of it is one word for a query, too, exactly when Items
// gives one item and that is a Word.
func (d *Dict) Items(text string) []Item {
	var items []Item
	var chars []byte // the text of the last item while it is Chars and goes on
	closed := func() {
		if len(chars) > 0 {
			items[len(items)-1].Text, chars = string(chars), chars[:0]
		}
	}
	skip := 0 // characters to come that are in the last item, a Word
	t := d.Tokenizer()
	for t.Reset([]byte(text), false); t.Next(); {
		token, start, end := t.Token()
		switch t.kind {
		case letters:
			closed()
			items = append(items, Item{Text: string(token), Kind: Letters, Start: start, End: end})
		case separator:
			closed()
		case word:
			w := &items[len(items)-1]
			if s := string(token); s != w.Text && !slices.Contains(w.Inside, s) {
				w.Inside = append(w.Inside, s)
			}
		case character:
			switch {
			case skip > 0:
				skip--
			case t.size > 1:
				closed()
				skip = t.size - 1
				t.give(t.at-1, t.piece, character)
				token, start, end = t.Token()
				items = append(items, Item{Text: string(token), Kind: Word, Start: start, End: end})
			default:
				if len(chars) == 0 {
					items = append(items, Item{Kind: Chars, Start: start})
				}
				chars = append(chars, token...)
				items[len(items)-1].End = end
			}
		}
	}
	closed()
	return items
}
