// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"strings"
	"testing"
)

// On a table of porter, Snippet marks the words that have the stem of a word
// looked for, as FTS5 finds them.
func TestSnippetStems(t *testing.T) {
	for _, c := range []struct{ tokenize, text, query, want string }{
		{"porter multilingual1", "I booked two flights and decided to go", "book flight decide", "I [booked] two [flights] and [decided] to go"},
		{"porter chinese1", "I booked two flights 我们决定了", "book 决定", "I [booked] two flights 我们[决定]了"},
		{"porter chinese1 camelcase", "the NewDetectorConfig settings", "detectors setting", "the New[Detector]Config [settings]"},
		{"porter multilingual1 camelcase", "the NewDetectorConfig settings", "new detectors config", "the [NewDetectorConfig] settings"},
		{"multilingual1", "I booked two flights", "book flight", "I booked two flights"},
	} {
		pieces, err := Snippet(c.tokenize, c.text, c.query, 200)
		if err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for _, p := range pieces {
			if p.Hit {
				b.WriteString("[" + p.Text + "]")
			} else {
				b.WriteString(p.Text)
			}
		}
		if b.String() != c.want {
			t.Errorf("%s, %q: %s, want %s", c.tokenize, c.query, b.String(), c.want)
		}
	}
}
