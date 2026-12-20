// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// The docs are read by the site tifago.com with the loader it uses for the docs
// of Tifa, so the layout is the one of Tifa (see AGENTS.md): every doc is in a
// section folder. docs/internals holds the docs for developing the driver
// (audience dev, English only), the other folders hold the docs for people who
// use it (audience app, with a Chinese file beside each).

// docMeta reads the keys of the front matter of file (the lines "key: value"
// before the first line that is indented or starts a list). It returns nil if
// the file has no front matter. This repository has no YAML dependency, and the
// docs only use plain keys.
func docMeta(file string) map[string]string {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil
	}
	rest, ok := strings.CutPrefix(string(data), "---\n")
	if !ok {
		return nil
	}
	head, _, ok := strings.Cut(rest, "\n---\n")
	if !ok {
		return nil
	}
	m := map[string]string{}
	for _, line := range strings.Split(head, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok || key == "" || strings.HasPrefix(key, " ") || strings.HasPrefix(key, "-") {
			continue
		}
		value = strings.TrimSpace(value)
		if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
			value = strings.ReplaceAll(value[1:len(value)-1], "''", "'")
		}
		m[key] = value
	}
	return m
}

// docLayoutProblems checks the layout of the docs of the module in dir. Every doc
// is in a section folder. docs/internals holds the docs for developing the driver
// (audience dev) and the other sections the docs for people who use it (audience
// app). Every doc has an order that is its own in its folder, and every section
// has an index.md with a title and an order of its own.
func docLayoutProblems(dir string) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	docs := filepath.Join(dir, "docs")
	entries, err := os.ReadDir(docs)
	if err != nil {
		return []string{err.Error()}
	}
	sectionOrders := map[int]string{}
	for _, e := range entries {
		if !e.IsDir() {
			if strings.HasSuffix(e.Name(), ".md") {
				add("docs/%s is not in a section folder", e.Name())
			}
			continue
		}
		section := "docs/" + e.Name()
		want := "app"
		if e.Name() == "internals" {
			want = "dev"
		}
		index := docMeta(filepath.Join(docs, e.Name(), "index.md"))
		if index == nil {
			add("%s has no index.md with front matter", section)
		} else {
			if index["title"] == "" {
				add("%s/index.md has no title", section)
			}
			n, err := strconv.Atoi(index["order"])
			if err != nil {
				add("%s/index.md has no order", section)
			} else if other, dup := sectionOrders[n]; dup {
				add("%s/index.md and %s/index.md have the same order %d", section, other, n)
			} else {
				sectionOrders[n] = section
			}
			if index["audience"] != want {
				add("%s/index.md has audience %q, want %s", section, index["audience"], want)
			}
		}
		orders := map[int]string{}
		err := fs.WalkDir(os.DirFS(filepath.Join(docs, e.Name())), ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".md") || strings.HasSuffix(p, ".zh-CN.md") || p == "index.md" {
				return err
			}
			path := section + "/" + p
			meta := docMeta(filepath.Join(docs, e.Name(), filepath.FromSlash(p)))
			if meta == nil {
				add("%s has no front matter", path)
				return nil
			}
			if meta["audience"] != want {
				add("%s has audience %q but is in %s, where the docs are for audience %s", path, meta["audience"], section, want)
			}
			n, err := strconv.Atoi(meta["order"])
			if err != nil {
				add("%s has no order", path)
			} else if other, dup := orders[n]; dup {
				add("%s and %s have the same order %d", path, other, n)
			} else {
				orders[n] = path
			}
			return nil
		})
		if err != nil {
			add("%s: %v", section, err)
		}
	}
	return problems
}

func TestDocLayoutOfTheRepository(t *testing.T) {
	for _, p := range docLayoutProblems(".") {
		t.Error(p)
	}
}

func writeDocFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestDocLayoutProblemsAreFound(t *testing.T) {
	dir := t.TempDir()
	doc := func(rel, audience, order string) {
		text := "---\nsummary: S\naudience: " + audience + "\n"
		if order != "" {
			text += "order: " + order + "\n"
		}
		writeDocFile(t, filepath.Join(dir, "docs", rel), text+"---\n")
	}
	index := func(section, order, audience string) {
		writeDocFile(t, filepath.Join(dir, "docs", section, "index.md"), "---\ntitle: T\norder: "+order+"\naudience: "+audience+"\n---\n")
	}
	index("start", "1", "app")
	index("internals", "1", "dev") // the order of a section is its own
	index("deep", "2", "app")
	doc("start/a.md", "app", "1")
	doc("start/b.md", "app", "1")
	doc("start/c.md", "app", "")
	doc("start/sub/d.md", "app", "2")
	doc("internals/e.md", "app", "1")
	doc("deep/f.md", "dev", "1")
	doc("stray.md", "app", "1")
	got := strings.Join(docLayoutProblems(dir), "\n")
	for _, want := range []string{
		"docs/start/b.md and docs/start/a.md have the same order 1",
		"docs/start/c.md has no order",
		"docs/internals/e.md has audience \"app\" but is in docs/internals, where the docs are for audience dev",
		"docs/deep/f.md has audience \"dev\" but is in docs/deep, where the docs are for audience app",
		"docs/stray.md is not in a section folder",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in:\n%s", want, got)
		}
	}
	if !strings.Contains(got, "docs/start/index.md and docs/internals/index.md have the same order 1") &&
		!strings.Contains(got, "docs/internals/index.md and docs/start/index.md have the same order 1") {
		t.Errorf("the equal orders of two sections are not found:\n%s", got)
	}
	if strings.Contains(got, "sub/d.md") {
		t.Errorf("a doc that is fine is named:\n%s", got)
	}
}

func TestDocLayoutNeedsAnIndexForEverySection(t *testing.T) {
	dir := t.TempDir()
	writeDocFile(t, filepath.Join(dir, "docs", "start", "a.md"), "---\nsummary: S\naudience: app\norder: 1\n---\n")
	if got := strings.Join(docLayoutProblems(dir), "\n"); !strings.Contains(got, "docs/start has no index.md") {
		t.Errorf("problems:\n%s", got)
	}
}

// appDocs lists the English files of the docs for people who use the driver, by
// path relative to the repository.
func appDocs(t *testing.T) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir("docs", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".md") || strings.HasSuffix(p, ".zh-CN.md") || filepath.Base(p) == "index.md" {
			return err
		}
		if m := docMeta(p); m != nil && m["audience"] == "app" {
			files = append(files, filepath.ToSlash(p))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	return files
}

// An app doc and its Chinese file say what the reader can do after reading, in
// the line the site shows under the title: 70 to 160 characters in English, 25
// to 80 in Chinese, plain text without backticks.
func TestEveryAppDocHasADescription(t *testing.T) {
	files := appDocs(t)
	if len(files) == 0 {
		t.Fatal("no doc for apps found")
	}
	for _, en := range files {
		for _, f := range []struct {
			path     string
			min, max int
		}{{en, 70, 160}, {strings.TrimSuffix(en, ".md") + ".zh-CN.md", 25, 80}} {
			m := docMeta(f.path)
			if m == nil {
				t.Errorf("%s does not exist or has no front matter", f.path)
				continue
			}
			d := m["description"]
			if n := utf8.RuneCountInString(d); n < f.min || n > f.max {
				t.Errorf("%s: the description has %d characters, want %d to %d", f.path, n, f.min, f.max)
			}
			if strings.Contains(d, "`") {
				t.Errorf("%s: the description has a backtick, it is plain text", f.path)
			}
		}
	}
}

var (
	docHeading = regexp.MustCompile("^(#{1,6}) +(.*?)( +\\{#([^}\\s]+)\\})?$")
	docNonSlug = regexp.MustCompile(`[^\p{L}\p{N}_ -]`)
)

type docHeadingLine struct {
	level int
	text  string // without the {#id}
	id    string // the {#id} the line ends with, if any
}

func docHeadings(t *testing.T, file string) []docHeadingLine {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var out []docHeadingLine
	inCode := false
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inCode = !inCode
			continue
		}
		if m := docHeading.FindStringSubmatch(line); m != nil && !inCode {
			out = append(out, docHeadingLine{len(m[1]), m[2], m[4]})
		}
	}
	return out
}

// docAnchors is the anchor of each heading, as GitHub and the site make it:
// lower case, no punctuation, dashes for spaces, -1, -2 for a repeated one.
func docAnchors(hs []docHeadingLine) []string {
	seen := map[string]int{}
	var out []string
	for _, h := range hs {
		s := strings.ReplaceAll(docNonSlug.ReplaceAllString(strings.ToLower(h.text), ""), " ", "-")
		id := s
		if n := seen[s]; n > 0 {
			id = fmt.Sprintf("%s-%d", s, n)
		}
		seen[s]++
		out = append(out, id)
	}
	return out
}

// Every heading of a Chinese doc ends with {#id}, the anchor of the same heading
// in the English file, so that a link to a section works in both languages.
func TestChineseDocHeadingsCarryTheEnglishAnchors(t *testing.T) {
	for _, en := range appDocs(t) {
		zh := strings.TrimSuffix(en, ".md") + ".zh-CN.md"
		eh, zh2 := docHeadings(t, en), docHeadings(t, zh)
		if len(eh) != len(zh2) {
			t.Errorf("%s has %d headings, %s has %d", en, len(eh), zh, len(zh2))
			continue
		}
		want := docAnchors(eh)
		for i, h := range zh2 {
			if h.level != eh[i].level {
				t.Errorf("%s: the heading %q is level %d, the English %q is level %d", zh, h.text, h.level, eh[i].text, eh[i].level)
			}
			if h.id != want[i] {
				t.Errorf("%s: the heading %q ends with {#%s}, want {#%s}", zh, h.text, h.id, want[i])
			}
		}
	}
}
