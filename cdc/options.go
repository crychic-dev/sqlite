// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// config is what Watch is given. The record of the table keeps it as JSON,
// so that the check makes the triggers of the last Watch again.
type config struct {
	Ops      []Op
	UpdateOf []string
	When     string
	Columns  []string
}

// recordConfig is a config as the record keeps it, with the Ops by name.
type recordConfig struct {
	Ops      []string `json:"ops"`
	UpdateOf []string `json:"update_of,omitempty"`
	When     string   `json:"when,omitempty"`
	Columns  []string `json:"columns,omitempty"`
}

// encode gives the options as the record keeps them.
func (c *config) encode() ([]byte, error) {
	r := recordConfig{UpdateOf: c.UpdateOf, When: c.When, Columns: c.Columns}
	for _, op := range c.Ops {
		r.Ops = append(r.Ops, op.String())
	}
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(r); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(b.Bytes()), nil
}

// decode reads the options as the record keeps them.
func (c *config) decode(b []byte) error {
	var r recordConfig
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	*c = config{UpdateOf: r.UpdateOf, When: r.When, Columns: r.Columns}
	for _, s := range r.Ops {
		op, ok := ops[s]
		if !ok {
			return fmt.Errorf("no op %q", s)
		}
		c.Ops = append(c.Ops, op)
	}
	return nil
}

func (c *config) equal(o *config) bool {
	return slices.Equal(c.Ops, o.Ops) && slices.Equal(c.UpdateOf, o.UpdateOf) && c.When == o.When && slices.Equal(c.Columns, o.Columns)
}

// Option is an option of Watch.
type Option func(*config)

// On watches the table for these writes only: Insert, Update or Delete. If
// not given, all three.
func On(ops ...Op) Option { return func(c *config) { c.Ops = append(c.Ops, ops...) } }

// UpdateOf watches an UPDATE only when it sets one of these columns, as
// UPDATE OF does in a trigger: also when it sets it to the value it had.
func UpdateOf(columns ...string) Option {
	return func(c *config) { c.UpdateOf = append(c.UpdateOf, columns...) }
}

// When watches a write only when cond holds: an SQL expression of the WHEN
// of a trigger, which may name the row as NEW (INSERT and UPDATE) and OLD
// (UPDATE and DELETE). It may call SQLite's own functions only: another
// program that writes the table has no function of this one. An error in
// it fails Watch.
func When(cond string) Option { return func(c *config) { c.When = cond } }

// Columns adds columns to those each change carries in New and Old, which
// are the columns of the primary key if not given.
func Columns(columns ...string) Option {
	return func(c *config) { c.Columns = append(c.Columns, columns...) }
}

// normalize checks the options and puts them in one order.
func (c *config) normalize() error {
	if len(c.Ops) == 0 {
		c.Ops = []Op{Insert, Update, Delete}
	}
	for _, op := range c.Ops {
		if op < Insert || op > Delete {
			return fmt.Errorf("cdc: On(%v): want Insert, Update or Delete", op)
		}
	}
	slices.Sort(c.Ops)
	c.Ops = slices.Compact(c.Ops)
	if len(c.UpdateOf) > 0 && !slices.Contains(c.Ops, Update) {
		return errors.New("cdc: UpdateOf without Update in On")
	}
	for _, s := range append(slices.Clone(c.UpdateOf), c.Columns...) {
		if s == "" {
			return errors.New("cdc: a column with no name")
		}
	}
	if strings.TrimSpace(c.When) == "" {
		c.When = ""
	}
	c.UpdateOf, c.Columns = names(c.UpdateOf), names(c.Columns)
	return nil
}

// names gives the names of columns in lower case, each once, in the order
// given: SQLite tells apart no two names of columns that differ only in
// the case of ASCII letters. They stay as given otherwise, and each Watch,
// and each check that makes the triggers again, finds them in the table
// as it is then: a column of Columns that is in the primary key now is
// carried once it is no longer.
func names(cols []string) []string {
	var out []string
	for _, c := range cols {
		if c = lower(c); !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out
}
