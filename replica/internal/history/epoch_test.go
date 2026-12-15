// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"reflect"
	"testing"
)

// HeadOne and HeadTwo make the versions CheckNext takes for the head one
// and the head two of a start.
func TestHeadOneHeadTwo(t *testing.T) {
	one := map[string]struct {
		prev  func() Meta
		epoch uint64
		objs  []Appended
	}{
		"no tail":            {prev: example, epoch: 2},
		"data of the writer": {prev: example, epoch: 2, objs: []Appended{l0(201, false), l0(202, true)}},
		"the fence of a start that stopped": {prev: func() Meta { return opened(t) }, epoch: 3,
			objs: []Appended{fence(2, 200)}},
		"late data, then the fence": {prev: func() Meta { return opened(t) }, epoch: 3,
			objs: []Appended{l0(201, false), fence(2, 201)}},
	}
	for name, c := range one {
		prev := c.prev()
		got, err := nextOf(t, sealed(prev)).HeadOne(c.epoch, c.objs)
		if err != nil {
			t.Errorf("head one, %s: %v", name, err)
			continue
		}
		if want := headOne(t, prev, c.epoch, c.objs); !reflect.DeepEqual(got.Head, want.Head) {
			t.Errorf("head one, %s:\n%+v\nwant\n%+v", name, got.Head, want.Head)
		}
		if err := checkTake(t, prev, got, c.objs); err != nil {
			t.Errorf("head one, %s: %v", name, err)
		}
	}
	two := map[string]struct {
		prev func() Meta
		objs []Appended
		from uint64
	}{
		"its fence only": {prev: func() Meta { return opened(t) }, objs: []Appended{fence(2, 200)}, from: 1},
		"a late full data object": {prev: func() Meta { return opened(t) },
			objs: []Appended{l0(201, true), fence(2, 201)}, from: 1},
		// A start that stopped after its head one leaves no mark: From is
		// the epoch of the run before, not of that head one.
		"the fence of an older start that stopped": {prev: func() Meta { return headOne(t, example(), 3, nil) },
			objs: []Appended{fence(2, 200), fence(3, 200)}, from: 1},
		"a start mark there already": {prev: func() Meta {
			return headOne(t, headTwo(t, opened(t), []Appended{fence(2, 200)}, 1), 3, nil)
		}, objs: []Appended{fence(3, 200)}, from: 2},
	}
	for name, c := range two {
		prev := c.prev()
		got, err := nextOf(t, sealed(prev)).HeadTwo(c.objs)
		if err != nil {
			t.Errorf("head two, %s: %v", name, err)
			continue
		}
		if want := headTwo(t, prev, c.objs, c.from); !reflect.DeepEqual(got.Head, want.Head) {
			t.Errorf("head two, %s:\n%+v\nwant\n%+v", name, got.Head, want.Head)
		}
		if err := checkTake(t, prev, got, c.objs); err != nil {
			t.Errorf("head two, %s: %v", name, err)
		}
	}
	if _, err := example().HeadTwo([]Appended{fence(2, 200)}); !errors.Is(err, ErrAppend) {
		t.Errorf("a head two over a closed run: %v", err)
	}
	if _, err := example().HeadOne(2, []Appended{l0(202, false)}); !errors.Is(err, ErrAppend) {
		t.Errorf("a head one over a tail that does not follow: %v", err)
	}
}
