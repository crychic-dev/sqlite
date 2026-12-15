// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/liustack/sqlite/replica/internal/history"
)

// Verified is what Verify checked.
type Verified struct {
	// Point is the latest state, which restored.
	Point history.Point
	// Read is the objects the restore read, Checked those it did not that
	// Verify found in the store, Skipped those gone that the head no
	// longer names.
	Read, Checked, Skipped int
}

// Verify restores the latest state into a temporary file beside
// cfg.Beside, with every check, and removes it. Then it reads the head
// and its manifest again and looks for each object that version names and
// the restore did not read: a file of the manifest must have its size, a
// level 0 file must be there. When the store's listings show each delete
// (cfg.ListsDeletes) and there are more of these objects than HEAD
// requests that cost as much as the listing (headsPerPage), it lists the
// files of the replica once and asks with HEAD only for an object the
// listing did not give. Otherwise it asks for each with HEAD. Either way
// an object counts as there only when the store said so after the head
// was read. An object that is gone fails Verify with ErrMissing unless
// the head, read again, no longer names it.
// A manifest gone or another as it is read, with the head moved on, makes
// it read the head again and go on from the new version.
func Verify(ctx context.Context, cfg Config) (*Verified, error) {
	res, err := Restore(ctx, cfg, Latest())
	if err != nil {
		return nil, err
	}
	if err := res.Remove(); err != nil {
		return nil, err
	}
	v := &Verified{Point: res.Point, Read: len(res.read)}
	m, err := readMetaSettled(ctx, cfg)
	if err != nil {
		return nil, err
	}
	files := named(cfg, m)
	var unread []string
	for key := range files {
		if !res.read[key] {
			unread = append(unread, key)
		}
	}
	sizes := map[string]int64{}
	if cfg.ListsDeletes && len(unread) > headsPerPage*(len(files)/1000+1) {
		for o, err := range cfg.Store.List(ctx, cfg.layout(m.Head.Replica).Epochs(), "") {
			if err != nil {
				return nil, fmt.Errorf("restore: list the replica: %w", err)
			}
			if _, ok := files[o.Key]; ok {
				sizes[o.Key] = o.Size
			}
		}
	}
	var todo []string
	for _, key := range unread {
		f := files[key]
		size, ok := sizes[key]
		switch {
		case !ok:
			todo = append(todo, key)
		case f != nil && size != f.Size:
			return nil, bad(key, "%d bytes, the manifest says %d", size, f.Size)
		default:
			v.Checked++
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan string)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if first == nil {
			first = err
			cancel()
		}
	}
	// again reads the head when an object is gone, one at a time: each
	// gone object is held to a head read after it was found gone.
	var again sync.Mutex
	for range min(downloads, len(todo)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for key := range ch {
				skipped, err := look(ctx, cfg, key, files[key], &again)
				if err != nil {
					fail(err)
					continue
				}
				mu.Lock()
				if skipped {
					v.Skipped++
				} else {
					v.Checked++
				}
				mu.Unlock()
			}
		}()
	}
send:
	for _, key := range todo {
		select {
		case ch <- key:
		case <-ctx.Done():
			break send
		}
	}
	close(ch)
	wg.Wait()
	if first != nil {
		return nil, first
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return v, nil
}

// look looks for the object at key, f its entry in the manifest or nil for
// a level 0 file. Gone, it reads the head again: skipped says the head no
// longer names it.
func look(ctx context.Context, cfg Config, key string, f *history.File, again *sync.Mutex) (skipped bool, err error) {
	info, err := cfg.Store.Head(ctx, key)
	switch {
	case gone(err):
		again.Lock()
		defer again.Unlock()
		m, err := readMetaSettled(ctx, cfg)
		if err != nil {
			return false, err
		}
		if _, ok := named(cfg, m)[key]; ok {
			return false, fmt.Errorf("%w: %s, which version %d of the head names", ErrMissing, key, m.Head.Version)
		}
		return true, nil
	case err != nil:
		return false, fmt.Errorf("restore: %s: %w", key, err)
	case f != nil && info.Size != f.Size:
		return false, bad(key, "%d bytes, the manifest says %d", info.Size, f.Size)
	}
	return false, nil
}

// named is the data files m names, with their entries in the manifest,
// nil for a level 0 file.
func named(cfg Config, m history.Meta) map[string]*history.File {
	l := cfg.layout(m.Head.Replica)
	out := map[string]*history.File{}
	for i := range m.Manifest.Files {
		f := &m.Manifest.Files[i]
		out[l.Key(f.Key())] = f
	}
	for _, r := range m.Head.Runs {
		for t := r.First(); t <= r.Last() && t >= r.First(); t++ {
			out[l.L0(r.Epoch, t)] = nil
		}
	}
	return out
}

// readMetaSettled is readMeta, which reads the head again while it moves
// on as its manifest is read (errMoved), maxAgain times at most.
func readMetaSettled(ctx context.Context, cfg Config) (history.Meta, error) {
	var err error
	for range 1 + maxAgain {
		var m history.Meta
		if m, err = readMeta(ctx, cfg); !errors.Is(err, errMoved) {
			return m, err
		}
	}
	return history.Meta{}, fmt.Errorf("restore: the head moved on each of %d times its manifest was read: %w", 1+maxAgain, err)
}

// headsPerPage is how many HEAD requests cost as much as one page of a
// listing (up to 1000 keys): a LIST is a class A request on R2 ($4.50 a
// million) and a HEAD a class B one ($0.36), and on S3 $0.005 and $0.0004
// a thousand. Verify lists only when it would ask for more objects than
// that for each page it expects to list.
var headsPerPage = 12
