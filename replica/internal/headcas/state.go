// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/liustack/sqlite/replica/internal/history"
)

// State is what the staging folder of a database keeps of the head: who
// this disk is, which replica it writes, and every write of the head it
// sent and has not seen the outcome of. It is written to its file, and
// that is on the disk, before each write of the head goes out, so that
// the disk knows a head it sent after any crash.
type State struct {
	// Lineage is the random ID of the staging folder, made once.
	Lineage history.ID
	// URL and Replica are the replica this disk writes, or last wrote:
	// zero for none.
	URL     string
	Replica history.ID
	// Epoch is the epoch of the last version of the head of Replica this
	// disk confirmed, and End its local point: the last TXID of Replica
	// the disk shows its database held (HeldAt), recorded with each write
	// of the head, as a start goes on or fills (HeldAtStart), and as
	// Restore puts a database in place (HeldAtFile). Zero for none.
	Epoch uint64
	End   uint64
	// Creating is a replica this disk began to make and whose first head
	// it has not confirmed.
	Creating *Creating
	// Base is the version of the head the Attempts write over: nil when
	// they make the head.
	Base *Base
	// Attempts are the writes of the head over Base sent so far, each
	// byte for byte, all of one replica: when Base is nil, writes that
	// make the head of Creating.
	Attempts [][]byte
	// Others are writes of the head this disk sent to another URL or
	// replica, whose outcome it does not know: a new replica or another
	// URL does not settle them (design 4.5). They go once this disk
	// confirms a head of their URL and replica above their base, or finds
	// one of them is the head.
	Others []Attempt
}

// An Attempt is a write of the head sent to URL, byte for byte.
type Attempt struct {
	URL string
	Raw []byte
}

// Creating is a replica being made.
type Creating struct {
	URL     string
	Replica history.ID
}

// Base is a version of the head, by its number and the SHA-256 of its
// bytes.
type Base struct {
	Version uint64
	SHA256  history.Digest
	// Owned says the version is a head of this disk (design 4.5,
	// BaseOwned): one this disk confirmed it wrote, one a start found to
	// be a write of this disk, or one that equals a base already owned. A
	// head of another writer read for a takeover is not, even of the same
	// lineage. Only an owned base makes the head this disk's.
	Owned bool
}

const stateFormat = 1

type jsonState struct {
	Format   int           `json:"format"`
	Lineage  history.ID    `json:"lineage"`
	URL      string        `json:"url,omitempty"`
	Replica  *history.ID   `json:"replica,omitempty"`
	Epoch    uint64        `json:"epoch,omitempty"`
	End      uint64        `json:"end,omitempty"`
	Creating *jsonCreating `json:"creating,omitempty"`
	Base     *jsonBase     `json:"base,omitempty"`
	// Attempts are bytes, which JSON keeps as base64, so they read back
	// exactly.
	Attempts [][]byte    `json:"attempts,omitempty"`
	Others   []jsonOther `json:"others,omitempty"`
}

type jsonOther struct {
	URL string `json:"url"`
	Raw []byte `json:"raw"`
}

type jsonCreating struct {
	URL     string     `json:"url"`
	Replica history.ID `json:"replica"`
}

type jsonBase struct {
	Version uint64         `json:"version"`
	SHA256  history.Digest `json:"sha256"`
	Owned   bool           `json:"owned,omitempty"`
}

// LoadState reads the state file at path. ok is false when there is
// none. A file that does not read is an error: a new lineage in its place
// would make this disk a stranger to its own replica.
func LoadState(path string) (s State, ok bool, err error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return State{}, false, nil
	} else if err != nil {
		return State{}, false, err
	}
	var j jsonState
	if err := json.Unmarshal(b, &j); err != nil {
		return State{}, false, fmt.Errorf("headcas: the state file %s: %w", path, err)
	}
	if j.Format != stateFormat || j.Lineage == (history.ID{}) {
		return State{}, false, fmt.Errorf("headcas: the state file %s: format %d, lineage %v", path, j.Format, j.Lineage)
	}
	s = State{Lineage: j.Lineage, URL: j.URL, Epoch: j.Epoch, End: j.End, Attempts: j.Attempts}
	for _, o := range j.Others {
		s.Others = append(s.Others, Attempt{URL: o.URL, Raw: o.Raw})
	}
	if j.Replica != nil {
		s.Replica = *j.Replica
	}
	if c := j.Creating; c != nil {
		s.Creating = &Creating{URL: c.URL, Replica: c.Replica}
	}
	if b := j.Base; b != nil {
		s.Base = &Base{Version: b.Version, SHA256: b.SHA256, Owned: b.Owned}
	}
	return s, true, nil
}

// HeldAtFile is HeldAt for a disk with no writer: the database of the disk
// holds the state of replica at txid, as Restore put it in place. The
// state file at path records it when it is of that URL and replica, and
// says this disk wrote an epoch of it. A state file of another one, or
// none, is left as it is.
func HeldAtFile(path, url string, replica history.ID, txid uint64) error {
	st, ok, err := LoadState(path)
	if err != nil || !ok || st.URL != url || st.Replica != replica || st.Epoch == 0 || st.End >= txid {
		return err
	}
	st.End = txid
	return SaveState(path, st)
}

// SaveState writes s as the state file at path: to a new file, which is
// synced, renamed over the old one, and then the folder synced, so that
// after a crash the file is s or the one before, whole.
func SaveState(path string, s State) error {
	j := jsonState{Format: stateFormat, Lineage: s.Lineage, URL: s.URL, Epoch: s.Epoch, End: s.End, Attempts: s.Attempts}
	for _, o := range s.Others {
		j.Others = append(j.Others, jsonOther{URL: o.URL, Raw: o.Raw})
	}
	if s.Replica != (history.ID{}) {
		r := s.Replica
		j.Replica = &r
	}
	if c := s.Creating; c != nil {
		j.Creating = &jsonCreating{URL: c.URL, Replica: c.Replica}
	}
	if b := s.Base; b != nil {
		j.Base = &jsonBase{Version: b.Version, SHA256: b.SHA256, Owned: b.Owned}
	}
	b, err := json.Marshal(j)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		tell(FileChange{Kind: FileWritten, Path: tmp, Data: b})
		err = syncFile(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = rename(tmp, path)
	}
	if err == nil {
		tell(FileChange{Kind: FileRename, Path: tmp, To: path})
		dir := filepath.Dir(path)
		err = syncDir(dir)
		if err == nil {
			tell(FileChange{Kind: FileDirSync, Path: dir})
		}
	}
	if err != nil {
		return fmt.Errorf("headcas: writing the state file: %w", err)
	}
	return nil
}

// syncFile syncs f, so that its bytes are on disk before its name is.
func syncFile(f *os.File) error {
	err := f.Sync()
	if err == nil {
		tell(FileChange{Kind: FileSync, Path: f.Name()})
	}
	return err
}
