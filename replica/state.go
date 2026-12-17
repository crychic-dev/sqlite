// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// The state file, <db>-replica/state, is what the process that holds the
// lock of the staging of a database tells the other processes of the
// machine: who it is, whether it is ready, where it replicates to and how
// far the replica is. Only that process writes it, each time to a new file
// that it renames over the old one, so a reader sees one whole state or
// the one before. The other processes read it and nothing else: they never
// reach the store.
type stateFile struct {
	PID   int    `json:"pid"`
	ID    string `json:"id"`    // new each time a process takes the lock
	Phase string `json:"phase"` // phaseStarting, phaseReady or phaseClosed
	URL   string `json:"url"`   // of the replica, which holds no secret

	// Latest is the last commit uploaded that counted.
	Latest     uint64    `json:"latest_txid,omitempty"`
	LatestTime time.Time `json:"latest_time,omitzero"`

	// What keeps the replica behind: the kind of the error (errKind) and
	// its text.
	ErrKind string `json:"err_kind,omitempty"`
	Err     string `json:"err,omitempty"`
	// Oldest is when the oldest staged commit not uploaded was staged, in
	// Unix milliseconds, 0 for none, and Pending the bytes staged and not
	// uploaded.
	Oldest  int64 `json:"oldest_ms,omitempty"`
	Pending int64 `json:"pending,omitempty"`

	// SyncCommit says the process replicates with SyncCommit, which needs
	// it alone: no other process of the machine follows it.
	SyncCommit bool `json:"sync_commit,omitempty"`
}

// The phases of the holder.
const (
	phaseStarting = "starting" // Start runs: checks the replica, or restores it
	phaseReady    = "ready"    // the other processes may write
	phaseClosed   = "closed"   // db.Close let the lock go
)

// The kinds of error of the state file.
const (
	errKindStopped     = "stopped"
	errKindStagingFull = "staging-full"
	errKindOther       = "other"
)

// errKind is the kind of err, for the state file.
func errKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrStopped):
		return errKindStopped
	case errors.Is(err, ErrStagingFull):
		return errKindStagingFull
	}
	return errKindOther
}

// holderError is an error of the holder, read from the state file.
type holderError struct {
	text string
	kind error // the sentinel of its kind, nil for none
}

func (e *holderError) Error() string { return e.text }
func (e *holderError) Unwrap() error { return e.kind }

// err is the error of the holder s says, nil for none.
func (s stateFile) err() error {
	if s.ErrKind == "" {
		return nil
	}
	e := &holderError{text: s.Err}
	switch s.ErrKind {
	case errKindStopped:
		e.kind = ErrStopped
	case errKindStagingFull:
		e.kind = ErrStagingFull
	}
	return e
}

// statePath is the state file of the database name.
func statePath(name string) string { return filepath.Join(name+"-replica", "state") }

// writeStateFile writes s as the state file of the database name.
func writeStateFile(name string, s stateFile) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	path := statePath(name)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// readStateFile reads the state file of the database name. ok is false when
// there is none.
func readStateFile(name string) (s stateFile, ok bool, err error) {
	b, err := readShared(statePath(name))
	if errors.Is(err, os.ErrNotExist) {
		return stateFile{}, false, nil
	} else if err != nil {
		return stateFile{}, false, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return stateFile{}, false, err
	}
	return s, true, nil
}

// readyState is the state file of the process that holds the lock of the
// staging of the database name, when that process is ready. It holds the
// lock of the start (capture.StartFile) shared as it looks: no process
// starts meanwhile. When the lock of the staging is held and so is the
// ready lock (capture.ReadyFile), which a holder takes once its state file
// says ready and lets go first, the process that holds them got ready, and
// the state file is its own. A state file alone may be one of a process
// that no longer holds the lock, whose pid may still run.
func readyState(name string) (s stateFile, ready bool, err error) {
	f, err := os.Open(capture.StartFile(name))
	if err != nil {
		if replhook.NoLock(err) {
			return stateFile{}, false, nil
		}
		return stateFile{}, false, err
	}
	defer f.Close()
	unlock, ok := replhook.LockShared(f)
	if !ok {
		return stateFile{}, false, nil // a process starts
	}
	defer unlock()
	if !replhook.Held(name) || !replhook.HeldFile(capture.ReadyFile(name)) {
		return stateFile{}, false, nil
	}
	s, ok, err = readStateFile(name)
	return s, err == nil && ok && s.Phase == phaseReady, err
}

// newID is a random id for a state file.
func newID() string {
	var b [8]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// sameReplica says the URLs a and b name the same replica: the same bucket
// and path. The endpoint and the region are how a process reaches the
// store, which may differ between processes of the machine.
func sameReplica(a, b string) bool {
	ua, err1 := url.Parse(a)
	ub, err2 := url.Parse(b)
	if err1 != nil || err2 != nil {
		return a == b
	}
	return ua.Scheme == ub.Scheme && ua.Host == ub.Host && strings.Trim(ua.Path, "/") == strings.Trim(ub.Path, "/")
}
