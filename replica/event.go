// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"log/slog"
	"slices"
	"sync"
	"time"
)

// OnEvent gets what replication does on its own and the errors of its work
// in the background, as they happen. f is called in a goroutine of its own
// for each database, one event at a time and in the order they came, with
// no lock of the replica held: it may call Sync and Status. While f does
// not return, at most one event of each kind waits for it, the latest, but
// for EventRestored, EventFullCopy, EventNewReplica and EventMovedAside,
// which each tell what happened once: every one of those waits. f should
// return soon. db.Close gives f the events that wait, and returns
// once f did: f must not call db.Close. Without OnEvent, nothing is
// reported: Status says the same at any time. Nothing is ever printed.
//
//	replica.OnEvent(func(e replica.Event) { slog.Info("replica", "event", e) })
func OnEvent(f func(Event)) Option { return func(o *options) { o.onEvent = f } }

// An Event is something replication did, or failed to do, on its own.
type Event struct {
	Kind  EventKind
	Path  string // the database
	Time  time.Time
	Err   error // for the kinds that fail, why a full copy was staged, and why replication stopped
	Point Point // for EventRestored and EventFullCopy
	// For EventNewReplica: the replica this machine wrote before (its URL,
	// its ID, and a TXID it ends at or after: the end this machine wrote
	// down before its last write of the head), and the ID of the new one.
	OldURL     string
	OldReplica string
	OldEnd     uint64
	Replica    string
	// For EventMovedAside: the folder the files went into, and each file.
	Dir   string
	Moved []MovedFile
}

// A MovedFile is a file of the staging folder moved aside: its name, which
// it keeps, and why it was neither uploaded nor removed.
type MovedFile struct {
	Name string
	Why  string
}

// LogValue gives the event to log/slog as a group: kind and path, txid
// and err when the event has them, and the replicas of EventNewReplica.
func (e Event) LogValue() slog.Value {
	attrs := []slog.Attr{slog.String("kind", e.Kind.String()), slog.String("path", e.Path)}
	if e.Point.TXID > 0 {
		attrs = append(attrs, slog.Uint64("txid", e.Point.TXID))
	}
	if e.Err != nil {
		attrs = append(attrs, slog.String("err", e.Err.Error()))
	}
	if e.Kind == EventMovedAside {
		attrs = append(attrs, slog.String("dir", e.Dir), slog.Int("files", len(e.Moved)))
	}
	if e.Kind == EventNewReplica {
		attrs = append(attrs, slog.String("old_url", e.OldURL), slog.String("old_replica", e.OldReplica),
			slog.Uint64("old_end", e.OldEnd), slog.String("replica", e.Replica))
	}
	return slog.GroupValue(attrs...)
}

// An EventKind says what an Event is.
type EventKind int

const (
	EventRestored       EventKind = iota // Start restored the latest state into the database
	EventFullCopy                        // a full copy was staged: Err says why, a *CutError when a failed sync of the WAL cut commits
	EventUploadFailed                    // the work in the background failed and is tried again: the first failure, then once a minute at most
	EventUploadsResumed                  // uploads go through again
	EventStagingFull                     // staging stopped at StagingLimit
	EventTakenOver                       // another machine took the replica over: replication stopped, and writes to the database in this process fail (Err is a *TakenOverError)
	EventStopped                         // replication stopped for another reason (Err), such as a missing head: writes to the database in this process fail
	EventNewReplica                      // this machine, which wrote another replica, made a new one at an empty path: OldURL, OldReplica, OldEnd and Replica say which
	EventTookOver                        // this process took over from another of this machine
	EventTakeoverFailed                  // this process could not take over from another of this machine, and tries again: the first failure, then once a minute at most
	EventMovedAside                      // files of the staging folder that the replica does not hold, found by Start or damaged, were moved into a folder of their own, where they stay: Dir and Moved say where and why
)

var eventNames = [...]string{"restored", "full-copy", "upload-failed", "uploads-resumed", "staging-full", "taken-over",
	"stopped", "new-replica", "took-over", "takeover-failed", "moved-aside"}

func (k EventKind) String() string {
	if k >= 0 && int(k) < len(eventNames) {
		return eventNames[k]
	}
	return "unknown"
}

// Phase is what replication of a database does now.
type Phase int

const (
	PhaseStarting    Phase = iota // Start runs: checks, or restores
	PhaseReplicating              // this process uploads
	PhaseFollowing                // another process of this machine uploads (State.Replicator)
	PhaseStopped                  // replication stopped for good, and writes to the database in this process fail: State.Err says why
	PhaseClosed                   // db.Close ended it
)

var phaseNames = [...]string{"starting", "replicating", "following", "stopped", "closed"}

func (p Phase) String() string {
	if p >= 0 && int(p) < len(phaseNames) {
		return phaseNames[p]
	}
	return "unknown"
}

// notifier gives the events of a database to OnEvent: in a goroutine of its
// own, so that OnEvent never runs with a lock of the replica held and the
// work that met an event never waits for it, one at a time and in the
// order they came. While f does not return, at most one event of each kind
// waits: a newer one of the kind takes the place of the one that waits, at
// the end of the list. An event that tells what was lost, restored or
// moved (kept) never takes the place of another.
type notifier struct {
	f     func(Event)
	path  string
	mu    sync.Mutex
	list  []Event
	ended bool
	wake  chan struct{}
	done  chan struct{}
}

// newNotifier is the notifier of f for the database path, which runs its
// goroutine unless f is nil.
func newNotifier(f func(Event), path string) *notifier {
	n := &notifier{f: f, path: path, wake: make(chan struct{}, 1), done: make(chan struct{})}
	if f != nil {
		go n.run()
	} else {
		close(n.done)
	}
	return n
}

// add has f get e, with its path, and the time now if it has none. A nil
// notifier, of a replicator that tells no one, drops e.
func (n *notifier) add(e Event) {
	if n == nil || n.f == nil {
		return
	}
	e.Path = n.path
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	n.mu.Lock()
	if n.ended {
		n.mu.Unlock()
		return
	}
	if !kept(e.Kind) {
		n.list = slices.DeleteFunc(n.list, func(w Event) bool { return w.Kind == e.Kind })
	}
	n.list = append(n.list, e)
	n.mu.Unlock()
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// kept says each event of kind k is told, none taking the place of another:
// it tells what happened once, a loss, a restore, a new replica or files
// moved aside (design 6.7).
func kept(k EventKind) bool {
	switch k {
	case EventRestored, EventFullCopy, EventNewReplica, EventMovedAside:
		return true
	}
	return false
}

// run gives the events to f until end, and those that wait then.
func (n *notifier) run() {
	defer close(n.done)
	for {
		<-n.wake
		for {
			n.mu.Lock()
			if len(n.list) == 0 {
				ended := n.ended
				n.mu.Unlock()
				if ended {
					return
				}
				break
			}
			e := n.list[0]
			n.list = slices.Delete(n.list, 0, 1)
			n.mu.Unlock()
			n.f(e)
		}
	}
}

// end has f get the events that wait, and no more, and returns once it
// got them.
func (n *notifier) end() {
	n.mu.Lock()
	n.ended = true
	n.mu.Unlock()
	select {
	case n.wake <- struct{}{}:
	default:
	}
	<-n.done
}
