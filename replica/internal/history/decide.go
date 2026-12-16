// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"
	"strings"
)

// The local decisions of replication are made here and nowhere else: may
// this disk write the replica, where the database is, what the start does
// with it, what happens to each staged file, the fork point a person reads,
// whether a failed start changed the head, how a loss is told, and what
// maintenance and RemoveLocal do to the files of the staging folder. Each is
// a table of rows that never overlap: every combination of the inputs
// matches exactly one row. Decide finds that row. A combination that
// matches none, or more than one, is a bug of the table, and Decide fails
// with ErrTable rather than guess.
//
// Callers compute the inputs from what they can see, and do what the
// verdict says: no caller compares TXIDs, states or heads to reach one of
// these conclusions on its own.

// ErrTable is the error of Decide when the inputs match no row of the
// table, or more than one: a bug.
var ErrTable = errors.New("history: the inputs match no row of the table, or more than one")

// An Input is the inputs of one table, whose verdicts are of type V.
type Input[V any] interface {
	table() *table[V]
	values() []uint8
}

// Decide gives the verdict of the one row of in's table that in matches.
func Decide[V any](in Input[V]) (V, error) {
	v, _, err := decide(in)
	return v, err
}

// decide is Decide, also giving the number of the row.
func decide[V any](in Input[V]) (V, string, error) {
	t := in.table()
	vals := in.values()
	var zero V
	if len(vals) != len(t.cols) {
		return zero, "", fmt.Errorf("%w: table %s has %d columns, the inputs %d", ErrTable, t.name, len(t.cols), len(vals))
	}
	var hit *row[V]
	var hits []string
	for i := range t.rows {
		r := &t.rows[i]
		if r.matches(vals) {
			hits = append(hits, r.n)
			if hit == nil {
				hit = r
			}
		}
	}
	if len(hits) != 1 {
		return zero, "", fmt.Errorf("%w: table %s, inputs %s, rows %v", ErrTable, t.name, t.show(vals), hits)
	}
	return hit.then, hit.n, nil
}

// A table is the columns of a decision and its rows.
type table[V any] struct {
	name string
	cols []column
	rows []row[V]
}

// A column is one input of a table and the names of its values, 0 to
// len(values)-1.
type column struct {
	name   string
	values []string
}

var yesNo = []string{"no", "yes"}

// A row is a set of values for each column and the verdict. n is its number
// in the table of the design, with a letter when the design writes one row
// as several here.
type row[V any] struct {
	n    string
	when []set
	then V
}

// A set is the values of a column a row takes, bit v for value v.
type set uint32

// all is every value.
const all set = ^set(0)

// of is the set of the values vs.
func of(vs ...uint8) set {
	var s set
	for _, v := range vs {
		s |= 1 << v
	}
	return s
}

func (r *row[V]) matches(vals []uint8) bool {
	for i, v := range vals {
		if r.when[i]&(1<<v) == 0 {
			return false
		}
	}
	return true
}

func (t *table[V]) show(vals []uint8) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte(' ')
		}
		c := t.cols[i]
		name := fmt.Sprint(v)
		if int(v) < len(c.values) {
			name = c.values[v]
		}
		fmt.Fprintf(&b, "%s=%s", c.name, name)
	}
	return b.String()
}

func b(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}

const (
	no  = 1 << 0
	yes = 1 << 1
)

// ---------------------------------------------------------------------------
// Table two: may this disk write the replica.

// HeadSeen is what the start read at the key of the head.
type HeadSeen uint8

const (
	HeadMissing HeadSeen = iota // 404
	HeadOwn                     // the head this disk wrote (an attempt of its state file, or its base when owned)
	HeadOther                   // any other head
)

// Creating is what the state file of this disk says of creating a replica
// at the URL of the store.
type Creating uint8

const (
	CreateSent   Creating = iota // a create was sent and its outcome is not known
	CreateUnsent                 // a create half made, not sent
	CreateNone                   // none
)

// Listed is what a LIST of the path of the replica found, when the head is
// missing: nothing, only what a creation leaves before its head (the
// snapshot of TXID 1 and the first manifest of each replica ID), or more.
type Listed uint8

const (
	ListedNone Listed = iota
	ListedCreateOnly
	ListedOther
)

// Eligible is the inputs of table two.
type Eligible struct {
	Head HeadSeen
	// Tail is E: every data object after the end of the head is a file of
	// this disk, the same bytes. With a head written in every round, the tail
	// is always empty, and Tail true.
	Tail bool
	// RestoreIfEmpty: the option is given and the database is empty.
	RestoreIfEmpty bool
	// TakeOver: Restore was given TakeOver (always false in Start).
	TakeOver bool
	Creating Creating
	Listed   Listed
	// Recorded: the state file records a replica at this URL.
	Recorded bool
}

// Eligibility is the verdict of table two.
type Eligibility uint8

const (
	_            Eligibility = iota
	SendCreate               // send the recorded create again, the same bytes
	CreateNewID              // make a new replica with a new ID (half made, not sent)
	StopNoHead               // ErrHeadMissing, after one more read of the head
	CreateFresh              // make a new replica
	GoOnRestart              // this disk wrote the replica last: go on
	GoOnTakeOver             // take the replica over (fill, or Restore)
	StopOther                // ErrOtherWriter
)

func (e Eligibility) String() string {
	return [...]string{"?", "SendCreate", "CreateNewID", "StopNoHead", "CreateFresh", "GoOnRestart", "GoOnTakeOver", "StopOther"}[e]
}

var eligibleTable = func() *table[Eligibility] {
	h404, own, other := of(0), of(1), of(2)
	sent, unsent, none := of(0), of(1), of(2)
	listOK := of(uint8(ListedNone), uint8(ListedCreateOnly))
	listOther := of(uint8(ListedOther))
	return &table[Eligibility]{
		name: "two (may this disk write)",
		cols: []column{
			{"H", []string{"404", "own", "other"}}, {"E", yesNo}, {"RIE", yesNo}, {"TO", yesNo},
			{"CR", []string{"sent", "unsent", "none"}}, {"LIST", []string{"none", "create", "other"}}, {"REC", yesNo},
		},
		rows: []row[Eligibility]{
			{"1", []set{h404, all, all, all, sent, listOK, all}, SendCreate},
			{"2", []set{h404, all, all, all, unsent, listOK, all}, CreateNewID},
			{"3a", []set{h404, all, all, all, all, listOther, all}, StopNoHead},
			{"3b", []set{h404, all, all, all, none, listOK, yes}, StopNoHead},
			{"4", []set{h404, all, all, all, none, listOK, no}, CreateFresh},
			{"5", []set{own, yes, all, all, all, all, all}, GoOnRestart},
			{"6a", []set{other, all, yes, all, all, all, all}, GoOnTakeOver},
			{"6b", []set{other, all, no, yes, all, all, all}, GoOnTakeOver},
			{"6c", []set{own, no, yes, all, all, all, all}, GoOnTakeOver},
			{"6d", []set{own, no, no, yes, all, all, all}, GoOnTakeOver},
			{"7a", []set{other, all, no, no, all, all, all}, StopOther},
			{"7b", []set{own, no, no, no, all, all, all}, StopOther},
		},
	}
}()

func (Eligible) table() *table[Eligibility] { return eligibleTable }
func (e Eligible) values() []uint8 {
	return []uint8{uint8(e.Head), b(e.Tail), b(e.RestoreIfEmpty), b(e.TakeOver), uint8(e.Creating), uint8(e.Listed), b(e.Recorded)}
}

// ---------------------------------------------------------------------------
// K: where the database is.

// Where is the inputs of K, in the order the design takes them.
type Where struct {
	// GoesOn: the WAL goes on from the end g of the chain of staged files
	// (or the database file is g and the WAL a later generation), and the
	// chain is on the end T of the replica.
	GoesOn bool
	// AtEnd: the state of the database is the state of T.
	AtEnd bool
	// Empty: the database holds nothing (no table, index or view was ever
	// made in it).
	Empty bool
}

// K is where the database is.
type K uint8

const (
	_      K = iota
	KGoOn    // it goes on from the end of the chain
	KAtEnd   // it is the end T of the replica
	KEmpty   // it is empty, and not the end
	KOther   // none of these: nothing proves it goes on from the replica
)

func (k K) String() string { return [...]string{"?", "goes on", "at T", "empty", "other"}[k] }

var whereTable = &table[K]{
	name: "K (where the database is)",
	cols: []column{{"GoesOn", yesNo}, {"AtEnd", yesNo}, {"Empty", yesNo}},
	rows: []row[K]{
		{"goes on", []set{yes, all, all}, KGoOn},
		{"at T", []set{no, yes, all}, KAtEnd},
		{"empty", []set{no, no, yes}, KEmpty},
		{"other", []set{no, no, no}, KOther},
	},
}

func (Where) table() *table[K]  { return whereTable }
func (w Where) values() []uint8 { return []uint8{b(w.GoesOn), b(w.AtEnd), b(w.Empty)} }

// ---------------------------------------------------------------------------
// Table three: what the start does with the database.

// Local is the inputs of table three.
type Local struct {
	K K
	// RestoreIfEmpty: the option is given.
	RestoreIfEmpty bool
	// PageSize: the database is empty and its page size is not the one of
	// the state to fill.
	PageSize bool
}

// Next is the verdict of table three.
type Next uint8

const (
	_                Next = iota
	NextIncremental       // go on from the database: stage what follows
	NextFill              // restore the end of the replica into the empty database
	NextStopPageSize      // stop: the page size of the empty database is not the replica's
	NextNeedsRestore      // stop: an empty database over a replica that holds data
	NextFullCopy          // stage the whole database after the end
)

func (n Next) String() string {
	return [...]string{"?", "incremental", "fill", "stop: page size", "stop: needs restore", "full copy"}[n]
}

var localTable = &table[Next]{
	name: "three (what the start does)",
	cols: []column{{"K", []string{"?", "goes on", "at T", "empty", "other"}}, {"RIE", yesNo}, {"PG", yesNo}},
	rows: []row[Next]{
		{"1", []set{of(uint8(KGoOn), uint8(KAtEnd)), all, all}, NextIncremental},
		{"2", []set{of(uint8(KEmpty)), yes, no}, NextFill},
		{"3", []set{of(uint8(KEmpty)), yes, yes}, NextStopPageSize},
		{"4", []set{of(uint8(KEmpty)), no, all}, NextNeedsRestore},
		{"5", []set{of(uint8(KOther)), all, all}, NextFullCopy},
	},
}

func (Local) table() *table[Next] { return localTable }
func (l Local) values() []uint8 {
	return []uint8{uint8(l.K), b(l.RestoreIfEmpty), b(l.PageSize)}
}

// ---------------------------------------------------------------------------
// 6.2: what the start does with each file of the staging folder.

// StagedKind is what a file of the staging folder is to the start.
type StagedKind uint8

const (
	// StagedChain: a staged file of this replica on the chain from T+1 to its
	// end g: each read whole and checked, each going on from the one before,
	// the first from T.
	StagedChain StagedKind = iota
	// StagedNamed: a staged or kept file of this replica of a TXID up to T,
	// read whole and checked, whose SHA-256 is the one of the object the
	// history names for its TXID.
	StagedNamed
	// StagedRest: anything else: after T and not on the chain, of another
	// branch, damaged, not readable, of another replica, not compared.
	StagedRest
	// StagedUnproven: a staged or kept file of this replica of a TXID before
	// T, read whole and checked, whose SHA-256 could not be compared: the
	// store did not answer for the object the history names. Neither
	// removed nor moved: a later start judges it.
	StagedUnproven
)

// Staged is the inputs of the decision on one file of the staging folder at
// a start that goes on.
type Staged struct {
	Kind StagedKind
	// Start: the file is the start O of the chain, which the start keeps.
	Start bool
	// K is where the database is.
	K K
}

// Fate is what happens to a file of the staging folder.
type Fate uint8

const (
	_          Fate = iota
	FateUpload      // upload it, in TXID order
	FateKeep        // leave it as it is
	FateDelete      // remove it: the replica holds its bytes
	FateAside       // move it into a folder aside: never uploaded, never removed
)

func (f Fate) String() string { return [...]string{"?", "upload", "keep", "delete", "aside"}[f] }

var kNames = []string{"?", "goes on", "at T", "empty", "other"}

var stagedTable = &table[Fate]{
	name: "6.2 (each staged file at a start)",
	cols: []column{{"kind", []string{"chain", "named", "rest", "unproven"}}, {"O", yesNo}, {"K", kNames}},
	rows: []row[Fate]{
		{"1", []set{of(uint8(StagedChain)), all, of(uint8(KGoOn))}, FateUpload},
		{"1b", []set{of(uint8(StagedChain)), all, of(uint8(KAtEnd), uint8(KEmpty), uint8(KOther))}, FateAside},
		{"2", []set{of(uint8(StagedNamed)), no, all}, FateDelete},
		{"2b", []set{of(uint8(StagedNamed)), yes, all}, FateKeep},
		{"3", []set{of(uint8(StagedRest)), all, all}, FateAside},
		{"4", []set{of(uint8(StagedUnproven)), all, all}, FateKeep},
	},
}

func (Staged) table() *table[Fate] { return stagedTable }
func (s Staged) values() []uint8 {
	return []uint8{uint8(s.Kind), b(s.Start), uint8(s.K)}
}

// ---------------------------------------------------------------------------
// Table four: the fork point.

// ForkMark is what the start mark that covers the epoch of the other writer
// says against the local point L.
type ForkMark uint8

const (
	ForkMarkNone       ForkMark = iota // no such mark
	ForkMarkAtOrBefore                 // at x, x not after L
	ForkMarkAfter                      // at x, x after L
)

// ForkIn is the inputs of table four.
type ForkIn struct {
	// Local: this disk has a local point L of this replica.
	Local bool
	Mark  ForkMark
	// NotBeforeOldest: L is not before the oldest snapshot.
	NotBeforeOldest bool
}

// ForkKind is the verdict of table four.
type ForkKind uint8

const (
	_                    ForkKind = iota
	ForkUnknownNoLocal            // not known: this disk has no local point of this replica
	ForkExact                     // exactly at the mark x
	ForkLowerBound                // at or after L
	ForkUnknownBeforeOld          // at or after L, L before the oldest snapshot s: before or after s is not known
)

func (f ForkKind) String() string {
	return [...]string{"?", "unknown (no local point)", "exact", "lower bound", "unknown (before the oldest snapshot)"}[f]
}

var forkTable = &table[ForkKind]{
	name: "four (fork point)",
	cols: []column{{"L", yesNo}, {"M", []string{"none", "x<=L", "x>L"}}, {"Q", yesNo}},
	rows: []row[ForkKind]{
		{"1", []set{no, all, all}, ForkUnknownNoLocal},
		{"2", []set{yes, of(uint8(ForkMarkAtOrBefore)), all}, ForkExact},
		{"3", []set{yes, of(uint8(ForkMarkNone), uint8(ForkMarkAfter)), yes}, ForkLowerBound},
		{"4", []set{yes, of(uint8(ForkMarkNone), uint8(ForkMarkAfter)), no}, ForkUnknownBeforeOld},
	},
}

func (ForkIn) table() *table[ForkKind] { return forkTable }
func (f ForkIn) values() []uint8 {
	return []uint8{b(f.Local), uint8(f.Mark), b(f.NotBeforeOldest)}
}

// ---------------------------------------------------------------------------
// Table five: did a failed start change the head (Fenced).

// FencedIn is the inputs of table five.
type FencedIn struct {
	// Confirmed: this start confirmed a head write of its own (or found by
	// R5 that one landed).
	Confirmed bool
	// OpenOwn: the head read is this disk's, its last run open (a start of
	// this disk that did not finish).
	OpenOwn bool
	// Readable: the state file could be read.
	Readable bool
	// Sent: this start sent a head write not settled as never landing.
	Sent bool
	// Pending: the state file holds an attempt whose outcome is not settled.
	Pending bool
}

// Fenced says whether a start changed the head of the replica.
type Fenced uint8

const (
	_           Fenced = iota
	FencedWrote        // a head write of this disk landed
	FencedNot          // no head write of this disk landed, none is on its way
	FencedMaybe        // one may have landed: the writer before may have stopped
)

func (f Fenced) String() string { return [...]string{"?", "wrote", "not written", "maybe written"}[f] }

var fencedTable = &table[Fenced]{
	name: "five (Fenced)",
	cols: []column{{"confirmed", yesNo}, {"open own", yesNo}, {"readable", yesNo}, {"sent", yesNo}, {"pending", yesNo}},
	rows: []row[Fenced]{
		{"1a", []set{yes, all, all, all, all}, FencedWrote},
		{"1b", []set{no, yes, all, all, all}, FencedWrote},
		{"2", []set{no, no, yes, no, no}, FencedNot},
		{"3a", []set{no, no, no, all, all}, FencedMaybe},
		{"3b", []set{no, no, yes, yes, all}, FencedMaybe},
		{"3c", []set{no, no, yes, no, yes}, FencedMaybe},
	},
}

func (FencedIn) table() *table[Fenced] { return fencedTable }
func (f FencedIn) values() []uint8 {
	return []uint8{b(f.Confirmed), b(f.OpenOwn), b(f.Readable), b(f.Sent), b(f.Pending)}
}

// ---------------------------------------------------------------------------
// Table six: how a cut of the WAL is told.

// Took is whether a cut of the WAL took commits of one kind.
type Took uint8

const (
	TookNone    Took = iota // it did not
	TookSome                // it did
	TookUnknown             // it cannot be told
)

// LossIn is the inputs of one column of the report of a cut: whether the
// cut took commits of the column's kind (staged, or not staged), and whether
// the Ftruncate of the cut returned an error.
type LossIn struct {
	Took Took
	// Failed: Ftruncate returned an error (the cut may or may not be there).
	Failed bool
}

// Loss is one column of the report of a cut.
type Loss uint8

const (
	_         Loss = iota
	LossNone       // no commit of this kind was taken
	LossCut        // commits of this kind were taken
	LossMaybe      // commits of this kind may have been taken
)

func (l Loss) String() string { return [...]string{"?", "none", "cut", "maybe"}[l] }

var lossTable = &table[Loss]{
	name: "six (a column of the report of a cut)",
	cols: []column{{"took", []string{"none", "some", "unknown"}}, {"ftruncate failed", yesNo}},
	rows: []row[Loss]{
		{"none", []set{of(uint8(TookNone)), all}, LossNone},
		{"cut", []set{of(uint8(TookSome)), no}, LossCut},
		{"maybe a", []set{of(uint8(TookSome)), yes}, LossMaybe},
		{"maybe b", []set{of(uint8(TookUnknown)), all}, LossMaybe},
	},
}

func (LossIn) table() *table[Loss] { return lossTable }
func (l LossIn) values() []uint8   { return []uint8{uint8(l.Took), b(l.Failed)} }

// MergeIn is the inputs of the decision whether two reports of a loss
// become one.
type MergeIn struct {
	SameKind, SameReplica, SameGeneration bool
}

var mergeTable = &table[bool]{
	name: "six (merging two reports)",
	cols: []column{{"kind", yesNo}, {"replica", yesNo}, {"generation", yesNo}},
	rows: []row[bool]{
		{"merge", []set{yes, yes, yes}, true},
		{"apart a", []set{no, all, all}, false},
		{"apart b", []set{yes, no, all}, false},
		{"apart c", []set{yes, yes, no}, false},
	},
}

func (MergeIn) table() *table[bool] { return mergeTable }
func (m MergeIn) values() []uint8 {
	return []uint8{b(m.SameKind), b(m.SameReplica), b(m.SameGeneration)}
}

// ---------------------------------------------------------------------------
// 6.3: maintenance of the staging folder while replicating.

// KeepIn is the inputs of maintenance for one file of the staging folder.
type KeepIn struct {
	// Start: the file is the chain start O, the last staged file whose name
	// is synced.
	Start bool
	// Counted: the file is in the set of the files this run counted
	// (uploaded and checked against the head, or the start O up to T, or the
	// first file of a new replica).
	Counted bool
	// Kept: the file has its kept name.
	Kept bool
	// Named: a confirmed head names its object.
	Named bool
	// Merge: a merge still wants it: no confirmed head names the merged
	// file that covers it, and it is within the newest bytes kept for merges.
	Merge bool
	// Ours: a staged file of this replica, parseable (else: not readable, of
	// another replica).
	Ours bool
	// Why is what the maintenance runs for.
	Why KeepWhy
	// After, for KeepOnDamage: the file may hold a TXID after the last one
	// the replica goes on from, that before the damaged file: it begins
	// after it, or it cannot be read.
	After bool
}

// KeepWhy is what a maintenance of the staging folder runs for.
type KeepWhy uint8

const (
	KeepAfterHead    KeepWhy = iota // a version of the head was confirmed (Done)
	KeepOnDamage                    // a staged file was found damaged before its upload (Damaged)
	KeepOnNewReplica                // the head of a new replica was confirmed, its first file waits in new/
)

// Keep is the verdict of maintenance for one file.
type Keep uint8

const (
	_          Keep = iota
	KeepStay        // leave it as it is
	KeepRename      // give it its kept name
	KeepRemove      // remove it
	KeepAside       // move it into a folder aside, never removed
)

func (k Keep) String() string {
	return [...]string{"?", "stay", "rename to kept", "remove", "move aside"}[k]
}

var keepTable = &table[Keep]{
	name: "6.3 (maintenance)",
	cols: []column{{"O", yesNo}, {"counted", yesNo}, {"kept", yesNo}, {"named", yesNo}, {"merge", yesNo}, {"ours", yesNo},
		{"why", []string{"after a head", "on damage", "on a new replica"}}, {"after", yesNo}},
	rows: []row[Keep]{
		{"1", []set{yes, all, all, all, all, all, afterHead, all}, KeepStay},
		// A file counted that no confirmed head names keeps its name: its
		// object is in the tail, which the next start finds on this disk
		// only by the file. The rename to the kept name is a link and the
		// removal of the old name, not synced: a power loss may keep
		// neither name, and the start then stops (ErrOtherWriter).
		{"2a", []set{no, yes, no, no, all, all, afterHead, all}, KeepStay},
		{"2b", []set{no, yes, no, yes, yes, all, afterHead, all}, KeepRename},
		{"3a", []set{no, yes, yes, no, all, all, afterHead, all}, KeepStay},
		{"3b", []set{no, yes, yes, yes, yes, all, afterHead, all}, KeepStay},
		{"4", []set{no, yes, all, yes, no, all, afterHead, all}, KeepRemove},
		{"5", []set{no, no, no, all, all, yes, afterHead, all}, KeepStay},
		{"6a", []set{no, no, yes, all, all, all, afterHead, all}, KeepStay},
		{"6b", []set{no, no, no, all, all, no, afterHead, all}, KeepStay},
		// Damaged: uploads go in TXID order, so the damaged file and every
		// file that may hold a TXID after it were never uploaded. They go
		// aside, a full copy among them that restores alone too. What the
		// replica goes on from stays.
		{"7a", []set{all, all, all, all, all, all, of(uint8(KeepOnDamage)), yes}, KeepAside},
		{"7b", []set{all, all, all, all, all, all, of(uint8(KeepOnDamage)), no}, KeepStay},
		// The head of a new replica is confirmed: every file of the staging
		// folder is of another replica (the first file of the new one waits
		// in new/), and goes aside before that file takes its place.
		{"8", []set{all, all, all, all, all, all, of(uint8(KeepOnNewReplica)), all}, KeepAside},
	},
}

var afterHead = of(uint8(KeepAfterHead))

func (KeepIn) table() *table[Keep] { return keepTable }
func (k KeepIn) values() []uint8 {
	return []uint8{b(k.Start), b(k.Counted), b(k.Kept), b(k.Named), b(k.Merge), b(k.Ours), uint8(k.Why), b(k.After)}
}

// Compared is how a snapshot compares with the history at its TXID.
type Compared uint8

const (
	ComparedEqual   Compared = iota // its TXID, state and time are the history's
	ComparedUnequal                 // one of them is not
	ComparedUnknown                 // the time of the history at its TXID is not known
)

// SnapshotIn is the inputs of the decision whether a snapshot is named.
type SnapshotIn struct {
	// SameGeneration: the TXIDs were not given out again (Damaged) since the
	// snapshot pinned its read.
	SameGeneration bool
	Compared       Compared
}

var snapshotTable = &table[bool]{
	name: "6.3 (a snapshot)",
	cols: []column{{"same generation", yesNo}, {"compared", []string{"equal", "unequal", "unknown"}}},
	rows: []row[bool]{
		{"name", []set{yes, of(uint8(ComparedEqual))}, true},
		{"void a", []set{no, all}, false},
		{"void b", []set{yes, of(uint8(ComparedUnequal), uint8(ComparedUnknown))}, false},
	},
}

func (SnapshotIn) table() *table[bool] { return snapshotTable }
func (s SnapshotIn) values() []uint8   { return []uint8{b(s.SameGeneration), uint8(s.Compared)} }

// ---------------------------------------------------------------------------
// 6.3: RemoveLocal.

// RemoveIn is the inputs of RemoveLocal.
type RemoveIn struct {
	// Listed: stage/ and new/ could be listed.
	Listed bool
	// History: the latest state of the replica was read and compared with
	// the database (HOK).
	History bool
	// Equal: the database is the latest state.
	Equal bool
	// Clean: stage/ holds no file after the latest, of another replica, or
	// not readable, and new/ no complete file.
	Clean bool
}

// Removal is the verdict of RemoveLocal.
type Removal uint8

const (
	_             Removal = iota
	RemovalError          // fail, touching nothing
	RemovalAside          // move the database and its replica folder aside whole
	RemovalDelete         // delete them
)

func (r Removal) String() string { return [...]string{"?", "error", "aside", "delete"}[r] }

var removeTable = &table[Removal]{
	name: "6.3 (RemoveLocal)",
	cols: []column{{"listed", yesNo}, {"HOK", yesNo}, {"equal", yesNo}, {"clean", yesNo}},
	rows: []row[Removal]{
		{"1", []set{no, all, all, all}, RemovalError},
		{"2", []set{yes, no, all, all}, RemovalAside},
		{"3", []set{yes, yes, no, all}, RemovalAside},
		{"4", []set{yes, yes, yes, no}, RemovalAside},
		{"5", []set{yes, yes, yes, yes}, RemovalDelete},
	},
}

func (RemoveIn) table() *table[Removal] { return removeTable }
func (r RemoveIn) values() []uint8 {
	return []uint8{b(r.Listed), b(r.History), b(r.Equal), b(r.Clean)}
}
