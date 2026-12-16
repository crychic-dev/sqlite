// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"testing"
)

// Each table of decide.go is written again here, row by row as the design
// writes it, as conditions on the inputs. Each test runs every combination
// of the inputs: exactly one row of this copy holds, and Decide gives its
// verdict.

type expect[I any, V any] struct {
	n    string
	when func(I) bool
	then V
}

func check[I Input[V], V comparable](t *testing.T, all []I, rows []expect[I, V]) map[string]int {
	t.Helper()
	by := map[string]int{}
	for _, in := range all {
		var hit []expect[I, V]
		for _, r := range rows {
			if r.when(in) {
				hit = append(hit, r)
			}
		}
		if len(hit) != 1 {
			t.Errorf("%+v: %d rows of the copy hold", in, len(hit))
			continue
		}
		got, err := Decide[V](in)
		if err != nil {
			t.Errorf("%+v: %v", in, err)
			continue
		}
		if got != hit[0].then {
			t.Errorf("%+v: Decide gives %v, row %s says %v", in, got, hit[0].n, hit[0].then)
		}
		by[hit[0].n]++
	}
	for _, r := range rows {
		if by[r.n] == 0 {
			t.Errorf("row %s holds for no combination", r.n)
		}
	}
	return by
}

var bools = []bool{false, true}

func TestDecideEligible(t *testing.T) {
	var all []Eligible
	for _, h := range []HeadSeen{HeadMissing, HeadOwn, HeadOther} {
		for _, e := range bools {
			for _, rie := range bools {
				for _, to := range bools {
					for _, cr := range []Creating{CreateSent, CreateUnsent, CreateNone} {
						for _, l := range []Listed{ListedNone, ListedCreateOnly, ListedOther} {
							for _, rec := range bools {
								all = append(all, Eligible{h, e, rie, to, cr, l, rec})
							}
						}
					}
				}
			}
		}
	}
	if len(all) != 432 {
		t.Fatalf("%d combinations", len(all))
	}
	notOwnOrNoE := func(x Eligible) bool { return x.Head == HeadOther || x.Head == HeadOwn && !x.Tail }
	listOK := func(x Eligible) bool { return x.Listed != ListedOther }
	check(t, all, []expect[Eligible, Eligibility]{
		{"1", func(x Eligible) bool { return x.Head == HeadMissing && x.Creating == CreateSent && listOK(x) }, SendCreate},
		{"2", func(x Eligible) bool { return x.Head == HeadMissing && x.Creating == CreateUnsent && listOK(x) }, CreateNewID},
		{"3", func(x Eligible) bool {
			return x.Head == HeadMissing && (!listOK(x) || x.Creating == CreateNone && x.Recorded)
		}, StopNoHead},
		{"4", func(x Eligible) bool {
			return x.Head == HeadMissing && x.Creating == CreateNone && listOK(x) && !x.Recorded
		}, CreateFresh},
		{"5", func(x Eligible) bool { return x.Head == HeadOwn && x.Tail }, GoOnRestart},
		{"6", func(x Eligible) bool { return notOwnOrNoE(x) && (x.RestoreIfEmpty || x.TakeOver) }, GoOnTakeOver},
		{"7", func(x Eligible) bool { return notOwnOrNoE(x) && !x.RestoreIfEmpty && !x.TakeOver }, StopOther},
	})
	for _, x := range all {
		v, _ := Decide(x)
		if (v == GoOnRestart || v == GoOnTakeOver) && !x.RestoreIfEmpty && !x.TakeOver && !(x.Head == HeadOwn && x.Tail) {
			t.Errorf("%+v: goes on where another machine may write", x)
		}
		if x.Head != HeadMissing && (v == SendCreate || v == CreateNewID || v == CreateFresh) {
			t.Errorf("%+v: creates a head where one is", x)
		}
		if x.Head == HeadMissing && x.Listed == ListedOther && v != StopNoHead {
			t.Errorf("%+v: creates a head beside the traces of another", x)
		}
	}
}

func TestDecideWhere(t *testing.T) {
	var all []Where
	for _, g := range bools {
		for _, a := range bools {
			for _, e := range bools {
				all = append(all, Where{g, a, e})
			}
		}
	}
	check(t, all, []expect[Where, K]{
		{"goes on", func(w Where) bool { return w.GoesOn }, KGoOn},
		{"at T", func(w Where) bool { return !w.GoesOn && w.AtEnd }, KAtEnd},
		{"empty", func(w Where) bool { return !w.GoesOn && !w.AtEnd && w.Empty }, KEmpty},
		{"other", func(w Where) bool { return !w.GoesOn && !w.AtEnd && !w.Empty }, KOther},
	})
}

func TestDecideLocal(t *testing.T) {
	var all []Local
	for _, k := range []K{KGoOn, KAtEnd, KEmpty, KOther} {
		for _, rie := range bools {
			for _, pg := range bools {
				if pg && k != KEmpty {
					continue // the page size is asked only of an empty database
				}
				all = append(all, Local{k, rie, pg})
			}
		}
	}
	if len(all) != 10 {
		t.Fatalf("%d combinations", len(all))
	}
	check(t, all, []expect[Local, Next]{
		{"1", func(l Local) bool { return l.K == KGoOn || l.K == KAtEnd }, NextIncremental},
		{"2", func(l Local) bool { return l.K == KEmpty && l.RestoreIfEmpty && !l.PageSize }, NextFill},
		{"3", func(l Local) bool { return l.K == KEmpty && l.RestoreIfEmpty && l.PageSize }, NextStopPageSize},
		{"4", func(l Local) bool { return l.K == KEmpty && !l.RestoreIfEmpty }, NextNeedsRestore},
		{"5", func(l Local) bool { return l.K == KOther }, NextFullCopy},
	})
	for _, l := range all {
		v, _ := Decide(l)
		if v == NextIncremental && l.K != KGoOn && l.K != KAtEnd {
			t.Errorf("%+v: incremental with no proof", l)
		}
		if (v == NextStopPageSize || v == NextNeedsRestore) && l.K != KEmpty {
			t.Errorf("%+v: stops on a database that holds data", l)
		}
		if v == NextFill && !l.RestoreIfEmpty {
			t.Errorf("%+v: fills without the option", l)
		}
	}
}

func TestDecideStaged(t *testing.T) {
	var all []Staged
	for _, kind := range []StagedKind{StagedChain, StagedNamed, StagedRest, StagedUnproven} {
		for _, o := range bools {
			for _, k := range []K{KGoOn, KAtEnd, KEmpty, KOther} {
				all = append(all, Staged{kind, o, k})
			}
		}
	}
	check(t, all, []expect[Staged, Fate]{
		{"1", func(s Staged) bool { return s.Kind == StagedChain && s.K == KGoOn }, FateUpload},
		{"1b", func(s Staged) bool { return s.Kind == StagedChain && s.K != KGoOn }, FateAside},
		{"2", func(s Staged) bool { return s.Kind == StagedNamed && !s.Start }, FateDelete},
		{"2b", func(s Staged) bool { return s.Kind == StagedNamed && s.Start }, FateKeep},
		{"3", func(s Staged) bool { return s.Kind == StagedRest }, FateAside},
		{"4", func(s Staged) bool { return s.Kind == StagedUnproven }, FateKeep},
	})
	for _, s := range all {
		v, _ := Decide(s)
		if v == FateUpload && s.Kind != StagedChain {
			t.Errorf("%+v: uploads a file not on the chain", s)
		}
		if v == FateDelete && s.Kind != StagedNamed {
			t.Errorf("%+v: deletes a file the replica does not hold", s)
		}
	}
}

func TestDecideFork(t *testing.T) {
	var all []ForkIn
	for _, l := range bools {
		for _, m := range []ForkMark{ForkMarkNone, ForkMarkAtOrBefore, ForkMarkAfter} {
			for _, q := range bools {
				all = append(all, ForkIn{l, m, q})
			}
		}
	}
	check(t, all, []expect[ForkIn, ForkKind]{
		{"1", func(f ForkIn) bool { return !f.Local }, ForkUnknownNoLocal},
		{"2", func(f ForkIn) bool { return f.Local && f.Mark == ForkMarkAtOrBefore }, ForkExact},
		{"3", func(f ForkIn) bool { return f.Local && f.Mark != ForkMarkAtOrBefore && f.NotBeforeOldest }, ForkLowerBound},
		{"4", func(f ForkIn) bool { return f.Local && f.Mark != ForkMarkAtOrBefore && !f.NotBeforeOldest }, ForkUnknownBeforeOld},
	})
	// The verdict is right for every real fork f, local point L (a lower
	// bound of f), mark x of the other writer (none, or not before f) and
	// oldest snapshot s.
	for f := 1; f <= 6; f++ {
		for L := 1; L <= f; L++ {
			for x := 0; x <= 6; x++ {
				if x != 0 && x < f {
					continue
				}
				for s := 1; s <= 6; s++ {
					in := ForkIn{Local: true, Mark: ForkMarkNone, NotBeforeOldest: L >= s}
					switch {
					case x != 0 && x <= L:
						in.Mark = ForkMarkAtOrBefore
					case x != 0:
						in.Mark = ForkMarkAfter
					}
					v, _ := Decide(in)
					switch v {
					case ForkExact:
						if x != f {
							t.Errorf("f %d L %d x %d s %d: exact at %d", f, L, x, s, x)
						}
					case ForkLowerBound:
						if L > f {
							t.Errorf("f %d L %d: lower bound past the fork", f, L)
						}
					}
				}
			}
		}
	}
}

func TestDecideFenced(t *testing.T) {
	var all []FencedIn
	for _, c := range bools {
		for _, h := range bools {
			for _, r := range bools {
				for _, s := range bools {
					for _, p := range bools {
						if !r && p {
							continue // with no state file no attempt is known
						}
						all = append(all, FencedIn{c, h, r, s, p})
					}
				}
			}
		}
	}
	if len(all) != 24 {
		t.Fatalf("%d combinations", len(all))
	}
	check(t, all, []expect[FencedIn, Fenced]{
		{"1", func(f FencedIn) bool { return f.Confirmed || f.OpenOwn }, FencedWrote},
		{"2", func(f FencedIn) bool {
			return !f.Confirmed && !f.OpenOwn && f.Readable && !f.Sent && !f.Pending
		}, FencedNot},
		{"3", func(f FencedIn) bool {
			return !f.Confirmed && !f.OpenOwn && !(f.Readable && !f.Sent && !f.Pending)
		}, FencedMaybe},
	})
}

func TestDecideLoss(t *testing.T) {
	// The cut: 18 combinations, each of the two columns of the report with
	// exactly one value.
	n := 0
	for _, s := range []Took{TookNone, TookSome, TookUnknown} {
		for _, u := range []Took{TookNone, TookSome, TookUnknown} {
			for _, failed := range bools {
				n++
				col := func(took Took) Loss {
					switch {
					case took == TookNone:
						return LossNone
					case took == TookSome && !failed:
						return LossCut
					}
					return LossMaybe
				}
				for _, c := range []struct {
					took Took
					want Loss
				}{{s, col(s)}, {u, col(u)}} {
					got, err := Decide(LossIn{c.took, failed})
					if err != nil || got != c.want {
						t.Errorf("S %d U %d failed %v: column of %d gives %v %v, want %v", s, u, failed, c.took, got, err, c.want)
					}
				}
			}
		}
	}
	if n != 18 {
		t.Fatalf("%d combinations", n)
	}
	var merges []MergeIn
	for _, k := range bools {
		for _, r := range bools {
			for _, g := range bools {
				merges = append(merges, MergeIn{k, r, g})
			}
		}
	}
	check(t, merges, []expect[MergeIn, bool]{
		{"merge", func(m MergeIn) bool { return m.SameKind && m.SameReplica && m.SameGeneration }, true},
		{"apart", func(m MergeIn) bool { return !(m.SameKind && m.SameReplica && m.SameGeneration) }, false},
	})
}

func TestDecideKeep(t *testing.T) {
	var all []KeepIn
	for _, o := range bools {
		for _, c := range bools {
			for _, k := range bools {
				for _, n := range bools {
					for _, m := range bools {
						for _, ours := range bools {
							if c && !ours || o && (k || !ours) {
								continue // counted files and O are files of this replica, O never kept
							}
							for _, why := range []KeepWhy{KeepAfterHead, KeepOnDamage, KeepOnNewReplica} {
								for _, after := range bools {
									all = append(all, KeepIn{o, c, k, n, m, ours, why, after})
								}
							}
						}
					}
				}
			}
		}
	}
	head := func(k KeepIn) bool { return k.Why == KeepAfterHead }
	by := check(t, all, []expect[KeepIn, Keep]{
		{"O", func(k KeepIn) bool { return head(k) && k.Start }, KeepStay},
		{"counted, not named", func(k KeepIn) bool { return head(k) && !k.Start && k.Counted && !k.Kept && !k.Named }, KeepStay},
		{"counted, named, merge wants it", func(k KeepIn) bool {
			return head(k) && !k.Start && k.Counted && !k.Kept && k.Named && k.Merge
		}, KeepRename},
		{"counted kept, not named or merge wants it", func(k KeepIn) bool {
			return head(k) && !k.Start && k.Counted && k.Kept && (!k.Named || k.Merge)
		}, KeepStay},
		{"counted, named, merge done", func(k KeepIn) bool { return head(k) && !k.Start && k.Counted && k.Named && !k.Merge }, KeepRemove},
		{"not counted .lsr", func(k KeepIn) bool { return head(k) && !k.Start && !k.Counted && !k.Kept && k.Ours }, KeepStay},
		{"the rest", func(k KeepIn) bool { return head(k) && !k.Start && !k.Counted && (k.Kept || !k.Ours) }, KeepStay},
		{"damaged and after", func(k KeepIn) bool { return k.Why == KeepOnDamage && k.After }, KeepAside},
		{"before the damaged file", func(k KeepIn) bool { return k.Why == KeepOnDamage && !k.After }, KeepStay},
		{"on a new replica", func(k KeepIn) bool { return k.Why == KeepOnNewReplica }, KeepAside},
	})
	if len(by) != 10 {
		t.Errorf("%d kinds of files", len(by))
	}
	for _, k := range all {
		v, _ := Decide(k)
		if v == KeepRemove && !(head(k) && k.Counted && k.Named && !k.Merge && !k.Start) {
			t.Errorf("%+v: removed", k)
		}
		if v == KeepAside && k.Why == KeepAfterHead {
			t.Errorf("%+v: moved aside after a head", k)
		}
	}
	var snaps []SnapshotIn
	for _, g := range bools {
		for _, c := range []Compared{ComparedEqual, ComparedUnequal, ComparedUnknown} {
			snaps = append(snaps, SnapshotIn{g, c})
		}
	}
	check(t, snaps, []expect[SnapshotIn, bool]{
		{"name", func(s SnapshotIn) bool { return s.SameGeneration && s.Compared == ComparedEqual }, true},
		{"void", func(s SnapshotIn) bool { return !(s.SameGeneration && s.Compared == ComparedEqual) }, false},
	})
}

func TestDecideRemoveLocal(t *testing.T) {
	var all []RemoveIn
	for _, l := range bools {
		for _, h := range bools {
			for _, e := range bools {
				for _, c := range bools {
					all = append(all, RemoveIn{l, h, e, c})
				}
			}
		}
	}
	check(t, all, []expect[RemoveIn, Removal]{
		{"1", func(r RemoveIn) bool { return !r.Listed }, RemovalError},
		{"2", func(r RemoveIn) bool { return r.Listed && !r.History }, RemovalAside},
		{"3", func(r RemoveIn) bool { return r.Listed && r.History && !r.Equal }, RemovalAside},
		{"4", func(r RemoveIn) bool { return r.Listed && r.History && r.Equal && !r.Clean }, RemovalAside},
		{"5", func(r RemoveIn) bool { return r.Listed && r.History && r.Equal && r.Clean }, RemovalDelete},
	})
}

// TestDecideOverlap breaks a table on purpose: two rows that both hold, and
// none, are each a bug Decide reports.
func TestDecideOverlap(t *testing.T) {
	two := &table[bool]{name: "test", cols: []column{{"x", yesNo}}, rows: []row[bool]{
		{"a", []set{all}, true}, {"b", []set{yes}, false},
	}}
	if _, _, err := decide(testIn{two, 1}); !errors.Is(err, ErrTable) {
		t.Errorf("two rows: %v", err)
	}
	if _, _, err := decide(testIn{two, 0}); err != nil {
		t.Errorf("one row: %v", err)
	}
	none := &table[bool]{name: "test", cols: []column{{"x", yesNo}}, rows: []row[bool]{{"a", []set{yes}, true}}}
	if _, _, err := decide(testIn{none, 0}); !errors.Is(err, ErrTable) {
		t.Errorf("no row: %v", err)
	}
}

type testIn struct {
	t *table[bool]
	v uint8
}

func (i testIn) table() *table[bool] { return i.t }
func (i testIn) values() []uint8     { return []uint8{i.v} }
