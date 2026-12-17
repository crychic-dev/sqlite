// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// What a call under SyncCommit did, as the driver tells it
// (replhook.Call), and how its wait went.
type resultCase struct {
	wait, refused, changed, unknown bool
	err                             string // "", "stmt", "io" or "refusal"
	// waited is how the wait went: "counted", "ended" by the context
	// before a staging covered the call, "staged" and ended after one did,
	// or "taken" and "taken-staged" ended so by a takeover.
	waited string
	// loOK says the call read where staging was as it began, and renum
	// that a staged file found damaged gave the TXIDs out again: "" not,
	// "lo" between the start of the call and the staging that covered it,
	// "now" after that staging.
	loOK  bool
	renum string
}

// The results SyncCommit promises: what a call returns for what it did and how its
// wait went. Each case matches exactly one row. kind is "nil", "stmt" (the
// error of the statement as it is), "short" (the refusal of a later
// statement, the ones before in the replica), "not" (satisfies
// ErrNotCommitted) or "unknown" (an *OutcomeUnknownError).
var resultRows = []struct {
	name  string
	match func(c resultCase) bool
	kind  string
}{
	{"committed nothing and waited for nothing", func(c resultCase) bool { return !c.wait }, "not"},
	{"waited, no error", func(c resultCase) bool {
		return c.wait && c.waited == "counted" && !c.unknown && c.err == ""
	}, "nil"},
	{"waited, the error of a statement", func(c resultCase) bool {
		return c.wait && c.waited == "counted" && !c.unknown && c.err == "stmt"
	}, "stmt"},
	{"waited, a later statement refused", func(c resultCase) bool {
		return c.wait && c.waited == "counted" && c.err == "refusal"
	}, "short"},
	{"the wait ended", func(c resultCase) bool { return c.wait && c.waited != "counted" && !c.unknown }, "unknown"},
	{"SQLite could not tell a commit", func(c resultCase) bool { return c.wait && c.unknown }, "unknown"},
}

// resultCases are every case the driver can give: a call that waits only
// when it may have committed, and asks the gate without a wait only when
// it failed (refused, or an error before it could commit), an I/O error at
// a commit known to the driver as one, rows changed only by a call that
// waits.
func resultCases() []resultCase {
	var out []resultCase
	bools := []bool{false, true}
	for _, wait := range bools {
		for _, changed := range bools {
			for _, unknown := range bools {
				for _, err := range []string{"", "stmt", "io", "refusal"} {
					for _, waited := range []string{"counted", "ended", "staged", "taken", "taken-staged"} {
						for _, loOK := range bools {
							for _, renum := range []string{"", "lo", "now"} {
								c := resultCase{wait: wait, refused: err == "refusal", changed: changed, unknown: unknown, err: err, waited: waited, loOK: loOK, renum: renum}
								switch {
								case !wait && (err == "" || changed || unknown || waited != "counted" || loOK || renum != ""):
								case wait && unknown != (err == "io"):
								case !c.covered() && renum != "":
								default:
									out = append(out, c)
								}
							}
						}
					}
				}
			}
		}
	}
	return out
}

// covered says a staging covered the call before its wait ended.
func (c resultCase) covered() bool { return c.waited != "ended" && c.waited != "taken" }

var (
	errStmtForTest    = errors.New("a constraint failed")
	errIOForTest      = errors.New("disk I/O error")
	errRefusedForTest = &StoppedError{Path: "x.db", Err: errors.New("taken over")}
	errWaitForTest    = context.DeadlineExceeded
)

// TestSyncCommitResult checks the result of every case the driver can
// give against the rows of resultRows, and what each error satisfies
// (errors.Is): nil and the error of a statement only after a wait that
// went through with no outcome unknown, ErrNotCommitted only for a call
// that committed nothing and waited for nothing and never with ErrOutcomeUnknown,
// Committed only where the driver showed a change committed, TXIDs only
// once a staging covered the call in the numbering it ran in, and the
// error of SQLite never lost.
func TestSyncCommitResult(t *testing.T) {
	g := newGate("x.db")
	cases := resultCases()
	for _, c := range cases {
		var hits []string
		kind := ""
		for _, row := range resultRows {
			if row.match(c) {
				hits = append(hits, row.name)
				kind = row.kind
			}
		}
		if len(hits) != 1 {
			t.Fatalf("%+v matches rows %q", c, hits)
		}
		call := replhook.Call{Wait: c.wait, Refused: c.refused, Changed: c.changed, Unknown: c.unknown,
			Lo: replhook.Mark{TXID: 10, Numbering: 0}, LoOK: c.loOK}
		var sqliteErr error
		switch c.err {
		case "stmt":
			call.Err, sqliteErr = errStmtForTest, errStmtForTest
		case "io":
			call.Err, sqliteErr = errIOForTest, errIOForTest
		case "refusal":
			call.Err = &notCommittedError{errRefusedForTest}
		}
		var werr error
		switch c.waited {
		case "ended", "staged":
			werr = errWaitForTest
		case "taken", "taken-staged":
			werr = &StoppedError{Path: "x.db", Err: &TakenOverError{Fork: ForkPoint{TXID: 11}}}
		}
		hi, hiOK := capture.Mark{TXID: 12}, c.covered()
		now := capture.Mark{TXID: 12}
		switch c.renum {
		case "lo":
			hi.Numbering, now.Numbering = 1, 1
		case "now":
			now.Numbering = 1
		}
		err := g.result(call, werr, hi, hiOK, now, true)
		if !c.wait {
			err = g.done(context.Background(), call)
		}
		name := fmt.Sprintf("%+v", c)
		is := func(target error) bool { return errors.Is(err, target) }
		if is(ErrOutcomeUnknown) && is(ErrNotCommitted) {
			t.Fatalf("%s: %v satisfies both ErrOutcomeUnknown and ErrNotCommitted", name, err)
		}
		if sqliteErr != nil && !is(sqliteErr) {
			t.Fatalf("%s: %v lost the error of SQLite", name, err)
		}
		var ou *OutcomeUnknownError
		switch kind {
		case "nil":
			if err != nil {
				t.Fatalf("%s: %v, want nil", name, err)
			}
		case "stmt":
			if err != errStmtForTest {
				t.Fatalf("%s: %v, want the error of the statement as it is", name, err)
			}
		case "short":
			if got := errorsOf(err, errRefusedForTest); !slices.Equal(got, []string{ErrStopped.Error(), errRefusedForTest.Error()}) {
				t.Fatalf("%s: %v satisfies %q", name, err, got)
			}
		case "not":
			want := []string{ErrNotCommitted.Error()}
			if c.err == "refusal" {
				want = append(want, ErrStopped.Error(), errRefusedForTest.Error())
			}
			if got := errorsOf(err, errRefusedForTest); !slices.Equal(got, want) {
				t.Fatalf("%s: %v satisfies %q", name, err, got)
			}
		case "unknown":
			if !errors.As(err, &ou) {
				t.Fatalf("%s: %v, want an *OutcomeUnknownError", name, err)
			}
			want := []string{ErrOutcomeUnknown.Error()}
			if c.err == "refusal" {
				want = append(want, ErrStopped.Error())
			}
			switch {
			case werr == errWaitForTest:
				want = append(want, werr.Error())
			case werr != nil && c.err != "refusal":
				want = append(want, ErrStopped.Error(), ErrTakenOver.Error())
			case werr != nil:
				want = append(want, ErrTakenOver.Error())
			}
			if (werr != nil && werr != errWaitForTest) != (ou.Fork != nil) {
				t.Fatalf("%s: Fork %v", name, ou.Fork)
			}
			if got := errorsOf(err); !slices.Equal(got, want) {
				t.Fatalf("%s: %v satisfies %q, want %q", name, err, got, want)
			}
			if ou.Committed != c.changed {
				t.Fatalf("%s: Committed %v", name, ou.Committed)
			}
			if ou.Cause != werr {
				t.Fatalf("%s: Cause %v, want %v", name, ou.Cause, werr)
			}
			covered := c.covered() && c.loOK && c.renum == ""
			if covered != (ou.TXID != 0) || covered && (ou.Lo != 10 || ou.Hi != 12 || ou.TXID != 12) || !covered && (ou.Lo != 0 || ou.Hi != 0) {
				t.Fatalf("%s: TXID %d, Lo %d, Hi %d", name, ou.TXID, ou.Lo, ou.Hi)
			}
		}
	}
	t.Logf("%d cases", len(cases))
}
