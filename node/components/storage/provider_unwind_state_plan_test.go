// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// classifyStateFileForUnwind: per-file rule tests. Each case is one
// (FromStep, ToStep, stepBoundary, boundaryAligned) tuple and the
// expected action. Boundary-value coverage at each of the four
// action regions. boundaryAligned=true means lastTxNum+1 lands
// exactly on a step edge (stepBoundary*stepSize); false means the
// unwind target is mid-step within [(stepBoundary-1)*stepSize,
// stepBoundary*stepSize).
func TestClassifyStateFileForUnwind(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		from, to uint64
		boundary uint64
		aligned  bool
		want     stateFileAction
	}{
		// === actionKeep: ToStep <= stepBoundary - 1 (file entirely below boundary)
		{"keep — well below boundary", 0, 256, 278, true, actionKeep},
		{"keep — ToStep one below boundary", 272, 277, 278, true, actionKeep},
		{"keep — equal-step file deep below", 100, 101, 278, true, actionKeep},
		// Alignment irrelevant for below-boundary — file's content is entirely valid.
		{"keep — mid-step alignment doesn't change below-boundary verdict", 272, 277, 278, false, actionKeep},

		// === actionRegenInPlace: ToStep == stepBoundary AND target lands exactly on step edge
		{"in-place — ToStep equals boundary, narrow file, aligned", 277, 278, 278, true, actionRegenInPlace},
		{"in-place — ToStep equals boundary, broad file, aligned", 272, 278, 278, true, actionRegenInPlace},
		{"in-place — boundary at 0 + simple aligned file", 0, 1, 1, true, actionRegenInPlace},

		// === actionRegenTruncate: mid-step boundary reclassifies aligned-ToStep as straddler
		// (the file's [(ToStep-1)*stepSize, ToStep*stepSize) range spans past lastTxNum's mid-step position).
		// This is the load-bearing rule for the mode-C completeness bug: a mid-step mode-B unwind
		// target must NOT overwrite the step-aligned .kv name; emit a v4 mid-step file instead.
		{"truncate — ToStep equals boundary but mid-step target (mode-C completeness)", 302, 303, 303, false, actionRegenTruncate},
		{"truncate — broad boundary-file at mid-step target", 272, 278, 278, false, actionRegenTruncate},

		// === actionRegenTruncate: FromStep < stepBoundary < ToStep (topological straddler)
		{"truncate — broad straddler crosses boundary, aligned", 272, 280, 278, true, actionRegenTruncate},
		{"truncate — narrow straddler, aligned", 277, 280, 278, true, actionRegenTruncate},
		{"truncate — broad straddler crosses boundary, mid-step", 272, 280, 278, false, actionRegenTruncate},
		{"truncate — boundary near range start", 272, 273, 272, true, actionRemove}, // F == boundary → remove, not truncate

		// === actionRemove: FromStep >= stepBoundary (entirely past)
		{"remove — entirely past boundary", 280, 284, 278, true, actionRemove},
		{"remove — starts at boundary step", 278, 279, 278, true, actionRemove},
		{"remove — far past boundary", 500, 600, 278, true, actionRemove},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyStateFileForUnwind(stateFileRange{tc.from, tc.to}, tc.boundary, tc.aligned)
			require.Equal(t, tc.want, got,
				"file [%d, %d) at stepBoundary=%d aligned=%v", tc.from, tc.to, tc.boundary, tc.aligned)
		})
	}
}

// planStateFileActions: scenario-level tests. Each scenario pins the
// expected post-unwind file-set transformation for a realistic
// boundary file shape that the soak has surfaced.

// TestPlan_NoFilesPastBoundary: clean below-the-boundary case. No-op.
func TestPlan_NoFilesPastBoundary(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
	}
	got := planStateFileActions(files, 278, true)
	require.Equal(t, files, got.keep)
	require.Empty(t, got.regen)
	require.Empty(t, got.remove)
}

// TestPlan_AlignedBoundary: the boundary lands exactly on the top
// file's ToStep — content needs as-of-lastTxNum rewrite but the
// filename doesn't change. This is the pre-truncated-rename behaviour
// and must keep working.
func TestPlan_AlignedBoundary(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 278}, // exactly at boundary
	}
	got := planStateFileActions(files, 278, true)
	require.Equal(t, []stateFileRange{{0, 256}, {256, 272}}, got.keep)
	require.Equal(t, []stateFileRange{{272, 278}}, got.regen)
	require.Equal(t, []bool{true}, got.inPlace, "aligned boundary file must regen in place")
	require.Empty(t, got.remove)
}

// TestPlan_SingleStraddler: the truncated-rename case. Broad file
// straddles the boundary. Truncate to [FromStep, stepBoundary).
func TestPlan_SingleStraddler(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 280}, // straddles 278
	}
	got := planStateFileActions(files, 278, true)
	require.Equal(t, []stateFileRange{{0, 256}, {256, 272}}, got.keep)
	require.Equal(t, []stateFileRange{{272, 280}}, got.regen)
	require.Equal(t, []bool{false}, got.inPlace, "straddler must regen with truncation")
	require.Empty(t, got.remove)
}

// TestPlan_FilesEntirelyPastBoundary: this is the iter-3 mode_b bug
// we caught live. The straddling broad gets regen'd, AND files
// entirely past the boundary must be REMOVED — they contain post-
// unwind-target state that's now stale. Pre-fix, only the
// boundary-file was touched and these entirely-past files persisted
// on disk serving stale reads.
func TestPlan_FilesEntirelyPastBoundary(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 278}, // aligned — regen in place
		{278, 282}, // entirely past — REMOVE
		{282, 284}, // entirely past — REMOVE
	}
	got := planStateFileActions(files, 278, true)
	require.Equal(t, []stateFileRange{{0, 256}, {256, 272}}, got.keep)
	require.Equal(t, []stateFileRange{{272, 278}}, got.regen)
	require.Equal(t, []bool{true}, got.inPlace)
	require.Equal(t,
		[]stateFileRange{{278, 282}, {282, 284}}, got.remove,
		"all files entirely past boundary must be staged for removal")
}

// TestPlan_StraddlerPlusEntirelyPast: a mix — broad straddler that
// needs truncation, plus several files entirely past.
func TestPlan_StraddlerPlusEntirelyPast(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 280}, // straddles
		{280, 282}, // entirely past
		{282, 284}, // entirely past
	}
	got := planStateFileActions(files, 278, true)
	require.Equal(t, []stateFileRange{{0, 256}, {256, 272}}, got.keep)
	require.Equal(t, []stateFileRange{{272, 280}}, got.regen)
	require.Equal(t, []bool{false}, got.inPlace)
	require.Equal(t, []stateFileRange{{280, 282}, {282, 284}}, got.remove)
}

// TestPlan_Iter3ModeBLayout reproduces the EXACT on-disk file layout
// from the 2026-06-30 iter-3 mode_b wedge. This is the load-bearing
// scenario the fix exists for. Layout was:
//
//	accounts.0-256, 256-272, 272-276, 272-280, 276-278, 278-279,
//	  280-282, 280-284
//
// With stepBoundary=278, the planner must:
//   - keep:    0-256, 256-272, 272-276
//   - regen aligned (in place): 276-278
//   - regen truncate: 272-280 → 272-278
//   - remove:  278-279, 280-282, 280-284
//
// Pre-fix the planner only regen'd ONE file per domain, leaving the
// entirely-past files on disk serving stale state. Reads at the first
// post-unwind block hit those and produced wrong gas (~4,800 over
// canonical for block 3,091,971 — typical EIP-3529 SSTORE refund
// miscalculation from a single wrong-original-value slot read).
func TestPlan_Iter3ModeBLayout(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 276},
		{272, 280},
		{276, 278},
		{278, 279},
		{280, 282},
		{280, 284},
	}
	got := planStateFileActions(files, 278, true)

	require.Equal(t,
		[]stateFileRange{{0, 256}, {256, 272}, {272, 276}}, got.keep,
		"files entirely below boundary kept unchanged")

	require.Equal(t,
		[]stateFileRange{{272, 280}, {276, 278}}, got.regen,
		"broad straddler AND aligned-at-boundary file both regen — straddler truncates, aligned rewrites in place")
	require.Equal(t,
		[]bool{false, true}, got.inPlace,
		"272-280 truncates (false), 276-278 in-place (true)")

	require.Equal(t,
		[]stateFileRange{{278, 279}, {280, 282}, {280, 284}}, got.remove,
		"files entirely past boundary (incl. boundary-start) must be removed")
}

// TestPlan_MidStepBoundary_AlignedNameStraddles reproduces the leg P
// v6 iter 4 mode_b layout that landed corrupt per-step regen files on
// disk. Target lastTxNum was mid-step 302 (rounds up to stepBoundary
// 303), so the file [302, 303) was structurally aligned to boundary
// (ToStep==303) but its content genuinely spanned past the true
// endTxN. Under the pre-fix classifier this got actionRegenInPlace —
// the regen writer overwrote v2.0-<domain>.302-303.kv with content
// that only reflected state as-of the mid-step target, while the
// filename still advertised full-step coverage. That violated the
// mode-C completeness invariant.
//
// After the fix: the aligned-name file at stepBoundary is reclassified
// as a straddler (actionRegenTruncate) when the target is mid-step.
// The regen wires that through boundaryRegenFinalPath → v4 mid-step
// name so the advertised endTxN matches the content.
func TestPlan_MidStepBoundary_AlignedNameStraddles(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 288},
		{288, 296},
		{296, 300},
		{300, 302},
		{302, 303}, // aligned-name but content straddles the mid-step target
	}
	got := planStateFileActions(files, 303, false /* mid-step */)
	require.Equal(t,
		[]stateFileRange{{0, 256}, {256, 288}, {288, 296}, {296, 300}, {300, 302}},
		got.keep, "below-boundary files unaffected")
	require.Equal(t, []stateFileRange{{302, 303}}, got.regen)
	require.Equal(t, []bool{false}, got.inPlace,
		"mid-step target: aligned-name boundary file must regen with truncation (v4 mid-step emit)")
	require.Empty(t, got.remove)
}

// TestPlan_BoundaryAtZero: edge case — stepBoundary=0 means unwind to
// before-any-step. Every file is entirely past.
func TestPlan_BoundaryAtZero(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
	}
	got := planStateFileActions(files, 0, true)
	require.Empty(t, got.keep)
	require.Empty(t, got.regen)
	require.Equal(t, files, got.remove)
}

// TestPlan_BoundaryAboveAllFiles: stepBoundary past every file's
// ToStep. Nothing to do.
func TestPlan_BoundaryAboveAllFiles(t *testing.T) {
	t.Parallel()
	files := []stateFileRange{
		{0, 256},
		{256, 272},
		{272, 278},
	}
	got := planStateFileActions(files, 9999, true)
	require.Equal(t, files, got.keep)
	require.Empty(t, got.regen)
	require.Empty(t, got.remove)
}

// TestPlan_EmptyInput: defensive — no files at all (early-chain
// domain that hasn't retired yet). No-op.
func TestPlan_EmptyInput(t *testing.T) {
	t.Parallel()
	got := planStateFileActions(nil, 278, true)
	require.Empty(t, got.keep)
	require.Empty(t, got.regen)
	require.Empty(t, got.remove)
}

// TestClassifyV4StateFileForUnwind pins the exact-range verdict for v4 state
// files. They are cut mid-step, so the step classifier cannot place them: it
// sees no step range and keeps every one, leaving content past the target
// visible after the unwind.
func TestClassifyV4StateFileForUnwind(t *testing.T) {
	t.Parallel()
	const lastTxNum = 124_947_128
	cases := []struct {
		name     string
		from, to uint64
		want     stateFileAction
	}{
		{"ends before target", 124_609_375, 124_900_000, actionKeep},
		{"ends exactly after target", 124_609_375, lastTxNum + 1, actionKeep},
		{"straddles target", 124_609_375, 125_000_000, actionRegenTruncate},
		{"starts at target", lastTxNum, 125_000_000, actionRegenTruncate},
		{"starts just past target", lastTxNum + 1, 125_000_000, actionRemove},
		{"entirely past target", 126_562_500, 126_579_863, actionRemove},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, classifyV4StateFileForUnwind(tc.from, tc.to, lastTxNum))
		})
	}
}

// TestPlanStateFileUnwind_V4Files pins how the unwind regen treats v4 .kv
// files: judged by exact txNum range, truncated from their own first txNum,
// never split-emitted. Planned by step, every v4 file is kept, and a v4
// straddler would be rewritten as if it started at txNum 0.
func TestPlanStateFileUnwind_V4Files(t *testing.T) {
	t.Parallel()
	const (
		stepSize     = 390_625
		lastTxNum    = 124_947_128 // mid-step 319
		alignedTxNum = 319*stepSize - 1
	)
	entry := func(name string) *snapshot.FileEntry {
		e := &snapshot.FileEntry{Name: name, Local: true}
		snapshot.PopulateFromName(e)
		return e
	}
	cases := []struct {
		name string
		file string
		want stateFileUnwindPlan
	}{
		{
			"v4 straddler truncates from its own start", "domain/v4.0-accounts.124609375-125000000.kv",
			stateFileUnwindPlan{
				action: actionRegenTruncate, fromTxNum: 124_609_375,
				pastTxNum: 125_000_000, boundaryTxNum: lastTxNum + 1,
			},
		},
		{
			"v4 past target is removed", "domain/v4.0-accounts.126562500-126579863.kv",
			stateFileUnwindPlan{
				action: actionRemove, fromTxNum: 126_562_500,
				pastTxNum: 126_579_863, boundaryTxNum: lastTxNum + 1,
			},
		},
		{
			"v4 before target is kept", "domain/v4.0-accounts.124218750-124609375.kv",
			stateFileUnwindPlan{
				action: actionKeep, fromTxNum: 124_218_750,
				pastTxNum: 124_609_375, boundaryTxNum: lastTxNum + 1,
			},
		},
		{
			"wide step straddler still split-emits", "domain/v2.2-accounts.256-320.kv",
			stateFileUnwindPlan{
				action: actionRegenTruncate, fromTxNum: 256 * stepSize, splitEmit: true,
				stepBoundary: lastTxNum/stepSize + 1,
				pastTxNum:    320 * stepSize, boundaryTxNum: lastTxNum + 1,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, planStateFileUnwind(entry(tc.file), stepSize, lastTxNum, alignedTxNum, true))
		})
	}
}

// The planner asks the registry which producer can refill a range, rather than
// switching on the domain. The switch's premise — that forward execution
// restores every value — holds only above the boundary, and every regen action
// applies to content below it.
func TestTheRegenDecisionComesFromTheRegistry(t *testing.T) {
	t.Parallel()
	ownHistory := func(typ string) snapshot.Conditions {
		return snapshot.Conditions{
			Resident: func(r snapshot.Read) snapshot.StorageHalf {
				if r.Type == typ && r.History {
					return snapshot.Archived
				}
				return snapshot.NotHeld
			},
			Obtainable: func(snapshot.Read) bool { return false },
		}
	}
	// The blocks and the state history a replay reads, but not the type's own
	// history: the two are different reads even where they name one namespace.
	sourceHistoryHeld := snapshot.Conditions{
		Resident: func(r snapshot.Read) snapshot.StorageHalf {
			if r.Type != "" {
				return snapshot.NotHeld
			}
			if r.Namespace == snapshot.NamespaceBlocks ||
				(r.Namespace == snapshot.NamespaceDomains && r.History) {
				return snapshot.Archived
			}
			return snapshot.NotHeld
		},
		Obtainable: func(snapshot.Read) bool { return false },
	}
	nothing := snapshot.Conditions{
		Resident:   func(snapshot.Read) snapshot.StorageHalf { return snapshot.NotHeld },
		Obtainable: func(snapshot.Read) bool { return false },
	}

	// Its own history covers the range, so the regen the classifier chose
	// stands: it runs against what the node already has open.
	got, err := resolveUnwindAction(actionRegenTruncate, "accounts", ownHistory("accounts"))
	require.NoError(t, err)
	require.Equal(t, actionRegenTruncate, got.action, "the regen the classifier chose stands")
	require.Empty(t, got.refill)
	require.Empty(t, got.disable)

	// Per-key AsOf is a property of having history, not of being core: an
	// optional domain with its own history regenerates in place like any other.
	got, err = resolveUnwindAction(actionRegenTruncate, "rcache", ownHistory("rcache"))
	require.NoError(t, err)
	require.Equal(t, actionRegenTruncate, got.action)
	require.Empty(t, got.refill)
	require.Empty(t, got.disable)

	// No own history, but a producer reading the state history can run and that
	// history is held. A satisfied read costs no step, so this is still one run
	// against what the node has open and the regen stands: only a requirement on
	// the producer's own position would make it a refill.
	got, err = resolveUnwindAction(actionRegenTruncate, "rcache", sourceHistoryHeld)
	require.NoError(t, err)
	require.Equal(t, actionRegenTruncate, got.action)
	require.Empty(t, got.refill)
	require.Empty(t, got.disable)

	// Held is what settles it, not declared: the same producer whose reads have
	// to be fetched first is a range brought about before the type can be, which
	// is the cut and refill.
	sourceHistoryObtainable := sourceHistoryHeld
	sourceHistoryObtainable.Resident = func(snapshot.Read) snapshot.StorageHalf { return snapshot.NotHeld }
	sourceHistoryObtainable.Obtainable = func(r snapshot.Read) bool { return r.Type == "" }
	got, err = resolveUnwindAction(actionRegenTruncate, "rcache", sourceHistoryObtainable)
	require.NoError(t, err)
	require.Equal(t, actionRemove, got.action)
	require.NotEmpty(t, got.refill, "the cut leaves a range to produce")
	require.Empty(t, got.disable, "a range that can be produced is not a reason to turn anything off")

	// A core type whose own history a peer offers but the node does not hold.
	// The plan resolves, with the fetch ahead of the run, so the file is cut
	// and the range left to a refill - and only optional types have a producer
	// that runs on one, so a core range goes with nothing to bring it back. A
	// refusal leaves the file where it is.
	ownHistoryObtainable := snapshot.Conditions{
		Resident:   func(snapshot.Read) snapshot.StorageHalf { return snapshot.NotHeld },
		Obtainable: func(r snapshot.Read) bool { return r.Type == "accounts" && r.History },
	}
	_, err = resolveUnwindAction(actionRegenTruncate, "accounts", ownHistoryObtainable)
	require.ErrorIs(t, err, errNoProducerForRange,
		"a plan that does not restore the range is no recourse for a core type")

	// Neither: an optional type is cut back with nothing to refill it, which is
	// what wipe-and-disable is for.
	got, err = resolveUnwindAction(actionRegenTruncate, "rcache", nothing)
	require.NoError(t, err)
	require.Equal(t, actionRemove, got.action)
	require.Empty(t, got.refill)

	// Neither, and core: execution cannot proceed, so it fails rather than
	// narrowing.
	_, err = resolveUnwindAction(actionRegenTruncate, "accounts", nothing)
	require.Error(t, err)

	// Keep and remove ask nothing of the registry: no map runs for them.
	for _, a := range []stateFileAction{actionKeep, actionRemove} {
		got, err := resolveUnwindAction(a, "accounts", nothing)
		require.NoError(t, err)
		require.Equal(t, a, got.action)
		require.Empty(t, got.refill)
		require.Empty(t, got.disable)
	}
}

// Several types cut back over the same unwind are refilled by one run: the
// producer that can reach the range emits all of them in one pass, so asking
// per type pays for the same result several times.
func TestRefillsOfOneUnwindBecomeOneRequest(t *testing.T) {
	t.Parallel()
	req, ok := coalesceRefills([]rangeRefill{
		{typ: "receipt", fromTxNum: 150, toTxNum: 400},
		{typ: "rcache", fromTxNum: 100, toTxNum: 400},
		{typ: "receipt", fromTxNum: 300, toTxNum: 400},
	})
	require.True(t, ok)
	require.ElementsMatch(t, []string{"receipt", "rcache"}, req.Types)
	require.Equal(t, uint64(100), req.FromTxNum, "the lowest cut is where the run starts")
	require.Equal(t, uint64(400), req.ToTxNum)

	_, ok = coalesceRefills(nil)
	require.False(t, ok, "nothing cut back, nothing to produce")
}

// A refill that cannot run has to release the names the cut took, or the
// inventory keeps reading them as owned by a producer that will never deliver
// them and nothing fetches a peer's copy either. So the ask carries them.
func TestTheRefillAskCarriesTheNamesTheCutTook(t *testing.T) {
	t.Parallel()
	req, ok := coalesceRefills([]rangeRefill{
		{typ: "rcache", name: "v3.1-rcache.384-400.kv", fromTxNum: 100, toTxNum: 400},
		{typ: "receipt", name: "v3.0-receipt.384-400.kv", fromTxNum: 150, toTxNum: 400},
		{typ: "rcache", name: "v3.1-rcache.384-400.kv", fromTxNum: 100, toTxNum: 400},
	})
	require.True(t, ok)
	require.ElementsMatch(t,
		[]string{"v3.1-rcache.384-400.kv", "v3.0-receipt.384-400.kv"}, req.Names,
		"each name once, whatever repeats across the per-file decisions")
}

// Cutting a file back and cutting it back for good leave the same shape on
// disk, so the decision has to say which it was. Only the second turns a
// namespace off, and a caller that cannot tell them apart would either wipe
// what a refill was about to restore or keep offering what nothing will.
func TestAnOptionalTypeWithNoProducerTurnsItsNamespaceOff(t *testing.T) {
	t.Parallel()
	nothing := snapshot.Conditions{
		Resident:   func(snapshot.Read) snapshot.StorageHalf { return snapshot.NotHeld },
		Obtainable: func(snapshot.Read) bool { return false },
	}

	got, err := resolveUnwindAction(actionRegenTruncate, "rcache", nothing)
	require.NoError(t, err)
	require.Equal(t, actionRemove, got.action)
	require.Empty(t, got.refill)
	require.Equal(t, snapshot.QualifyType("rcache").Namespace, got.disable,
		"nothing can bring the range back, so the namespace it belongs to goes off")
}

// An unwind decides per file and acts per namespace. Several files of one
// namespace are one decision to turn it off, and a namespace with any range
// that can be produced is not turned off at all: a refill restores what the
// disable would have thrown away.
func TestFilesOfOneNamespaceMakeOneDisable(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{"logs", "rcache"},
		namespacesToDisable([]string{"rcache", "logs", "rcache"}),
		"one namespace named by several files goes off once")
	require.Empty(t, namespacesToDisable(nil))
}

// Commitment is rebuilt by walking the state history it declares, against the
// file set the node already has open, so the regen the classifier chose stands.
// It does not read its own history, so a rule keyed on that cuts the file back
// and refills it instead — a whole range produced again where one file was due
// to be rewritten.
func TestCommitmentRegeneratesInPlaceFromTheHistoryItReads(t *testing.T) {
	t.Parallel()
	stateHistoryHeld := snapshot.Conditions{
		Resident: func(r snapshot.Read) snapshot.StorageHalf {
			if r.Namespace == snapshot.NamespaceDomains && r.History && r.Type == "" {
				return snapshot.Archived
			}
			return snapshot.NotHeld
		},
		Obtainable: func(snapshot.Read) bool { return false },
	}

	got, err := resolveUnwindAction(actionRegenTruncate, kv.CommitmentDomain.String(), stateHistoryHeld)
	require.NoError(t, err)
	require.Equal(t, actionRegenTruncate, got.action, "the regen the classifier chose stands")
	require.Empty(t, got.refill)
	require.Empty(t, got.disable)
}
