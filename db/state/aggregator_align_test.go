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

package state

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
)

// generateStandaloneIIFile writes files with a hardcoded step size of 10.
const alignStepSize = 10

func generateStateFiles(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	generateAccountsFile(t, dirs, ranges)
	generateStorageFile(t, dirs, ranges)
	generateCodeFile(t, dirs, ranges)
}

func generateStandaloneIIFiles(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	for _, name := range []kv.InvertedIdx{kv.LogAddrIdx, kv.LogTopicIdx, kv.TracesFromIdx, kv.TracesToIdx} {
		generateStandaloneIIFile(t, name, dirs, ranges)
	}
}

func requireVisibleEnd(t *testing.T, agg *Aggregator, end uint64) {
	t.Helper()
	requireVisibleEndOrEmpty(t, agg, end, false)
}

// requireVisibleEndOrEmpty is requireVisibleEnd that also accepts an empty list when emptyAllowed is set.
func requireVisibleEndOrEmpty(t *testing.T, agg *Aggregator, end uint64, emptyAllowed bool) {
	t.Helper()
	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		if !emptyAllowed || len(at.d[d].files) > 0 {
			require.EqualValues(t, end, at.d[d].files.EndTxNum(), "domain %s", d)
		}
	}
	for _, ii := range at.standaloneIIs() {
		if !emptyAllowed || len(ii.files) > 0 {
			require.EqualValues(t, end, ii.files.EndTxNum(), "index %s", ii.name)
		}
	}
}

// state visible past commitment's files = state no commitment covers
func TestVisibleFilesAligned_LaggingCommitmentClampsEveryone(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// a gap in one domain's files lowers every list's visible end
func TestVisibleFilesAligned_GapInOneListLowersEveryList(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.1-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// a gap in the middle of one domain's files lowers every list's visible end to the gap
func TestVisibleFilesAligned_MiddleGapInOneListLowersEveryList(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.1-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// a values list whose first file is unreadable lowers every list to that file's start
func TestVisibleFilesAligned_LeadingGapInOneListLowersEveryList(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.0-1.bt")))
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, 0)
}

// a file is covered only by smaller files that can become visible; without their commitment they can not
func TestBuildMissedAccessorsKeepsAFileCoveredByHiddenFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateAccountsFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 2}})
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.0-2.bt")))
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1, kv.SkipCoveredAccessors))
	built, err := filepath.Glob(filepath.Join(agg.Dirs().SnapDomain, "*-accounts.0-2.bt"))
	require.NoError(t, err)
	require.Len(t, built, 1)
}

// Every list kind with one file missing, on a datadir whose DB was pruned to the end of its files.
// Values files are never retired, so any missing values file cuts every list and startup refuses.
// History and index files are retired from the start, so a missing first (or first merged) file
// reads as retired; a missing middle or last file is a hole that cuts every list.
func TestVisibleFilesWithAMissingFile(t *testing.T) {
	type kind struct {
		name    string
		dir     func(datadir.Dirs) string
		pattern string // the file and its accessors in dir
		retired bool   // removed from the start by Retire
	}
	var kinds []kind
	for _, d := range []string{"accounts", "storage", "code", "commitment"} {
		kinds = append(kinds, kind{d + ".kv", func(d datadir.Dirs) string { return d.SnapDomain }, d, false})
	}
	for _, d := range []string{"accounts", "storage", "code"} {
		kinds = append(kinds,
			kind{d + ".v", func(d datadir.Dirs) string { return d.SnapHistory }, d, true},
			kind{d + ".ef", func(d datadir.Dirs) string { return d.SnapIdx }, d, true})
	}
	for _, ii := range []string{"logaddrs", "logtopics", "tracesfrom", "tracesto"} {
		kinds = append(kinds, kind{ii + ".ef", func(d datadir.Dirs) string { return d.SnapIdx }, ii, true})
	}
	const filesEnd = 4 * alignStepSize
	for _, k := range kinds {
		for _, pos := range []struct {
			name    string
			ranges  []testFileRange
			missing testFileRange
		}{
			{"first", []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}, testFileRange{0, 1}},
			{"middle", []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}, testFileRange{2, 3}},
			{"last", []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}, testFileRange{3, 4}},
			{"merged", []testFileRange{{0, 2}, {2, 3}, {3, 4}}, testFileRange{0, 2}},
			{"all", []testFileRange{{0, 4}}, testFileRange{0, 4}},
		} {
			t.Run(k.name+"/"+pos.name, func(t *testing.T) {
				t.Cleanup(statecfg.SetCommitmentV3(false))
				db, agg := testDbAndAggregatorv3(t, alignStepSize)
				generateStateFiles(t, agg.Dirs(), pos.ranges)
				generateStandaloneIIFiles(t, agg.Dirs(), pos.ranges)
				generateCommitmentFile(t, agg.Dirs(), pos.ranges)
				removeFiles(t, agg.Dirs(), k.dir(agg.Dirs()), k.pattern, pos.missing)
				require.NoError(t, agg.OpenFolder(db))

				wantEnd, wantRefuse := uint64(pos.missing.fromStep*alignStepSize), true
				switch {
				case pos.name == "all" && strings.HasSuffix(k.name, ".v"):
					// the index left without its history can not be read: a hole at 0
				case k.retired && pos.name == "all":
					// a list with no file left cuts no other list, but the DB pruned past it refuses
					wantEnd = filesEnd
				case k.retired && pos.missing.fromStep == 0:
					wantEnd, wantRefuse = filesEnd, false
				}
				requireVisibleEndOrEmpty(t, agg, wantEnd, pos.name == "all" && wantEnd == filesEnd)
				err := pruneEverythingTo(t, db, agg, filesEnd, nil, nil)
				if wantRefuse {
					require.ErrorContains(t, err, "gap between snapshot files and DB")
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

// setReadFrontier applies cutoffs in their own committed transaction, as the execution
// stage does.
func setReadFrontier(t *testing.T, db kv.RwDB, agg *Aggregator, cutoffs kv.RetireCutoffs) {
	t.Helper()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, agg.SetReadFrontier(tx, cutoffs))
	require.NoError(t, tx.Commit())
}

// A node that keeps only a window reads from the frontier its policy puts it at. Files
// retirement removed below that frontier are gone on purpose, so a gap among them is not a
// hole in what the node reads, and must not stop the view below the files.
func TestVisibleFilesAligned_AGapBelowTheReadFrontierIsNotAHole(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "code", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	const filesEnd = 4 * alignStepSize
	requireVisibleEnd(t, agg, 2*alignStepSize)

	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 3 * alignStepSize})
	requireVisibleEnd(t, agg, filesEnd)
	require.NoError(t, pruneEverythingTo(t, db, agg, filesEnd, nil, nil))
}

// The standalone indexes answer to the same frontier: a gap among the remnants of one is
// not a reason to stop the view either.
func TestVisibleFilesAligned_AGapBelowTheReadFrontierInAStandaloneIndexIsNotAHole(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapIdx, "logaddrs", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	const filesEnd = 4 * alignStepSize
	requireVisibleEnd(t, agg, 2*alignStepSize)

	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 3 * alignStepSize})
	requireVisibleEnd(t, agg, filesEnd)
	require.NoError(t, pruneEverythingTo(t, db, agg, filesEnd, nil, nil))
}

// A frontier at or above every file leaves a list with nothing to show. That is the
// retention policy reading from where its files end, not a list the view cannot read:
// unreadable has to mean the cap admits a file above the frontier that is not there.
func TestVisibleFilesAligned_AFrontierAtTheFilesEndIsNotUnreadable(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))

	const filesEnd = 4 * alignStepSize
	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: filesEnd})
	requireVisibleEnd(t, agg, filesEnd)
	require.NoError(t, pruneEverythingTo(t, db, agg, filesEnd, nil, nil))
}

// The refusal is not a licence to stop looking. A gap that spans the frontier is a gap in
// the range the node answers from, so the view stops at the frontier rather than reading
// through to the files above it.
func TestVisibleFilesAligned_AGapSpanningTheReadFrontierStopsTheView(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "code", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 2 * alignStepSize})
	requireVisibleEnd(t, agg, 2*alignStepSize)
	require.ErrorContains(t, pruneEverythingTo(t, db, agg, 4*alignStepSize, nil, nil), "gap between snapshot files and DB")
}

// Retirement is irreversible, so a rewind moves what the node executes and not what it can
// read from. A frontier that followed the tip down would re-admit members retirement has
// removed and hole a listing retirement had made correct.
func TestVisibleFilesAligned_ARewindDoesNotLowerTheReadFrontier(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "code", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	const filesEnd = 4 * alignStepSize
	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 3 * alignStepSize})
	requireVisibleEnd(t, agg, filesEnd)

	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 1 * alignStepSize})
	requireVisibleEnd(t, agg, filesEnd)
}

// The frontier has to outlive the process that set it, or a restart after a rewind reads
// the whole range again and finds retirement's work as a hole.
func TestVisibleFilesAligned_TheReadFrontierSurvivesAReopen(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "code", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	const filesEnd = 4 * alignStepSize
	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 3 * alignStepSize})
	requireVisibleEnd(t, agg, filesEnd)

	reopened := NewTest(agg.Dirs()).StepSize(alignStepSize).Logger(log.New()).MustOpen(t.Context())
	t.Cleanup(reopened.Close)
	require.NoError(t, reopened.OpenFolder(db))
	requireVisibleEnd(t, reopened, filesEnd)
}

// A policy that retires nothing has no frontier, so switching to one clears the mark rather
// than holding the node at a boundary it no longer keeps. The missing range then reads as a
// hole again, which is what it is for a node that keeps everything.
func TestVisibleFilesAligned_APolicyThatRetiresNothingClearsTheFrontier(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "code", testFileRange{2, 3})
	require.NoError(t, agg.OpenFolder(db))

	setReadFrontier(t, db, agg, kv.RetireCutoffs{Default: 3 * alignStepSize})
	requireVisibleEnd(t, agg, 4*alignStepSize)

	setReadFrontier(t, db, agg, kv.RetireCutoffs{})
	requireVisibleEnd(t, agg, 2*alignStepSize)
}

// Startup must accept the datadirs that normal operation and recovery leave behind.
func TestVisibleFilesAfterRecoveryFlows(t *testing.T) {
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	const filesEnd = 4 * alignStepSize
	stateFiles := func(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
		generateStateFiles(t, dirs, ranges)
		generateStandaloneIIFiles(t, dirs, ranges)
		generateCommitmentFile(t, dirs, ranges)
	}
	for _, tc := range []struct {
		name      string
		prepare   func(t *testing.T, dirs datadir.Dirs)
		prunedTo  uint64 // 0: the DB is empty, as after removing chaindata
		extra     []kv.Domain
		cleared   []kv.InvertedIdx // removed with their prune bookmarks
		wantEnd   uint64
		rebuildTo uint64 // visible end after BuildMissedAccessors, 0: not checked
	}{
		{name: "chaindata removed", prepare: func(t *testing.T, dirs datadir.Dirs) { stateFiles(t, dirs, all) }, wantEnd: filesEnd},
		{name: "killed mid-merge", prepare: func(t *testing.T, dirs datadir.Dirs) {
			stateFiles(t, dirs, []testFileRange{{0, 1}, {1, 2}, {0, 2}, {2, 3}, {3, 4}})
			for _, d := range []string{dirs.SnapDomain, dirs.SnapHistory, dirs.SnapIdx} {
				require.NoError(t, os.WriteFile(filepath.Join(d, "v1.0-accounts.0-4.kv.tmp"), []byte("partial"), 0o644))
			}
		}, prunedTo: filesEnd, wantEnd: filesEnd},
		{name: "killed mid-build", prepare: func(t *testing.T, dirs datadir.Dirs) {
			stateFiles(t, dirs, all)
			accessor, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-accounts.3-4.bt"))
			require.NoError(t, err)
			require.Len(t, accessor, 1)
			require.NoError(t, dir.RemoveFile(accessor[0]))
		}, prunedTo: 3 * alignStepSize, wantEnd: 3 * alignStepSize, rebuildTo: filesEnd},
		{name: "optional domain enabled on a synced node", prepare: func(t *testing.T, dirs datadir.Dirs) {
			stateFiles(t, dirs, all)
			generateDomainFiles(t, "receipt", dirs, []testFileRange{{2, 3}, {3, 4}})
		}, prunedTo: filesEnd, extra: []kv.Domain{kv.ReceiptDomain}, wantEnd: filesEnd},
		{name: "custom trace reset", prepare: func(t *testing.T, dirs datadir.Dirs) {
			stateFiles(t, dirs, all)
			for _, r := range all {
				removeFiles(t, dirs, dirs.SnapIdx, "logaddrs", r)
			}
		}, prunedTo: filesEnd, cleared: []kv.InvertedIdx{kv.LogAddrIdx}, wantEnd: filesEnd},
		{name: "rm-state of the first accounts step, then stage_exec --reset", prepare: func(t *testing.T, dirs datadir.Dirs) {
			stateFiles(t, dirs, all)
			removeFiles(t, dirs, dirs.SnapDomain, "accounts", testFileRange{0, 1})
		}, wantEnd: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(false))
			db, agg := testDbAndAggregatorv3(t, alignStepSize)
			tc.prepare(t, agg.Dirs())
			require.NoError(t, agg.OpenFolder(db))

			requireVisibleEndOrEmpty(t, agg, tc.wantEnd, len(tc.cleared) > 0)
			at := agg.BeginFilesRo()
			for _, id := range tc.extra {
				require.EqualValues(t, 2*alignStepSize, at.d[id].files.StartTxNum(), "domain %s", id)
				require.EqualValues(t, filesEnd, at.d[id].files.EndTxNum(), "domain %s", id)
			}
			at.Close()
			if tc.prunedTo > 0 { // OpenFolder already ran the startup check on the empty DB
				require.NoError(t, pruneEverythingTo(t, db, agg, tc.prunedTo, tc.extra, tc.cleared))
			}
			if tc.rebuildTo > 0 {
				require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1))
				requireVisibleEnd(t, agg, tc.rebuildTo)
			}
		})
	}
}

// A smaller history or index file covers a merged one only if it can become visible: a history file needs the index
// file of its range and an index file needs its history file. Otherwise the merged file's accessor is rebuilt.
func TestBuildMissedAccessorsKeepsAHistoryOrIndexFileCoveredByHiddenFiles(t *testing.T) {
	for _, tc := range []struct {
		name    string
		gone    func(datadir.Dirs) string // the dir whose smaller files are removed
		version string                    // of the merged file's accessor that the test removes
		ext     string
	}{
		{"index file covered by files without history", func(d datadir.Dirs) string { return d.SnapHistory }, "v1.0", "efi"},
		{"history file covered by files without index", func(d datadir.Dirs) string { return d.SnapIdx }, "v2.0", "vi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(false))
			db, agg := testDbAndAggregatorv3(t, alignStepSize)
			dirs := agg.Dirs()
			generateAccountsFile(t, dirs, []testFileRange{{0, 1}, {1, 2}, {0, 2}})
			generateCommitmentFile(t, dirs, []testFileRange{{0, 1}, {1, 2}, {0, 2}})
			removeFiles(t, dirs, tc.gone(dirs), "accounts", testFileRange{0, 1})
			removeFiles(t, dirs, tc.gone(dirs), "accounts", testFileRange{1, 2})
			require.NoError(t, dir.RemoveFile(filepath.Join(dirs.SnapAccessors, tc.version+"-accounts.0-2."+tc.ext)))
			require.NoError(t, agg.OpenFolder(db))

			require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1, kv.SkipCoveredAccessors))
			built, err := filepath.Glob(filepath.Join(dirs.SnapAccessors, "*-accounts.0-2."+tc.ext)) // a rebuild may use a newer version
			require.NoError(t, err)
			require.Len(t, built, 1)
		})
	}
}

// The coverage filter reads dependency state, which is guarded by dirtyFilesLock.
func TestCoverageFilterRunsUnderTheDirtyFilesLock(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	generateAccountsFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 2}})
	accessors, err := filepath.Glob(filepath.Join(agg.Dirs().SnapDomain, "*-accounts.0-2.bt"))
	require.NoError(t, err)
	require.Len(t, accessors, 1)
	require.NoError(t, dir.RemoveFile(accessors[0]))
	require.NoError(t, agg.OpenFolder(db))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			agg.DisableAllDependencies()
			agg.EnableAllDependencies()
		}
	}()
	for range 100 {
		agg.hasAccessorsToBuild()
	}
	<-done
}

// removeFiles removes the data file of base for r and every accessor of it.
func removeFiles(t *testing.T, dirs datadir.Dirs, dataDir, base string, r testFileRange) {
	t.Helper()
	name := fmt.Sprintf("*-%s.%d-%d.*", base, r.fromStep, r.toStep)
	data, err := filepath.Glob(filepath.Join(dataDir, name))
	require.NoError(t, err)
	require.NotEmpty(t, data)
	var accessors []string
	switch {
	case dataDir == dirs.SnapHistory:
		accessors, err = filepath.Glob(filepath.Join(dirs.SnapAccessors, fmt.Sprintf("*-%s.%d-%d.vi", base, r.fromStep, r.toStep)))
	case dataDir == dirs.SnapIdx:
		accessors, err = filepath.Glob(filepath.Join(dirs.SnapAccessors, fmt.Sprintf("*-%s.%d-%d.efi", base, r.fromStep, r.toStep)))
	}
	require.NoError(t, err)
	for _, f := range append(data, accessors...) {
		require.NoError(t, dir.RemoveFile(f))
	}
}

// pruneEverythingTo marks every values, history and index table as pruned to txNum and runs the startup check.
func pruneEverythingTo(t *testing.T, db kv.RwDB, agg *Aggregator, txNum uint64, extra []kv.Domain, cleared []kv.InvertedIdx) error {
	t.Helper()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	stat := &prune.Stat{TxTo: txNum}
	for _, id := range kv.StateDomains {
		d := agg.d[id]
		require.NoError(t, SavePruneValProgress(tx, d.ValuesTable, stat))
		if id != kv.CommitmentDomain { // the fixture has no commitment history
			require.NoError(t, SavePruneValProgress(tx, d.History.ValuesTable, stat))
		}
	}
	for _, ii := range agg.standaloneIIs() {
		if ii != nil && !slices.Contains(cleared, ii.Name) {
			require.NoError(t, SavePruneValProgress(tx, ii.ValuesTable, stat))
		}
	}
	for _, id := range extra {
		require.NoError(t, SavePruneValProgress(tx, agg.d[id].ValuesTable, stat))
	}
	at := agg.BeginFilesRo()
	defer at.Close()
	return at.CheckFilesDBGap(tx)
}

// domains visible past the log/trace indexes answer eth_getLogs from blocks no index saw
func TestVisibleFilesAligned_LaggingStandaloneIdxClampsEveryone(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	for _, name := range []kv.InvertedIdx{kv.LogTopicIdx, kv.TracesFromIdx, kv.TracesToIdx} {
		generateStandaloneIIFile(t, name, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	}
	generateStandaloneIIFile(t, kv.LogAddrIdx, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// no files at all = nothing to be misaligned with, so the domains stay visible
func TestVisibleFilesAligned_EntityWithoutFilesDoesNotClamp(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	require.NoError(t, agg.OpenFolder(db))

	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
}

// stage_custom_trace re-executes blocks to rebuild receipts, and reads the state while
// doing it
func TestUnalign_KeepsStateVisibleWhileReceiptsLag(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateDomainFiles(t, "receipt", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)

	realign := agg.Unalign(kv.ReceiptDomain)
	at := agg.BeginFilesRo()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
	at.Close()

	realign()
	requireVisibleEnd(t, agg, alignStepSize)
}

// commitment rebuild reads accounts and storage while commitment covers only what it
// rebuilt so far
func TestUnalign_KeepsStateVisibleWhileCommitmentLags(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	agg.DisableAllDependencies() // what the rebuild does about file ranges
	realign := agg.Unalign(kv.CommitmentDomain)

	at := agg.BeginFilesRo()
	for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
	// it may lag what it is rebuilt from, never lead it
	require.EqualValues(t, alignStepSize, at.d[kv.CommitmentDomain].files.EndTxNum())
	at.Close()

	realign()
	requireVisibleEnd(t, agg, alignStepSize)
}

// the state domains can not lag: every rebuild reads them
func TestUnalign_RejectsStateDomain(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, alignStepSize)

	for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		require.Panics(t, func() { agg.Unalign(d) }, "domain %s", d)
	}
}

// Fill admission relies on view frontiers never decreasing. Raising
// visibility (unaligning a lagging entity) is allowed even on a forbidden
// aggregator; the transition that lowers a cached state domain's visible end
// (here: realigning while receipt still lags, which drops the shared ceiling)
// must panic, whichever entry point caused it.
func TestVisibilityLowering_ForbiddenAggregatorPanicsOnLoweringOnly(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateDomainFiles(t, "receipt", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	agg.ForbidVisibilityLowering()
	realign := agg.Unalign(kv.ReceiptDomain) // raises the ceiling: allowed
	require.Panics(t, func() { realign() }, "realigning a still-lagging receipt lowers the state domains' ends")
}

// Retrieval delivers an entity's index files in whatever order peers supply
// them, so one can land for a range the values already cover and be unreadable
// until its accessor is built. With somewhere to report it the lowering is
// handled rather than asserted, and the holder of the monotone assumption is
// told the new end so it can drop what it holds above it.
func TestVisibilityLowering_AHandlerTakesItInsteadOfTheAssert(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateDomainFiles(t, "receipt", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	var reported []uint64
	agg.OnVisibilityLowering(func(newEnd uint64) { reported = append(reported, newEnd) })
	agg.ForbidVisibilityLowering()

	realign := agg.Unalign(kv.ReceiptDomain) // raises the ceiling: allowed
	prevEnd := visibleFiles(agg.visible.Load().d[kv.AccountsDomain].files).EndTxNum()
	require.NotPanics(t, func() { realign() },
		"a lowering with somewhere to report it is a transient, not an assert")
	require.Len(t, reported, 1, "reported once for the whole recalculation")
	require.Less(t, reported[0], prevEnd, "reported with the new end, not the old one")
}

// craftedClampedVisible replaces the current visible bundle with one where
// every state domain's values files end one segment below its history-II end
// — the divergence a dependency checker produces when a dependent file is
// missing.
func craftedClampedVisible(t *testing.T, agg *Aggregator) {
	t.Helper()
	agg.dirtyFilesLock.Lock()
	defer agg.dirtyFilesLock.Unlock()
	v := agg.visible.Load()
	crafted := &aggregatorVisible{minimaxTxNum: v.minimaxTxNum}
	crafted.d, crafted.dh, crafted.dhii, crafted.iis = v.d, v.dh, v.dhii, v.iis
	for _, dom := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		files := v.d[dom].files
		require.GreaterOrEqual(t, len(files), 2)
		crafted.d[dom] = newDomainVisible(dom, files[:len(files)-1])
	}
	v.next = crafted
	agg.visible.Store(crafted)
}

// A dependency-clamped values view has no exact frontier: reads mix fresh
// DB-resident keys with older file values for gap keys, and raising the
// dependent file's visibility later reveals state without any cache apply —
// nothing would invalidate a fill made during the clamp. DomainVisibleEnd
// must report ok=false so such views never fill.
func TestDomainVisibleEnd_ClampedViewHasNoExactFrontier(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	require.NoError(t, agg.OpenFolder(db))

	craftedClampedVisible(t, agg)

	at := agg.BeginFilesRo()
	defer at.Close()
	tx := beginRo(t, db)

	_, ok := at.DomainVisibleEnd(kv.AccountsDomain, tx)
	require.False(t, ok, "a dependency-clamped values view has no exact frontier")
}

// The forbid assert must also watch the history-II ends: they are the base of
// what DomainVisibleEnd reports, and with values dependency-clamped below the
// ceiling they can lower while every values end stays put.
func TestVisibilityLowering_GuardsHistoryIIEnd(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	require.NoError(t, agg.OpenFolder(db))

	craftedClampedVisible(t, agg)
	agg.ForbidVisibilityLowering()

	// Drop the accounts history-II {1,2} segment in memory rather than from
	// disk (Windows forbids removing a mapped file): the recalculation lowers
	// the ii end while every values end stays put.
	agg.dirtyFilesLock.Lock()
	defer agg.dirtyFilesLock.Unlock()
	dropped := 0
	agg.d[kv.AccountsDomain].History.InvertedIndex.dirtyFiles.CloseIf(func(item *FilesItem) bool {
		if item.endTxNum == 2*alignStepSize {
			dropped++
			return true
		}
		return false
	})
	require.Equal(t, 1, dropped)

	require.Panics(t, func() { agg.recalcVisibleFiles(nil) },
		"lowering a history-II end while values ends stay put must trip the forbid assert")
}

func TestVisibleFilesAligned_HistoryGapLowersEveryList(t *testing.T) {
	for _, path := range []string{"accessor/v2.0-accounts.1-2.vi", "accessor/v1.0-accounts.1-2.efi"} {
		t.Run(path, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(false))
			db, agg := testDbAndAggregatorv3(t, alignStepSize)
			ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
			generateStateFiles(t, agg.Dirs(), ranges)
			generateCommitmentFile(t, agg.Dirs(), ranges)
			generateStandaloneIIFiles(t, agg.Dirs(), ranges)
			require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().Snap, filepath.FromSlash(path))))
			require.NoError(t, agg.OpenFolder(db))

			requireVisibleEnd(t, agg, alignStepSize)
		})
	}
}

func TestVisibleFilesAligned_CutThroughAMergedFileRepeats(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	merged := []testFileRange{{0, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), merged)
	generateCommitmentFile(t, agg.Dirs(), merged)
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {2, 3}})
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapAccessors, "v1.0-tracesto.1-2.efi")))
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, 0)
}

func TestOpenFolderLetsMissedAccessorsBuildBeforeGapCheck(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.1-2.bt")))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return SavePruneValProgress(tx, agg.d[kv.AccountsDomain].ValuesTable, &prune.Stat{TxTo: 2 * alignStepSize})
	}))

	agg.buildsMissedAccessorsAfterOpen = true
	require.NoError(t, agg.OpenFolder(db))
	require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1))
	requireVisibleEnd(t, agg, 2*alignStepSize)
}

func TestHasAccessorsToBuildSkipsCoveredFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	_, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {0, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.0-2.bt")))
	require.NoError(t, agg.OpenFolder(nil))

	require.False(t, agg.hasAccessorsToBuild(), "startup builds no accessor for a file covered by indexed files")
}

// A missing accessor is rebuildable, so it is not a files-DB gap even where
// nothing is configured to rebuild it: the data the DB was pruned past is on
// disk. Only the visible set stops short.
func TestOpenFolderAcceptsAMissingAccessorAsRebuildable(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.1-2.bt")))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return SavePruneValProgress(tx, agg.d[kv.AccountsDomain].ValuesTable, &prune.Stat{TxTo: 2 * alignStepSize})
	}))

	require.NoError(t, agg.OpenFolder(db))
	requireVisibleEnd(t, agg, alignStepSize)
}

// A missing .ef is data, not an accessor, so no rebuild closes the hole it
// leaves below the DB's prune point. The gap reaches the caller that asked for
// the rebuild, which is where the decision to abort belongs.
func TestBuildMissedAccessorsReportsAGapNoRebuildCanClose(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	for _, path := range []string{"idx/v1.0-accounts.1-2.ef", "accessor/v2.0-accounts.1-2.vi"} {
		require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().Snap, filepath.FromSlash(path))))
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return SavePruneValProgress(tx, agg.d[kv.AccountsDomain].History.ValuesTable, &prune.Stat{TxTo: 3 * alignStepSize})
	}))
	agg.buildsMissedAccessorsAfterOpen = true

	require.NoError(t, agg.OpenFolder(db), "OpenFolder defers the gap check to the rebuild")
	require.ErrorContains(t, agg.BuildMissedAccessors(t.Context(), db, 1), "gap between snapshot files and DB")
}

// files left by a history that is switched off do not cut the lists that are read
func TestVisibleFilesAligned_DisabledHistoryLeftoversDoNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateCommitmentHistoryAndIndexFiles(t, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, 2*alignStepSize)
}

func TestUnalignIdx_KeepsStateVisibleWhileAnIndexLags(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	for _, name := range []kv.InvertedIdx{kv.LogTopicIdx, kv.TracesFromIdx, kv.TracesToIdx} {
		generateStandaloneIIFile(t, name, agg.Dirs(), ranges)
	}
	generateStandaloneIIFile(t, kv.LogAddrIdx, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)

	realign := agg.UnalignIdx(kv.LogAddrIdx)
	at := agg.BeginFilesRo()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
	at.Close()

	realign()
	requireVisibleEnd(t, agg, alignStepSize)
}

func TestVisibleFilesAligned_HistoryGapLowersEveryListWithoutDependencies(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapAccessors, "v2.0-accounts.1-2.vi")))
	agg.DisableAllDependencies()
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// A minimal-prune node keeps only recent index files, so a deep unwind caps the
// view below the oldest one. Having nothing at or below the cap is not a gap.
func TestVisibleFilesAligned_IndexPrunedAboveTheCapDoesNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{2, 3}})
	require.NoError(t, agg.OpenFolder(db))

	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
}

// rcache carries an AccessorHashMap values list (.kv + .kvi), unlike the btree domains.
func generateRCacheFiles(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	ver := version.V1_0_standart
	schema := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, alignStepSize).
		Data(dirs.SnapDomain, "rcache", DataExtensionKv, ver).
		Accessor(dirs.SnapDomain, ver).
		Build()
	populateFiles2(t, dirs, schema, alignStepSize, ranges)
}

// A deep unwind caps the view mid-step, and nothing gives rcache a file at the cap.
// Holding state to rcache's coverage hides the state the unwind just rebuilt.
func TestVisibleFilesAligned_RCacheWithoutAFileAtTheCapDoesNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateRCacheFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 3}})
	agg.EnableDomain(kv.RCacheDomain)
	require.NoError(t, agg.OpenFolder(db))

	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
	// rcache lags the others and never leads them
	require.EqualValues(t, alignStepSize, at.d[kv.RCacheDomain].files.EndTxNum())
}

// A file that starts below the cap but ends above it is not one the cap admits, so the
// list is empty and has nothing to say about a gap below the cap. Forward re-execution
// after a deep unwind builds exactly this: an index file spanning the state's frontier.
func TestVisibleFilesAligned_IndexFileStraddlingTheCapDoesNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{1, 3}})
	require.NoError(t, agg.OpenFolder(db))

	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
}

// An index whose next file straddles the cap keeps the coverage it has and gains no more, so
// its list ends early. That is lag, not a hole: a mid-step unwind target leaves every index
// in this state, and clamping state to it reads values from before the target.
func TestVisibleFilesAligned_IndexThatOnlyEndsEarlyDoesNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 3}})
	require.NoError(t, agg.OpenFolder(db))

	at := agg.BeginFilesRo()
	defer at.Close()
	for _, d := range kv.StateDomains {
		require.EqualValues(t, 2*alignStepSize, at.d[d].files.EndTxNum(), "domain %s", d)
	}
	// the index lags and never leads
	for _, ii := range at.standaloneIIs() {
		require.EqualValues(t, alignStepSize, ii.files.EndTxNum(), "index %s", ii.name)
	}
}

// An index keeps a step whose history has already been retired, so the index file the cap
// admits can never be visible: the dependency checker rejects it because its history partner
// is gone. That is the same lag as having nothing at the cap, not an unreadable list — and
// reading it as unreadable collapses every list to zero and makes all file-resident state
// disappear.
func TestVisibleFilesAligned_IndexWhoseHistoryWasRetiredDoesNotCut(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	// a hole in a standalone index drops the cap to the end of the first step
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {2, 3}})
	// accounts history retired its oldest step; the index still holds it
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapHistory, "v1.0-accounts.0-1.v")))
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapAccessors, "v2.0-accounts.0-1.vi")))
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, alignStepSize)
}

// Each accounts shape below is legitimate on its own, and single-entity tests
// cover them that way. What no test covered is what each one does once another
// entity has already lowered the cap — the pass where a list that is merely
// behind the cap must still be told apart from one with a hole under it.
//
// retired: history dropped its oldest step, so the index keeps a step the
// history does not. unbacked: no history at all. unreadable: the history file
// is on disk but its accessor is not.
func TestVisibleFilesAligned_ShapeUnderALoweredCap(t *testing.T) {
	full := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	holed := []testFileRange{{0, 1}, {2, 3}} // a hole at step 1 lowers the cap to one step

	for _, shape := range []struct {
		name   string
		mutate func(t *testing.T, dirs datadir.Dirs)
		// wantEnd[0] with nothing else lowering, wantEnd[1] under a lowered cap
		wantEnd [2]uint64
	}{
		{
			name:    "complete",
			mutate:  func(*testing.T, datadir.Dirs) {},
			wantEnd: [2]uint64{3 * alignStepSize, alignStepSize},
		},
		{
			name: "retired",
			mutate: func(t *testing.T, dirs datadir.Dirs) {
				removeFiles(t, dirs, dirs.SnapHistory, "accounts", testFileRange{0, 1})
			},
			wantEnd: [2]uint64{3 * alignStepSize, alignStepSize},
		},
		{
			name: "unbacked",
			mutate: func(t *testing.T, dirs datadir.Dirs) {
				for _, r := range full {
					removeFiles(t, dirs, dirs.SnapHistory, "accounts", r)
				}
			},
			// An index no history backs at all is a hole at 0 whatever the cap.
			wantEnd: [2]uint64{0, 0},
		},
		{
			name: "unreadable",
			mutate: func(t *testing.T, dirs datadir.Dirs) {
				require.NoError(t, dir.RemoveFile(filepath.Join(dirs.SnapAccessors, "v2.0-accounts.0-1.vi")))
			},
			wantEnd: [2]uint64{3 * alignStepSize, 0},
		},
	} {
		for i, iiRanges := range [][]testFileRange{full, holed} {
			name := shape.name + "/cap-whole"
			if i == 1 {
				name = shape.name + "/cap-lowered"
			}
			t.Run(name, func(t *testing.T) {
				t.Cleanup(statecfg.SetCommitmentV3(false))
				db, agg := testDbAndAggregatorv3(t, alignStepSize)
				generateStateFiles(t, agg.Dirs(), full)
				generateCommitmentFile(t, agg.Dirs(), full)
				generateStandaloneIIFiles(t, agg.Dirs(), iiRanges)
				shape.mutate(t, agg.Dirs())
				require.NoError(t, agg.OpenFolder(db))

				want := shape.wantEnd[i]
				requireVisibleEndOrEmpty(t, agg, want, want == 0 || i == 1)
			})
		}
	}
}

// The cap is a fixpoint: the first list to stop it makes every other list stop
// there too, so a list whose own files are whole lowers on a later pass. The
// report has to name the list that stopped the cap the view started from, or it
// sends whoever reads it to files that are not the problem.
func TestVisibleFilesAligned_TheReportNamesTheListThatStoppedTheStartingCap(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	// Whole on its own, but the file spanning steps 2-4 falls outside any cap
	// below 4, so these lists lower only once something else has cut.
	domains := []testFileRange{{0, 1}, {1, 2}, {2, 4}, {4, 5}}
	generateStateFiles(t, agg.Dirs(), domains)
	generateCommitmentFile(t, agg.Dirs(), domains)
	// The standalone indexes hole at step 3 and stop the starting cap there.
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {2, 3}, {4, 5}})
	require.NoError(t, agg.OpenFolder(db))

	visibleEnd, filesEnd, stoppedBy := agg.VisibleGap()
	require.EqualValues(t, 2*alignStepSize, visibleEnd)
	require.EqualValues(t, 5*alignStepSize, filesEnd)
	require.Equal(t, "logaddrs:holed", stoppedBy,
		"the holed index stopped the starting cap; the domains lowered only after it")
}

// Execution is the phase where an unreadable view becomes a persisted verdict
// on a block, so it asks before it runs rather than after it disagrees. The
// reopen check cannot stand in for it: an unwind reopening its own files may
// see a gap and recover, which is why that one only warns.
func TestCheckExecutable_RefusesWhileTheFilesAndDBDisagree(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		return agg.CheckExecutable(tx)
	}), "a whole datadir executes")

	// The DB claims a prune reached past anything the files can show.
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return SavePruneValProgress(tx, agg.d[kv.AccountsDomain].History.ValuesTable,
			&prune.Stat{TxTo: 9 * alignStepSize})
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		err := agg.CheckExecutable(tx)
		require.ErrorContains(t, err, "gap between snapshot files and DB")
		return nil
	}))
}

// A report that cannot name what held the view back leaves the operator with
// the gap and no files to look at.
func TestCheckExecutable_NamesTheListHoldingTheViewBack(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	// a holed standalone index stops the view at the first step
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {2, 3}})
	require.NoError(t, agg.OpenFolder(db))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return SavePruneValProgress(tx, agg.d[kv.AccountsDomain].History.ValuesTable,
			&prune.Stat{TxTo: 9 * alignStepSize})
	}))

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		err := agg.CheckExecutable(tx)
		require.ErrorContains(t, err, "held there by logaddrs:holed")
		return nil
	}))
}

// A mode C or D unwind trims files below the frontier a fill-enabled cache was
// filled against, so the lowering it causes is correct rather than a
// programming error. The unwind announces itself; the assert stands everywhere
// else.
func TestVisibilityLowering_AnUnwindWindowPermitsIt(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))

	agg.ForbidVisibilityLowering()

	agg.dirtyFilesLock.Lock()
	defer agg.dirtyFilesLock.Unlock()
	dropped := 0
	agg.d[kv.AccountsDomain].dirtyFiles.CloseIf(func(item *FilesItem) bool {
		if item.endTxNum == 2*alignStepSize {
			dropped++
			return true
		}
		return false
	})
	require.Equal(t, 1, dropped)

	closeWindow := agg.PermitVisibilityLowering()
	require.NotPanics(t, func() { agg.recalcVisibleFiles(nil) },
		"a trim inside an unwind window is the one legitimate lowering")
	closeWindow()
}

// The permit is counted, so one unwind closing its window - or closing it twice
// - must not disarm the assert while another still holds one.
func TestVisibilityLowering_TheWindowIsCounted(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))

	agg.ForbidVisibilityLowering()
	closeOuter := agg.PermitVisibilityLowering()
	closeInner := agg.PermitVisibilityLowering()
	closeInner()
	closeInner()

	agg.dirtyFilesLock.Lock()
	defer agg.dirtyFilesLock.Unlock()
	dropStepEnd := func(end uint64) {
		dropped := 0
		agg.d[kv.AccountsDomain].dirtyFiles.CloseIf(func(item *FilesItem) bool {
			if item.endTxNum == end {
				dropped++
				return true
			}
			return false
		})
		require.Equal(t, 1, dropped)
	}

	dropStepEnd(2 * alignStepSize)
	require.NotPanics(t, func() { agg.recalcVisibleFiles(nil) },
		"an inner window closed twice must not spend the outer unwind's permit")

	closeOuter()
	dropStepEnd(alignStepSize)
	require.Panics(t, func() { agg.recalcVisibleFiles(nil) },
		"with the last window closed the assert is armed again")
}

// A file whose accessor is not built yet is arriving, and the span it covers is
// the only one this list cannot answer. Stopping at 0 instead says the node
// holds no file-resident state at all, which a read answers from as if the
// chain had none — and on a node whose only history above the frontier is the
// file that just landed, that is every read until the build finishes.
func TestVisibleFilesAligned_AnUnreadableListStopsAtThatFilesStart(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	full := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), full)
	generateCommitmentFile(t, agg.Dirs(), full)
	generateStandaloneIIFiles(t, agg.Dirs(), full)

	// The oldest history step is retired, which is ordinary, and every step
	// left is on disk without its accessor, which is what landing looks like
	// before the build runs. Nothing this list holds is readable, and the
	// retired step below it is not this list's to answer for.
	removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "accounts", testFileRange{0, 1})
	for _, r := range []testFileRange{{1, 2}, {2, 3}} {
		require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapAccessors,
			fmt.Sprintf("v2.0-accounts.%d-%d.vi", r.fromStep, r.toStep))))
	}
	require.NoError(t, agg.OpenFolder(db))

	visibleEnd, _, stoppedBy := agg.VisibleGap()
	require.EqualValues(t, alignStepSize, visibleEnd,
		"the first span no file can show starts one step in; below it the list is retired, not holed")
	require.Equal(t, "accounts:history:unreadable", stoppedBy)
}
