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
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
// (here: realigning while an index still lags, which drops the shared ceiling)
// must panic, whichever entry point caused it.
func TestVisibilityLowering_ForbiddenAggregatorPanicsOnLoweringOnly(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	for _, name := range []kv.InvertedIdx{kv.LogTopicIdx, kv.TracesFromIdx, kv.TracesToIdx} {
		generateStandaloneIIFile(t, name, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	}
	generateStandaloneIIFile(t, kv.LogAddrIdx, agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	agg.ForbidVisibilityLowering()
	realign := agg.UnalignIdx(kv.LogAddrIdx) // raises the ceiling: allowed
	require.Panics(t, func() { realign() }, "realigning a still-lagging index lowers the state domains' ends")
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

// exitedInChildProcess re-runs the test in a child process, because the gap check exits the process.
// The child must also print each of wantOutput before the gap check exits it.
func exitedInChildProcess(t *testing.T, wantOutput ...string) bool {
	t.Helper()
	if os.Getenv("ERIGON_GAP_CHECK_CHILD") != "" {
		return false
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$")
	tmp := t.TempDir() // the child exits before its own cleanup
	cmd.Env = append(os.Environ(), "ERIGON_GAP_CHECK_CHILD=1", "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "the gap check must exit the process:\n%s", out)
	require.Equal(t, 1, exitErr.ExitCode(), "the gap check exits with code 1:\n%s", out)
	require.NotContains(t, string(out), "--- FAIL", "the child must exit in the gap check, not fail a check")
	for _, want := range append(wantOutput, "gap between snapshot files and DB") {
		require.Contains(t, string(out), want)
	}
	return true
}

func TestOpenFolderChecksGapWhenNoAccessorBuildFollows(t *testing.T) {
	if exitedInChildProcess(t) {
		return
	}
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
}

func TestBuildMissedAccessorsChecksGapWhenAnAccessorCannotBeBuilt(t *testing.T) {
	const opened = "OpenFolder deferred the gap check"
	if exitedInChildProcess(t, opened) {
		return
	}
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
	require.NoError(t, agg.OpenFolder(db))
	fmt.Println(opened)
	require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1))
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

// the receipt cache, ending inside the last state files, is cut on its own: the state stays visible to its end
func TestVisibleFilesAligned_LaggingReceiptCacheKeepsStateVisible(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	schema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = schema })
	statecfg.EnableHistoricalRCache()
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	var logs bytes.Buffer
	agg.logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))

	ranges := []testFileRange{{0, 2}, {2, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateRCacheFiles(t, agg.Dirs(), []testFileRange{{2, 3}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, 4*alignStepSize)
	require.Contains(t, logs.String(), "list=rcache end=30 stateEnd=40")
	at := agg.BeginFilesRo()
	defer at.Close()
	rcache := at.d[kv.RCacheDomain]
	require.EqualValues(t, 3*alignStepSize, rcache.files.EndTxNum())
	require.EqualValues(t, 3*alignStepSize, rcache.ht.files.EndTxNum())
	require.EqualValues(t, 3*alignStepSize, rcache.ht.iit.files.EndTxNum())
	require.NoError(t, at.AssertFilesGap())
}

// a gap in the receipt cache cuts only the receipt cache
func TestVisibleFilesAligned_ReceiptCacheGapCutsOnlyReceiptCache(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	schema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = schema })
	statecfg.EnableHistoricalRCache()
	db, agg := testDbAndAggregatorv3(t, alignStepSize)

	ranges := []testFileRange{{0, 2}, {2, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	generateRCacheFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {2, 3}})
	require.NoError(t, agg.OpenFolder(db))

	requireVisibleEnd(t, agg, 4*alignStepSize)
	at := agg.BeginFilesRo()
	defer at.Close()
	rcache := at.d[kv.RCacheDomain]
	require.EqualValues(t, alignStepSize, rcache.files.EndTxNum())
	require.EqualValues(t, alignStepSize, rcache.ht.files.EndTxNum())
	require.EqualValues(t, alignStepSize, rcache.ht.iit.files.EndTxNum())
}

// the receipt cache is rebuilt by re-execution, so its DB is pruned up to the state's end, past a gap in its own files
func TestPrune_ReceiptCacheReachesStateEnd(t *testing.T) {
	for _, unaligned := range []bool{false, true} {
		t.Run(fmt.Sprintf("unaligned=%t", unaligned), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(false))
			schema := statecfg.Schema
			t.Cleanup(func() { statecfg.Schema = schema })
			statecfg.EnableHistoricalRCache()
			db, agg := testDbAndAggregatorv3(t, alignStepSize)

			ranges := []testFileRange{{0, 2}, {2, 4}}
			generateStateFiles(t, agg.Dirs(), ranges)
			generateCommitmentFile(t, agg.Dirs(), ranges)
			generateStandaloneIIFiles(t, agg.Dirs(), ranges)
			generateRCacheFiles(t, agg.Dirs(), []testFileRange{{0, 1}})
			require.NoError(t, agg.OpenFolder(db))
			if unaligned { // stage_custom_trace builds the receipt cache from these rows
				t.Cleanup(agg.Unalign(kv.RCacheDomain))
			}

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				at := agg.BeginFilesRo()
				defer at.Close()
				w := at.d[kv.RCacheDomain].NewWriter(db)
				defer w.Close()
				var prev []byte
				for _, txNum := range []uint64{15, 35, 45} {
					v := fmt.Appendf(nil, "receipt %d", txNum)
					if err := w.PutWithPrev([]byte("key"), v, txNum, prev); err != nil {
						return err
					}
					prev = v
				}
				return w.Flush(t.Context(), tx)
			}))

			testAggregatorPrune(t, db, agg)

			want := uint64(15)
			if !unaligned {
				want = 45
			}
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				first, err := agg.d[kv.RCacheDomain].History.InvertedIndex.minTxNumInDB(tx)
				require.NoError(t, err)
				require.Equal(t, want, first)
				at := agg.BeginFilesRo()
				defer at.Close()
				return at.CheckFilesDBGap(tx)
			}))
		})
	}
}

// a receipt cache without history snapshots keeps its recent transactions in the DB
func TestPrune_ReceiptCacheWithoutSnapshotsKeepsRecentTxns(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	ranges := []testFileRange{{0, 2}, {2, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateStandaloneIIFiles(t, agg.Dirs(), ranges)
	agg.EnableDomain(kv.RCacheDomain) // what stage_custom_trace does: history snapshots stay disabled
	rcache := agg.d[kv.RCacheDomain]
	require.True(t, rcache.HistCfg.SnapshotsDisabled)
	rcache.History.KeepRecentTxnInDB = 100
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		at := agg.BeginFilesRo()
		defer at.Close()
		w := at.d[kv.RCacheDomain].NewWriter(db)
		defer w.Close()
		var prev []byte
		for _, txNum := range []uint64{15, 35, 45} {
			v := fmt.Appendf(nil, "receipt %d", txNum)
			if err := w.PutWithPrev([]byte("key"), v, txNum, prev); err != nil {
				return err
			}
			prev = v
		}
		return w.Flush(t.Context(), tx)
	}))

	testAggregatorPrune(t, db, agg)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		first, err := rcache.History.InvertedIndex.minTxNumInDB(tx)
		require.NoError(t, err)
		require.EqualValues(t, 15, first)
		return nil
	}))
}
