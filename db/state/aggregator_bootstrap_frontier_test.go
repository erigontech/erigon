package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// A bounded node bootstraps with values for every step and history for only the
// newest, then fills history forward as it executes. Its retention window names a
// range below where its history begins, and nothing below that beginning says a
// retire pass ever ran there: the range was never held rather than lost. Reading
// it as a hole stops the state view steps below the files, and execution then
// computes commitment from a stale view and rejects a valid block.
func TestVisibleFilesAligned_HistoryThatNeverReachedTheFrontierDoesNotClampState(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	for _, r := range all[:len(all)-1] {
		removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "accounts", r)
		removeFiles(t, agg.Dirs(), agg.Dirs().SnapIdx, "accounts", r)
	}
	require.NoError(t, agg.OpenFolder(db))

	// The window reaches back to step 1; history begins at step 3.
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return agg.SetReadFrontier(tx, kv.RetireCutoffs{Default: alignStepSize})
	}))

	visibleEnd, filesEnd, stoppedBy := agg.VisibleGap()
	require.Empty(t, stoppedBy, "no list holed: accounts history is behind its window, not holed")
	require.EqualValues(t, 4*alignStepSize, filesEnd)
	require.EqualValues(t, 4*alignStepSize, visibleEnd)
	requireVisibleEnd(t, agg, 4*alignStepSize)
}

// The same shape with a remnant below the frontier is the one the window was
// written for: the pass reached down there, so the range between the remnant and
// the next file is one the node answers from and lost.
func TestVisibleFilesAligned_HistoryThatLostItsOldestInWindowFileIsHoled(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), all)
	// step 0-1 stays as the remnant; the window's own oldest steps are gone.
	for _, r := range all[1:3] {
		removeFiles(t, agg.Dirs(), agg.Dirs().SnapHistory, "accounts", r)
		removeFiles(t, agg.Dirs(), agg.Dirs().SnapIdx, "accounts", r)
	}
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return agg.SetReadFrontier(tx, kv.RetireCutoffs{Default: alignStepSize})
	}))

	_, _, stoppedBy := agg.VisibleGap()
	require.Equal(t, "accounts:history:holed", stoppedBy)
}

// A view clamped below the files is the state execution must not run on: it
// computes commitment from a stale view and persists a verdict rejecting a valid
// block. The DB can be whole while that is true, so a check that only compares
// the files against the DB passes and the run proceeds.
func TestCheckExecutable_RefusesWhileReadsStopBeforeTheFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	all := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateStateFiles(t, agg.Dirs(), all)
	generateCommitmentFile(t, agg.Dirs(), all)
	generateStandaloneIIFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {2, 3}})
	require.NoError(t, agg.OpenFolder(db))

	visibleEnd, filesEnd, _ := agg.VisibleGap()
	require.Less(t, visibleEnd, filesEnd, "the holed index clamped the view")

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		err := agg.CheckExecutable(tx)
		require.ErrorContains(t, err, "a gap in files")
		require.ErrorContains(t, err, "logaddrs:holed")
		return nil
	}))
}
