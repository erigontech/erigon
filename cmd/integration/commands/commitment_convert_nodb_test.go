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

package commands

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

func writeErigonDBSettings(t *testing.T, dirs datadir.Dirs, stepSize uint64) {
	t.Helper()
	settings := fmt.Sprintf("step_size = %d\nsteps_in_frozen_file = %d\n", stepSize, config3.DefaultStepsInFrozenFile)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, state.ERIGONDB_SETTINGS_FILE), []byte(settings), 0o644))
}

func legacyDatadirWithoutChaindata(t *testing.T) (dirs datadir.Dirs, stepSize, lastFiledTxNum uint64, roots []common.Hash) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, dirs, roots := dbWithV3StateRoots(t, 5)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	stepSize, lastFiledTxNum = agg.StepSize(), agg.EndTxNumMinimax()-1
	writeErigonDBSettings(t, dirs, stepSize)
	db.Close()
	require.NoError(t, dir.RemoveAll(dirs.Chaindata))
	return dirs, stepSize, lastFiledTxNum, roots
}

func legacyDatadirWithCommitmentHistory(t *testing.T) datadir.Dirs {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	statecfg.EnableHistoricalCommitment()
	db, dirs, _ := dbWithV3StateRoots(t, 5)
	writeErigonDBSettings(t, dirs, db.(state.HasAgg).Agg().(*state.Aggregator).StepSize())
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		enabled, flagged, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
		require.NoError(t, err)
		require.False(t, enabled || flagged, "the fixture DB carries no commitment history flag")
		return nil
	}))
	db.Close()
	statecfg.SetCommitmentV3(false)
	return dirs
}

func resetConvertFlags() {
	convertSqueeze, convertNibblesV2, convertRestore, convertContinue, convertV3 = false, false, false, false, false
	convertNoDomain, convertNoHistory = false, false
	cmdCommitmentConvert.Flags().Lookup("squeeze").Changed = false
	cmdCommitmentConvert.Flags().Lookup("nibbles.v2").Changed = false
}

func runCommitmentConvert(t *testing.T, dirs datadir.Dirs, flags ...string) error {
	t.Helper()
	previousDatadir, previousChaindata, previousChain := datadirCli, chaindata, chain
	t.Cleanup(func() {
		datadirCli, chaindata, chain = previousDatadir, previousChaindata, previousChain
		resetConvertFlags()
	})
	resetConvertFlags()
	root := integrationRoot()
	cmdCommitmentConvert.SetContext(t.Context())
	root.SetArgs(append([]string{"--log.dir.disable", "commitment", "convert", "--datadir", dirs.DataDir, "--chain", networkname.Test}, flags...))
	return root.ExecuteContext(t.Context())
}

func requireCommitmentFilesPrefix(t *testing.T, dirPath, glob, prefix string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dirPath, glob))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		require.True(t, strings.HasPrefix(filepath.Base(f), prefix), f)
	}
}

func requireCommitmentKVPrefix(t *testing.T, dirs datadir.Dirs, prefix string) {
	t.Helper()
	requireCommitmentFilesPrefix(t, dirs.SnapDomain, "*-commitment.*.kv", prefix)
}

func snapshotTree(t *testing.T, root string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			tree[rel+string(filepath.Separator)] = ""
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tree[rel] = fmt.Sprintf("%x", sha256.Sum256(data))
		return nil
	}))
	return tree
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureCommandLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	logs := &lockedBuffer{}
	previousStderr, previousRoot := log.StderrHandler, log.Root().GetHandler()
	log.StderrHandler = log.StreamHandler(logs, log.LogfmtFormat())
	t.Cleanup(func() {
		log.StderrHandler = previousStderr
		log.Root().SetHandler(previousRoot)
	})
	return logs
}

func requireConvertRefusedBeforeWriting(t *testing.T, dirs datadir.Dirs, wantErr string, flags ...string) {
	t.Helper()
	before := snapshotTree(t, dirs.Snap)
	require.ErrorContains(t, runCommitmentConvert(t, dirs, flags...), wantErr)
	require.Equal(t, before, snapshotTree(t, dirs.Snap))
}

// convert --v3 is the migration to v3, so it also runs when v3 is already on: it opens
// the commitment files at their on-disk version.
func TestCommitmentConvertWithoutChaindata(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"v3 off", false}, {"v3 on", true}} {
		t.Run(tc.name, func(t *testing.T) {
			dirs, stepSize, lastTxNum, roots := legacyDatadirWithoutChaindata(t)
			t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))
			unsetCommitmentV3Env(t)
			t.Setenv("ERIGON_COMMITMENT_V3", strconv.FormatBool(tc.v3))

			require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))
			require.Equal(t, tc.v3, statecfg.ExperimentalCommitmentV3)

			require.NoDirExists(t, dirs.Chaindata)
			requireCommitmentKVPrefix(t, dirs, "v3.")
			require.ErrorContains(t, state.CheckExecResetDone(dirs), "stage_exec --reset")

			require.NoError(t, state.MatchCommitmentSchemaToFiles(dirs))
			agg := state.NewTest(dirs).StepSize(stepSize).MustOpen(t.Context())
			t.Cleanup(agg.Close)
			require.NoError(t, agg.OpenFolder(nil))
			checks, err := state.FoldCommitmentV3(t.Context(), agg, []uint64{math.MaxUint64}, nil)
			require.NoError(t, err)
			c := checks[0]
			require.Equal(t, lastTxNum, c.TxNum)
			require.Equal(t, roots[lastTxNum], common.Hash(c.Root))
		})
	}
}

// The next step that convert advertises also runs without chaindata: with no DB there
// is no execution state to reset, so only the marker goes.
func TestStageExecResetAfterConvertWithoutChaindata(t *testing.T) {
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))
	require.Error(t, state.CheckExecResetDone(dirs))

	previousChaindata, previousReset := chaindata, reset
	t.Cleanup(func() { chaindata, reset = previousChaindata, previousReset })
	chaindata = ""
	root := integrationRoot()
	cmdStageExec.SetContext(t.Context())
	root.SetArgs([]string{"--log.dir.disable", "stage_exec", "--reset", "--datadir", dirs.DataDir, "--chain", networkname.Test})
	require.NoError(t, root.ExecuteContext(t.Context()))
	require.NoError(t, state.CheckExecResetDone(dirs))
	require.NoDirExists(t, dirs.Chaindata)
}

// The rollback of a conversion also runs with v3 on: convert's own errors advise it.
func TestCommitmentConvertV3RestoreWithV3On(t *testing.T) {
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))
	unsetCommitmentV3Env(t)
	t.Setenv("ERIGON_COMMITMENT_V3", "true")
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))
	requireCommitmentKVPrefix(t, dirs, "v3.")
	require.True(t, statecfg.ExperimentalCommitmentV3)

	require.NoError(t, runCommitmentConvert(t, dirs, "--restore"))

	requireCommitmentKVPrefix(t, dirs, "v2.2-")
}

func TestCommitmentConvertModesWithoutChaindata(t *testing.T) {
	for _, mode := range []struct {
		name, kvPrefix string
		flags          []string
	}{
		{name: "plain", kvPrefix: "v2.2-"},
		{name: "squeeze", kvPrefix: "v2.1-", flags: []string{"--squeeze=true"}},
		{name: "nibbles.v2", kvPrefix: "v2.2-", flags: []string{"--nibbles.v2=true"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			unsetCommitmentV3Env(t)
			dirs, _, _, _ := legacyDatadirWithoutChaindata(t)

			require.NoError(t, runCommitmentConvert(t, dirs, mode.flags...))

			require.NoDirExists(t, dirs.Chaindata)
			requireCommitmentKVPrefix(t, dirs, mode.kvPrefix)
		})
	}
}

func TestCommitmentConvertRestoreWithoutChaindata(t *testing.T) {
	unsetCommitmentV3Env(t)
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	require.NoError(t, runCommitmentConvert(t, dirs, "--squeeze=true"))
	requireCommitmentKVPrefix(t, dirs, "v2.1-")

	require.NoError(t, runCommitmentConvert(t, dirs, "--restore"))

	requireCommitmentKVPrefix(t, dirs, "v2.2-")
	require.NoDirExists(t, filepath.Join(dirs.Snap, "backup", "domains"))
}

func TestCommitmentConvertWithoutChaindataOpensV3FilesAtTheirVersions(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Setenv("ERIGON_COMMITMENT_V3", "false")
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))
	statecfg.SetCommitmentV3(false)

	require.ErrorContains(t, runCommitmentConvert(t, dirs, "--squeeze=true"), "apply to legacy commitment files only")

	require.NoDirExists(t, dirs.Chaindata)
	requireCommitmentKVPrefix(t, dirs, "v3.")
}

func TestCommitmentConvertWithoutChaindataRefusesMissingSalt(t *testing.T) {
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, "salt-state.txt")))

	require.ErrorIs(t, runCommitmentConvert(t, dirs, "--v3"), state.ErrCannotStartWithoutSaltFiles)

	require.NoDirExists(t, dirs.Chaindata)
	requireCommitmentKVPrefix(t, dirs, "v2.2-")
}

func TestCommitmentConvertV3HistoryFromFiles(t *testing.T) {
	dirs := legacyDatadirWithCommitmentHistory(t)
	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v2.")

	require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))

	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v3.")
	requireCommitmentKVPrefix(t, dirs, "v3.")
}

func TestCommitmentConvertV3SplitRunFromFiles(t *testing.T) {
	dirs := legacyDatadirWithCommitmentHistory(t)

	require.NoError(t, runCommitmentConvert(t, dirs, "--v3", "--no-domain"))

	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v3.")
	requireCommitmentKVPrefix(t, dirs, "v2.")
	require.ErrorContains(t, state.CheckMixedCommitmentFiles(dirs), "finish the conversion with `integration commitment convert --v3 --no-history`")

	statecfg.SetCommitmentV3(false)
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3", "--no-history"))

	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v3.")
	requireCommitmentKVPrefix(t, dirs, "v3.")
	require.NoError(t, state.CheckMixedCommitmentFiles(dirs))
}

func TestCommitmentConvertV3NoHistoryRefusesUnfinishedHistoryPromote(t *testing.T) {
	dirs := legacyDatadirWithCommitmentHistory(t)
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3", "--no-domain"))
	accessors, err := filepath.Glob(filepath.Join(dirs.SnapAccessors, "*-commitment.*"))
	require.NoError(t, err)
	require.NotEmpty(t, accessors)
	stage := filepath.Join(dirs.Snap, "rebuild", "accessor")
	require.NoError(t, os.MkdirAll(stage, 0o755))
	for _, f := range accessors {
		require.NoError(t, os.Rename(f, filepath.Join(stage, filepath.Base(f))))
	}

	statecfg.SetCommitmentV3(false)
	requireConvertRefusedBeforeWriting(t, dirs, "`integration commitment convert --restore`", "--v3", "--no-history")

	require.NoError(t, runCommitmentConvert(t, dirs, "--restore"))
	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v2.")
	require.NoError(t, state.CheckMixedCommitmentFiles(dirs))
}

func TestCommitmentConvertV3NoHistoryRefusesLegacyHistory(t *testing.T) {
	dirs := legacyDatadirWithCommitmentHistory(t)
	requireCommitmentFilesPrefix(t, dirs.SnapHistory, "*-commitment.*.v", "v2.")

	requireConvertRefusedBeforeWriting(t, dirs, "legacy commitment history", "--v3", "--no-history")
}

func TestCommitmentConvertV3NoHistoryVerifiesV3History(t *testing.T) {
	dirs := legacyDatadirWithCommitmentHistory(t)
	files, err := filepath.Glob(filepath.Join(dirs.SnapHistory, "v2.*-commitment.*.v"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		_, suffix, found := strings.Cut(filepath.Base(f), "-")
		require.True(t, found)
		require.NoError(t, os.Rename(f, filepath.Join(dirs.SnapHistory, "v3.0-"+suffix)))
	}

	err = runCommitmentConvert(t, dirs, "--v3", "--no-history")
	require.ErrorContains(t, err, "has no state entries")
	require.ErrorContains(t, err, "integration commitment convert --restore")
	requireCommitmentKVPrefix(t, dirs, "v2.")
	entries, err := os.ReadDir(filepath.Join(dirs.Snap, "backup", "domains"))
	if err != nil {
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	require.Empty(t, entries)
	_, err = os.Stat(filepath.Join(dirs.Snap, "backup", ".exec_reset_pending"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCommitmentConvertV3EmptySideErrors(t *testing.T) {
	t.Run("no history files", func(t *testing.T) {
		dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
		history, err := filepath.Glob(filepath.Join(dirs.SnapHistory, "*-commitment.*.v"))
		require.NoError(t, err)
		require.Empty(t, history)

		requireConvertRefusedBeforeWriting(t, dirs, "no commitment history files in snapshots/history", "--v3", "--no-domain")
	})

	t.Run("no domain files", func(t *testing.T) {
		dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
		files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		for _, f := range files {
			require.NoError(t, dir.RemoveFile(f))
		}

		requireConvertRefusedBeforeWriting(t, dirs, "no commitment domain files in snapshots/domain", "--v3", "--no-history")
	})

	t.Run("domain files behind a pending backup", func(t *testing.T) {
		dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
		backup := filepath.Join(dirs.Snap, "backup", "domains")
		require.NoError(t, os.MkdirAll(backup, 0o755))
		files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		for _, f := range files {
			require.NoError(t, os.Rename(f, filepath.Join(backup, filepath.Base(f))))
		}

		requireConvertRefusedBeforeWriting(t, dirs, "already exists with", "--v3", "--no-history")
	})
}

func TestCommitmentConvertV3WithoutChaindataFoldsTheTail(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, dirs, _ := dbWithV3StateRoots(t, 64, 47)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	require.Equal(t, uint64(48), agg.EndTxNumMinimax())
	writeErigonDBSettings(t, dirs, agg.StepSize())
	db.Close()
	require.NoError(t, dir.RemoveAll(dirs.Chaindata))

	requireConvertRefusedBeforeWriting(t, dirs, "no block holds txNum 47", "--v3")
	requireConvertRefusedBeforeWriting(t, dirs, "no block holds txNum 47", "--v3", "--no-history")
}

func TestCommitmentConvertV3RefusesTheTailFoldBesideCommitmentHistory(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	statecfg.EnableHistoricalCommitment()
	db, dirs, _ := dbWithV3StateRoots(t, 64, 47)
	writeErigonDBSettings(t, dirs, db.(state.HasAgg).Agg().(*state.Aggregator).StepSize())
	db.Close()
	statecfg.SetCommitmentV3(false)

	requireConvertRefusedBeforeWriting(t, dirs, "not folded while commitment history is present", "--v3")
	require.NoError(t, runCommitmentConvert(t, dirs, "--v3", "--no-domain"))
	statecfg.SetCommitmentV3(false)
	requireConvertRefusedBeforeWriting(t, dirs, "not folded while commitment history is present", "--v3", "--no-history")
}

func TestCommitmentConvertV3WithNothingToConvert(t *testing.T) {
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	require.NoError(t, app.DeleteStateSnapshots(app.DeleteStateSnapshotsArgs{Dirs: dirs, DomainNames: []string{"commitment"}}))
	before := snapshotTree(t, dirs.Snap)
	require.NotEmpty(t, before)
	for rel := range before {
		require.NotContains(t, rel, "-commitment.")
	}
	logs := captureCommandLogs(t)

	require.NoError(t, runCommitmentConvert(t, dirs, "--v3"))

	require.Contains(t, logs.String(), "no files needed conversion; no backup or promote performed")
	require.Equal(t, before, snapshotTree(t, dirs.Snap))
}
