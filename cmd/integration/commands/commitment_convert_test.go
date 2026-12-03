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
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	chaincfg "github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/ethconfig"
)

var integrationRoot = sync.OnceValue(RootCommand)

func unsetCommitmentV3Env(t *testing.T) {
	t.Helper()
	t.Setenv("COMMITMENT_V3", "")
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	require.NoError(t, os.Unsetenv("COMMITMENT_V3"))
	require.NoError(t, os.Unsetenv("ERIGON_COMMITMENT_V3"))
}

func TestOpenDBSelectsLegacyCommitmentFromDatadir(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() {
		datadirCli, chaindata = previousDatadir, previousChaindata
		openSnapshotOnce = sync.Once{}
	})

	restore := statecfg.SetCommitmentV3(false)
	db, dirs := dbWithV3State(t)
	db.Close()
	restore()
	statecfg.SetCommitmentV3(true)
	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	openSnapshotOnce = sync.Once{}

	opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
	require.NoError(t, err)
	t.Cleanup(opened.Close)
	require.False(t, statecfg.ExperimentalCommitmentV3)
	require.NoError(t, checkCommitmentTrieMatchesFiles())
}

func TestOpenDBSelectsV3CommitmentFromDatadir(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() {
		datadirCli, chaindata = previousDatadir, previousChaindata
		openSnapshotOnce = sync.Once{}
	})

	restore := statecfg.SetCommitmentV3(true)
	db, dirs := dbWithV3State(t)
	db.Close()
	restore()
	statecfg.SetCommitmentV3(false)
	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	openSnapshotOnce = sync.Once{}

	opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
	require.NoError(t, err)
	t.Cleanup(opened.Close)
	require.True(t, statecfg.ExperimentalCommitmentV3)
	require.NoError(t, checkCommitmentTrieMatchesFiles())
}

func TestOpenDBSelectsV3OnLegacyChaindataWithoutCommitmentFiles(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	previousDatadir, previousChaindata, previousReset := datadirCli, chaindata, reset
	previousClear, previousYes := clearCommitment, yes
	t.Cleanup(func() {
		datadirCli, chaindata, reset = previousDatadir, previousChaindata, previousReset
		clearCommitment, yes = previousClear, previousYes
		openSnapshotOnce = sync.Once{}
	})

	legacyChaindata := func(t *testing.T) datadir.Dirs {
		restore := statecfg.SetCommitmentV3(false)
		db, dirs := dbInDatadir(t)
		fillAccountState(t, db, 64, 5)
		db.Close()
		restore()
		statecfg.SetCommitmentV3(true)
		datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
		return dirs
	}
	openDBErr := func(dirs datadir.Dirs) error {
		openSnapshotOnce = sync.Once{}
		opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
		if err == nil {
			opened.Close()
		}
		return err
	}
	run := func(dirs datadir.Dirs, args ...string) error {
		reset, clearCommitment, yes = false, false, false
		openSnapshotOnce = sync.Once{}
		root := integrationRoot()
		root.SetArgs(append([]string{"--log.dir.disable", "--datadir", dirs.DataDir, "--chain", networkname.Test}, args...))
		return root.ExecuteContext(t.Context())
	}
	const hint = " holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '"

	t.Run("refused", func(t *testing.T) {
		dirs := legacyChaindata(t)
		require.ErrorContains(t, openDBErr(dirs), "chaindata "+dirs.Chaindata+hint+dirs.Chaindata+"'`); or select the legacy commitment trie with --experimental.commitment-v3=false (erigon seg and the other tools: ERIGON_COMMITMENT_V3=false, or COMMITMENT_V3=false where it is set)")
		require.True(t, statecfg.ExperimentalCommitmentV3, "commitment state in chaindata must not select the trie")
		require.ErrorContains(t, run(dirs, "stage_headers", "--reset"), hint)
		require.ErrorContains(t, run(dirs, "commitment", "rebuild", "--reset"), hint)

		execReset := resetWithoutChaindata(&cobra.Command{Use: "stage_exec", RunE: func(*cobra.Command, []string) error { return openDBErr(dirs) }})
		execReset.SetArgs(nil)
		reset = true
		require.NoError(t, execReset.ExecuteContext(t.Context()), "stage_exec --reset opens the chaindata it clears")
		reset = false
		require.ErrorContains(t, execReset.ExecuteContext(t.Context()), hint)
	})
	for _, args := range [][]string{{"commitment", "rebuild", "--clear-commitment", "--yes"}, {"reset_state"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			dirs := legacyChaindata(t)
			require.NoError(t, run(dirs, args...))
			require.NoError(t, openDBErr(dirs), "the command clears the commitment state of the other trie")
		})
	}
}

const commitmentRebuildGapPathEnv = "ERIGON_TEST_COMMITMENT_REBUILD_GAP_PATH"

func TestCommitmentRebuildGapHelperProcess(t *testing.T) {
	datadir := os.Getenv(commitmentRebuildGapPathEnv)
	if datadir == "" {
		return
	}
	root := integrationRoot()
	root.SetArgs([]string{"--log.dir.disable", "commitment", "rebuild", "--clear-commitment", "--yes", "--datadir", datadir, "--chain", networkname.Test})
	require.NoError(t, root.ExecuteContext(t.Context()))
}

func TestCommitmentRebuildGapCheckFollowsSelectedTrie(t *testing.T) {
	for _, tc := range []struct {
		name         string
		fixture      func(*testing.T) datadir.Dirs
		forceLegacy  bool
		wantExitCode bool
	}{
		{name: "v3", fixture: datadirWithCommitmentGap, wantExitCode: false},
		{name: "legacy", fixture: datadirWithCommitmentGap, forceLegacy: true, wantExitCode: true},
		{name: "legacy selected from datadir", fixture: datadirWithLegacyCommitmentGap, wantExitCode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := tc.fixture(t)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommitmentRebuildGapHelperProcess$")
			cmd.Env = slices.DeleteFunc(os.Environ(), func(value string) bool {
				return strings.HasPrefix(value, "COMMITMENT_V3=") ||
					strings.HasPrefix(value, "ERIGON_COMMITMENT_V3=") ||
					strings.HasPrefix(value, commitmentRebuildGapPathEnv+"=")
			})
			cmd.Env = append(cmd.Env, commitmentRebuildGapPathEnv+"="+dirs.DataDir)
			if tc.forceLegacy {
				cmd.Env = append(cmd.Env, "ERIGON_COMMITMENT_V3=false")
			}
			output, err := cmd.CombinedOutput()
			if tc.wantExitCode {
				require.Error(t, err, string(output))
				require.Contains(t, string(output), "gap between snapshot files and DB")
			} else {
				require.NoError(t, err, string(output))
			}
		})
	}
}

func TestCommitmentConvertNamesBareCommitmentV3(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Setenv("COMMITMENT_V3", "true")
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	err := runCommitmentConvert(t, dirs)
	require.ErrorContains(t, err, "COMMITMENT_V3=true")
	require.NotContains(t, err.Error(), "ERIGON_COMMITMENT_V3")
}

func datadirWithCommitmentGap(t *testing.T) datadir.Dirs {
	t.Helper()
	restore := statecfg.SetCommitmentV3(false)
	db, dirs := dbWithV3State(t)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	require.NoError(t, commitmentConvert(agg, t.Context(), log.New(), state.ConvertOpts{TargetV3: true, NoHistory: true}))
	agg.Close()
	statecfg.SetCommitmentV3(true)
	v3Agg, err := state.NewTest(dirs).Open(t.Context())
	require.NoError(t, err)
	require.NoError(t, v3Agg.OpenFolder(db))
	require.NoError(t, v3Agg.BuildMissedAccessors(t.Context(), db, 1))
	legacyAccessors, err := filepath.Glob(filepath.Join(dirs.Snap, "backup", "domains", "*-commitment.*.kvi"))
	require.NoError(t, err)
	require.NotEmpty(t, legacyAccessors)
	for _, accessor := range legacyAccessors {
		contents, err := os.ReadFile(accessor)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, filepath.Base(accessor)), contents, 0o644))
	}
	at := v3Agg.BeginFilesRo()
	files := at.Files(kv.CommitmentDomain)
	require.NotEmpty(t, files)
	source := files[len(files)-1].Fullpath()
	prunedTo := files[len(files)-1].EndRootNum() + 1
	at.Close()
	v3Agg.Close()
	db.Close()
	restore()
	require.FileExists(t, source)

	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	stat := &prune.Stat{TxTo: prunedTo}
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		cfg := statecfg.Schema.GetDomainCfg(kv.CommitmentDomain)
		return state.SavePruneValProgress(tx, cfg.ValuesTable, stat)
	}))
	rawDB.Close()
	return dirs
}

func datadirWithLegacyCommitmentGap(t *testing.T) datadir.Dirs {
	t.Helper()
	restore := statecfg.SetCommitmentV3(false)
	db, dirs := dbWithV3State(t)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	at := agg.BeginFilesRo()
	files := at.Files(kv.CommitmentDomain)
	require.NotEmpty(t, files)
	prunedTo := uint64(math.MaxUint64)
	stat := &prune.Stat{TxTo: prunedTo}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		cfg := statecfg.Schema.GetDomainCfg(kv.CommitmentDomain)
		return state.SavePruneValProgress(tx, cfg.ValuesTable, stat)
	}))
	require.ErrorContains(t, db.View(t.Context(), func(tx kv.Tx) error {
		return at.CheckFilesDBGap(tx)
	}), "gap between snapshot files and DB")
	at.Close()
	db.Close()
	restore()
	return dirs
}

func TestCommitmentConvertSelectsLegacyFilesBeforeModeCheck(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	dirs, _, _, _ := legacyDatadirWithoutChaindata(t)
	statecfg.SetCommitmentV3(true)

	require.NoError(t, runCommitmentConvert(t, dirs, "--squeeze=true"))
	requireCommitmentKVPrefix(t, dirs, "v2.1-")
}

func TestCommitmentConvertDoesNotOpenChaindataForFilesOnlySelection(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	restore := statecfg.SetCommitmentV3(true)
	db, dirs := dbWithV3State(t)
	db.Close()
	restore()
	statecfg.SetCommitmentV3(false)
	for _, dirPath := range []string{dirs.SnapDomain, dirs.SnapHistory} {
		files, err := filepath.Glob(filepath.Join(dirPath, "*-commitment.*"))
		require.NoError(t, err)
		for _, file := range files {
			require.NoError(t, dir.RemoveFile(file))
		}
	}
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Chaindata, "mdbx.lck")))

	_ = runCommitmentConvert(t, dirs, "--squeeze=true")
	require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.lck"))
}

func TestCommitmentVerifySelectsV3Files(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	restore := statecfg.SetCommitmentV3(true)
	db, dirs := dbWithV3State(t)
	db.Close()
	restore()
	statecfg.SetCommitmentV3(false)
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })
	datadirCli, verifyAsOf = dirs.DataDir, nil

	require.NoError(t, commitmentVerify(t.Context(), log.New()))
}

func TestCommitmentBranchRejectsCommitmentV3(t *testing.T) {
	previousCommitmentV3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(statecfg.SetCommitmentV3(previousCommitmentV3))
	unsetCommitmentV3Env(t)
	statecfg.SetCommitmentV3(true)
	db, dirs := dbWithV3State(t)
	db.Close()
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, dir.RemoveFile(f))
	}
	schema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = schema })
	statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)

	root := integrationRoot()
	root.SetArgs([]string{"--log.dir.disable", "commitment", "branch", "--datadir", dirs.DataDir, "--chain", networkname.Test})
	require.ErrorContains(t, root.ExecuteContext(t.Context()), "not supported on commitment v3")
}

func TestCommitmentBranchStopsProfilingOnError(t *testing.T) {
	root := integrationRoot()
	t.Cleanup(func() {
		branchPrefixFlag = ""
		cpu := root.PersistentFlags().Lookup("pprof.cpuprofile")
		_ = cpu.Value.Set("")
		cpu.Changed = false
	})
	root.SetArgs([]string{"--log.dir.disable", "--pprof.cpuprofile", filepath.Join(t.TempDir(), "cpu.out"), "commitment", "branch", "--datadir", t.TempDir(), "--chain", networkname.Test, "--prefix", "zz"})
	require.ErrorContains(t, root.ExecuteContext(t.Context()), "parsing prefix")
	require.ErrorContains(t, debug.Handler.StopCPUProfile(), "not in progress")
}

func TestCommitmentConvertReturnsErrors(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))
	unsetCommitmentV3Env(t)
	t.Cleanup(func() {
		convertSqueeze, convertNibblesV2, convertRestore, convertContinue, convertV3 = false, false, false, false, false
		convertNoDomain, convertNoHistory = false, false
		cmdCommitmentConvert.Flags().Lookup("squeeze").Changed = false
		cmdCommitmentConvert.Flags().Lookup("nibbles.v2").Changed = false
	})
	root := integrationRoot()
	root.SetArgs([]string{"--log.dir.disable", "commitment", "convert", "--datadir", t.TempDir(), "--chain", "mainnet", "--restore", "--continue"})
	require.ErrorContains(t, root.ExecuteContext(t.Context()), "--continue is mutually exclusive with --restore")

	convertRestore, convertContinue = false, false
	t.Setenv("ERIGON_COMMITMENT_V3", "true")
	statecfg.ExperimentalCommitmentV3 = true
	for _, mode := range [][]string{nil, {"--squeeze=true"}, {"--nibbles.v2=true"}} {
		root.SetArgs(append([]string{"--log.dir.disable", "commitment", "convert", "--datadir", t.TempDir(), "--chain", "mainnet"}, mode...))
		require.ErrorContains(t, root.ExecuteContext(t.Context()), "ERIGON_COMMITMENT_V3=true", mode)
	}

	statecfg.ExperimentalCommitmentV3, convertSqueeze, convertNibblesV2 = false, false, false
	cmdCommitmentConvert.Flags().Lookup("squeeze").Changed = false
	cmdCommitmentConvert.Flags().Lookup("nibbles.v2").Changed = false
	root.SetArgs([]string{"--log.dir.disable", "commitment", "convert", "--datadir", t.TempDir(), "--chain", "mainnet", "--v3", "--no-domain", "--no-history"})
	require.ErrorContains(t, root.ExecuteContext(t.Context()), "leave nothing to convert")
}

func TestCommitmentVerifyRejectsAsOfWithoutHistory(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })
	db, dirs := dbWithV3State(t)
	db.Close()
	datadirCli, verifyAsOf = dirs.DataDir, []uint{0}
	require.ErrorContains(t, commitmentVerify(t.Context(), log.New()), "history is disabled")
}

// verify reads the state files only: it runs without chaindata, and creates none.
func TestCommitmentVerifyRunsWithoutChaindata(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })
	db, dirs := dbWithV3State(t)
	db.Close()
	require.NoError(t, dir.RemoveAll(dirs.Chaindata))
	require.NoError(t, dir.RemoveAll(dirs.Tmp))
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, "salt-blocks.txt")), "verify opens no block files")

	datadirCli, verifyAsOf = dirs.DataDir, nil
	require.NoError(t, commitmentVerify(t.Context(), log.New()))
	require.NoDirExists(t, dirs.Chaindata)
}

func TestCommitmentVerifyNeedsStateSalt(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })
	db, dirs := dbWithV3State(t)
	db.Close()
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, "salt-state.txt")))

	datadirCli, verifyAsOf = dirs.DataDir, nil
	err := commitmentVerify(t.Context(), log.New())
	require.ErrorContains(t, err, "salt-state.txt")
	require.NotContains(t, err.Error(), "salt-blocks.txt")
}

func TestCommitmentVerifyChecksSnapshotFileVersions(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })
	db, dirs := dbWithV3State(t)
	db.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v1-accounts.0-1.kv"), nil, 0o600))

	datadirCli, verifyAsOf = dirs.DataDir, nil
	require.ErrorContains(t, commitmentVerify(t.Context(), log.New()), "incompatible with the current erigon version")
}

func TestCommitmentVerifyRejectsAsOfBelowHistory(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	statecfg.EnableHistoricalCommitment()
	previousDatadir, previousVerifyAsOf := datadirCli, verifyAsOf
	t.Cleanup(func() { datadirCli, verifyAsOf = previousDatadir, previousVerifyAsOf })

	db, dirs := dbWithV3State(t)
	checks, err := state.FoldCommitmentV3(t.Context(), db.(state.HasAgg).Agg().(*state.Aggregator), []uint64{math.MaxUint64}, nil)
	require.NoError(t, err)
	db.Close()
	var pruned []string
	for _, d := range []string{dirs.SnapHistory, dirs.SnapIdx, dirs.SnapAccessors} {
		files, err := filepath.Glob(filepath.Join(d, "*-commitment.*"))
		require.NoError(t, err)
		pruned = append(pruned, files...)
	}
	require.NotEmpty(t, pruned)
	for _, f := range pruned {
		require.NoError(t, dir.RemoveFile(f))
	}

	datadirCli = dirs.DataDir
	for _, asOf := range []uint64{1, checks[0].TxNum} {
		verifyAsOf = []uint{uint(asOf)}
		require.ErrorContains(t, commitmentVerify(t.Context(), log.New()), fmt.Sprintf("no commitment history covers txNum %d", asOf))
	}
}

func TestNewTemporalDBAllowsV3FilesWhenV3IsDisabled(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	db, dirs := dbWithV3State(t)
	db.Close()
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, dir.RemoveFile(f))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"), nil, 0o644))
	previousDatadir := datadirCli
	datadirCli = dirs.DataDir
	t.Cleanup(func() { datadirCli = previousDatadir })

	opened, err := newTemporalDB(t.Context(), mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen(), log.New())
	require.NoError(t, err)
	opened.Close()
}

func TestNewTemporalDBRejectsMixedCommitmentDomainFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	db, dirs := dbWithV3State(t)
	db.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"), nil, 0o644))

	requireNewTemporalDBError(t, dirs, "mixed major versions", statecfg.MixedCommitmentAdvice)
}

func TestNewTemporalDBRefusesOldSnapshotNames(t *testing.T) {
	db, dirs := dbWithV3State(t)
	db.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v1-accounts.0-1.kv"), nil, 0o644))

	requireNewTemporalDBError(t, dirs, "incompatible with the current erigon version")
}

func requireNewTemporalDBError(t *testing.T, dirs datadir.Dirs, wantErrs ...string) {
	t.Helper()
	previousDatadir := datadirCli
	datadirCli = dirs.DataDir
	t.Cleanup(func() { datadirCli = previousDatadir })
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer db.Close()
	_, err := newTemporalDB(t.Context(), db, log.New())
	for _, want := range wantErrs {
		require.ErrorContains(t, err, want)
	}
}

func TestIntegrationOpensCommitmentFilesAtTheirVersions(t *testing.T) {
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() {
		datadirCli, chaindata = previousDatadir, previousChaindata
		openSnapshotOnce = sync.Once{}
	})
	open := func(t *testing.T, dirs datadir.Dirs) error {
		t.Helper()
		datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
		openSnapshotOnce = sync.Once{}
		opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
		if err == nil {
			opened.Close()
		}
		return err
	}

	t.Run("v3 files, v3 off", func(t *testing.T) {
		unsetCommitmentV3Env(t)
		t.Setenv("ERIGON_COMMITMENT_V3", "false")
		t.Cleanup(statecfg.SetCommitmentV3(false))
		db, dirs := dbWithV3State(t)
		require.NoError(t, commitmentConvert(db.(state.HasAgg).Agg().(*state.Aggregator), t.Context(), log.New(), state.ConvertOpts{TargetV3: true, NoHistory: true}))
		db.Close()
		v3Files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "v3.0-commitment.*.kv"))
		require.NoError(t, err)
		require.NotEmpty(t, v3Files)

		require.NoError(t, open(t, dirs))
		require.ErrorContains(t, checkCommitmentTrieMatchesFiles(), "stage_exec --reset")
		require.NoError(t, state.CompleteExecReset(dirs, log.New()))
		require.ErrorContains(t, checkCommitmentTrieMatchesFiles(), "files are v3 and ERIGON_COMMITMENT_V3 is off")
	})

	t.Run("legacy files, v3 on", func(t *testing.T) {
		unsetCommitmentV3Env(t)
		t.Setenv("ERIGON_COMMITMENT_V3", "true")
		t.Cleanup(statecfg.SetCommitmentV3(false))
		db, dirs := dbWithV3State(t)
		db.Close()
		statecfg.SetCommitmentV3(true)

		require.ErrorContains(t, open(t, dirs), "chaindata "+dirs.Chaindata+" and the commitment files hold legacy commitment state, but the commitment v3 trie is selected: select the legacy commitment trie with --experimental.commitment-v3=false (erigon seg and the other tools: ERIGON_COMMITMENT_V3=false, or COMMITMENT_V3=false where it is set), or convert the files with `integration commitment convert --v3` and run `integration stage_exec --reset`")
		require.NoError(t, state.MatchCommitmentSchemaToFiles(dirs))
		require.ErrorContains(t, checkCommitmentTrieMatchesFiles(), "commitment v3 is enabled, but the datadir holds legacy commitment: convert it with `integration commitment convert --v3` first, or set ERIGON_COMMITMENT_V3=false to keep the legacy trie")
	})

	t.Run("v3 history, legacy domain, v3 off", func(t *testing.T) {
		unsetCommitmentV3Env(t)
		t.Setenv("ERIGON_COMMITMENT_V3", "false")
		dirs := legacyDatadirWithCommitmentHistory(t)
		require.NoError(t, runCommitmentConvert(t, dirs, "--v3", "--no-domain"))
		requireCommitmentKVPrefix(t, dirs, "v2.")
		statecfg.SetCommitmentV3(false)

		require.NoError(t, open(t, dirs))
		require.ErrorContains(t, checkCommitmentTrieMatchesFiles(), "history files are v3 and domain files are legacy")
	})
}

func TestCommitmentReadersRefuseV3FilesWhenV3IsDisabled(t *testing.T) {
	unsetCommitmentV3Env(t)
	t.Setenv("ERIGON_COMMITMENT_V3", "false")
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() {
		datadirCli, chaindata = previousDatadir, previousChaindata
		openSnapshotOnce = sync.Once{}
	})
	db, dirs := dbWithV3State(t)
	require.NoError(t, commitmentConvert(db.(state.HasAgg).Agg().(*state.Aggregator), t.Context(), log.New(), state.ConvertOpts{TargetV3: true, NoHistory: true}))
	db.Close()
	require.NoError(t, state.CompleteExecReset(dirs, log.New()))
	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	openSnapshotOnce = sync.Once{}
	opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
	require.NoError(t, err)
	t.Cleanup(opened.Close)

	require.ErrorContains(t, printCommitment(opened, t.Context()), "files are v3 and ERIGON_COMMITMENT_V3 is off")
	require.ErrorContains(t, requestDomains(opened, t.Context(), kv.AccountsDomain.String(), nil, log.New()), "files are v3 and ERIGON_COMMITMENT_V3 is off")
}

func TestCommitmentConvertLegacyRestoreKeepsExecution(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() { datadirCli, chaindata = previousDatadir, previousChaindata })

	db, dirs := dbWithV3State(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 100)
	}))
	require.NoError(t, commitmentConvert(db.(state.HasAgg).Agg().(*state.Aggregator), t.Context(), log.New(), state.ConvertOpts{TargetSqueeze: true}))
	db.Close()

	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	require.NoError(t, commitmentRestore(t.Context(), log.New()))

	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer rawDB.Close()
	require.NoError(t, rawDB.View(t.Context(), func(tx kv.Tx) error {
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		require.NoError(t, err)
		require.Equal(t, uint64(100), progress)
		return nil
	}))
}

func TestCommitmentConvertRestoreLeavesExecutionUnchanged(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() { datadirCli, chaindata = previousDatadir, previousChaindata })

	db, dirs := dbWithV3State(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 100)
	}))
	db.Close()
	backupDir := filepath.Join(dirs.Snap, "backup", "domains")
	require.NoError(t, os.MkdirAll(backupDir, 0o755))
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		require.NoError(t, os.Rename(f, filepath.Join(backupDir, filepath.Base(f))))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-2.kv"), nil, 0o644))

	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	require.NoError(t, commitmentRestore(t.Context(), log.New()))
	require.NoDirExists(t, backupDir)

	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer rawDB.Close()
	var progress uint64
	require.NoError(t, rawDB.View(t.Context(), func(tx kv.Tx) error {
		progress, err = stages.GetStageProgress(tx, stages.Execution)
		return err
	}))
	require.Equal(t, uint64(100), progress)
}

func TestCommitmentConvertRestoreRetryLeavesExecutionUnchanged(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() { datadirCli, chaindata = previousDatadir, previousChaindata })

	db, dirs := dbWithV3State(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 100)
	}))
	db.Close()
	backupDir := filepath.Join(dirs.Snap, "backup", "domains")
	require.NoError(t, os.MkdirAll(backupDir, 0o755))
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		require.NoError(t, os.Rename(f, filepath.Join(backupDir, filepath.Base(f))))
	}
	v3File := filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-2.kv")
	require.NoError(t, os.WriteFile(v3File, nil, 0o644))
	blocked := filepath.Join(dirs.SnapDomain, filepath.Base(files[len(files)-1]))
	require.NoError(t, os.Mkdir(blocked, 0o755))
	blocker := filepath.Join(blocked, "blocker")
	require.NoError(t, os.WriteFile(blocker, nil, 0o644))

	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	require.ErrorContains(t, commitmentRestore(t.Context(), log.New()), "restore mv")
	require.NoFileExists(t, v3File)
	require.FileExists(t, filepath.Join(backupDir, filepath.Base(blocked)))
	require.NoError(t, dir.RemoveFile(blocker))
	require.NoError(t, dir.RemoveFile(blocked))
	require.NoError(t, commitmentRestore(t.Context(), log.New()))

	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer rawDB.Close()
	require.NoError(t, rawDB.View(t.Context(), func(tx kv.Tx) error {
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		require.NoError(t, err)
		require.Equal(t, uint64(100), progress)
		return nil
	}))
}

func dbWithV3StateRoots(t *testing.T, addrs uint64, skipCommitment ...uint64) (kv.TemporalRwDB, datadir.Dirs, []common.Hash) {
	t.Helper()
	db, dirs := dbInDatadir(t)
	agg, roots := fillAccountState(t, db, 64, addrs, skipCommitment...)
	require.NoError(t, agg.BuildFiles(db, 48, math.MaxUint64))
	return db, dirs, roots
}

func dbInDatadir(t *testing.T) (kv.TemporalRwDB, datadir.Dirs) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	t.Cleanup(rawDB.Close)
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteDBSchemaVersion(tx); err != nil {
			return err
		}
		if err := rawdb.WriteCanonicalHash(tx, common.Hash{}, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, common.Hash{}, chaincfg.TestChainOsakaConfig)
	}))
	snapCfg := ethconfig.Defaults.Snapshot
	snapCfg.ChainName = networkname.Test
	blockSnapshots := blocksnapshots.NewRoSnapshots(snapCfg, dirs.Snap, log.Root())
	require.NoError(t, blockSnapshots.OpenFolder())
	t.Cleanup(blockSnapshots.Close)
	stateSnapshots := state.NewTest(dirs).StepSize(16).MustOpen(t.Context())
	t.Cleanup(stateSnapshots.Close)
	salt := []byte{0, 0, 0, 0}
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-blocks.txt"), salt, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-state.txt"), salt, 0o644))
	db, err := temporal.New(rawDB, stateSnapshots, blockSnapshots)
	require.NoError(t, err)
	require.NoError(t, db.OpenStateSnapshots(t.Context()))
	t.Cleanup(db.Close)
	return db, dirs
}

func dbWithV3State(t *testing.T) (kv.TemporalRwDB, datadir.Dirs) {
	t.Helper()
	db, dirs, _ := dbWithV3StateRoots(t, 5)
	return db, dirs
}

func TestResetExecClearsPendingExecReset(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousDatadir, previousChaindata := datadirCli, chaindata
	t.Cleanup(func() { datadirCli, chaindata = previousDatadir, previousChaindata })

	db, dirs := dbWithV3State(t)
	db.Close()
	datadirCli, chaindata = dirs.DataDir, dirs.Chaindata
	backupDir := filepath.Join(dirs.Snap, "backup", "domains")
	require.NoError(t, os.MkdirAll(backupDir, 0o755))
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, os.Rename(f, filepath.Join(backupDir, filepath.Base(f))))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-2.kv"), nil, 0o644))
	require.NoError(t, commitmentRestore(t.Context(), log.New()))
	require.ErrorContains(t, state.CheckExecResetDone(dirs), "stage_exec --reset")

	clearsCommitmentState = true
	t.Cleanup(func() { clearsCommitmentState = false })
	openSnapshotOnce = sync.Once{}
	opened, err := openDB(t.Context(), dbCfg(dbcfg.ChainDB, dirs.Chaindata), false, log.New())
	require.NoError(t, err)
	defer opened.Close()
	require.NoError(t, resetExec(t.Context(), opened, dirs, log.New()))
	require.NoError(t, state.CheckExecResetDone(dirs))
}

func TestCheckCommitmentTrieMatchesFilesRefusesPendingExecReset(t *testing.T) {
	previousDatadir := datadirCli
	t.Cleanup(func() { datadirCli = previousDatadir })
	dirs := datadir.New(t.TempDir())
	datadirCli = dirs.DataDir
	require.NoError(t, os.MkdirAll(filepath.Join(dirs.Snap, "backup"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "backup", ".exec_reset_pending"), nil, 0o644))

	require.ErrorContains(t, checkCommitmentTrieMatchesFiles(), "stage_exec --reset")
}
