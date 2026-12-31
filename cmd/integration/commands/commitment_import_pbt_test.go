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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	dbtemporal "github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

func TestImportPBTUsesOnlySnapshotInput(t *testing.T) {
	require.NotNil(t, cmdCommitmentImportPBT.Flags().Lookup("snapshot"))
	require.Nil(t, cmdCommitmentImportPBT.Flags().Lookup("preimages"), "import-pbt must not require preimages")
	require.Nil(t, cmdCommitmentImportPBT.Flags().Lookup("block"), "import-pbt must not require a block hash")
}

func TestImportPBTReadsHexCheckpointFromDatabaseWhenFilesLag(t *testing.T) {
	selectPBTHexCommandSuite(t)
	fixture, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	require.NoError(t, fixture.Tester.InsertChain(fixture.Chain.Slice(0, 2)))
	buildPBTAcceptanceFilesAt(t, fixture, 6)
	settings, err := dbstate.ReadErigonDBSettings(fixture.Tester.Dirs)
	require.NoError(t, err)
	rawDB := dbCfg(dbcfg.ChainDB, fixture.Tester.Dirs.Chaindata).MustOpen()
	defer rawDB.Close()
	block, txNum, err := readPBTImportHexCheckpoint(t.Context(), fixture.Tester.Dirs, rawDB, settings, log.New())
	require.NoError(t, err)
	require.Equal(t, uint64(2), block)
	require.Equal(t, uint64(7), txNum)
}

func TestImportPBTEndToEndWhenFilesReachCheckpoint(t *testing.T) {
	fixture := newPBTImportFixture(t)
	before := snapshotTree(t, fixture.dataDir)
	require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()))
	block, txNum := readPBTImportCheckpoint(t, fixture.dataDir)
	require.Equal(t, uint64(2), block)
	require.Equal(t, uint64(7), txNum)
	after := snapshotTree(t, fixture.dataDir)
	for path, value := range before {
		if strings.Contains(path, "accounts") || strings.Contains(path, "storage") || strings.Contains(path, "code") {
			require.Equal(t, value, after[path], "import must not rewrite state-domain file %s", path)
		}
	}
}

func TestImportPBTAllowsDevChainWithEmptyStoredChainName(t *testing.T) {
	fixture := newPBTImportFixture(t)
	setPBTImportChainName(t, fixture.dataDir, "")
	require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "dev", log.New()))
}

func TestPBTImportUnknownChainOmitsStageExecRemedy(t *testing.T) {
	t.Run("dev", func(t *testing.T) {
		err := pbtImportProgressError(4, pbtImportMeta{Block: 3}, "/node", "dev")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "stage_exec")
		require.Contains(t, err.Error(), "cannot be loaded by integration")
	})
	t.Run("mainnet", func(t *testing.T) {
		err := pbtImportProgressError(4, pbtImportMeta{Block: 3}, "/node", "mainnet")
		require.Error(t, err)
		require.Contains(t, err.Error(), "stage_exec --datadir=/node --block=4 --chain=mainnet")
	})
}

func TestImportPBTUsesDatadirScratch(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v3=%t", v3), func(t *testing.T) {
			fixture := newPBTImportFixture(t)
			dirs := datadir.Open(fixture.dataDir)
			unknown := filepath.Join(dirs.Snap, ".import-pbt-unknown")
			kept := []string{filepath.Join(dirs.Snap, ".import-pbt", "keep"), filepath.Join(unknown, "keep")}
			for _, path := range kept {
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				require.NoError(t, os.WriteFile(path, []byte(path), 0o644))
			}
			requireKept := func() {
				t.Helper()
				for _, path := range kept {
					data, err := os.ReadFile(path)
					require.NoError(t, err)
					require.Equal(t, path, string(data))
				}
			}
			stages := func() []string {
				t.Helper()
				found, err := filepath.Glob(filepath.Join(dirs.Snap, ".import-pbt-*"))
				require.NoError(t, err)
				return found
			}
			missing := filepath.Join(t.TempDir(), "missing")
			tmpFile := filepath.Join(t.TempDir(), "tmp-file")
			require.NoError(t, os.WriteFile(tmpFile, nil, 0o644))
			t.Setenv("TMPDIR", tmpFile)
			statecfg.SetCommitmentV3(v3)

			require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, missing, "", log.New()), "read metadata")
			requireKept()

			require.ErrorContains(t, importPBTWithHook(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New(), func(at string) error {
				if at != "staging-built" {
					return nil
				}
				found := stages()
				require.Len(t, found, 2)
				for _, stage := range found {
					if stage != unknown {
						require.DirExists(t, filepath.Join(stage, "snapshots"))
						require.NoDirExists(t, filepath.Join(stage, "snapshots", filepath.Base(unknown)))
					}
				}
				return errors.New("injected staging failure")
			}), "injected staging failure")
			requireKept()
			require.Equal(t, []string{unknown}, stages())

			require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()))
			requireKept()
			require.Equal(t, []string{unknown}, stages())
		})
	}
}

func TestImportPBTRejectsPreCancunCheckpoint(t *testing.T) {
	later := uint64(math.MaxUint64)
	for _, test := range []struct {
		name       string
		cancunTime *uint64
	}{
		{name: "scheduled later", cancunTime: &later},
		{name: "unscheduled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newPBTImportFixture(t)
			setPBTChainCancunTime(t, datadir.Open(fixture.dataDir), 2, test.cancunTime)
			before := snapshotTree(t, fixture.dataDir)
			require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()), "before Cancun")
			require.Equal(t, before, snapshotTree(t, fixture.dataDir))
		})
	}
}

func TestImportPBTRefusesLockedDatadirWithoutMutation(t *testing.T) {
	fixture := newPBTImportFixture(t)
	dirs := datadir.Open(fixture.dataDir)
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	defer unlock()
	before := snapshotTree(t, fixture.dataDir)
	err = importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
	require.ErrorIs(t, err, datadir.ErrDataDirLocked)
	require.Equal(t, before, snapshotTree(t, fixture.dataDir))
}

func interruptPBTImport(t *testing.T, fixture pbtImportFixture, at string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportPBTInterruptHelperProcess$", "-test.v")
	command.Env = append(os.Environ(),
		"GO_WANT_IMPORT_PBT_INTERRUPT_HELPER=1",
		"IMPORT_PBT_DATADIR="+fixture.dataDir,
		"IMPORT_PBT_SNAPSHOT="+fixture.snapshot,
		"IMPORT_PBT_INTERRUPT_AT="+at,
	)
	output, err := command.CombinedOutput()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "%s", output)
	require.Equal(t, 17, exitErr.ExitCode(), "%s", output)
}

func TestImportPBTInterruptHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_IMPORT_PBT_INTERRUPT_HELPER") != "1" {
		return
	}
	at := os.Getenv("IMPORT_PBT_INTERRUPT_AT")
	hook := func(step string) error {
		if step == at {
			os.Exit(17)
		}
		return nil
	}
	_ = importPBTWithHook(t.Context(), os.Getenv("IMPORT_PBT_DATADIR"), os.Getenv("IMPORT_PBT_SNAPSHOT"), "", log.New(), hook)
}

func runPBTImportCommand(t *testing.T, fixture pbtImportFixture) ([]byte, error) {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportPBTCommandHelperProcess$", "-test.v")
	command.Env = append(os.Environ(),
		"GO_WANT_IMPORT_PBT_COMMAND_HELPER=1",
		"IMPORT_PBT_DATADIR="+fixture.dataDir,
		"IMPORT_PBT_SNAPSHOT="+fixture.snapshot,
	)
	return command.CombinedOutput()
}

func TestImportPBTRecoveryRejectsMissingMovedFile(t *testing.T) {
	fixture := newPBTImportFixture(t)
	interruptPBTImport(t, fixture, "settings-written")
	dirs := datadir.Open(fixture.dataDir)
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment-bin.*.kv"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	require.NoError(t, dir.RemoveFile(files[0]))
	err = importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
	require.ErrorContains(t, err, "rerun import-pbt")
	require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()))
	settings, err := dbstate.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	require.Equal(t, dbstate.TrieVariantHexBin, settings.TrieVariantName())
	remaining, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment-bin.*.kv"))
	require.NoError(t, err)
	require.NotEmpty(t, remaining)
}

func TestImportPBTRecoveryRejectsCorruptMarker(t *testing.T) {
	fixture := newPBTImportFixture(t)
	setPBTImportChainName(t, fixture.dataDir, "mainnet")
	interruptPBTImport(t, fixture, "settings-written")
	dirs := datadir.Open(fixture.dataDir)
	require.NoError(t, os.WriteFile(dbstate.PBTImportMarkerPath(dirs), []byte("{"), 0o644))
	output, err := runPBTImportCommand(t, fixture)
	require.Error(t, err)
	require.Contains(t, string(output), "--chain=mainnet")
	_, err = os.Stat(dbstate.PBTImportMarkerPath(dirs))
	require.ErrorIs(t, err, os.ErrNotExist)
	output, err = runPBTImportCommand(t, fixture)
	require.NoError(t, err, "%s", output)
}

func pbtImportBinFiles(t *testing.T, dirs datadir.Dirs) []string {
	t.Helper()
	binFiles := make([]string, 0)
	require.NoError(t, filepath.WalkDir(dirs.Snap, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.Contains(entry.Name(), "commitment-bin") {
			binFiles = append(binFiles, path)
		}
		return nil
	}))
	return binFiles
}

func TestImportPBTRecoveryRemovesMovedFilesFromCorruptMarker(t *testing.T) {
	fixture := newPBTImportFixture(t)
	setPBTImportChainName(t, fixture.dataDir, "mainnet")
	interruptPBTImport(t, fixture, "files-moved")
	dirs := datadir.Open(fixture.dataDir)
	require.NotEmpty(t, pbtImportBinFiles(t, dirs))
	require.NoError(t, os.WriteFile(dbstate.PBTImportMarkerPath(dirs), []byte("{"), 0o644))
	_, err := runPBTImportCommand(t, fixture)
	require.Error(t, err)
	require.Empty(t, pbtImportBinFiles(t, dirs))
	_, err = os.Stat(dbstate.PBTImportMarkerPath(dirs))
	require.ErrorIs(t, err, os.ErrNotExist)
	output, err := runPBTImportCommand(t, fixture)
	require.NoError(t, err, "%s", output)
}

func TestImportPBTRecoveryKeepsFilesWhenSettingsAreUnreadable(t *testing.T) {
	fixture := newPBTImportFixture(t)
	require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()))
	dirs := datadir.Open(fixture.dataDir)
	markerPath := dbstate.PBTImportMarkerPath(dirs)
	require.NoError(t, os.WriteFile(markerPath, []byte("{"), 0o644))
	settingsPath := filepath.Join(dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE)
	backupPath := settingsPath + ".backup"
	require.NoError(t, os.Rename(settingsPath, backupPath))
	require.NoError(t, os.Mkdir(settingsPath, 0o755))
	t.Cleanup(func() {
		_ = dir.RemoveAll(settingsPath)
		_ = os.Rename(backupPath, settingsPath)
	})
	before := snapshotTree(t, fixture.dataDir)
	err := importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
	require.Error(t, err)
	require.Equal(t, before, snapshotTree(t, fixture.dataDir))
	_, err = os.Stat(markerPath)
	require.NoError(t, err)
	binFiles, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment-bin.*"))
	require.NoError(t, err)
	require.Len(t, binFiles, 16)
}

func TestImportPBTRecoveryKeepsMarkerWhenFileCleanupFails(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapDomain, 0o755))
	file := filepath.Join(dirs.SnapDomain, "v3.0-commitment-bin.0-1.kv")
	require.NoError(t, os.WriteFile(file, nil, 0o644))
	variant := dbstate.TrieVariantHexBin
	previousVariant := dbstate.TrieVariantHex
	hash := commitment.PBinHashBlake3
	marker := &dbstate.PBTImportMarker{
		SnapshotPath:     "/tmp/snapshot",
		SnapshotHash:     "digest",
		Files:            []string{"domain/v3.0-commitment-bin.0-1.kv"},
		Settings:         &dbstate.ErigonDBSettings{TrieVariant: &variant, TrieHash: &hash},
		PreviousSettings: &dbstate.ErigonDBSettings{TrieVariant: &previousVariant},
	}
	require.NoError(t, dbstate.WritePBTImportMarker(dirs, marker))
	sidecar := file + ".torrent"
	require.NoError(t, os.Mkdir(sidecar, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sidecar, "keep"), nil, 0o644))
	require.ErrorContains(t, recoverPBTImportSettings(dirs, marker.Settings, marker), sidecar)
	got, err := dbstate.ReadPBTImportMarker(dirs)
	require.NoError(t, err)
	require.Equal(t, marker, got)
}

func TestImportPBTMainFlowKeepsMarkerWhenFileCleanupFails(t *testing.T) {
	fixture := newPBTImportFixture(t)
	dirs := datadir.Open(fixture.dataDir)
	hook := func(step string) error {
		if step != "files-moved" {
			return nil
		}
		files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment-bin.*.kv"))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		require.NoError(t, dir.RemoveFile(files[0]))
		require.NoError(t, os.Mkdir(files[0], 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(files[0], "keep"), nil, 0o644))
		return errors.New("injected files-moved failure")
	}
	require.Error(t, importPBTWithHook(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New(), hook))
	_, err := os.Stat(dbstate.PBTImportMarkerPath(dirs))
	require.NoError(t, err)
}

func TestImportPBTMainFlowKeepsMarkerWhenMoveFails(t *testing.T) {
	fixture := newPBTImportFixture(t)
	moveCount := 0
	move := func(source, destination string) error {
		moveCount++
		if moveCount == 2 {
			return errors.New("injected move failure")
		}
		return os.Rename(source, destination)
	}
	err := importPBTWithHooks(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New(), nil, move)
	require.ErrorContains(t, err, "injected move failure")
	require.GreaterOrEqual(t, moveCount, 2)
	_, err = os.Stat(dbstate.PBTImportMarkerPath(datadir.Open(fixture.dataDir)))
	require.NoError(t, err)
}

func setPBTImportChainName(t *testing.T, dataDir, chainName string) {
	t.Helper()
	dirs := datadir.Open(dataDir)
	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		genesisHash, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		config, err := rawdb.ReadChainConfig(tx, genesisHash)
		if err != nil {
			return err
		}
		config.ChainName = chainName
		return rawdb.WriteChainConfig(tx, genesisHash, config)
	}))
}

func TestImportPBTRecoveryRemedyRunsInFreshProcess(t *testing.T) {
	fixture := newPBTImportFixture(t)
	interruptPBTImport(t, fixture, "settings-written")
	dirs := datadir.Open(fixture.dataDir)
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment-bin.*.kv"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	require.NoError(t, dir.RemoveFile(files[0]))
	err = importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
	require.ErrorContains(t, err, "integration commitment import-pbt --datadir=")
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportPBTHelperProcess$", "-test.v")
	command.Env = append(os.Environ(),
		"GO_WANT_IMPORT_PBT_HELPER=1",
		"IMPORT_PBT_DATADIR="+fixture.dataDir,
		"IMPORT_PBT_SNAPSHOT="+fixture.snapshot,
	)
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func TestImportPBTHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_IMPORT_PBT_HELPER") != "1" {
		return
	}
	err := importPBT(t.Context(), os.Getenv("IMPORT_PBT_DATADIR"), os.Getenv("IMPORT_PBT_SNAPSHOT"), "", log.New())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func TestImportPBTCommandHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_IMPORT_PBT_COMMAND_HELPER") != "1" {
		return
	}
	root := RootCommand()
	root.SetArgs([]string{
		"commitment", "import-pbt",
		"--datadir", os.Getenv("IMPORT_PBT_DATADIR"),
		"--chain", "mainnet",
		"--snapshot", os.Getenv("IMPORT_PBT_SNAPSHOT"),
	})
	if err := root.ExecuteContext(t.Context()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func TestImportPBTHexCheckpointMismatchRefusesProductionPath(t *testing.T) {
	fixture := newPBTImportFixture(t)
	overwritePBTImportHexCheckpoint(t, fixture.dataDir, 1, 6, 8)
	before := snapshotTree(t, fixture.dataDir)
	err := importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
	require.ErrorContains(t, err, "hex commitment checkpoint")
	require.Equal(t, before, snapshotTree(t, fixture.dataDir))
}

func TestImportPBTReplacesConvertAndAttachWithFilesBeforeCheckpoint(t *testing.T) {
	selectPBTHexCommandSuite(t)
	source, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	require.NoError(t, source.Tester.InsertChain(source.Chain.Slice(0, 2)))
	buildPBTAcceptanceFilesAt(t, source, 6)
	sourceDB := reopenPBTChain(t, source, 1, false)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	output := exportPBTAcceptance(t, sourceDB.DB, source)
	sourceDB.Close()
	converted := filepath.Join(t.TempDir(), "converted")
	require.NoError(t, convertPBT(t.Context(), source.Tester.Dirs.DataDir, converted, true, "", log.New()))
	convertedSettings, err := dbstate.ReadErigonDBSettings(datadir.Open(converted))
	require.NoError(t, err)
	_, convertedTx, convertedPoint, err := convertedSettings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, convertedPoint)
	require.Less(t, convertedTx, uint64(7), "convert-pbt must use the file frontier below the export checkpoint")
	statecfg.BinCommitmentHash = ""
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashKeccak))
	target := replayPBTHexChain(t, 2)
	buildPBTAcceptanceFilesAt(t, target, 6)
	convertedTarget := replayPBTHexChain(t, 2)
	copyPBTStateSalt(t, source, convertedTarget)
	buildPBTAcceptanceFilesAt(t, convertedTarget, 6)
	resetPBTAcceptanceExecution(t, convertedTarget)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	require.NoError(t, attachPBT(t.Context(), convertedTarget.Tester.Dirs.DataDir, converted, "", log.New()))
	selectPBTCommandSuite(t)
	convertedReopened := reopenPBTChain(t, convertedTarget, 1, true)
	require.NoError(t, convertedReopened.ReExecuteTo(t.Context(), convertedTarget.Chain.TopBlock.NumberU64()))
	convertedRaw := convertedReopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	t.Cleanup(convertedReopened.Close)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	target.Tester.Close()
	releasePBTDatadirLock(t, target.Tester.Dirs)
	before := snapshotTree(t, target.Tester.Dirs.DataDir)
	fixture := pbtImportFixture{dataDir: target.Tester.Dirs.DataDir, snapshot: filepath.Join(output, "pbt-snapshot.bin")}
	failImport := func(at, message string) {
		t.Helper()
		hook := func(step string) error {
			if step == at {
				return errors.New(message)
			}
			return nil
		}
		require.ErrorContains(t, importPBTWithHook(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New(), hook), message)
	}
	failImport("staging-built", "test staging failure")
	require.Equal(t, before, snapshotTree(t, fixture.dataDir), "staging failure must not change the target")
	beforeMove := snapshotTree(t, fixture.dataDir)
	failImport("files-moved", "test move failure")
	require.Equal(t, beforeMove, snapshotTree(t, fixture.dataDir), "move failure must not change the target")
	dirs := target.Tester.Dirs
	beforeWrite := snapshotTree(t, dirs.Snap)
	rows := countPBTImportRows(t, dirs.Chaindata, kv.TblCommitmentBinVals)
	failImport("before-settings", "test settings failure")
	require.Equal(t, beforeWrite, snapshotTree(t, dirs.Snap), "settings failure must not change snapshot files")
	require.Equal(t, rows, countPBTImportRows(t, dirs.Chaindata, kv.TblCommitmentBinVals), "settings failure must remove the checkpoint row")
	interruptPBTImport(t, fixture, "files-moved")
	require.FileExists(t, dbstate.PBTImportMarkerPath(datadir.Open(target.Tester.Dirs.DataDir)))
	require.NoError(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()))
	after := snapshotTree(t, target.Tester.Dirs.DataDir)
	require.NotEqual(t, before, after)
	for path, value := range before {
		if strings.Contains(path, "accounts") || strings.Contains(path, "storage") || strings.Contains(path, "code") {
			require.Equal(t, value, after[path], "import must not rewrite state-domain file %s", path)
		}
	}
	settings, err := dbstate.ReadErigonDBSettings(target.Tester.Dirs)
	require.NoError(t, err)
	require.Equal(t, dbstate.TrieVariantHexBin, settings.TrieVariantName())
	require.Equal(t, commitment.PBinHashBlake3, settings.TrieHashName())
	gotBlock, gotTx := readPBTImportCheckpoint(t, target.Tester.Dirs.DataDir)
	require.Equal(t, uint64(2), gotBlock, "import must write the bin checkpoint block")
	require.Equal(t, uint64(7), gotTx, "import must write the bin checkpoint txNum")
	binFiles, err := filepath.Glob(filepath.Join(target.Tester.Dirs.SnapDomain, "*-commitment-bin.*.kv"))
	require.NoError(t, err)
	require.NotEmpty(t, binFiles, "import must write commitment-bin files")
	require.Equal(t, readPBTFilesRoot(t, converted), readPBTFilesRoot(t, target.Tester.Dirs.DataDir), "import rows must equal convert-pbt rows")

	selectPBTCommandSuite(t)
	dual := newPBTTestChain(t, false, true)
	reopened := reopenPBTChain(t, target, 1, true)
	importedRaw := reopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	dualRaw := dual.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	importedAtExport := readPBTShadowRoot(t, importedRaw, target.Chain.Blocks[1].Hash(), 2)
	dualAtExport := readPBTShadowRoot(t, dualRaw, dual.Chain.Blocks[1].Hash(), 2)
	require.Equal(t, dualAtExport, importedAtExport, "imported bin shadow at the export block")
	for block := uint64(3); block <= target.Chain.TopBlock.NumberU64(); block++ {
		require.NoError(t, reopened.ReExecuteTo(t.Context(), block))
		importedRoot := readPBTShadowRoot(t, importedRaw, target.Chain.Blocks[block-1].Hash(), block)
		dualRoot := readPBTShadowRoot(t, dualRaw, dual.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, dualRoot, importedRoot, "imported bin shadow at block %d", block)
		convertedRoot := readPBTShadowRoot(t, convertedRaw, convertedTarget.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, dualRoot, convertedRoot, "converted and attached bin shadow at block %d", block)
	}
	reopened.Close()
}

func TestImportPBTMatchesConvertAndAttachWithStepSizedFiles(t *testing.T) {
	selectPBTHexCommandSuite(t)
	txCounts := []int{1, 1, 1, 1, 1, 1, 2, 0, 1, 1, 1, 1, 1, 1}
	newChain := func() *execmoduletester.PBTAcceptanceChain {
		t.Helper()
		source, err := execmoduletester.NewPBTAcceptanceChainWithTxCounts(t, false, false, 8, 4, txCounts)
		require.NoError(t, err)
		require.NoError(t, source.Tester.InsertChain(source.Chain))
		require.NoError(t, rawdbreset.ResetExec(t.Context(), source.Tester.DB))
		require.NoError(t, source.Tester.ReExecuteTo(t.Context(), 7))
		return source
	}
	source := newChain()
	buildPBTAcceptanceFilesAt(t, source, 23)
	sourceDB := reopenPBTChain(t, source, 8, false)
	require.NoError(t, sourceDB.ReExecuteTo(t.Context(), 9))
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	exportDir := exportPBTAcceptance(t, sourceDB.DB, source)
	sourceDB.Close()
	convertedDir := filepath.Join(t.TempDir(), "converted")
	require.NoError(t, convertPBT(t.Context(), source.Tester.Dirs.DataDir, convertedDir, true, "", log.New()))
	convertedSettings, err := dbstate.ReadErigonDBSettings(datadir.Open(convertedDir))
	require.NoError(t, err)
	conversionBlock, conversionTx, ok, err := convertedSettings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(8), convertedSettings.StepSize)
	require.Equal(t, uint64(7), conversionBlock)
	require.Equal(t, uint64(23), conversionTx)

	selectPBTHexCommandSuite(t)
	convertedTarget := newChain()
	copyPBTStateSalt(t, source, convertedTarget)
	buildPBTAcceptanceFilesAt(t, convertedTarget, 23)
	resetPBTAcceptanceExecution(t, convertedTarget)
	convertedTarget.Tester.Close()
	selectPBTCommandSuite(t)
	require.NoError(t, attachPBT(t.Context(), convertedTarget.Tester.Dirs.DataDir, convertedDir, "", log.New()))
	attachedSettings, attachedErr := dbstate.ReadErigonDBSettings(convertedTarget.Tester.Dirs)
	require.NoError(t, attachedErr)
	require.Equal(t, dbstate.TrieVariantHexBin, attachedSettings.TrieVariantName())
	convertedReopened := reopenPBTChain(t, convertedTarget, 8, true)
	require.NoError(t, convertedReopened.ReExecuteTo(t.Context(), 14))
	defer convertedReopened.Close()

	selectPBTHexCommandSuite(t)
	imported := newChain()
	buildPBTAcceptanceFilesAt(t, imported, 23)
	importedAtX := reopenPBTChain(t, imported, 8, false)
	require.NoError(t, importedAtX.ReExecuteTo(t.Context(), 9))
	importedAtX.Close()
	imported.Tester.Close()
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	require.NoError(t, importPBT(t.Context(), imported.Tester.Dirs.DataDir, filepath.Join(exportDir, "pbt-snapshot.bin"), "", log.New()))
	selectPBTCommandSuite(t)
	importedReopened := reopenPBTChain(t, imported, 8, true)
	defer importedReopened.Close()
	convertedRaw := convertedReopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	importedRaw := importedReopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	for block := uint64(9); block <= 14; block++ {
		if block > 9 {
			require.NoError(t, importedReopened.ReExecuteTo(t.Context(), block))
		}
		convertedRoot := readPBTShadowRoot(t, convertedRaw, convertedTarget.Chain.Blocks[block-1].Hash(), block)
		importedRoot := readPBTShadowRoot(t, importedRaw, imported.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, convertedRoot, importedRoot, "step-sized import shadow at block %d", block)
	}
}

func TestImportPBTRefusalsLeaveDatadirUnchanged(t *testing.T) {
	selectPBTHexCommandSuite(t)
	fixture := newPBTImportFixture(t)
	originalMeta, err := os.ReadFile(fixture.metaPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, os.WriteFile(fixture.metaPath, originalMeta, 0o644)) }()

	attempt := func(name string, mutate func(*pbtImportMeta), want string) {
		t.Run(name, func(t *testing.T) {
			var meta pbtImportMeta
			require.NoError(t, json.Unmarshal(originalMeta, &meta))
			mutate(&meta)
			data, marshalErr := json.Marshal(meta)
			require.NoError(t, marshalErr)
			require.NoError(t, os.WriteFile(fixture.metaPath, data, 0o644))
			before := snapshotTree(t, fixture.dataDir)
			err := importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New())
			if want == "" {
				require.Error(t, err)
			} else {
				require.ErrorContains(t, err, want)
			}
			require.Equal(t, before, snapshotTree(t, fixture.dataDir), "refusal must leave the datadir unchanged")
			require.NoError(t, os.WriteFile(fixture.metaPath, originalMeta, 0o644))
		})
	}

	attempt("moved past block", func(meta *pbtImportMeta) {
		setImportExecutionProgress(t, fixture.dataDir, meta.Block+1)
	}, "target is at block")
	setImportExecutionProgress(t, fixture.dataDir, 2)
	attempt("mid-block checkpoint", func(meta *pbtImportMeta) { meta.TxNum-- }, "not the block end")
	attempt("wrong block hash", func(meta *pbtImportMeta) { meta.BlockHash = common.Hash{0xaa}.Hex() }, "")
	attempt("wrong txNum", func(meta *pbtImportMeta) { meta.TxNum++ }, "not the block end")
	attempt("wrong chain id", func(meta *pbtImportMeta) { meta.ChainID = "999999" }, "chain id")
	attempt("digest mismatch", func(meta *pbtImportMeta) { meta.SnapshotDigest = common.Hash{0xbb}.Hex() }, "snapshot digest")

	t.Run("leaf root mismatch", func(t *testing.T) {
		originalSnapshot, readErr := os.ReadFile(fixture.snapshot)
		require.NoError(t, readErr)
		data := append([]byte(nil), originalSnapshot...)
		data[len(data)-34] ^= 1
		require.NoError(t, os.WriteFile(fixture.snapshot, data, 0o644))
		hash := keccak.NewFastKeccak()
		_, requireErr := hash.Write(data)
		require.NoError(t, requireErr)
		var meta pbtImportMeta
		require.NoError(t, json.Unmarshal(originalMeta, &meta))
		meta.SnapshotDigest = common.BytesToHash(hash.Sum(nil)).Hex()
		metaData, marshalErr := json.Marshal(meta)
		require.NoError(t, marshalErr)
		require.NoError(t, os.WriteFile(fixture.metaPath, metaData, 0o644))
		before := snapshotTree(t, fixture.dataDir)
		require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()), "root")
		require.Equal(t, before, snapshotTree(t, fixture.dataDir))
		require.NoError(t, os.WriteFile(fixture.snapshot, originalSnapshot, 0o644))
		require.NoError(t, os.WriteFile(fixture.metaPath, originalMeta, 0o644))
	})

	t.Run("target already hex and bin", func(t *testing.T) {
		dirs := datadir.Open(fixture.dataDir)
		settings, settingsErr := dbstate.ReadErigonDBSettings(dirs)
		require.NoError(t, settingsErr)
		originalSettings, readErr := os.ReadFile(filepath.Join(dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE))
		require.NoError(t, readErr)
		variant := dbstate.TrieVariantHexBin
		settings.TrieVariant = &variant
		require.NoError(t, dbstate.WriteErigonDBSettings(dirs, settings))
		before := snapshotTree(t, fixture.dataDir)
		require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()), "hex-only")
		require.Equal(t, before, snapshotTree(t, fixture.dataDir))
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), originalSettings, 0o644))
	})

	t.Run("hash suite mismatch", func(t *testing.T) {
		statecfg.BinCommitmentHash = commitment.PBinHashKeccak
		before := snapshotTree(t, fixture.dataDir)
		require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()), "hash suite")
		require.Equal(t, before, snapshotTree(t, fixture.dataDir))
		statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	})

	t.Run("frozen target", func(t *testing.T) {
		dirs := datadir.Open(fixture.dataDir)
		settings, settingsErr := dbstate.ReadErigonDBSettings(dirs)
		require.NoError(t, settingsErr)
		originalSettings, readErr := os.ReadFile(filepath.Join(dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE))
		require.NoError(t, readErr)
		settings.FrozenAtTxNum = map[string]uint64{kv.CommitmentDomain.String(): 7}
		require.NoError(t, dbstate.WriteErigonDBSettings(dirs, settings))
		before := snapshotTree(t, fixture.dataDir)
		require.ErrorContains(t, importPBT(t.Context(), fixture.dataDir, fixture.snapshot, "", log.New()), "frozen")
		require.Equal(t, before, snapshotTree(t, fixture.dataDir))
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), originalSettings, 0o644))
	})
}

func TestImportPBTUsesFrozenBlockFiles(t *testing.T) {
	selectPBTHexCommandSuite(t)
	chain, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	require.NoError(t, chain.Tester.InsertChain(chain.Chain.Slice(0, 2)))
	buildPBTAcceptanceFiles(t, chain)
	sourceDB := reopenPBTChain(t, chain, 1, false)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	output := exportPBTAcceptance(t, sourceDB.DB, chain)

	config := snapcfg.KnownCfgOrDevnet(chain.Tester.ChainConfig.ChainName)
	sourceDB.Close()
	statecfg.BinCommitmentHash = ""
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashKeccak))
	archive := newPBTTestChain(t, false, false)
	require.NoError(t, freezeblocks.DumpBlocks(t.Context(), 0, 3, archive.Tester.ChainConfig, archive.Tester.Dirs.Tmp, archive.Tester.Dirs.Snap, archive.Tester.DB, 1, log.LvlInfo, log.New(), archive.Tester.BlockReader, config, nil))
	archive.Tester.Close()
	copyPBTBlockSnapshotFiles(t, archive.Tester.Dirs, chain.Tester.Dirs)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	block := chain.Chain.Blocks[1]
	rawDB := dbCfg(dbcfg.ChainDB, chain.Tester.Dirs.Chaindata).MustOpen()
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		rawdb.DeleteHeader(tx, block.Hash(), block.NumberU64())
		rawdb.DeleteBody(tx, block.Hash(), block.NumberU64())
		if err := rawdb.TruncateCanonicalHash(tx, block.NumberU64(), false); err != nil {
			return err
		}
		return rawdbv3.TxNums.Truncate(tx, block.NumberU64())
	}))
	rawDB.Close()
	setImportExecutionProgress(t, chain.Tester.Dirs.DataDir, block.NumberU64())
	require.NoError(t, importPBT(t.Context(), chain.Tester.Dirs.DataDir, filepath.Join(output, "pbt-snapshot.bin"), "", log.New()))
	settings, err := dbstate.ReadErigonDBSettings(chain.Tester.Dirs)
	require.NoError(t, err)
	require.Equal(t, dbstate.TrieVariantHexBin, settings.TrieVariantName())
}

func copyPBTBlockSnapshotFiles(t *testing.T, source, target datadir.Dirs) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(source.Snap, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(source.Snap, path)
		if err != nil {
			return err
		}
		if filepath.Dir(rel) != "." || entry.Name() == dbstate.ERIGONDB_SETTINGS_FILE || strings.HasPrefix(entry.Name(), "salt-") {
			return nil
		}
		return os.Link(path, filepath.Join(target.Snap, entry.Name()))
	}))
}

type pbtImportFixture struct {
	dataDir  string
	snapshot string
	metaPath string
}

func newPBTImportFixture(t *testing.T) pbtImportFixture {
	t.Helper()
	commitmentflags.Restore(t)
	selectPBTHexCommandSuite(t)
	source, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	require.NoError(t, source.Tester.InsertChain(source.Chain.Slice(0, 2)))
	buildPBTAcceptanceFiles(t, source)
	sourceDB := reopenPBTChain(t, source, 1, false)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	output := exportPBTAcceptance(t, sourceDB.DB, source)
	sourceDB.Close()
	statecfg.BinCommitmentHash = ""
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashKeccak))

	target := replayPBTHexChain(t, 2)
	buildPBTAcceptanceFilesAt(t, target, 7)
	target.Tester.Close()
	releasePBTDatadirLock(t, target.Tester.Dirs)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	return pbtImportFixture{
		dataDir:  target.Tester.Dirs.DataDir,
		snapshot: filepath.Join(output, "pbt-snapshot.bin"),
		metaPath: filepath.Join(output, "pbt-snapshot.meta.json"),
	}
}

func setImportExecutionProgress(t *testing.T, dataDir string, progress uint64) {
	t.Helper()
	dirs := datadir.Open(dataDir)
	rawDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, progress)
	}))
	rawDB.Close()
}

func overwritePBTImportHexCheckpoint(t *testing.T, dataDir string, blockNum, checkpointTx, storageTx uint64) {
	t.Helper()
	dirs := datadir.Open(dataDir)
	settings, err := dbstate.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	rawDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	agg := dbstate.New(dirs).WithErigonDBSettings(settings).Logger(log.New()).MustOpen(t.Context())
	require.NoError(t, agg.OpenFolder(rawDB))
	db, err := dbtemporal.New(rawDB, agg, nil)
	require.NoError(t, err)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	previous, _, err := domains.GetLatest(kv.CommitmentDomain, tx, commitment.KeyCommitmentV3State)
	require.NoError(t, err)
	_, _, previousRoot, err := commitment.DecodeCommitmentV3State(previous)
	require.NoError(t, err)
	state, err := commitment.EncodeCommitmentV3State(previousRoot, blockNum, checkpointTx)
	require.NoError(t, err)
	require.NoError(t, domains.DomainPut(kv.CommitmentDomain, tx, commitment.KeyCommitmentV3State, state, storageTx, previous))
	require.NoError(t, domains.Flush(t.Context(), tx))
	domains.Close()
	require.NoError(t, tx.Commit())
	db.Close()
	agg.Close()
	rawDB.Close()
}

func readPBTImportCheckpoint(t *testing.T, dataDir string) (uint64, uint64) {
	t.Helper()
	commitmentflags.Restore(t)
	dirs := datadir.Open(dataDir)
	resolved, err := dbstate.ResolveErigonDBSettings(dirs, log.New(), false)
	require.NoError(t, err)
	agg := dbstate.New(dirs).WithErigonDBSettings(resolved).Logger(log.New()).MustOpen(t.Context())
	rawDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer rawDB.Close()
	require.NoError(t, agg.OpenFolder(rawDB))
	defer agg.Close()
	at := agg.BeginFilesRo()
	defer at.Close()
	readTx, err := rawDB.BeginRo(t.Context())
	require.NoError(t, err)
	defer readTx.Rollback()
	value, _, _, err := at.GetLatest(kv.CommitmentBinDomain, commitment.KeyCommitmentState, readTx, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.NotEmpty(t, value, "import must write the bin checkpoint")
	tx, block := commitmentdb.DecodeTxBlockNums(value)
	return block, tx
}

func countPBTImportRows(t *testing.T, chaindata, table string) uint64 {
	t.Helper()
	db := dbCfg(dbcfg.ChainDB, chaindata).MustOpen()
	defer db.Close()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	count, err := tx.Count(table)
	require.NoError(t, err)
	return count
}
