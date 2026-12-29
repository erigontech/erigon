package app

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

func TestStepRebaseKeepBlocksResetsExecStateAndKeepsChaindata(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, true, 0, nil, nil, logger)
	require.NoError(t, err)
	require.True(t, plan.resetExec)
	require.NotContains(t, plan.deletions, dirs.Chaindata)
	require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
	require.DirExists(t, dirs.Chaindata)
	tx, err := openTestChaindata(t, dirs).BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	headerVal, err := tx.GetOne(kv.Headers, []byte("header-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("header-val"), headerVal)
	accVal, err := tx.GetOne(kv.TblAccountVals, []byte("acc-key"))
	require.NoError(t, err)
	require.Nil(t, accVal)
	csVal, err := tx.GetOne(kv.ChangeSets3, []byte("cs-key"))
	require.NoError(t, err)
	require.Nil(t, csVal)
	ppVal, err := tx.GetOne(kv.TblPruningProgress, []byte("pp-key"))
	require.NoError(t, err)
	require.Nil(t, ppVal)
	execProgress, err := tx.GetOne(kv.SyncStageProgress, []byte(stages.Execution))
	require.NoError(t, err)
	require.Nil(t, execProgress)
	sendersProgress, err := stages.GetStageProgress(tx, stages.Senders)
	require.NoError(t, err)
	require.Equal(t, uint64(9), sendersProgress)
	rebased, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	require.Equal(t, uint64(8), rebased.StepSize)
	require.Equal(t, uint64(8), rebased.StepsInFrozenFile)
}

func TestStepRebaseKeepBlocksClearsChaindataOfTheOtherTrie(t *testing.T) {
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(true))
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	legacyStateKey := append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, commitment.KeyCommitmentState...)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblCommitmentVals, legacyStateKey, []byte("legacy-state"))
	}))
	db.Close()

	require.NoError(t, withStepRebaseAgg(t.Context(), dirs, true, logger, func(*state.Aggregator) error { return nil }))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, true, 0, nil, nil, logger)
	require.NoError(t, err)
	require.NoError(t, applyStepRebasePlan(t.Context(), dirs, plan, logger))

	tx, err := openTestChaindata(t, dirs).BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	legacyState, err := tx.Has(kv.TblCommitmentVals, legacyStateKey)
	require.NoError(t, err)
	require.False(t, legacyState)
}

func TestStepRebaseDeletesChaindataByDefault(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapHistory, "v1.0-accounts.0-2.v"))
	writeTestFile(t, filepath.Join(dirs.SnapAccessors, "v1.0-accounts.0-2.vi"))
	writeTestFile(t, filepath.Join(dirs.SnapIdx, "v1.0-accounts.0-2.ef"))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv.torrent"))
	writeTestFile(t, filepath.Join(dirs.Snap, "erigondb.toml.torrent"))
	writeTestFile(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, false, 0, nil, nil, logger)
	require.NoError(t, err)
	require.False(t, plan.resetExec)
	require.Contains(t, plan.deletions, dirs.Chaindata)
	require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
	require.FileExists(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-4.kv"))
	require.FileExists(t, filepath.Join(dirs.SnapHistory, "v1.0-accounts.0-4.v"))
	require.FileExists(t, filepath.Join(dirs.SnapAccessors, "v1.0-accounts.0-4.vi"))
	require.FileExists(t, filepath.Join(dirs.SnapIdx, "v1.0-accounts.0-4.ef"))
	require.NoFileExists(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv"))
	require.NoFileExists(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv.torrent"))
	require.NoFileExists(t, filepath.Join(dirs.Snap, "erigondb.toml.torrent"))
	require.NoDirExists(t, dirs.Chaindata)
	rebased, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	require.Equal(t, uint64(8), rebased.StepSize)
	require.Equal(t, uint64(8), rebased.StepsInFrozenFile)
}

func TestStepRebaseKeepBlocksFailsFastWhenDatadirInUse(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, true, 0, nil, nil, logger)
	require.NoError(t, err)
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	defer unlock()
	err = applyStepRebasePlan(context.Background(), dirs, plan, logger)
	require.ErrorIs(t, err, datadir.ErrDataDirLocked)
	tx, err := openTestChaindata(t, dirs).BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	accVal, err := tx.GetOne(kv.TblAccountVals, []byte("acc-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("acc-val"), accVal)
	untouched, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	require.Equal(t, uint64(16), untouched.StepSize)
}

func TestStepRebaseKeepBlocksFailsWithoutChaindata(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, true, 0, nil, nil, logger)
	require.NoError(t, err)
	err = applyStepRebasePlan(context.Background(), dirs, plan, logger)
	require.ErrorContains(t, err, "chaindata")
}

func TestStepRebaseKeepsDatadirSettings(t *testing.T) {
	commitmentflags.Restore(t)
	for _, tc := range []struct {
		name   string
		frozen bool
	}{
		{name: "frozen", frozen: true},
		{name: "unfrozen"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			dirs := datadir.New(t.TempDir())
			refs := false
			variant := state.TrieVariantHexBin
			hash := commitment.PBinHashBlake3
			conversionBlock, conversionTxNum := uint64(5), uint64(37)
			want := state.ErigonDBSettings{
				StepSize:                       16,
				StepsInFrozenFile:              4,
				ReferencesInCommitmentBranches: &refs,
				TrieVariant:                    &variant,
				TrieHash:                       &hash,
				ConversionBlockNum:             &conversionBlock,
				ConversionTxNum:                &conversionTxNum,
			}
			if tc.frozen {
				want.FrozenAtTxNum = map[string]uint64{kv.CommitmentDomain.String(): 64}
			}
			require.NoError(t, state.WriteErigonDBSettings(dirs, &want))
			settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
			require.NoError(t, err)
			plan, err := buildStepRebasePlan(dirs, settings, 8, false, 0, nil, nil, logger)
			if tc.frozen {
				require.ErrorContains(t, err, "commitment domain is frozen")
				return
			}
			require.NoError(t, err)
			require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
			rebased, err := state.ReadErigonDBSettings(dirs)
			require.NoError(t, err)
			want.StepSize = 8
			want.StepsInFrozenFile = 8
			require.Equal(t, want, *rebased)
		})
	}
}

func TestStepRebaseApplyRefusesNewFrozenCommitment(t *testing.T) {
	commitmentflags.Restore(t)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	refs := false
	variant := state.TrieVariantHexBin
	hash := commitment.PBinHashBlake3
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{
		StepSize:                       16,
		StepsInFrozenFile:              4,
		ReferencesInCommitmentBranches: &refs,
		TrieVariant:                    &variant,
		TrieHash:                       &hash,
	}))
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	oldFile := filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv")
	newFile := filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-4.kv")
	writeTestFile(t, oldFile)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, false, 0, nil, nil, logger)
	require.NoError(t, err)
	frozen := *settings
	frozen.FrozenAtTxNum = map[string]uint64{kv.CommitmentDomain.String(): 64}
	require.NoError(t, state.WriteErigonDBSettings(dirs, &frozen))

	err = applyStepRebasePlan(context.Background(), dirs, plan, logger)
	require.ErrorContains(t, err, "commitment domain is frozen")
	require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
	require.FileExists(t, oldFile)
	require.NoFileExists(t, newFile)
	tx, err := openTestChaindata(t, dirs).BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	headerVal, err := tx.GetOne(kv.Headers, []byte("header-key"))
	require.NoError(t, err)
	require.Equal(t, []byte("header-val"), headerVal)
	untouched, err := state.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	_, ok := untouched.FrozenAt(kv.CommitmentDomain)
	require.True(t, ok)
	require.Equal(t, uint64(16), untouched.StepSize)
}

func TestStepRebaseIncreaseHexV3FilesDoesNotPanic(t *testing.T) {
	commitmentflags.Restore(t)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	variant := state.TrieVariantHex
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{
		StepSize:          16,
		StepsInFrozenFile: 4,
		TrieVariant:       &variant,
	}))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"))
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	var plan stepRebasePlan
	require.NotPanics(t, func() {
		plan, err = planStepRebase(context.Background(), dirs, settings, 32, false, logger)
	})
	if err == nil {
		require.Equal(t, uint64(32), plan.settings.StepSize)
	}
}

func TestStepRebaseDecreaseKeepBlocksHexV3FilesDoesNotPanic(t *testing.T) {
	commitmentflags.Restore(t)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	variant := state.TrieVariantHex
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{
		StepSize:          16,
		StepsInFrozenFile: 4,
		TrieVariant:       &variant,
	}))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"))
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := planStepRebase(context.Background(), dirs, settings, 8, true, logger)
	require.NoError(t, err)
	require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
}

func TestStepRebaseApplyRefusesChangedConversionPoint(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	torrent := filepath.Join(dirs.Snap, "erigondb.toml.torrent")
	writeTestFile(t, torrent)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 32, false, 0, nil, nil, logger)
	require.NoError(t, err)
	changed := *settings
	conversionBlock, conversionTxNum := uint64(9), uint64(330)
	changed.ConversionBlockNum = &conversionBlock
	changed.ConversionTxNum = &conversionTxNum
	require.NoError(t, state.WriteErigonDBSettings(dirs, &changed))

	err = applyStepRebasePlan(context.Background(), dirs, plan, logger)
	require.ErrorContains(t, err, "conversion point")
	require.FileExists(t, torrent)
	untouched, err := state.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	require.Equal(t, uint64(16), untouched.StepSize)
	_, _, converted, err := untouched.ConversionPoint()
	require.NoError(t, err)
	require.True(t, converted)
}

func TestStepRebaseIncreaseRefusesMisalignedFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-20.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.20-24.kv"))
	_, err := collectRenameList(dirs.SnapDomain, false, 10, math.MaxUint64, nil)
	require.ErrorContains(t, err, "v1.0-accounts.20-24.kv does not start and end at a multiple of 10 steps")
}

func TestStepRebaseIncreaseRefusesReferencedCommitmentReadAsPlain(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-16.kv"))
	_, err := collectRenameList(dirs.SnapDomain, false, 16, math.MaxUint64, nil)
	require.ErrorContains(t, err, "v2.0-commitment.0-16.kv: referenced commitment branches would be read as plain")

	dirs = datadir.New(t.TempDir())
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-16.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v2.0-commitment.16-48.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v2.0-commitment-bin.48-64.kv"))
	_, err = collectRenameList(dirs.SnapDomain, false, 16, math.MaxUint64, nil)
	require.NoError(t, err)

	dirs = datadir.New(t.TempDir())
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v2.1-commitment.0-1.kv"))
	_, err = collectRenameList(dirs.SnapDomain, true, 4, math.MaxUint64, nil)
	require.NoError(t, err)

	dirs = datadir.New(t.TempDir())
	path := filepath.Join(dirs.SnapDomain, "v2.1-commitment.0-10.kv")
	writeTestFile(t, path)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	settings := &state.ErigonDBSettings{StepSize: 10}
	_, err = buildStepRebasePlan(dirs, settings, 100, false, 100, nil, nil, log.New())
	require.ErrorContains(t, err, "v2.1-commitment.0-10.kv: referenced commitment branches would be read as plain")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(before, after))
}

func TestStepRebaseIncreaseRenamesStoppedShadowOnlyUpToItsOwnEnd(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	for _, name := range []string{"v1.0-accounts.0-20.kv", "v1.0-commitment-bin.0-10.kv", "v1.0-commitment-bin.10-11.kv", "v1.0-commitment-bin.11-12.kv"} {
		writeTestFile(t, filepath.Join(dirs.SnapDomain, name))
	}
	_, err := collectRenameList(dirs.SnapDomain, false, 10, 20, nil)
	require.ErrorContains(t, err, "does not start and end at a multiple of 10 steps")
	list, err := collectRenameList(dirs.SnapDomain, false, 10, 20, map[string]uint64{kv.CommitmentBinDomain.String(): 10})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{
		filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-20.kv"), filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-2.kv"),
		filepath.Join(dirs.SnapDomain, "v1.0-commitment-bin.0-10.kv"), filepath.Join(dirs.SnapDomain, "v1.0-commitment-bin.0-1.kv"),
	}, list)
}

func TestStepRebaseIncreaseDropsFilesPastAlignedEnd(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 40)
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-20.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.20-22.kv"))
	writeTestFile(t, filepath.Join(dirs.SnapIdx, "v1.0-accounts.20-22.ef"))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 160, true, 20*16, nil, nil, logger)
	require.NoError(t, err)
	require.Contains(t, plan.deletions, filepath.Join(dirs.SnapDomain, "v1.0-accounts.20-22.kv"))
	require.Contains(t, plan.deletions, filepath.Join(dirs.SnapIdx, "v1.0-accounts.20-22.ef"))
	require.NotContains(t, plan.deletions, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-20.kv"))
	require.Equal(t, uint64(10), plan.alignFactor)
	require.Equal(t, uint64(4), plan.settings.StepsInFrozenFile)
}

func TestStepRebaseIncreaseRefusesReferencesInCommitmentBranches(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	refs := true
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{StepSize: 16, StepsInFrozenFile: 40, ReferencesInCommitmentBranches: &refs}))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = buildStepRebasePlan(dirs, settings, 160, true, 320, nil, nil, logger)
	require.ErrorContains(t, err, "references_in_commitment_branches")
}

func TestStepRebaseApplyRefusesStepSizeChangedSincePlan(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 40)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 160, false, 0, nil, nil, logger)
	require.NoError(t, err)
	writeTestErigonDBSettings(t, dirs, 32, 20)
	require.ErrorContains(t, applyStepRebasePlan(context.Background(), dirs, plan, logger), "step size is 32, the plan was made at 16")
}

func TestStepRebaseIncreaseRefusesWithoutAlignedBoundary(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	writeTestFile(t, filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-16.kv"))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = buildStepRebasePlan(dirs, settings, 160, true, 0, nil, nil, logger)
	require.ErrorContains(t, err, "nothing would be kept")
}

func TestStepRebaseIncreaseRefusesEndAtConversionPoint(t *testing.T) {
	commitmentflags.Restore(t)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	refs := false
	variant := state.TrieVariantHexBin
	hash := commitment.PBinHashBlake3
	conversionBlock, conversionTxNum := uint64(9), uint64(330)
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{
		StepSize:                       16,
		StepsInFrozenFile:              40,
		ReferencesInCommitmentBranches: &refs,
		TrieVariant:                    &variant,
		TrieHash:                       &hash,
		ConversionBlockNum:             &conversionBlock,
		ConversionTxNum:                &conversionTxNum,
	}))
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = buildStepRebasePlan(dirs, settings, 160, true, 320, nil, nil, logger)
	require.ErrorContains(t, err, "not past the PBT conversion point txNum 330")
	_, err = buildStepRebasePlan(dirs, settings, 160, true, 480, nil, nil, logger)
	require.NoError(t, err)
	_, err = buildStepRebasePlan(dirs, settings, 160, true, 480, map[kv.Domain]uint64{kv.CommitmentBinDomain: 320}, nil, logger)
	require.ErrorContains(t, err, "not past the PBT conversion point txNum 330")
}

func TestStepRebaseIncreaseDropsStoppedShadowPastItsOwnEnd(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 40)
	kept := []string{"v1.0-accounts.0-20.kv", "v1.0-commitment.0-20.kv", "v1.0-commitment-bin.0-10.kv", "v1.0-commitment-bin.0-10.kvi"}
	dropped := []string{"v1.0-commitment-bin.10-12.kv", "v1.0-commitment-bin.10-12.kvi"}
	for _, name := range append(slices.Clone(kept), dropped...) {
		writeTestFile(t, filepath.Join(dirs.SnapDomain, name))
	}
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	stopped := map[kv.Domain]uint64{kv.CommitmentBinDomain: 10 * 16}
	plan, err := buildStepRebasePlan(dirs, settings, 160, true, 20*16, stopped, nil, logger)
	require.NoError(t, err)
	for _, name := range dropped {
		require.Contains(t, plan.deletions, filepath.Join(dirs.SnapDomain, name))
	}
	for _, name := range kept {
		require.NotContains(t, plan.deletions, filepath.Join(dirs.SnapDomain, name))
	}
	_, err = buildStepRebasePlan(dirs, settings, 160, false, 20*16, stopped, nil, logger)
	require.ErrorContains(t, err, "--keep-blocks")
}

func TestStepRebaseKeepBlocksKeepsStoppedCommitmentMarker(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	db := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	}))
	db.Close()
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := planStepRebase(context.Background(), dirs, settings, 8, true, logger)
	require.NoError(t, err)
	require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
	tx, err := openTestChaindata(t, dirs).BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	execProgress, err := tx.GetOne(kv.SyncStageProgress, []byte(stages.Execution))
	require.NoError(t, err)
	require.Nil(t, execProgress)
	binStopped, err := rawdb.ReadCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	require.NoError(t, err)
	require.True(t, binStopped, "the reset must keep a stopped shadow stopped")
	hexStopped, err := rawdb.ReadCommitmentDomainStopped(tx, kv.CommitmentDomain)
	require.NoError(t, err)
	require.False(t, hexStopped)
	stopFile, err := os.ReadFile(filepath.Join(dirs.Snap, state.COMMITMENT_STOP_FILE))
	require.NoError(t, err)
	require.JSONEq(t, `{"commitment-bin":true}`, string(stopFile))
}

func TestStepRebaseDecreaseRefusesStoppedCommitmentWithoutKeepBlocks(t *testing.T) {
	commitmentflags.Restore(t)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	refs := false
	variant := state.TrieVariantHexBin
	hash := commitment.PBinHashBlake3
	require.NoError(t, state.WriteErigonDBSettings(dirs, &state.ErigonDBSettings{
		StepSize:                       16,
		StepsInFrozenFile:              4,
		ReferencesInCommitmentBranches: &refs,
		TrieVariant:                    &variant,
		TrieHash:                       &hash,
	}))
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	writeTestChaindata(t, dirs)
	db := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	}))
	db.Close()
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = planStepRebase(context.Background(), dirs, settings, 8, false, logger)
	require.ErrorContains(t, err, "a stopped commitment domain needs --keep-blocks")
	require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
}

func TestStepRebaseDecreaseRefusesChangedStoppedCommitment(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	writeTestChaindata(t, dirs)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, true, 0, nil, nil, logger)
	require.NoError(t, err)
	db := openTestChaindata(t, dirs)
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	}))
	db.Close()
	require.ErrorContains(t, applyStepRebasePlan(context.Background(), dirs, plan, logger), "commitment stop markers changed since the plan")
	require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
	untouched, err := state.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	require.Equal(t, uint64(16), untouched.StepSize)
}

func TestStepRebasePlanWithoutChaindataDoesNotCreateIt(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 4)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = planStepRebase(context.Background(), dirs, settings, 160, false, logger)
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
	leftovers, err := os.ReadDir(dirs.Tmp)
	require.NoError(t, err)
	require.Empty(t, leftovers)
}

func TestStepRebaseDecreasePlansPastGap(t *testing.T) {
	const helperEnv = "ERIGON_STEP_REBASE_GAP_HELPER"
	if os.Getenv(helperEnv) == "1" {
		runStepRebaseDecreasePlansPastGap(t)
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run", "^TestStepRebaseDecreasePlansPastGap$")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
}

func runStepRebaseDecreasePlansPastGap(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 10, 64)
	_, err := state.GetStateIndicesSalt(dirs, true, logger)
	require.NoError(t, err)
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	db, closeDB := openTestTemporalDB(t, dirs, settings)
	writeAccountSteps(t, db, 20)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, 2, math.MaxUint64, true))
	agg.WaitForFiles()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state.SavePruneValProgress(tx, kv.TblAccountVals, &prune.Stat{TxTo: 20, KeyProgress: prune.Done, ValueProgress: prune.Done})
	}))
	closeDB()
	files, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-accounts.*.kv"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	require.NoError(t, dir.RemoveFile(files[len(files)-1]))
	settings, err = state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	_, err = planStepRebase(t.Context(), dirs, settings, 5, false, logger)
	require.NoError(t, err)
}

func writeTestErigonDBSettings(t *testing.T, dirs datadir.Dirs, stepSize, stepsInFrozenFile uint64) {
	t.Helper()
	writeTestSettingsFile(t, dirs, fmt.Sprintf("step_size = %d\nsteps_in_frozen_file = %d\n", stepSize, stepsInFrozenFile))
}

func writeTestSettingsFile(t *testing.T, dirs datadir.Dirs, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, state.ERIGONDB_SETTINGS_FILE), []byte(content), 0o644))
}

func writeTestChaindata(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.Put(kv.Headers, []byte("header-key"), []byte("header-val")))
	require.NoError(t, tx.Put(kv.TblAccountVals, []byte("acc-key"), []byte("acc-val")))
	require.NoError(t, tx.Put(kv.ChangeSets3, []byte("cs-key"), []byte("cs-val")))
	require.NoError(t, tx.Put(kv.TblPruningProgress, []byte("pp-key"), []byte("pp-val")))
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, 7))
	require.NoError(t, stages.SaveStageProgress(tx, stages.Senders, 9))
	require.NoError(t, tx.Commit())
}

func openTestChaindata(t *testing.T, dirs datadir.Dirs) kv.RwDB {
	t.Helper()
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	t.Cleanup(db.Close)
	return db
}

func writeTestFile(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
}

func TestStepRebaseKeepsReferencedCommitmentSetting(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	refs := true
	want := state.ErigonDBSettings{StepSize: 16, StepsInFrozenFile: 4, ReferencesInCommitmentBranches: &refs}
	writeTestSettingsFile(t, dirs, "step_size = 16\nsteps_in_frozen_file = 4\nreferences_in_commitment_branches = true\n")
	settings, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	plan, err := buildStepRebasePlan(dirs, settings, 8, false, 0, nil, nil, logger)
	require.NoError(t, err)
	require.NoError(t, applyStepRebasePlan(context.Background(), dirs, plan, logger))
	rebased, err := state.ResolveErigonDBSettings(dirs, logger, true)
	require.NoError(t, err)
	want.StepSize = 8
	want.StepsInFrozenFile = 8
	require.Equal(t, want, *rebased)
}
