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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	v2branch "github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/types"
)

func TestPBinAggregatorRestoresCanonicalDomain(t *testing.T) {
	for _, variant := range []string{TrieVariantHexBin, TrieVariantBin} {
		t.Run(variant, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, WriteErigonDBSettings(dirs, &ErigonDBSettings{TrieVariant: &variant}))
			db := pbinActivatedDB(t)
			writePBinHead(t, db)
			agg := NewTest(dirs).Logger(log.New()).MustOpen(t.Context())
			t.Cleanup(agg.Close)
			require.NoError(t, agg.OpenFolder(db))
			want := kv.CommitmentDomain
			if variant == TrieVariantHexBin {
				want = kv.CommitmentBinDomain
			}
			require.Equal(t, want, agg.CanonicalCommitmentDomain())
		})
	}
}

func pbinActivatedDB(t *testing.T) kv.RwDB {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	activation := uint64(10)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		genesis := common.Hash{1}
		if err := rawdb.WriteCanonicalHash(tx, genesis, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, genesis, &chain.Config{BinaryTrieTime: &activation})
	}))
	return db
}

func writePBinHead(t *testing.T, db kv.RwDB) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		header := &types.Header{Number: *uint256.NewInt(1), Time: 11}
		if err := rawdb.WriteHeader(tx, header); err != nil {
			return err
		}
		rawdb.WriteHeadBlockHash(tx, header.Hash())
		return nil
	}))
}

var errHeadRead = errors.New("head read failed")

type failingReadTx struct {
	kv.Tx
	table string
}

func (tx failingReadTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == tx.table {
		return nil, errHeadRead
	}
	return tx.Tx.GetOne(table, key)
}

type failingReadDB struct {
	kv.RoDB
	table string
}

func (db failingReadDB) View(ctx context.Context, f func(kv.Tx) error) error {
	return db.RoDB.View(ctx, func(tx kv.Tx) error { return f(failingReadTx{tx, db.table}) })
}

func TestPBinHeadReadErrorFailsCanonicalDomainRead(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		for _, table := range []string{kv.HeadBlockKey, kv.HeaderNumber, kv.Headers} {
			t.Run(fmt.Sprintf("v3=%t/%s", v3, table), func(t *testing.T) {
				t.Cleanup(statecfg.SetCommitmentV3(v3))
				dirs := datadir.New(t.TempDir())
				variant := TrieVariantHexBin
				require.NoError(t, WriteErigonDBSettings(dirs, &ErigonDBSettings{TrieVariant: &variant}))
				db := pbinActivatedDB(t)
				writePBinHead(t, db)
				agg := NewTest(dirs).Logger(log.New()).MustOpen(t.Context())
				t.Cleanup(agg.Close)

				assert.ErrorIs(t, agg.OpenFolder(failingReadDB{db, table}), errHeadRead)

				at := agg.BeginFilesRo()
				defer at.Close()
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					_, err := at.CommitmentPublisher(failingReadTx{tx, table})
					assert.ErrorIs(t, err, errHeadRead)
					return nil
				}))
			})
		}
	}
}

func TestPBinAbsentHeadKeepsCanonicalDomain(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v3=%t", v3), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(v3))
			dirs := datadir.New(t.TempDir())
			variant := TrieVariantHexBin
			require.NoError(t, WriteErigonDBSettings(dirs, &ErigonDBSettings{TrieVariant: &variant}))
			db := pbinActivatedDB(t)
			agg := NewTest(dirs).Logger(log.New()).MustOpen(t.Context())
			t.Cleanup(agg.Close)
			require.NoError(t, agg.OpenFolder(db))
			at := agg.BeginFilesRo()
			defer at.Close()
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				publish, err := at.CommitmentPublisher(tx)
				require.NoError(t, err)
				publish()
				return nil
			}))
			require.Equal(t, kv.CommitmentDomain, agg.CanonicalCommitmentDomain())
		})
	}
}

func TestPBinLaggingShadowDoesNotClampVisibleFiles(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateDomainFiles(t, "commitment-bin", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))
	at := agg.BeginFilesRo()
	defer at.Close()
	require.EqualValues(t, 2*alignStepSize, at.d[kv.AccountsDomain].files.EndTxNum())
	require.EqualValues(t, alignStepSize, at.d[kv.CommitmentBinDomain].files.EndTxNum())
}

func TestPBinLaggingShadowBuildsItsMissingStepFromDB(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateDomainFiles(t, "commitment-bin", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))
	writeStepBacklog(t, db, agg.d[kv.CommitmentBinDomain], alignStepSize, 4, 8, 1)

	before := agg.BeginFilesRo()
	var emptyDomains []kv.Domain
	for id, dt := range before.d {
		if dt != nil && len(dt.files) == 0 && kv.Domain(id) != kv.CommitmentBinDomain {
			emptyDomains = append(emptyDomains, kv.Domain(id))
		}
	}
	var emptyIIs []int
	for i := range agg.standaloneIIs() {
		if len(before.iis[i].files) == 0 {
			emptyIIs = append(emptyIIs, i)
		}
	}
	before.Close()
	require.NotEmpty(t, emptyIIs)

	fin, started := agg.buildFilesInBackground(db, 4*alignStepSize, false, collateAll)
	require.True(t, started)
	<-fin

	at := agg.BeginFilesRo()
	defer at.Close()
	files := at.d[kv.CommitmentBinDomain].files
	require.NotEmpty(t, files)
	for i := 1; i < len(files); i++ {
		require.Equal(t, files[i-1].endTxNum, files[i].startTxNum, "commitment-bin visible files have a gap")
	}
	require.Equal(t, at.d[kv.CommitmentDomain].files.EndTxNum(), files.EndTxNum())
	for _, d := range emptyDomains {
		if len(at.d[d].files) > 0 {
			require.GreaterOrEqual(t, at.d[d].files[0].startTxNum, uint64(2*alignStepSize), "%s built below the canonical start", d)
		}
	}
	for _, i := range emptyIIs {
		if len(at.iis[i].files) > 0 {
			require.GreaterOrEqual(t, at.iis[i].files[0].startTxNum, uint64(2*alignStepSize), "%s built below the canonical start", agg.standaloneIIs()[i].FilenameBase)
		}
	}
}

func TestPBinLaggingShadowBatchesItsMissingSteps(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}, {3, 4}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateDomainFiles(t, "commitment-bin", agg.Dirs(), []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))
	bin := agg.d[kv.CommitmentBinDomain]
	want := writeStepBacklog(t, db, bin, alignStepSize, 7, 40, 5)

	fin, started := agg.buildFilesInBackground(db, 7*alignStepSize, false, collateAll)
	require.True(t, started)
	<-fin

	at := agg.BeginFilesRo()
	defer at.Close()
	files := at.d[kv.CommitmentBinDomain].files
	for step := 1; step < 6; step++ {
		i := slices.IndexFunc(files, func(f visibleFile) bool { return f.startTxNum == uint64(step)*alignStepSize })
		require.GreaterOrEqual(t, i, 0, "commitment-bin has no file starting at step %d", step)
		require.Equal(t, uint64(step+1)*alignStepSize, files[i].endTxNum)
		got := map[string]string{}
		r := bin.dataReader(files[i].src.decompressor)
		r.Reset(0)
		for r.HasNext() {
			k, _ := r.Next(nil)
			v, _ := r.Next(nil)
			got[string(k)] = string(v)
		}
		require.Equal(t, want[step], got, "step %d", step)
	}
}

func TestPBinCanonicalRoleDoesNotChangeHexReferences(t *testing.T) {
	agg := &Aggregator{trieVariant: TrieVariantHexBin}
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	agg.d[kv.CommitmentDomain] = &Domain{}
	agg.d[kv.CommitmentDomain].ReferencesInCommitmentBranches = true
	agg.d[kv.CommitmentBinDomain] = &Domain{}
	require.True(t, agg.referencesInCommitmentBranches())
	at := &AggregatorRoTx{a: agg}
	agg.stepSize.Store(1)
	at.d[kv.CommitmentDomain] = &DomainRoTx{files: visibleFiles{{endTxNum: commitment.DefaultKeyReferencingMinSteps, src: &FilesItem{version: version.V2_2}}}}
	at.d[kv.CommitmentBinDomain] = &DomainRoTx{files: visibleFiles{{endTxNum: commitment.DefaultKeyReferencingMinSteps, src: &FilesItem{version: version.V1_0}}}}
	require.False(t, at.commitmentVisibleFilesReferenced())
}

func TestPBinLaggingHexShadowDoesNotClampVisibleFiles(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}})
	generateDomainFiles(t, "commitment-bin", agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})
	require.NoError(t, agg.OpenFolder(db))
	require.False(t, agg.checker.CheckDependentPresent(FromDomain(kv.AccountsDomain), All, alignStepSize, 2*alignStepSize))
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	require.NoError(t, agg.OpenFolder(db))
	at := agg.BeginFilesRo()
	defer at.Close()
	require.EqualValues(t, 2*alignStepSize, at.d[kv.AccountsDomain].files.EndTxNum())
	require.EqualValues(t, alignStepSize, at.d[kv.CommitmentDomain].files.EndTxNum())
	require.False(t, agg.checker.CheckDependentPresent(FromDomain(kv.AccountsDomain), Any, 0, alignStepSize))
}

func pbinDualAggregator(t *testing.T) (kv.RwDB, *Aggregator) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	agg.trieVariant = TrieVariantHexBin
	binCfg := statecfg.Schema.GetDomainCfg(kv.CommitmentBinDomain)
	binCfg.Accessors = statecfg.AccessorBTree | statecfg.AccessorExistence
	binCfg.FileVersion.AccessorBT = version.V1_0_standart
	binCfg.FileVersion.AccessorKVEI = version.V1_0_standart
	require.NoError(t, agg.RegisterDomain(binCfg, agg.savedSalt, agg.Dirs(), log.New()))
	agg.EnableDomain(kv.CommitmentBinDomain)
	return db, agg
}

func TestPBinStoppedShadowDoesNotMerge(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateStateFiles(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	generateDomainFiles(t, "commitment-bin", agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))
	agg.StopCommitmentDomain(kv.CommitmentDomain)
	at := agg.BeginFilesRo()
	defer at.Close()
	merges := at.findMergeRange(2*alignStepSize, alignStepSize, 8)
	require.False(t, merges.domain[kv.CommitmentDomain].any())
	require.True(t, merges.domain[kv.AccountsDomain].values.needMerge)
}

func writeStoppedGuardRow(t *testing.T, db kv.RwDB, d *Domain, txNum uint64) {
	t.Helper()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	ro := d.beginForTests()
	writer := ro.NewWriter(db)
	require.NoError(t, writer.PutWithPrev([]byte(fmt.Sprintf("stopped-guard-%d", txNum)), []byte("value"), txNum, nil))
	require.NoError(t, writer.Flush(t.Context(), tx))
	writer.Close()
	ro.Close()
	require.NoError(t, tx.Commit())
}

func stoppedBuildCount(t *testing.T, db kv.RoDB, agg *Aggregator, toTxNum uint64) int32 {
	t.Helper()
	var builds atomic.Int32
	agg.SetMaintenanceObserver(func(_ context.Context, event MaintenanceEvent) {
		if event.Point == MaintenanceBuildStarted {
			builds.Add(1)
		}
	})
	finished, started := agg.buildFilesInBackground(db, toTxNum, false, toTxNum)
	require.True(t, started)
	<-finished
	return builds.Load()
}

func TestPBinStoppedDomainDoesNotBuildSnapshot(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	dirs := agg.Dirs()
	ranges := []testFileRange{{0, 1}}
	generateStateFiles(t, dirs, ranges)
	generateCommitmentFile(t, dirs, ranges)
	require.NoError(t, agg.OpenFolder(db))
	writeStoppedGuardRow(t, db, agg.d[kv.CommitmentDomain], agg.StepSize()+9)
	before := agg.d[kv.CommitmentDomain].dirtyFiles.Len()
	agg.StopCommitmentDomain(kv.CommitmentDomain)

	require.NoError(t, agg.buildFiles(t.Context(), db, kv.Step(1), 2*agg.StepSize(), nil, false))
	require.Equal(t, before, agg.d[kv.CommitmentDomain].dirtyFiles.Len())
}

func TestPBinStoppedCommitmentDoesNotHoldStateMerge(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	dirs := agg.Dirs()
	generateStateFiles(t, dirs, []testFileRange{{0, 4}, {4, 5}, {5, 6}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})
	generateDomainFiles(t, "commitment-bin", dirs, []testFileRange{{0, 4}, {4, 5}, {5, 6}})
	require.NoError(t, agg.OpenFolder(db))
	agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, true)
	require.True(t, agg.referencesInCommitmentBranches())
	agg.StopCommitmentDomain(kv.CommitmentDomain)

	at := agg.BeginFilesRo()
	ranges := at.findMergeRange(6*agg.StepSize(), agg.StepSize(), 8)
	at.Close()
	require.True(t, ranges.domain[kv.AccountsDomain].values.needMerge)
	require.Equal(t, uint64(6*agg.StepSize()), ranges.domain[kv.AccountsDomain].values.to)
}

func TestPBinStoppedDomainDoesNotScheduleBackgroundBuild(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	writeStoppedGuardRow(t, db, agg.d[kv.CommitmentDomain], agg.StepSize()+5)
	require.NoError(t, agg.OpenFolder(db))
	agg.StopCommitmentDomain(kv.CommitmentDomain)

	require.Zero(t, stoppedBuildCount(t, db, agg, 2*agg.StepSize()))
}

func TestPBinStoppedShadowDoesNotClampBackgroundBuild(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	dirs := agg.Dirs()
	generateStateFiles(t, dirs, []testFileRange{{0, 2}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})
	generateDomainFiles(t, "commitment-bin", dirs, []testFileRange{{0, 2}})
	require.NoError(t, agg.OpenFolder(db))
	writeStoppedGuardRow(t, db, agg.d[kv.AccountsDomain], 25)
	writeStoppedGuardRow(t, db, agg.d[kv.AccountsDomain], 35)
	agg.StopCommitmentDomain(kv.CommitmentDomain)

	require.EqualValues(t, 1, stoppedBuildCount(t, db, agg, 3*agg.StepSize()))
}

func TestPBinStoppedHexReferencesSurviveStateMerge(t *testing.T) {
	db, agg := pbinDualAggregator(t)
	agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	dirs := agg.Dirs()
	generateStateFiles(t, dirs, []testFileRange{{0, 2}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 2}})
	generateDomainFiles(t, "commitment-bin", dirs, []testFileRange{{0, 2}, {2, 4}})
	account := bytes.Repeat([]byte{1}, 20)
	storage := bytes.Repeat([]byte{2}, 52)
	for name, key := range map[string][]byte{"accounts": account, "storage": storage} {
		c, err := seg.NewCompressor(t.Context(), t.Name(), filepath.Join(dirs.SnapDomain, "v1.0-"+name+".0-2.kv"), dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
		require.NoError(t, err)
		t.Cleanup(c.Close)
		require.NoError(t, c.AddWord(key))
		require.NoError(t, c.AddWord([]byte{3}))
		require.NoError(t, c.Compress())
		c.Close()
	}
	require.NoError(t, agg.OpenFolder(db))
	agg.StopCommitmentDomain(kv.CommitmentDomain)
	branch := v2branch.BranchData{0, 1, 0, 1, 6, 1, 0, 1, 0}
	expected, err := branch.ReplacePlainKeys(nil, func(_ []byte, isStorage bool) ([]byte, error) {
		if isStorage {
			return storage, nil
		}
		return account, nil
	})
	require.NoError(t, err)
	before := agg.BeginFilesRo()
	require.EqualValues(t, 2*alignStepSize, before.TxNumsInFiles(kv.StateDomains(kv.CommitmentDomain)...))
	expanded, err := before.replaceShortenedKeysInBranch([]byte{1}, branch, 0, 2*alignStepSize)
	require.NoError(t, err)
	require.Equal(t, expected, expanded)
	before.Close()

	generateStateFiles(t, dirs, []testFileRange{{0, 4}})
	require.NoError(t, agg.OpenFolder(db))
	after := agg.BeginFilesRo()
	defer after.Close()
	require.EqualValues(t, 4*alignStepSize, after.d[kv.AccountsDomain].files.EndTxNum())
	require.Len(t, after.d[kv.AccountsDomain].files, 1)
	require.EqualValues(t, 2*alignStepSize, after.d[kv.CommitmentDomain].files.EndTxNum())
	expanded, err = after.replaceShortenedKeysInBranch([]byte{1}, branch, 0, 2*alignStepSize)
	require.NoError(t, err)
	require.Equal(t, expected, expanded)

	agg.cleanAfterMerge(nil)
	for _, name := range []string{"accounts", "storage"} {
		require.FileExists(t, filepath.Join(dirs.SnapDomain, "v1.0-"+name+".0-2.kv"))
	}
	generateCommitmentFile(t, dirs, []testFileRange{{0, 4}})
	require.NoError(t, agg.OpenFolder(db))
	agg.cleanAfterMerge(nil)
	agg.cleanAfterMerge(nil)
	expanded, err = after.replaceShortenedKeysInBranch([]byte{1}, branch, 0, 2*alignStepSize)
	require.NoError(t, err)
	require.Equal(t, expected, expanded)
	after.Close()
	for _, name := range []string{"accounts", "storage"} {
		_, err = os.Stat(filepath.Join(dirs.SnapDomain, "v1.0-"+name+".0-2.kv"))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

func TestPBinDisabledDependenciesDoNotRetainFiles(t *testing.T) {
	for _, mode := range []string{"absent", "disabled", "inter-domain disabled"} {
		t.Run(mode, func(t *testing.T) {
			checker := NewDependencyIntegrityChecker(log.New())
			dependency := FromDomain(kv.AccountsDomain)
			if mode != "absent" {
				checker.AddDependency(dependency, &DependentInfo{entity: FromDomain(kv.CommitmentDomain)})
			}
			switch mode {
			case "disabled":
				checker.Disable()
			case "inter-domain disabled":
				checker.DisableInterDomain()
			}
			require.True(t, checker.CheckDependentPresent(dependency, All, 0, 1))
			require.False(t, checker.CheckDependentPresent(dependency, Any, 0, 1))
		})
	}
}

func TestPBinPrunePreservesCommitmentWithoutSnapshots(t *testing.T) {
	for _, lifecycle := range []string{"stopped", "live"} {
		t.Run(lifecycle, func(t *testing.T) {
			db, agg := pbinDualAggregator(t)
			agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
			before := agg.BeginFilesRo()
			writer := before.d[kv.CommitmentDomain].NewWriter(db)
			defer writer.Close()
			values := map[string][]byte{string(commitment.KeyCommitmentState): {1, 2, 3}, "branch": {4, 5, 6}}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for key, value := range values {
					require.NoError(t, writer.PutWithPrev([]byte(key), value, 1, nil))
				}
				return writer.Flush(t.Context(), tx)
			}))
			before.Close()
			if lifecycle == "stopped" {
				agg.StopCommitmentDomain(kv.CommitmentDomain)
			}
			generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 2}})
			generateDomainFiles(t, "commitment-bin", agg.Dirs(), []testFileRange{{0, 2}})
			require.NoError(t, agg.OpenFolder(db))
			at := agg.BeginFilesRo()
			defer at.Close()
			require.EqualValues(t, 2*alignStepSize, agg.EndTxNumMinimax())
			require.Empty(t, at.d[kv.CommitmentDomain].files)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				_, err := at.prune(t.Context(), tx, 0, false, nil)
				return err
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				for key, value := range values {
					got, _, ok, err := at.d[kv.CommitmentDomain].GetLatest([]byte(key), tx)
					require.NoError(t, err)
					require.True(t, ok, key)
					require.Equal(t, value, got)
				}
				return nil
			}))
		})
	}
}

func TestPBinOnlyMergePreservesBranchRecords(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, alignStepSize)
	agg.trieVariant = TrieVariantBin
	for _, domain := range kv.StateDomains(kv.CommitmentDomain) {
		agg.d[domain].Compression = seg.CompressNone
	}
	span := uint64(commitment.DefaultKeyReferencingMinSteps)
	agg.erigondbDomainStepsInFrozenFile = 2 * span
	cell := append([]byte{18, 0}, bytes.Repeat([]byte{7}, 32)...)
	branch := append(bytes.Clone(cell), cell...)
	key := []byte{0}
	for _, from := range []uint64{0, span} {
		for _, domain := range kv.StateDomains(kv.CommitmentDomain) {
			path := filepath.Join(agg.Dirs().SnapDomain, fmt.Sprintf("v1.0-%s.%d-%d.kv", domain, from, from+span))
			c, err := seg.NewCompressor(t.Context(), t.Name(), path, agg.Dirs().Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
			require.NoError(t, err)
			t.Cleanup(c.Close)
			require.NoError(t, c.AddUncompressedWord(key))
			value := []byte{1}
			if domain == kv.CommitmentDomain {
				value = branch
			}
			require.NoError(t, c.AddUncompressedWord(value))
			require.NoError(t, c.Compress())
			c.Close()
		}
	}
	require.NoError(t, agg.OpenFolder(db))
	require.NoError(t, agg.BuildMissedAccessors(t.Context(), db, 1))
	check := func() {
		t.Helper()
		at := agg.BeginFilesRo()
		defer at.Close()
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			got, _, ok, err := at.GetLatest(kv.CommitmentDomain, key, tx, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, branch, got)
			got, ok, _, _, err = at.DebugGetLatestFromFiles(kv.CommitmentDomain, key, 2*span*alignStepSize)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, branch, got)
			return nil
		}))
	}
	check()
	merged, err := agg.mergeLoopStep(t.Context(), agg.EndTxNumMinimax())
	require.NoError(t, err)
	require.True(t, merged)
	at := agg.BeginFilesRo()
	defer at.Close()
	require.Len(t, at.d[kv.CommitmentDomain].files, 1)
	check()
}

func TestPBinOnlyDomainDisablesHexReferences(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	variant := TrieVariantBin
	refs := true
	settings := &ErigonDBSettings{
		StepSize:                       alignStepSize,
		StepsInFrozenFile:              8,
		TrieVariant:                    &variant,
		ReferencesInCommitmentBranches: &refs,
	}
	require.NoError(t, WriteErigonDBSettings(dirs, settings))
	agg := NewTest(dirs).WithErigonDBSettings(settings).MustOpen(t.Context())
	defer agg.Close()
	require.False(t, agg.d[kv.CommitmentDomain].ReferencesInCommitmentBranches)
	require.True(t, agg.checker.CheckDependentPresent(FromDomain(kv.AccountsDomain), All, 0, alignStepSize))
	require.Equal(t, version.V2_2, agg.d[kv.CommitmentDomain].kvWriteVersion())
	require.Nil(t, agg.d[kv.CommitmentDomain].branchCache)
	agg.applyReferencesInCommitmentBranches(true)
	require.False(t, agg.referencesInCommitmentBranches())
	require.Equal(t, version.V2_2, agg.d[kv.CommitmentDomain].kvWriteVersion())
}

func TestPBinAggregatorRestoresStoppedShadow(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	variant := TrieVariantHexBin
	require.NoError(t, WriteErigonDBSettings(dirs, &ErigonDBSettings{TrieVariant: &variant}))
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	activation := uint64(10)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		genesis := common.Hash{1}
		if err := rawdb.WriteCanonicalHash(tx, genesis, 0); err != nil {
			return err
		}
		if err := rawdb.WriteChainConfig(tx, genesis, &chain.Config{BinaryTrieTime: &activation}); err != nil {
			return err
		}
		return rawdb.WriteCommitmentDomainStopped(tx, kv.CommitmentBinDomain)
	}))
	agg := NewTest(dirs).Logger(log.New()).MustOpen(t.Context())
	t.Cleanup(agg.Close)
	require.NoError(t, agg.OpenFolder(db))
	require.True(t, agg.CommitmentDomainStopped(kv.CommitmentBinDomain))
	require.False(t, agg.CommitmentDomainStopped(kv.CommitmentDomain))
}
