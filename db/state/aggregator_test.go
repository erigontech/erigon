// Copyright 2024 The Erigon Authors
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
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const collateAll = uint64(math.MaxUint64)

func TestSetDomainStepsInFrozenFile(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		spec    string
		want    uint64
		wantErr bool
	}{
		{spec: "", want: 0}, // unset must mean "no override" (use erigondb.toml), matching the node's nil-pointer path
		{spec: "Inf", want: config3.UnboundedDomainMerge},
		{spec: "inf", want: config3.UnboundedDomainMerge},
		{spec: "5", want: 5},
		{spec: "0", wantErr: true},
		{spec: "bad", wantErr: true},
	} {
		t.Run(tc.spec, func(t *testing.T) {
			a := &Aggregator{}
			err := a.SetDomainStepsInFrozenFile(tc.spec)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, a.erigondbDomainStepsInFrozenFile)
		})
	}
}

// Accessors hold offsets into the data file, so a rewrite makes every version of them stale.
func TestSqeezeRemovesAccessorsOfAnyVersion(t *testing.T) {
	for _, prefix := range []string{"v1.0", "v1"} {
		t.Run(prefix, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			agg := NewTest(dirs).MustOpen(t.Context())
			defer agg.Close()

			writeTestKVFile(t, filepath.Join(dirs.SnapDomain, prefix+"-code.0-16.kv"), dirs.Tmp, log.New())
			kept := []string{"v1-code.16-32.bt", "v1-storage.0-16.bt", "v2.0-code.16-32.bt"}
			for _, name := range append([]string{prefix + "-code.0-16.bt", "v2.0-code.0-16.bt", "v1.2-code.0-16.kvei"}, kept...) {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), nil, 0o644))
			}

			require.NoError(t, agg.Sqeeze(t.Context(), kv.CodeDomain))

			entries, err := os.ReadDir(dirs.SnapDomain)
			require.NoError(t, err)
			var got []string
			for _, e := range entries {
				got = append(got, e.Name())
			}
			require.ElementsMatch(t, append(kept, prefix+"-code.0-16.kv"), got)
		})
	}
}

// The names of the domain and of the extension may also be part of the datadir.
func TestSqeezeIgnoresNamesInDatadir(t *testing.T) {
	dirs := datadir.New(filepath.Join(t.TempDir(), "my.kv", "code"))
	agg := NewTest(dirs).MustOpen(t.Context())
	defer agg.Close()

	accounts := filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-16.kv")
	accountsAccessor := filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-16.bt")
	codeAccessor := filepath.Join(dirs.SnapDomain, "v1.0-code.0-16.bt")
	// Not a valid .kv file, so Sqeeze fails if it opens it.
	require.NoError(t, os.WriteFile(accounts, []byte("accounts"), 0o644))
	writeTestKVFile(t, filepath.Join(dirs.SnapDomain, "v1.0-code.0-16.kv"), dirs.Tmp, log.New())
	require.NoError(t, os.WriteFile(accountsAccessor, nil, 0o644))
	require.NoError(t, os.WriteFile(codeAccessor, nil, 0o644))

	require.NoError(t, agg.Sqeeze(t.Context(), kv.CodeDomain))

	require.FileExists(t, accountsAccessor)
	require.NoFileExists(t, codeAccessor)
}

func generateKV(tb testing.TB, tmp string, keySize, valueSize, keyCount int, logger log.Logger, compressFlags seg.FileCompression) string {
	tb.Helper()

	rnd := newRnd(0)
	values := make([]byte, valueSize)

	dataPath := filepath.Join(tmp, fmt.Sprintf("%dk.kv", keyCount/1000))
	comp, err := seg.NewCompressor(tb.Context(), "cmp", dataPath, tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(tb, err)

	bufSize := 8 * datasize.KB
	if keyCount > 1000 { // windows CI can't handle much small parallel disk flush
		bufSize = 1 * datasize.MB
	}
	collector := etl.NewCollector(btindex.BtreeLogPrefix+" genCompress", tb.TempDir(), etl.NewSortableBuffer(bufSize), logger)
	defer collector.Close()

	for i := range keyCount {
		key := make([]byte, keySize)
		n, err := rnd.Read(key)
		require.Equal(tb, keySize, n)
		binary.BigEndian.PutUint64(key[keySize-8:], uint64(i))
		require.NoError(tb, err)

		n, err = rnd.Read(values[:rnd.IntN(valueSize)+1])
		require.NoError(tb, err)

		err = collector.Collect(key, values[:n])
		require.NoError(tb, err)
	}

	writer := seg.NewWriter(comp, compressFlags)
	defer writer.Close()

	loader := func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		_, err = writer.Write(k)
		require.NoError(tb, err)
		_, err = writer.Write(v)
		require.NoError(tb, err)
		return nil
	}

	err = collector.Load(nil, "", loader, etl.TransformArgs{})
	require.NoError(tb, err)

	err = comp.Compress()
	require.NoError(tb, err)
	comp.Close()

	decomp, err := seg.NewDecompressor(dataPath)
	require.NoError(tb, err)
	defer decomp.Close()
	compPath := decomp.FilePath()
	ps := background.NewProgressSet()

	IndexFile := filepath.Join(tmp, fmt.Sprintf("%dk.bt", keyCount/1000))
	r := seg.NewReader(decomp.MakeGetter(), compressFlags)
	kveiFile := strings.TrimSuffix(IndexFile, ".bt") + ".kvei"
	err = btindex.BuildBtreeIndexWithDecompressor(IndexFile, kveiFile, r, ps, tb.TempDir(), 777, logger, true, statecfg.AccessorBTree|statecfg.AccessorExistence)
	require.NoError(tb, err)

	return compPath
}

func testDbAndAggregatorv3(tb testing.TB, stepSize uint64) (kv.RwDB, *Aggregator) {
	tb.Helper()
	logger := log.New()
	dirs := datadir.New(tb.TempDir())
	db := mdbxtest.InMem(tb, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
	tb.Cleanup(db.Close)

	agg := NewTest(dirs).StepSize(stepSize).Logger(logger).MustOpen(tb.Context())
	tb.Cleanup(agg.Close)
	err := agg.OpenFolder(db)
	require.NoError(tb, err)
	return db, agg
}

// The children of a closed ro-tx are reused by the next one, so a second Close of the closed tx
// must leave the next tx intact.
func TestAggregatorRoTxSecondCloseLeavesTheNextTxAlone(t *testing.T) {
	_, agg := testDbAndAggregatorv3(t, 16)
	for range 100 {
		first := agg.BeginFilesRo()
		children := first.arena
		first.Close()
		second := agg.BeginFilesRo()
		if second.arena != children {
			second.Close()
			continue
		}
		first.Close()
		require.NotNil(t, second.d[kv.AccountsDomain])
		require.Same(t, agg.d[kv.AccountsDomain], second.d[kv.AccountsDomain].d)
		second.Close()
		return
	}
	t.Fatal("BeginFilesRo never reused the children of a closed tx")
}

// TestReferencesInCommitmentBranchesConcurrent exercises the lock guarding the runtime-mutable
// commitment flag against the reload-writes-while-merge-reads race; meaningful under -race.
func TestReferencesInCommitmentBranchesConcurrent(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)

	const iters = 2000
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range iters {
			agg.applyReferencesInCommitmentBranches(i%2 == 0)
		}
	})
	wg.Go(func() {
		for range iters {
			_ = agg.referencesInCommitmentBranches()
		}
	})
	wg.Wait()
}

// TestFilesAmountConcurrent exercises FilesAmount against concurrent dirtyFiles
// mutation as done by background file integration; meaningful under -race.
func TestFilesAmountConcurrent(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)

	d := agg.d[kv.AccountsDomain]
	const iters = 2000
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range iters {
			item := &FilesItem{startTxNum: uint64(i), endTxNum: uint64(i + 1)}
			agg.dirtyFilesLock.Lock()
			d.dirtyFiles.Set(item)
			agg.dirtyFilesLock.Unlock()
			agg.dirtyFilesLock.Lock()
			d.dirtyFiles.Delete(item)
			agg.dirtyFilesLock.Unlock()
		}
	})
	wg.Go(func() {
		for range iters {
			_ = agg.FilesAmount()
		}
	})
	wg.Wait()
}

// generate test data for table tests, containing n; n < 20 keys of length 20 bytes and values of length <= 16 bytes
func generateInputData(tb testing.TB, keySize, valueSize, keyCount int) ([][]byte, [][]byte) {
	tb.Helper()

	rnd := newRnd(0)
	values := make([][]byte, keyCount)
	keys := make([][]byte, keyCount)

	bk, bv := make([]byte, keySize), make([]byte, valueSize)
	for i := range keyCount {
		n, err := rnd.Read(bk)
		require.Equal(tb, keySize, n)
		require.NoError(tb, err)
		keys[i] = bytes.Clone(bk[:n])

		n, err = rnd.Read(bv[:rnd.IntN(valueSize)+1])
		require.NoError(tb, err)

		values[i] = bytes.Clone(bv[:n])
	}
	return keys, values
}

// also useful to decode given input into v3 account
func Test_helper_decodeAccountv3Bytes(t *testing.T) {
	t.Parallel()
	input, err := hex.DecodeString("000114000101")
	require.NoError(t, err)

	acc := accounts.Account{}
	_ = accounts.DeserialiseV3(&acc, input)
	fmt.Printf("input %x nonce %d balance %d codeHash %d\n", input, acc.Nonce, acc.Balance.Uint64(), acc.CodeHash.Value())
}

func TestAggregator_CheckDependencyHistoryII(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	stepSize := uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	generateAccountsFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCodeFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateStorageFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})

	require.NoError(t, agg.OpenFolder(db))

	aggTx := agg.BeginFilesRo()
	defer aggTx.Close()

	checkFn := func(files visibleFiles, merged bool) {
		if merged {
			require.Equal(t, 1, len(files))
			require.Equal(t, uint64(0), files[0].startTxNum/stepSize)
			require.Equal(t, uint64(2), files[0].endTxNum/stepSize)
		} else {
			require.Equal(t, 2, len(files))
			require.Equal(t, uint64(0), files[0].startTxNum/stepSize)
			require.Equal(t, uint64(1), files[0].endTxNum/stepSize)
			require.Equal(t, uint64(1), files[1].startTxNum/stepSize)
			require.Equal(t, uint64(2), files[1].endTxNum/stepSize)
		}
	}

	checkFn(aggTx.d[kv.AccountsDomain].ht.files, true)
	checkFn(aggTx.d[kv.CodeDomain].ht.files, true)
	checkFn(aggTx.d[kv.StorageDomain].ht.files, true)
	checkFn(aggTx.d[kv.AccountsDomain].ht.iit.files, true)
	checkFn(aggTx.d[kv.CodeDomain].ht.iit.files, true)
	checkFn(aggTx.d[kv.StorageDomain].ht.iit.files, true)

	aggTx.Close()

	// delete merged code history file
	codeMergedFile := filepath.Join(agg.Dirs().SnapHistory, "v1.0-code.0-2.v")
	exist, err := dir.FileExist(codeMergedFile)
	require.NoError(t, err)
	require.True(t, exist)
	agg.closeDirtyFiles() // because windows

	require.NoError(t, dir.RemoveFile(codeMergedFile))

	require.NoError(t, agg.OpenFolder(db))
	aggTx = agg.BeginFilesRo()
	defer aggTx.Close()

	checkFn(aggTx.d[kv.AccountsDomain].ht.files, true)
	checkFn(aggTx.d[kv.CodeDomain].ht.files, false)
	checkFn(aggTx.d[kv.StorageDomain].ht.files, true)
	checkFn(aggTx.d[kv.AccountsDomain].ht.iit.files, true)
	checkFn(aggTx.d[kv.CodeDomain].ht.iit.files, false)
	checkFn(aggTx.d[kv.StorageDomain].ht.iit.files, true)
}

func TestAggregator_CheckDependencyBtwnDomains(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	stepSize := uint64(10)
	// testDbAggregatorWithNoFiles(t,  stepSize * 32, &testAggConfig{
	// 	stepSize:                         10,
	// 	disableCommitmentBranchTransform: false,
	// })
	db, agg := testDbAndAggregatorv3(t, stepSize)

	require.NotNil(t, agg.d[kv.AccountsDomain].checker)
	require.NotNil(t, agg.d[kv.StorageDomain].checker)
	require.NotNil(t, agg.checker)
	require.Nil(t, agg.d[kv.CommitmentDomain].checker)

	generateAccountsFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCodeFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateStorageFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}, {0, 2}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 1}, {1, 2}})

	require.NoError(t, agg.OpenFolder(db))

	aggTx := agg.BeginFilesRo()
	defer aggTx.Close()

	checkFn := func(files visibleFiles, merged bool) {
		if merged {
			require.Equal(t, 1, len(files))
			require.Equal(t, uint64(0), files[0].startTxNum/stepSize)
			require.Equal(t, uint64(2), files[0].endTxNum/stepSize)
		} else {
			require.Equal(t, 2, len(files))
			require.Equal(t, uint64(0), files[0].startTxNum/stepSize)
			require.Equal(t, uint64(1), files[0].endTxNum/stepSize)
			require.Equal(t, uint64(1), files[1].startTxNum/stepSize)
			require.Equal(t, uint64(2), files[1].endTxNum/stepSize)
		}
	}
	checkFn(aggTx.d[kv.AccountsDomain].files, false)
	checkFn(aggTx.d[kv.CodeDomain].files, true)
	checkFn(aggTx.d[kv.StorageDomain].files, false)
	checkFn(aggTx.d[kv.CommitmentDomain].files, false)
}

func TestReceiptFilesVersionAdjust(t *testing.T) {
	touchFn := func(t *testing.T, dirs datadir.Dirs, file string) {
		t.Helper()
		fullpath := filepath.Join(dirs.SnapDomain, file)
		ofile, err := os.Create(fullpath)
		require.NoError(t, err)
		require.NoError(t, ofile.Close())
	}

	t.Run("v1.0 files", func(t *testing.T) {
		// Schema is global and edited by subtests
		backup := statecfg.Schema
		t.Cleanup(func() {
			statecfg.Schema = backup
		})
		require, logger := require.New(t), log.New()
		dirs := datadir.New(t.TempDir())

		db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
		t.Cleanup(db.Close)

		touchFn(t, dirs, "v1.0-receipt.0-2048.kv")
		touchFn(t, dirs, "v1.0-receipt.2048-2049.kv")

		agg := NewTest(dirs).Logger(logger).MustOpen(t.Context())
		t.Cleanup(agg.Close)

		kv_versions := agg.d[kv.ReceiptDomain].FileVersion.DataKV
		v_versions := agg.d[kv.ReceiptDomain].Hist.FileVersion.DataV

		require.Equal(kv_versions.Current, version.V1_1)
		require.Equal(kv_versions.MinSupported, version.V1_0)
		require.Equal(v_versions.Current, version.V1_1)
		require.Equal(v_versions.MinSupported, version.V1_0)
	})

	t.Run("v1.1 files", func(t *testing.T) {
		backup := statecfg.Schema
		t.Cleanup(func() {
			statecfg.Schema = backup
		})
		require, logger := require.New(t), log.New()
		dirs := datadir.New(t.TempDir())

		db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
		t.Cleanup(db.Close)

		touchFn(t, dirs, "v1.1-receipt.0-2048.kv")
		touchFn(t, dirs, "v1.1-receipt.2048-2049.kv")

		agg := NewTest(dirs).Logger(logger).MustOpen(t.Context())
		t.Cleanup(agg.Close)

		kv_versions := agg.d[kv.ReceiptDomain].FileVersion.DataKV
		v_versions := agg.d[kv.ReceiptDomain].Hist.FileVersion.DataV

		require.Equal(kv_versions.Current, version.V1_1)
		require.Equal(kv_versions.MinSupported, version.V1_0)
		require.Equal(v_versions.Current, version.V1_1)
		require.Equal(v_versions.MinSupported, version.V1_0)
	})

	t.Run("v2.0 files", func(t *testing.T) {
		backup := statecfg.Schema
		t.Cleanup(func() {
			statecfg.Schema = backup
		})
		require, logger := require.New(t), log.New()
		dirs := datadir.New(t.TempDir())

		db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
		t.Cleanup(db.Close)

		touchFn(t, dirs, "v2.0-receipt.0-2048.kv")
		touchFn(t, dirs, "v2.0-receipt.2048-2049.kv")

		agg := NewTest(dirs).Logger(logger).MustOpen(t.Context())
		t.Cleanup(agg.Close)

		kv_versions := agg.d[kv.ReceiptDomain].FileVersion.DataKV
		v_versions := agg.d[kv.ReceiptDomain].Hist.FileVersion.DataV

		require.True(kv_versions.Current.Cmp(version.V2_1) >= 0)
		require.Equal(kv_versions.MinSupported, version.V1_0)
		require.True(v_versions.Current.Cmp(version.V2_1) >= 0)
		require.Equal(v_versions.MinSupported, version.V1_0)
	})

	t.Run("empty files", func(t *testing.T) {
		backup := statecfg.Schema
		t.Cleanup(func() {
			statecfg.Schema = backup
		})
		require, logger := require.New(t), log.New()
		dirs := datadir.New(t.TempDir())

		db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
		t.Cleanup(db.Close)
		agg := NewTest(dirs).Logger(logger).MustOpen(t.Context())
		t.Cleanup(agg.Close)

		kv_versions := agg.d[kv.ReceiptDomain].FileVersion.DataKV
		v_versions := agg.d[kv.ReceiptDomain].Hist.FileVersion.DataV

		require.True(kv_versions.Current.Cmp(version.V2_1) >= 0)
		require.Equal(kv_versions.MinSupported, version.V1_0)
		require.True(v_versions.Current.Cmp(version.V2_1) >= 0)
		require.Equal(v_versions.MinSupported, version.V1_0)
	})
}

func generateDomainFiles(t *testing.T, name string, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	ver := version.V1_0_standart
	stepSize := uint64(10)
	domain := NewE3SnapSchemaBuilder(statecfg.AccessorBTree|statecfg.AccessorExistence, stepSize).
		Data(dirs.SnapDomain, name, DataExtensionKv, ver).
		BtIndex(ver).Existence(ver).
		Build()
	populateFiles2(t, dirs, domain, stepSize, ranges)

	history := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, stepSize).
		Data(dirs.SnapHistory, name, DataExtensionV, ver).
		Accessor(dirs.SnapAccessors, version.Versions{Current: version.V2_0, MinSupported: version.V2_0}).
		Build()
	populateFiles2(t, dirs, history, stepSize, ranges)

	ii := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, stepSize).
		Data(dirs.SnapIdx, name, DataExtensionEf, ver).
		Accessor(dirs.SnapAccessors, ver).
		Build()
	populateFiles2(t, dirs, ii, stepSize, ranges)
}

func generateAccountsFile(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	generateDomainFiles(t, "accounts", dirs, ranges)
}

func generateCodeFile(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	generateDomainFiles(t, "code", dirs, ranges)
}

func generateStorageFile(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	generateDomainFiles(t, "storage", dirs, ranges)
}

func generateCommitmentFile(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	ver := version.V1_0_standart
	stepSize := uint64(10)
	schema := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, stepSize).
		Data(dirs.SnapDomain, "commitment", DataExtensionKv, ver).
		Accessor(dirs.SnapDomain, ver).
		Build()
	populateFiles2(t, dirs, schema, stepSize, ranges)
}

// generateCommitmentHistoryAndIndexFiles creates only the history (.v) and inverted-index (.ef)
// files for the commitment domain, without touching the KV domain files. Use this when you want
// commitment values to appear already-merged while history still needs merging.
func generateCommitmentHistoryAndIndexFiles(t *testing.T, dirs datadir.Dirs, ranges []testFileRange) {
	t.Helper()
	ver := version.V1_0_standart
	stepSize := uint64(10)
	history := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, stepSize).
		Data(dirs.SnapHistory, "commitment", DataExtensionV, ver).
		Accessor(dirs.SnapAccessors, version.Versions{Current: version.V2_0, MinSupported: version.V2_0}).
		Build()
	populateFiles2(t, dirs, history, stepSize, ranges)

	ii := NewE3SnapSchemaBuilder(statecfg.AccessorHashMap, stepSize).
		Data(dirs.SnapIdx, "commitment", DataExtensionEf, ver).
		Accessor(dirs.SnapAccessors, ver).
		Build()
	populateFiles2(t, dirs, ii, stepSize, ranges)
}

// TestAggregator_BuildFiles_GapRefuses verifies that buildFilesInBackground
// refuses to aggregate when MDBX's earliest history entry lies strictly above
// the next step to build AND snapshot files already cover the earlier range.
// This is the scenario that silently corrupted state after a partial
// OtterSync: the preverified set stopped at step S, MDBX only had history
// for step S+k (from a short catch-up execution), and the aggregator produced
// empty files for steps S..S+k-1 that the merge later combined with
// preverified inputs to advertise phantom coverage.
func TestAggregator_BuildFiles_GapRefuses(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	// generate* helpers hardcode stepSize=10; keep our aggregator consistent.
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	// Establish the "preverified snapshots cover [0,5)" side of the gap.
	// Without this, the guard must not fire (a fresh datadir writing only to
	// later steps is legitimate, not a bug).
	dirs := agg.Dirs()
	generateAccountsFile(t, dirs, []testFileRange{{0, 5}})
	generateStorageFile(t, dirs, []testFileRange{{0, 5}})
	generateCodeFile(t, dirs, []testFileRange{{0, 5}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 5}})
	require.NoError(t, agg.OpenFolder(db))

	// Establish the "MDBX only has step 10" side of the gap.
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 100, []byte("k"))

	// Ask the aggregator to build up through step 11.
	// With the guard, step=5 (files cover 0..5), firstInDB=10, firstInDB>step
	// → refuse. No new accounts file gets produced.
	require.NoError(t, agg.BuildFiles(db, 11*stepSize, collateAll))

	// Only the pre-existing file v1.0-accounts.0-5.kv should be present.
	files, err := dir.ListFiles(dirs.SnapDomain, ".kv")
	require.NoError(t, err)
	for _, f := range files {
		if strings.Contains(f, "-accounts.") {
			require.Contains(t, f, "0-5",
				"only the pre-existing 0-5 accounts file should remain; got %s", f)
		}
	}
}

// TestAggregator_BuildFilesInBackground_SkippedWhenUnwindInProgress pins
// the mode-B gate: while SetUnwindInProgress(true) is set, the async
// per-step file build must short-circuit before collating. Without
// this, narrow per-step files race the unwind tx and overlap the
// pre-mode-B broad boundary file in the visibility set, surfacing as
// wrong-trie-root ~209 blocks past the unwind target during forward
// exec.
func TestAggregator_BuildFilesInBackground_SkippedWhenUnwindInProgress(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	// Seed enough history that buildFilesInBackground would normally
	// produce a step-0 file: a key at txNum 1 in step 0 plus a key at
	// txNum 11 in step 1 so visMin lands below step 1 and the loop
	// would otherwise iterate.
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 1, []byte("k0"))
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 11, []byte("k1"))

	agg.SetUnwindInProgress(true)
	fin := agg.BuildFilesInBackground(db, 2*stepSize, collateAll)
	<-fin
	agg.SetUnwindInProgress(false)

	files, err := dir.ListFiles(agg.Dirs().SnapDomain, ".kv")
	require.NoError(t, err)
	for _, f := range files {
		require.NotContains(t, f, "-accounts.0-",
			"buildFilesInBackground must not produce any accounts file while SetUnwindInProgress(true); got %s", f)
	}
}

// TestAggregator_NotifyOnFilesChange_CarriesBuiltFileNames pins the
// contract that after BuildFiles/IntegrateDirtyFiles produces a new
// step file, the OnFilesChange callback MUST receive the file names
// (not nil). Inventory is authoritative: every file created on disk
// must be registered in Inventory synchronously via this notification.
// A nil fire silently drops the file from Inventory, breaking
// downstream consumers (V2 chain.toml publish, mode-B trim/regen,
// straddle detection). Live-caught 2026-07-02 iter 3 mode_b @30k hoodi
// (v2.0-storage.284-285.kv landed on disk but never in Inventory →
// state_hits=0 in collectFilesPastBlock → coverage gap at step 283 →
// receiptHash mismatch post-unwind).
func TestAggregator_NotifyOnFilesChange_CarriesBuiltFileNames(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	var got [][]string
	agg.OnFilesChange(func(names []string) {
		got = append(got, append([]string(nil), names...))
	}, nil)

	// Seed enough history that BuildFiles produces step-0 file.
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 1, []byte("k0"))
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 11, []byte("k1"))

	require.NoError(t, agg.BuildFiles(db, 2*stepSize, collateAll))

	// At least one notification must carry non-empty file names.
	// The file names must include the step-0 accounts .kv produced by
	// the build.
	var haveNames bool
	var sawAccountsKV bool
	for _, batch := range got {
		if len(batch) > 0 {
			haveNames = true
		}
		for _, n := range batch {
			if strings.Contains(n, "-accounts.0-") && strings.HasSuffix(n, ".kv") {
				sawAccountsKV = true
			}
		}
	}
	require.True(t, haveNames,
		"OnFilesChange fired %d times but every call had nil/empty names; "+
			"IntegrateDirtyFiles must pass the built file paths so Inventory can register them",
		len(got))
	require.True(t, sawAccountsKV,
		"OnFilesChange notifications did not include the built accounts step-0 .kv file; "+
			"got batches=%v",
		got)
}

// A step every domain and index already holds in files builds nothing, and
// announcing that nothing would trip the authoritative-notification guard.
// Rebuilding such a step must be a no-op, since a background build can land
// the step between a caller choosing it and building it.
func TestAggregator_BuildFiles_AlreadyBuiltStepIsNoop(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	var batches int
	agg.OnFilesChange(func([]string) { batches++ }, nil)

	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 1, []byte("k0"))
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 11, []byte("k1"))
	require.NoError(t, agg.BuildFiles(db, 2*stepSize, collateAll))
	built := batches

	require.NotPanics(t, func() {
		require.NoError(t, agg.buildFiles(t.Context(), db, kv.Step(0), collateAll, nil))
	})
	require.Equal(t, built, batches, "a build that produced no file must not notify")
}

// TestAggregator_OpenFolder_NotifiesForFilesLandedByDownloader pins
// the disk-rescan-notifies-Inventory contract: without a
// NotifyOnFilesChange fire from OpenFolder, downloader-landed files
// are visible in the aggregator but invisible to Inventory, and
// mode-B unwind's cleanup path silently skips them.
func TestAggregator_OpenFolder_NotifiesForFilesLandedByDownloader(t *testing.T) {
	// Legacy-shaped commitment fixture; its schema switch is global.
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	// Simulate the downloader landing preverified files while OpenFolder
	// hasn't fired yet. Files exist on disk; aggregator is unaware.
	dirs := agg.Dirs()
	generateAccountsFile(t, dirs, []testFileRange{{0, 1}})
	generateStorageFile(t, dirs, []testFileRange{{0, 1}})
	generateCodeFile(t, dirs, []testFileRange{{0, 1}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})

	var got [][]string
	agg.OnFilesChange(func(names []string) {
		got = append(got, append([]string(nil), names...))
	}, nil)

	require.NoError(t, agg.OpenFolder(db))

	// At least one notification must fire with non-empty names, and
	// those names must include each domain's .kv so Inventory can
	// register them.
	var haveNotification bool
	var sawAccountsKV, sawStorageKV, sawCodeKV, sawCommitmentKV bool
	for _, batch := range got {
		if len(batch) > 0 {
			haveNotification = true
		}
		for _, n := range batch {
			if strings.Contains(n, "-accounts.0-1.kv") {
				sawAccountsKV = true
			}
			if strings.Contains(n, "-storage.0-1.kv") {
				sawStorageKV = true
			}
			if strings.Contains(n, "-code.0-1.kv") {
				sawCodeKV = true
			}
			if strings.Contains(n, "-commitment.0-1.kv") {
				sawCommitmentKV = true
			}
		}
	}
	require.True(t, haveNotification,
		"OpenFolder did not fire OnFilesChange with any file names — preverified downloads would stay invisible to Inventory; got batches=%v",
		got)
	require.True(t, sawAccountsKV, "OpenFolder notification missing accounts .kv; got batches=%v", got)
	require.True(t, sawStorageKV, "OpenFolder notification missing storage .kv; got batches=%v", got)
	require.True(t, sawCodeKV, "OpenFolder notification missing code .kv; got batches=%v", got)
	require.True(t, sawCommitmentKV, "OpenFolder notification missing commitment .kv; got batches=%v", got)
}

// TestAggregator_OpenFolder_NotifiesSnapRelativePaths pins the
// notification-format contract: OpenFolder's OnFilesChange fire must
// carry snap-relative paths ("domain/foo.kv"), same as retire/merge
// callers. If it delivers absolute paths, downstream RelPathForName
// re-prepends "domain/" and produces "domain/<absolute-path>", which
// the seeder then tries to lstat as "<snapDir>/domain/<absolute>" — a
// non-existent path — and every post-advance Seed logs a WARN. Seen
// live in the 2026-07-{27,28,29} continuous-soak logs.
func TestAggregator_OpenFolder_NotifiesSnapRelativePaths(t *testing.T) {
	// Legacy-shaped commitment fixture; its schema switch is global.
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	dirs := agg.Dirs()
	generateAccountsFile(t, dirs, []testFileRange{{0, 1}})
	generateStorageFile(t, dirs, []testFileRange{{0, 1}})
	generateCodeFile(t, dirs, []testFileRange{{0, 1}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})

	var got []string
	agg.OnFilesChange(func(names []string) {
		got = append(got, names...)
	}, nil)

	require.NoError(t, agg.OpenFolder(db))

	require.NotEmpty(t, got, "expected at least one file in the OnFilesChange batch")
	for _, name := range got {
		require.False(t, filepath.IsAbs(name),
			"OpenFolder notification carries absolute path %q; retire/merge callers pass snap-relative paths, so consumers assume the same", name)
		require.False(t, strings.Contains(name, dirs.Snap),
			"OpenFolder notification %q contains snap-dir prefix %q; expected snap-relative form like \"domain/foo.kv\"", name, dirs.Snap)
	}
}

// TestAggregator_Files_ReflectsOnDiskAfterOpenFolder pins the other
// half of the bootstrap contract: after OpenFolder rescans disk, the
// aggregator's visible-file set (Files()) must include every domain
// .kv on disk. This is the source Provider construction reads via
// addBootstrapFile (provider.go:785) to seed Inventory on restart
// against an existing datadir. Without this, the restart-scenario is
// silently broken and the "unwind cleanup didn't run" surface repeats.
func TestAggregator_Files_ReflectsOnDiskAfterOpenFolder(t *testing.T) {
	// Legacy-shaped commitment fixture; its schema switch is global.
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)
	dirs := agg.Dirs()

	// Seed disk BEFORE OpenFolder — mirrors "Provider constructed against
	// existing datadir, aggregator has not scanned yet".
	generateAccountsFile(t, dirs, []testFileRange{{0, 1}})
	generateStorageFile(t, dirs, []testFileRange{{0, 1}})
	generateCodeFile(t, dirs, []testFileRange{{0, 1}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})

	require.NoError(t, agg.OpenFolder(db))

	files := agg.Files()
	var sawAccounts, sawStorage, sawCode, sawCommitment bool
	for _, p := range files {
		if strings.Contains(p, "-accounts.0-1.kv") {
			sawAccounts = true
		}
		if strings.Contains(p, "-storage.0-1.kv") {
			sawStorage = true
		}
		if strings.Contains(p, "-code.0-1.kv") {
			sawCode = true
		}
		if strings.Contains(p, "-commitment.0-1.kv") {
			sawCommitment = true
		}
	}
	require.True(t, sawAccounts, "Aggregator.Files() missing accounts .kv after OpenFolder; got %v", files)
	require.True(t, sawStorage, "Aggregator.Files() missing storage .kv after OpenFolder; got %v", files)
	require.True(t, sawCode, "Aggregator.Files() missing code .kv after OpenFolder; got %v", files)
	require.True(t, sawCommitment, "Aggregator.Files() missing commitment .kv after OpenFolder; got %v", files)
}

// TestAggregator_ReloadFiles_NotifiesForFilesLandedByRename pins the
// notify-on-rescan contract for ReloadFiles(). Convert / squeeze paths
// (commitment_convert.go, squeeze.go) rename files into the snapshots
// dir then call ReloadFiles to re-scan; without a notification,
// Inventory silently misses the new files until the next unrelated
// OpenFolder or scan tick fires.
func TestAggregator_ReloadFiles_NotifiesForFilesLandedByRename(t *testing.T) {
	// Legacy-shaped commitment fixture; its schema switch is global.
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)
	dirs := agg.Dirs()

	// Baseline: one round of files + initial OpenFolder so the aggregator
	// has a known-populated visible set before the rename simulation.
	generateAccountsFile(t, dirs, []testFileRange{{0, 1}})
	generateStorageFile(t, dirs, []testFileRange{{0, 1}})
	generateCodeFile(t, dirs, []testFileRange{{0, 1}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))

	// Register the listener AFTER OpenFolder so its baseline fires
	// don't muddy the result — we only care about what ReloadFiles emits.
	var got [][]string
	agg.OnFilesChange(func(names []string) {
		got = append(got, append([]string(nil), names...))
	}, nil)

	// Simulate convert/squeeze: rename produces a new step's worth of
	// files that only ReloadFiles will pick up.
	generateAccountsFile(t, dirs, []testFileRange{{1, 2}})
	generateStorageFile(t, dirs, []testFileRange{{1, 2}})
	generateCodeFile(t, dirs, []testFileRange{{1, 2}})
	generateCommitmentFile(t, dirs, []testFileRange{{1, 2}})

	require.NoError(t, agg.ReloadFiles())

	var haveNotification bool
	var sawAccountsKV, sawStorageKV, sawCodeKV, sawCommitmentKV bool
	for _, batch := range got {
		if len(batch) > 0 {
			haveNotification = true
		}
		for _, n := range batch {
			if strings.Contains(n, "-accounts.1-2.kv") {
				sawAccountsKV = true
			}
			if strings.Contains(n, "-storage.1-2.kv") {
				sawStorageKV = true
			}
			if strings.Contains(n, "-code.1-2.kv") {
				sawCodeKV = true
			}
			if strings.Contains(n, "-commitment.1-2.kv") {
				sawCommitmentKV = true
			}
		}
	}
	require.True(t, haveNotification,
		"ReloadFiles did not fire OnFilesChange with any names — convert/squeeze rename output would stay invisible to Inventory; got batches=%v", got)
	require.True(t, sawAccountsKV, "ReloadFiles notification missing accounts.1-2.kv; got batches=%v", got)
	require.True(t, sawStorageKV, "ReloadFiles notification missing storage.1-2.kv; got batches=%v", got)
	require.True(t, sawCodeKV, "ReloadFiles notification missing code.1-2.kv; got batches=%v", got)
	require.True(t, sawCommitmentKV, "ReloadFiles notification missing commitment.1-2.kv; got batches=%v", got)
}

// TestAggregator_BuildFiles_EmptyStepOK verifies the corollary: on a fresh
// datadir (no pre-existing snapshot files) where MDBX happens to have no
// history at step 0 but does at a later step, the aggregator is allowed to
// proceed. This is the false-positive case we had to distinguish from the
// real gap-corruption scenario — there are no earlier files to silently
// merge with, so nothing can be corrupted.
func TestAggregator_BuildFiles_EmptyStepOK(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)

	// No pre-generated files. Insert history only at step 1 (not step 0).
	putHistoryKey(t, db, agg.d[kv.AccountsDomain].History.KeysTable, 10, []byte("k"))

	// BuildFiles must not refuse — the guard's `step > 0` clause should let
	// this through.
	require.NoError(t, agg.BuildFiles(db, 2*stepSize, collateAll))
}

// putHistoryKey inserts a single (txNumBE, key) pair into the domain's
// History.KeysTable. The table is a DupSort table, but DupSort Put semantics
// are equivalent to Put for a single value, which is all these tests need.
func putHistoryKey(t *testing.T, db kv.RwDB, table string, txNum uint64, k []byte) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], txNum)
		return tx.Put(table, key[:], k)
	}))
}

func TestAggregator_CommitmentHistoryOnlyMerge(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	// Regression: when commitment values are already merged (values.needMerge=false) but history
	// is not, the old aggregator.mergeFiles called commitmentValTransformDomain with a zero
	// MergeRange, causing "failed to create commitment value transformer: file
	// v2.0-storage.0-0.kv was not found".
	stepSize := uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)
	agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, true)
	dirs := agg.Dirs()

	// Accounts/storage/code: all files merged {0,2}, no further merge needed.
	generateAccountsFile(t, dirs, []testFileRange{{0, 2}})
	generateStorageFile(t, dirs, []testFileRange{{0, 2}})
	generateCodeFile(t, dirs, []testFileRange{{0, 2}})
	// Commitment KV: merged {0,2} — values.needMerge will be false.
	generateCommitmentFile(t, dirs, []testFileRange{{0, 2}})
	// Commitment history+index: unmerged {0,1},{1,2} — history.needMerge will be true.
	generateCommitmentHistoryAndIndexFiles(t, dirs, []testFileRange{{0, 1}, {1, 2}})

	require.NoError(t, agg.OpenFolder(db))

	aggTx := agg.BeginFilesRo()
	r := aggTx.findMergeRange(2*stepSize, stepSize, 32)
	aggTx.Close()

	// Precondition: confirm the exact scenario that triggers the bug.
	require.False(t, r.domain[kv.CommitmentDomain].values.needMerge, "commitment values already merged")
	require.True(t, r.domain[kv.CommitmentDomain].history.any(), "commitment history needs merging")
	require.True(t, r.domain[kv.CommitmentDomain].any())

	// Before fix: mergeFiles returned "failed to create commitment value transformer: file
	// v2.0-storage.0-0.kv was not found" because the transformer was called with the
	// zero-value MergeRange from values (needMerge=false, from=0, to=0).
	somethingDone, err := agg.mergeLoopStep(t.Context(), 2*stepSize)
	require.NoError(t, err)
	require.True(t, somethingDone)

	aggTx = agg.BeginFilesRo()
	defer aggTx.Close()

	ht := aggTx.d[kv.CommitmentDomain].ht
	require.Len(t, ht.files, 1)
	require.Equal(t, uint64(0), ht.files[0].startTxNum)
	require.Equal(t, 2*stepSize, ht.files[0].endTxNum)
	require.Len(t, ht.iit.files, 1)
	require.Equal(t, uint64(0), ht.iit.files[0].startTxNum)
	require.Equal(t, 2*stepSize, ht.iit.files[0].endTxNum)

	require.NoError(t, ht.IntegrityHistoryValueAccessor(t.Context(), true, 0))
	require.NoError(t, ht.iit.IntegrityInvertedIndexAllValuesAreInRange(t.Context(), true, 0))

	for _, tc := range []struct {
		dirPath string
		ext     string
		want    string
	}{
		{dirs.SnapHistory, ".v", "commitment.0-2.v"},
		{dirs.SnapIdx, ".ef", "commitment.0-2.ef"},
		{dirs.SnapAccessors, ".vi", "commitment.0-2.vi"},
		{dirs.SnapAccessors, ".efi", "commitment.0-2.efi"},
	} {
		files, err := dir.ListFiles(tc.dirPath, tc.ext)
		require.NoError(t, err)
		var commitmentFiles []string
		for _, p := range files {
			if strings.Contains(filepath.Base(p), "commitment") {
				commitmentFiles = append(commitmentFiles, p)
			}
		}
		require.Len(t, commitmentFiles, 1)
		require.Contains(t, commitmentFiles[0], tc.want)
	}
}

// TestCommitmentMergeInputsReferenced covers the resolved-inputs predicate that gates merge
// transformer creation. With the write flag off, this predicate alone decides whether the merge
// expands referenced inputs (creating the transformer) or takes the plain fast path (no transformer).
func TestCommitmentMergeInputsReferenced(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	fi := func(fromStep, toStep uint64, v version.Version) *FilesItem {
		return &FilesItem{startTxNum: fromStep * stepSize, endTxNum: toStep * stepSize, version: v}
	}
	cases := []struct {
		name   string
		inputs []*FilesItem
		want   bool
	}{
		{"v2.0 at threshold is referenced", []*FilesItem{fi(0, 2, version.V2_0)}, true},
		{"v1.0 at threshold is referenced", []*FilesItem{fi(0, 2, version.V1_0)}, true},
		{"v2.1 at threshold is referenced", []*FilesItem{fi(0, 2, version.V2_1)}, true},
		{"v2.0 below threshold is plain", []*FilesItem{fi(0, 1, version.V2_0)}, false},
		{"v2.2 is plain", []*FilesItem{fi(0, 2, version.V2_2)}, false},
		{"empty inputs", nil, false},
		{"nil entries skipped", []*FilesItem{nil}, false},
		{"any referenced input wins", []*FilesItem{fi(0, 2, version.V2_1), fi(2, 4, version.V2_0)}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, commitmentMergeInputsReferenced(tc.inputs, stepSize))
		})
	}
}

// TestCommitmentMergeNeedsTransform covers the barrier gate: the commitment merge blocks on the
// account/storage merges only when it needs the merged files — to expand referenced inputs or to
// re-shorten the output. Plain inputs merged without re-shortening (flag off, or flag on below
// threshold) need neither and must not block.
func TestCommitmentMergeNeedsTransform(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	in := func(v version.Version) []*FilesItem {
		return []*FilesItem{{startTxNum: 0, endTxNum: 2 * stepSize, version: v}}
	}
	const fromAbove, toAbove = uint64(0), uint64(20) // 2 steps -> threshold reached
	const fromBelow, toBelow = uint64(0), uint64(10) // 1 step  -> below threshold
	cases := []struct {
		name        string
		inputs      []*FilesItem
		refsEnabled bool
		from, to    uint64
		want        bool
	}{
		{"plain inputs, flag off -> no transform, no block", in(version.V2_2), false, fromAbove, toAbove, false},
		{"plain inputs, flag on, below threshold -> no transform, no block", in(version.V2_2), true, fromBelow, toBelow, false},
		{"plain inputs, flag on, at threshold -> reshorten, block", in(version.V2_2), true, fromAbove, toAbove, true},
		{"referenced input, flag off -> expand, block", in(version.V2_0), false, fromAbove, toAbove, true},
		{"referenced input, flag on -> block", in(version.V2_0), true, fromAbove, toAbove, true},
		{"no inputs -> no transform", nil, true, fromBelow, toBelow, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, commitmentMergeNeedsTransform(tc.inputs, tc.refsEnabled, stepSize, tc.from, tc.to))
		})
	}
}

// TestCommitmentVisibleFilesReferenced covers the planning-time over-approximation that gates the
// range-alignment hold. It reads each file's version through the visible-files layer and must
// report referencing independently of the live write flag (set off here on purpose).
func TestCommitmentVisibleFilesReferenced(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	check := func(t *testing.T, ver version.Version, want bool) {
		t.Helper()
		stepSize := uint64(10)
		db, agg := testDbAndAggregatorv3(t, stepSize)
		agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, false)
		dirs := agg.Dirs()
		ranges := []testFileRange{{0, 2}}
		generateAccountsFile(t, dirs, ranges)
		generateStorageFile(t, dirs, ranges)
		generateCodeFile(t, dirs, ranges)
		generateCommitmentFile(t, dirs, ranges)
		require.NoError(t, agg.OpenFolder(db))

		// Drive the verdict by version+range: set the version directly on the dirty FilesItem
		// (visibleFile.Version reads it live through src), independent of the generated file name.
		var found int
		agg.d[kv.CommitmentDomain].dirtyFiles.Scan(func(it *FilesItem) bool {
			it.version = ver
			found++
			return true
		})
		require.Positive(t, found, "setup must produce a dirty commitment file")

		aggTx := agg.BeginFilesRo()
		got := aggTx.commitmentVisibleFilesReferenced()
		aggTx.Close()
		require.Equal(t, want, got)
	}

	t.Run("v2.0 at-threshold file reports referencing with flag off", func(t *testing.T) {
		check(t, version.V2_0, true)
	})
	t.Run("v2.1 at-threshold file reports referencing with flag off", func(t *testing.T) {
		check(t, version.V2_1, true)
	})
	t.Run("v2.2 file does not report referencing", func(t *testing.T) {
		check(t, version.V2_2, false)
	})
}

func TestAggregator_BuildKVAccessors_ProducesSidecarsForBTreeDomain(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	// Write a tiny v4-shape .kv into the storage domain directory.
	// Coords are raw-txN, non-step-aligned to match a mid-step
	// mode-C emit's shape.
	const fromTxN, toTxN = uint64(1000), uint64(1500)
	finalPath := agg.DomainKVFilePathV4(kv.StorageDomain, fromTxN, toTxN)
	dataPath := finalPath + ".regen"
	tmpDir := t.TempDir()

	comp, err := seg.NewCompressor(ctx, "test", dataPath, tmpDir, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	writer := seg.NewWriter(comp, agg.d[kv.StorageDomain].Compression)
	// Two keys with distinct values — enough for a minimal .kv.
	for _, kv := range []struct{ k, v []byte }{
		{[]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), []byte("value-1")},
		{[]byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"), []byte("value-2")},
	} {
		_, err = writer.Write(kv.k)
		require.NoError(t, err)
		_, err = writer.Write(kv.v)
		require.NoError(t, err)
	}
	require.NoError(t, comp.Compress())
	comp.Close()

	// Under the fix, BuildKVAccessors on the storage domain must
	// build both .bt (btree index) and .kvei (existence filter) at
	// the finalPath's naming — dataPath's .regen suffix is
	// irrelevant to the accessor filenames.
	staged, err := agg.BuildKVAccessors(ctx, kv.StorageDomain, dataPath, finalPath)
	require.NoError(t, err)
	require.NoError(t, staged.Publish())

	// Both sidecars must exist on disk with the paired v4 naming.
	btPath := agg.d[kv.StorageDomain].kvBtAccessorNewFilePathV4(fromTxN, toTxN)
	kveiPath := agg.d[kv.StorageDomain].kvExistenceIdxNewFilePathV4(fromTxN, toTxN)
	_, btErr := os.Stat(btPath)
	require.NoError(t, btErr, "missing .bt at %s", btPath)
	_, kveiErr := os.Stat(kveiPath)
	require.NoError(t, kveiErr, "missing .kvei at %s", kveiPath)
}

// TestAggregator_BuildKVAccessors_ProducesSidecarForHashMapDomain: the
// commitment default is AccessorHashMap only — so BuildKVAccessors
// must land .kvi (not .bt/.kvei). Guards the dispatch-branch coverage
// the review flagged.
func TestAggregator_BuildKVAccessors_ProducesSidecarForHashMapDomain(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const fromTxN, toTxN = uint64(2000), uint64(2500)
	finalPath := agg.DomainKVFilePathV4(kv.CommitmentDomain, fromTxN, toTxN)
	dataPath := finalPath + ".regen"
	tmpDir := t.TempDir()

	comp, err := seg.NewCompressor(ctx, "test", dataPath, tmpDir, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	writer := seg.NewWriter(comp, agg.d[kv.CommitmentDomain].Compression)
	_, err = writer.Write([]byte("k1"))
	require.NoError(t, err)
	_, err = writer.Write([]byte("v1"))
	require.NoError(t, err)
	require.NoError(t, comp.Compress())
	comp.Close()

	staged, err := agg.BuildKVAccessors(ctx, kv.CommitmentDomain, dataPath, finalPath)
	require.NoError(t, err)
	require.NoError(t, staged.Publish())

	// Commitment default (no AGG_COMMITMENT_BT) uses hash-map accessor.
	if agg.d[kv.CommitmentDomain].Accessors.Has(statecfg.AccessorHashMap) {
		kviPath := agg.d[kv.CommitmentDomain].kviAccessorNewFilePathV4(fromTxN, toTxN)
		_, err := os.Stat(kviPath)
		require.NoError(t, err, "missing .kvi at %s", kviPath)
	}
}

// TestAggregator_BuildKVAccessors_AcceptsStepAlignedBaseName pins the
// 2026-08-16 SIGBUS fix's other half: mode-C split-emit's aligned wide
// file uses a step-aligned name (v2.0-storage.288-301.kv shape).
// BuildKVAccessors MUST accept that name and derive step-form accessor
// paths — pre-fix, the v4-only parser rejected it and iter 4 mode_b
// failed at the aligned emit's accessor-build step.
func TestAggregator_BuildKVAccessors_AcceptsStepAlignedBaseName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const fromStep, toStep = kv.Step(288), kv.Step(301)
	finalPath := agg.DomainKVFilePath(kv.StorageDomain, fromStep, toStep)
	dataPath := finalPath + ".regen"
	tmpDir := t.TempDir()

	comp, err := seg.NewCompressor(ctx, "test", dataPath, tmpDir, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	writer := seg.NewWriter(comp, agg.d[kv.StorageDomain].Compression)
	for _, kv := range []struct{ k, v []byte }{
		{[]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), []byte("value-1")},
		{[]byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"), []byte("value-2")},
	} {
		_, err = writer.Write(kv.k)
		require.NoError(t, err)
		_, err = writer.Write(kv.v)
		require.NoError(t, err)
	}
	require.NoError(t, comp.Compress())
	comp.Close()

	staged, err := agg.BuildKVAccessors(ctx, kv.StorageDomain, dataPath, finalPath)
	require.NoError(t, err)
	require.NoError(t, staged.Publish())

	btPath := agg.d[kv.StorageDomain].kvBtAccessorNewFilePath(fromStep, toStep)
	kveiPath := agg.d[kv.StorageDomain].kvExistenceIdxNewFilePath(fromStep, toStep)
	_, btErr := os.Stat(btPath)
	require.NoError(t, btErr, "missing step-form .bt at %s", btPath)
	_, kveiErr := os.Stat(kveiPath)
	require.NoError(t, kveiErr, "missing step-form .kvei at %s", kveiPath)
}

// TestAggregator_HistoryFilePathV4_ReturnsExpectedName pins the v4-shape
// naming used by mode-C boundary emission: v4.0-{filenameBase}.{fromTxN}-
// {toTxN}.v under snapDir/history/. Guards accidental drift between the
// paired .kv and .v paths — both must derive from the same (fromTxN, toTxN)
// or FinalizeUnwind's rename would look for one file and find the other.
func TestAggregator_HistoryFilePathV4_ReturnsExpectedName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)

	const fromTxN, toTxN = uint64(121093750), uint64(121175226)
	got := agg.HistoryFilePathV4(kv.AccountsDomain, fromTxN, toTxN)
	require.Equal(t, "v4.0-accounts.121093750-121175226.v", filepath.Base(got))
	require.Contains(t, got, agg.d[kv.AccountsDomain].History.dirs.SnapHistory)
}

// TestAggregator_EFFilePathV4_ReturnsExpectedName — same guard on the
// inverted-index side.
func TestAggregator_EFFilePathV4_ReturnsExpectedName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)

	const fromTxN, toTxN = uint64(121093750), uint64(121175226)
	got := agg.EFFilePathV4(kv.AccountsDomain, fromTxN, toTxN)
	require.Equal(t, "v4.0-accounts.121093750-121175226.ef", filepath.Base(got))
	require.Contains(t, got, agg.d[kv.AccountsDomain].History.InvertedIndex.dirs.SnapIdx)
}

// buildV4HistoryPairForTest writes a synthetic (.ef, .v) pair at the v4
// naming with a single key K carrying state changes at every txN in txNums.
// Values are BE-encoded txNums. Uses the domain's actual Compression
// settings so BuildHistoryAccessors / BuildIndexAccessors see them exactly
// as they'd see production-produced files.
func buildV4HistoryPairForTest(t *testing.T, ctx context.Context, agg *Aggregator, domain kv.Domain, key []byte, baseTxN uint64, txNums []uint64) (efPath, vPath string) {
	t.Helper()
	require := require.New(t)
	d := agg.d[domain]
	h := d.History
	ii := h.InvertedIndex
	tmp := t.TempDir()

	maxTxN := txNums[len(txNums)-1]
	efPath = ii.efNewFilePathV4(baseTxN, maxTxN+1)
	vPath = h.vNewFilePathV4(baseTxN, maxTxN+1)

	cfg := seg.DefaultCfg
	cfg.MinPatternScore = 1
	cfg.Workers = 1

	// .ef
	efComp, err := seg.NewCompressor(ctx, "fixture ef", efPath, tmp, cfg, log.LvlDebug, log.New())
	require.NoError(err)
	defer efComp.Close()
	efWriter := seg.NewWriter(efComp, ii.Compression)

	builder := multiencseq.NewBuilder(baseTxN, uint64(len(txNums)), maxTxN)
	for _, txN := range txNums {
		builder.AddOffset(txN)
	}
	builder.Build()
	seqBytes := builder.AppendBytes(nil)

	_, err = efWriter.Write(key)
	require.NoError(err)
	_, err = efWriter.Write(seqBytes)
	require.NoError(err)
	require.NoError(efComp.Compress())

	// .v — paged
	vComp, err := seg.NewCompressor(ctx, "fixture v", vPath, tmp, cfg.WithValuesOnCompressedPage(1), log.LvlDebug, log.New())
	require.NoError(err)
	defer vComp.Close()
	vWriter := seg.NewPagedWriter(ctx, seg.NewWriter(vComp, h.Compression), true, 1)
	for _, txN := range txNums {
		hk := make([]byte, 8+len(key))
		binary.BigEndian.PutUint64(hk, txN)
		copy(hk[8:], key)
		val := make([]byte, 8)
		binary.BigEndian.PutUint64(val, txN)
		require.NoError(vWriter.Add(hk, val))
	}
	require.NoError(vWriter.Flush())
	require.NoError(vWriter.Compress())
	return efPath, vPath
}

// TestAggregator_BuildHistoryAccessors_ProducesVI: given a valid v4 (.v, .ef)
// pair, BuildHistoryAccessors lands a .vi at the paired v4 name.
func TestAggregator_BuildHistoryAccessors_ProducesVI(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const baseTxN = uint64(1000)
	efPath, vPath := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("account-key"), baseTxN, []uint64{1100, 1200, 1300})

	require.NoError(t, agg.BuildHistoryAccessors(ctx, kv.AccountsDomain, vPath, efPath, vPath))

	viPath := agg.d[kv.AccountsDomain].History.vAccessorNewFilePathV4(baseTxN, 1301)
	_, err := os.Stat(viPath)
	require.NoError(t, err, "missing .vi at %s", viPath)
}

// TestAggregator_BuildIndexAccessors_ProducesEFI: given a valid v4 .ef,
// BuildIndexAccessors lands a .efi at the paired v4 name.
func TestAggregator_BuildIndexAccessors_ProducesEFI(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const baseTxN = uint64(2000)
	efPath, _ := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("account-key"), baseTxN, []uint64{2100, 2200})

	require.NoError(t, agg.BuildIndexAccessors(ctx, kv.AccountsDomain, efPath, efPath))

	efiPath := agg.d[kv.AccountsDomain].History.InvertedIndex.efAccessorNewFilePathV4(baseTxN, 2201)
	_, err := os.Stat(efiPath)
	require.NoError(t, err, "missing .efi at %s", efiPath)
}

// TestHistory_v4FilesForStep_ReturnsAnchoredV4V pins the enumeration
// contract that History.collate will use to compose MDBX + v4 into the
// step-aligned .v output (stage 8 of the mode-C v4 history-family
// reconstitute plan). Mirrors Domain.v4FilesForStep's predicate:
// isRawTxNItem AND startTxNum == step*stepSize.
func TestHistory_v4FilesForStep_ReturnsAnchoredV4V(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100)
	ctx := t.Context()
	h := agg.d[kv.AccountsDomain].History

	// Build a v4 .v pair anchored at step start (fromTxN==step*stepSize)
	// and integrate its FilesItem into History.dirtyFiles.
	const step = kv.Step(10)
	baseTxN := uint64(step) * h.stepSize
	_, vPath := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("k"), baseTxN, []uint64{baseTxN + 1, baseTxN + 2})

	// Open the .v as a decompressor and add a matching FilesItem to
	// History.dirtyFiles — that's what OpenFolder does after
	// FinalizeUnwind's rename lands.
	vDec, err := seg.NewDecompressor(vPath)
	require.NoError(t, err)
	t.Cleanup(vDec.Close)
	// Simulate a v4 item: startTxNum=baseTxN, endTxNum=baseTxN+3 (mid-step).
	item := newFilesItem(baseTxN, baseTxN+3)
	item.decompressor = vDec
	h.dirtyFiles.Set(item)

	got := h.v4FilesForStep(step)
	require.Len(t, got, 1)
	require.Equal(t, vPath, got[0])
}

// TestHistory_v4FilesForStep_ExcludesStepAlignedAndOtherAnchors:
// step-aligned files (endTxN divides stepSize) and v4s anchored at a
// different step must NOT be returned.
func TestHistory_v4FilesForStep_ExcludesStepAlignedAndOtherAnchors(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100)
	ctx := t.Context()
	h := agg.d[kv.AccountsDomain].History

	const step = kv.Step(10)
	baseTxN := uint64(step) * h.stepSize

	// step-aligned .v (endTxN == (step+1)*stepSize) — not a v4.
	_, alignedPath := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("a"), baseTxN, []uint64{baseTxN + 1})
	alignedDec, err := seg.NewDecompressor(alignedPath)
	require.NoError(t, err)
	t.Cleanup(alignedDec.Close)
	alignedItem := newFilesItem(baseTxN, uint64(step+1)*h.stepSize) // endTxN aligned
	alignedItem.decompressor = alignedDec
	h.dirtyFiles.Set(alignedItem)

	// v4 anchored at a DIFFERENT step (step+1).
	otherBase := uint64(step+1) * h.stepSize
	_, otherPath := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("b"), otherBase, []uint64{otherBase + 1})
	otherDec, err := seg.NewDecompressor(otherPath)
	require.NoError(t, err)
	t.Cleanup(otherDec.Close)
	otherItem := newFilesItem(otherBase, otherBase+3)
	otherItem.decompressor = otherDec
	h.dirtyFiles.Set(otherItem)

	got := h.v4FilesForStep(step)
	require.Empty(t, got, "step-aligned items and other-anchor v4s must not be returned for step %d", step)
}

// TestInvertedIndex_v4FilesForStep_ReturnsAnchoredV4EF is the .ef
// sibling of TestHistory_v4FilesForStep_ReturnsAnchoredV4V.
func TestInvertedIndex_v4FilesForStep_ReturnsAnchoredV4EF(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100)
	ctx := t.Context()
	ii := agg.d[kv.AccountsDomain].History.InvertedIndex

	const step = kv.Step(20)
	baseTxN := uint64(step) * ii.stepSize
	efPath, _ := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("k"), baseTxN, []uint64{baseTxN + 1, baseTxN + 2})

	efDec, err := seg.NewDecompressor(efPath)
	require.NoError(t, err)
	t.Cleanup(efDec.Close)
	item := newFilesItem(baseTxN, baseTxN+3)
	item.decompressor = efDec
	ii.dirtyFiles.Set(item)

	got := ii.v4FilesForStep(step)
	require.Len(t, got, 1)
	require.Equal(t, efPath, got[0])
}

// TestAggregator_subsumedV4ItemsForStepLocked_RetiresHistoryAndIdx pins
// After the step-integrate that would drop a v4 .kv from dirtyFiles,
// the paired v4 .v and .ef must ALSO retire so they don't linger in
// dirtyFiles once the step-full .v/.ef contain their data. Constructs
// a v4 pair anchored at step start, calls subsumedV4ItemsForStepLocked
// over the step range, asserts BOTH history and idx items are returned
// + removed from dirtyFiles.
func TestAggregator_subsumedV4ItemsForStepLocked_RetiresHistoryAndIdx(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100)
	ctx := t.Context()
	h := agg.d[kv.AccountsDomain].History
	ii := h.InvertedIndex

	const step = kv.Step(3)
	baseTxN := uint64(step) * h.stepSize

	efPath, vPath := buildV4HistoryPairForTest(t, ctx, agg, kv.AccountsDomain, []byte("k"), baseTxN, []uint64{baseTxN + 5})

	vDec, err := seg.NewDecompressor(vPath)
	require.NoError(t, err)
	t.Cleanup(vDec.Close)
	vItem := newFilesItem(baseTxN, baseTxN+50) // mid-step endTxN — v4-shape
	vItem.decompressor = vDec
	h.dirtyFiles.Set(vItem)

	efDec, err := seg.NewDecompressor(efPath)
	require.NoError(t, err)
	t.Cleanup(efDec.Close)
	efItem := newFilesItem(baseTxN, baseTxN+50)
	efItem.decompressor = efDec
	ii.dirtyFiles.Set(efItem)

	agg.dirtyFilesLock.Lock()
	retired := agg.subsumedV4ItemsForStepLocked(baseTxN, uint64(step+1)*h.stepSize)
	agg.dirtyFilesLock.Unlock()

	// Retired set must include both the history .v item and the idx .ef
	// item (the .kv item wasn't added in this test — check just the two
	// new sources).
	require.GreaterOrEqual(t, len(retired), 2, "expected at least 2 retired items (v + ef), got %d", len(retired))

	// Both dirtyFiles collections should no longer contain the items.
	histStillPresent := false
	h.dirtyFiles.Scan(func(item *FilesItem) bool {
		if item == vItem {
			histStillPresent = true
		}
		return true
	})
	require.False(t, histStillPresent, "History v4 .v item must be removed from dirtyFiles after retire")

	idxStillPresent := false
	ii.dirtyFiles.Scan(func(item *FilesItem) bool {
		if item == efItem {
			idxStillPresent = true
		}
		return true
	})
	require.False(t, idxStillPresent, "InvertedIndex v4 .ef item must be removed from dirtyFiles after retire")
}

// TestAggregator_BuildHistoryAccessors_RejectsUnparseableBaseName — the
// parser rejects non-v4 shapes loudly instead of writing accessors at
// wrong coords.
func TestAggregator_BuildHistoryAccessors_RejectsUnparseableBaseName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	finalPath := filepath.Join(agg.d[kv.AccountsDomain].History.dirs.SnapHistory, "accounts.0-64.v")
	err := agg.BuildHistoryAccessors(ctx, kv.AccountsDomain, finalPath, finalPath, finalPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a v4 .v basename")
}

// TestAggregator_BuildIndexAccessors_RejectsUnparseableBaseName — same
// for the .ef side.
func TestAggregator_BuildIndexAccessors_RejectsUnparseableBaseName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	finalPath := filepath.Join(agg.d[kv.AccountsDomain].History.InvertedIndex.dirs.SnapIdx, "accounts.0-64.ef")
	err := agg.BuildIndexAccessors(ctx, kv.AccountsDomain, finalPath, finalPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a v4 .ef basename")
}

// TestAggregator_BuildKVAccessors_RejectsUnparseableBaseName: the
// parser accepts both v4.0 raw-txN names (mode-C stub emit) AND
// step-aligned v1/v2/v3 names (mode-C split-emit's aligned wide file,
// added 2026-08-16 as part of the SIGBUS fix). A basename that fits
// neither shape must fail loudly rather than silently picking wrong
// accessor coords.
func TestAggregator_BuildKVAccessors_RejectsUnparseableBaseName(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	// A malformed name — missing the version prefix. Content doesn't
	// matter; the parser gates before opening the file.
	finalPath := filepath.Join(agg.d[kv.StorageDomain].dirs.SnapDomain, "storage.0-64.kv")
	_, err := agg.BuildKVAccessors(ctx, kv.StorageDomain, finalPath, finalPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not a v4 .kv basename")
}

// TestDomain_dirtyFilesEndTxNumMinimax_V4Bridge pins the fix for the
// 2026-08-06 postfix soak run 3+4 iter 3 mode_b non-deterministic
// failure. Domain.dirtyFilesEndTxNumMinimax used to return
// min(domain_max, history_max); when a mode-C v4 emit lands a domain .kv
// at endTxN past history's step-aligned max, the min clipped the v4 out
// of the visible-set, forward-exec state reads fell through to
// pre-window files, and SSTOREs mispriced by tens of kilogas. The fix
// bypasses the min-clip when the past-history domain item is a v4
// mid-step (raw-txN non-step-aligned endTxN).
func TestDomain_dirtyFilesEndTxNumMinimax_V4Bridge(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100) // stepSize=100
	d := agg.d[kv.StorageDomain]

	// Baseline: step-aligned domain + history at (0, 200) (endTxN = step 2 boundary).
	d.dirtyFiles.Set(newFilesItem(0, 200))
	d.History.dirtyFiles.Set(newFilesItem(0, 200))
	d.History.InvertedIndex.dirtyFiles.Set(newFilesItem(0, 200))
	require.Equal(t, uint64(200), d.dirtyFilesEndTxNumMinimax(),
		"baseline: coherent step-aligned domain+history returns 200")

	// Simulate a mode-C v4 emit: domain gets a raw-txN mid-step file at
	// (200, 250). History stays at 200 (no matching .v/.ef produced by the
	// v4 emit path). Pre-fix this returned 200 → v4 invisible. Post-fix
	// this returns 250 → v4 visible to state reads.
	d.dirtyFiles.Set(newFilesItem(200, 250))
	require.Equal(t, uint64(250), d.dirtyFilesEndTxNumMinimax(),
		"v4 mid-step domain file must not be clipped by history's older max — see commit 906f8f3de1 for the parallel merge-side bridge")
}

// TestDomain_dirtyFilesEndTxNumMinimax_MinClipStillActiveWithoutV4 guards
// the defensive min-with-history behavior for non-v4 scenarios: a
// step-aligned domain file past a step-aligned history max (a real
// corruption or partial retire) must still clip to history to prevent
// silently exposing data without history coverage.
func TestDomain_dirtyFilesEndTxNumMinimax_MinClipStillActiveWithoutV4(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 100)
	d := agg.d[kv.StorageDomain]

	d.dirtyFiles.Set(newFilesItem(0, 200))
	d.dirtyFiles.Set(newFilesItem(200, 300)) // STEP-ALIGNED (300 % 100 == 0)
	d.History.dirtyFiles.Set(newFilesItem(0, 200))
	d.History.InvertedIndex.dirtyFiles.Set(newFilesItem(0, 200))

	// No v4-shape items present. min-clip must fire: returns 200 (history
	// max), not 300 (domain max). Prevents a partial retire from
	// exposing domain data without matching history.
	require.Equal(t, uint64(200), d.dirtyFilesEndTxNumMinimax(),
		"step-aligned domain past step-aligned history must still clip to history — the v4 bridge activates only for raw-txN mid-step items")
	// TestRunningMergesGaugeIgnoresEmptyStep pins that domain_running_merges counts merges
	// and not merge polls: mergeLoopStep still runs findMergeRange and cleanAfterMerge when
	// there is no range, and a scrape landing there used to read one merge in flight.
	// mxRunningMerges is process-global, so this test must stay non-parallel - Go suspends
	// the t.Parallel() mergers in this package while it runs.
}

// TestRunningMergesGaugeIgnoresEmptyStep pins that domain_running_merges counts merges
// and not merge polls: mergeLoopStep still runs findMergeRange and cleanAfterMerge when
// there is no range, and a scrape landing there used to read one merge in flight.
// mxRunningMerges is process-global, so this test must stay non-parallel - Go suspends
// the t.Parallel() mergers in this package while it runs.
func TestRunningMergesGaugeIgnoresEmptyStep(t *testing.T) {
	_, agg := testDbAndAggregatorv3(t, 10)

	var duringCleanup float64
	var cleanupRan bool
	agg.OnFilesChange(func([]string) {}, func([]string) {
		duringCleanup = mxRunningMerges.GetValue()
		cleanupRan = true
	})

	before := mxRunningMerges.GetValue()
	require.NoError(t, agg.MergeLoop(t.Context()))
	require.True(t, cleanupRan, "cleanAfterMerge must run, else the assertion below is vacuous")
	require.Equal(t, before, duringCleanup, "no range to merge, so this step must not count as one")
}

func TestGetStateIndicesSaltRewritesMalformedFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content []byte
		rewrite bool
	}{
		{name: "empty", content: []byte{}, rewrite: true},
		{name: "too short", content: []byte("bad"), rewrite: true},
		{name: "too long", content: []byte("toolong"), rewrite: true},
		{name: "valid", content: []byte{1, 2, 3, 4}, rewrite: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			fpath := filepath.Join(dirs.Snap, "salt-state.txt")
			require.NoError(t, os.WriteFile(fpath, tc.content, os.ModePerm))

			salt, err := GetStateIndicesSalt(dirs, true, log.New())
			require.NoError(t, err)

			saltBytes, err := os.ReadFile(fpath)
			require.NoError(t, err)
			require.Len(t, saltBytes, 4)
			require.Equal(t, binary.BigEndian.Uint32(saltBytes), *salt)
			if !tc.rewrite {
				require.Equal(t, tc.content, saltBytes, "a valid salt file must not be rewritten")
			}
		})
	}
}

func TestGetStateIndicesSaltReadOnlyKeepsMalformedFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	fpath := filepath.Join(dirs.Snap, "salt-state.txt")
	content := []byte("bad")
	require.NoError(t, os.WriteFile(fpath, content, os.ModePerm))

	salt, err := GetStateIndicesSalt(dirs, false, log.New())
	require.NoError(t, err)
	require.Nil(t, salt, "genNew=false must not invent a salt")

	saltBytes, err := os.ReadFile(fpath)
	require.NoError(t, err)
	require.Equal(t, content, saltBytes, "genNew=false must not rewrite the salt file")
}

// A preverified bootstrap under --prune.mode=minimal lands the domains and
// deliberately skips the standalone indices, so the two do not share a
// frontier. EndTxNumMinimax is a domain frontier — stateMinimaxTxNum ranges
// over kv.StateDomains only — and pruning every index to it records an index
// as pruned past files it does not have. CheckFilesDBGap then reads the
// datadir as corrupt and refuses to open it.
func TestAggregator_PruneDoesNotOutrunAnIndexsOwnFiles(t *testing.T) {
	// generateCommitmentFile builds a legacy-shaped commitment file, and the
	// schema switch it needs is global, so this cannot run in parallel.
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)
	dirs := agg.Dirs()

	// Domains carry files; the standalone indices carry none.
	generateAccountsFile(t, dirs, []testFileRange{{0, 1}})
	generateStorageFile(t, dirs, []testFileRange{{0, 1}})
	generateCodeFile(t, dirs, []testFileRange{{0, 1}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 1}})
	require.NoError(t, agg.OpenFolder(db))
	require.Greater(t, agg.EndTxNumMinimax(), uint64(0), "domains must set a non-zero frontier")

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	at := agg.BeginFilesRo()
	defer at.Close()
	_, err = at.prune(t.Context(), tx, math.MaxUint64, false, nil)
	require.NoError(t, err)

	require.NoError(t, at.CheckFilesDBGap(tx),
		"prune must not record an index as pruned past the files it has")
}

func testAggregatorWithStateFilesOnly(t *testing.T) (kv.RwDB, *Aggregator) {
	t.Helper()
	db, agg := testDbAndAggregatorv3(t, 10)
	dirs := agg.Dirs()
	generateAccountsFile(t, dirs, []testFileRange{{0, 5}})
	generateStorageFile(t, dirs, []testFileRange{{0, 5}})
	generateCodeFile(t, dirs, []testFileRange{{0, 5}})
	generateCommitmentFile(t, dirs, []testFileRange{{0, 5}})
	require.NoError(t, agg.OpenFolder(db))
	return db, agg
}

func testAggregatorPrune(t *testing.T, db kv.RwDB, agg *Aggregator) {
	t.Helper()
	at := agg.BeginFilesRo()
	defer at.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		_, err := at.prune(t.Context(), tx, 0, true, nil)
		return err
	}))
}

func TestAggregator_PruneKeepsDomainWithoutFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testAggregatorWithStateFilesOnly(t)
	tbl := agg.d[kv.ReceiptDomain].ValuesTable
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(tbl, valsKey(nil, []byte("receiptKey"), 1), []byte{0x42})
	}))

	testAggregatorPrune(t, db, agg)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		v, err := tx.GetOne(tbl, valsKey(nil, []byte("receiptKey"), 1))
		require.NoError(t, err)
		require.NotEmpty(t, v)
		return nil
	}))
}

func TestAggregator_PruneKeepsInvertedIndexWithoutFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testAggregatorWithStateFilesOnly(t)
	ii := agg.searchII(kv.LogAddrIdx)
	var txKey [8]byte
	binary.BigEndian.PutUint64(txKey[:], 15)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(ii.KeysTable, txKey[:], []byte("addr")); err != nil {
			return err
		}
		return tx.Put(ii.ValuesTable, []byte("addr"), txKey[:])
	}))

	testAggregatorPrune(t, db, agg)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		v, err := tx.GetOne(ii.KeysTable, txKey[:])
		require.NoError(t, err)
		require.NotEmpty(t, v)
		return nil
	}))
}

func TestAggregatorBtIndexInMemOnlyWhenEnabled(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		opts := NewTest(datadir.New(t.TempDir())).StepSize(1)
		if enabled {
			opts = opts.BtIndexInMem()
		}
		agg := opts.MustOpen(t.Context())
		var budget *btInMemBudget
		for _, d := range agg.d {
			if d == nil {
				continue
			}
			if !enabled {
				require.Nil(t, d.btBudget, "domain=%s", d.Name)
				continue
			}
			require.NotNil(t, d.btBudget, "domain=%s", d.Name)
			if budget == nil {
				budget = d.btBudget
			}
			require.Same(t, budget, d.btBudget, "one budget for all domains")
		}
		agg.Close()
	}
}

func TestAggregatorOpenFolderOpensAccessors(t *testing.T) {
	t.Parallel()
	db, agg := testDbAndAggregatorv3(t, 10)
	ranges := []testFileRange{{0, 1}, {1, 2}}
	generateAccountsFile(t, agg.Dirs(), ranges)
	generateCodeFile(t, agg.Dirs(), ranges)
	generateStorageFile(t, agg.Dirs(), ranges)
	require.NoError(t, agg.OpenFolder(db))

	d := agg.d[kv.AccountsDomain]
	require.Equal(t, 2, d.dirtyFiles.Len())
	d.dirtyFiles.Scan(func(it *FilesItem) bool {
		require.NotNil(t, it.decompressor)
		require.NotNil(t, it.bindex)
		require.NotNil(t, it.existence)
		return true
	})
	require.Equal(t, 2, d.History.dirtyFiles.Len())
	d.History.dirtyFiles.Scan(func(it *FilesItem) bool {
		require.NotNil(t, it.decompressor)
		require.True(t, it.index != nil || it.vAccessor != nil)
		return true
	})
	require.Equal(t, 2, d.History.InvertedIndex.dirtyFiles.Len())
	d.History.InvertedIndex.dirtyFiles.Scan(func(it *FilesItem) bool {
		require.NotNil(t, it.decompressor)
		require.NotNil(t, it.index)
		return true
	})
}

func TestAggregatorOpenFolderHidesDataOnlyDomainFile(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testDbAndAggregatorv3(t, 10)
	ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
	generateAccountsFile(t, agg.Dirs(), ranges)
	generateCodeFile(t, agg.Dirs(), ranges)
	generateStorageFile(t, agg.Dirs(), ranges)
	generateCommitmentFile(t, agg.Dirs(), ranges)
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.2-3.bt")))
	require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().SnapDomain, "v1.0-accounts.2-3.kvei")))
	require.NoError(t, agg.OpenFolder(db))

	require.Equal(t, 3, agg.d[kv.AccountsDomain].dirtyFiles.Len())
	at := agg.BeginFilesRo()
	defer at.Close()
	require.Equal(t, "0-1,1-2", at.d[kv.AccountsDomain].files.String(10))
}
