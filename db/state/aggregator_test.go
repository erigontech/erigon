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
	"encoding/binary"
	"encoding/hex"
	"fmt"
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
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/types/accounts"
)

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

// A list without files may hold rows older than the step being built, e.g. after a partial backfill.
func TestAggregator_BuildFiles_KeepsOlderRowsVisible(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	const stepSize = uint64(10)
	db, agg := testDbAndAggregatorv3(t, stepSize)
	generateStateFiles(t, agg.Dirs(), []testFileRange{{0, 3}})
	generateCommitmentFile(t, agg.Dirs(), []testFileRange{{0, 3}})
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		at := agg.BeginFilesRo()
		defer at.Close()
		for domain, txNums := range map[kv.Domain][]uint64{
			kv.AccountsDomain: {3 * stepSize, 4 * stepSize},
			kv.ReceiptDomain:  {1},
		} {
			if err := func() error {
				w := at.d[domain].NewWriter(db)
				defer w.Close()
				for _, txNum := range txNums {
					if err := w.PutWithPrev([]byte{byte(txNum)}, []byte{7}, txNum, nil); err != nil {
						return err
					}
				}
				return w.Flush(t.Context(), tx)
			}(); err != nil {
				return err
			}
		}
		w := at.searchII(kv.LogAddrIdx).NewWriter(db)
		defer w.close()
		if err := w.Add([]byte{1}, 1); err != nil {
			return err
		}
		return w.Flush(t.Context(), tx)
	}))

	require.NoError(t, agg.BuildFiles(db, 4*stepSize, collateAll))

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		at := agg.BeginFilesRo()
		defer at.Close()
		require.Equal(t, 4*stepSize, at.d[kv.AccountsDomain].files.EndTxNum(), "other lists keep building")

		v, _, ok, err := at.d[kv.ReceiptDomain].GetLatest([]byte{1}, tx)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte{7}, v)

		it, err := at.IndexRange(kv.LogAddrIdx, []byte{1}, -1, -1, order.Asc, -1, tx)
		require.NoError(t, err)
		txNums, err := stream.ToArray(it)
		require.NoError(t, err)
		require.Equal(t, []uint64{1}, txNums)
		return nil
	}))
}
