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

package test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
	"github.com/erigontech/erigon/execution/execfinality"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
)

const collateAll = uint64(math.MaxUint64)

func TestAggregatorV3_RestartOnFiles(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	logger := log.New()
	stepSize := uint64(100)
	ctx := t.Context()
	db, agg, _ := testDbAndAggregatorv3(t, t.TempDir(), stepSize)
	dirs := agg.Dirs()

	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	txs := stepSize * 5
	t.Logf("step=%d tx_count=%d\n", stepSize, txs)

	rnd := newRnd(0)
	keys := make([][]byte, txs)

	hph := v2.NewHexPatriciaHashed(1, nil, commitment.DefaultTrieConfig())

	for txNum := uint64(1); txNum <= txs; txNum++ {
		addr, loc := make([]byte, length.Addr), make([]byte, length.Hash)
		n, err := rnd.Read(addr)
		require.NoError(t, err)
		require.Equal(t, length.Addr, n)

		n, err = rnd.Read(loc)
		require.NoError(t, err)
		require.Equal(t, length.Hash, n)

		acc := accounts.Account{
			Nonce:       txNum,
			Balance:     *uint256.NewInt(1000000000000),
			CodeHash:    accounts.EmptyCodeHash,
			Incarnation: 0,
		}
		buf := accounts.SerialiseV3(&acc)
		err = domains.DomainPut(kv.AccountsDomain, tx, addr, buf, txNum, nil)
		require.NoError(t, err)

		err = domains.DomainPut(kv.StorageDomain, tx, composite(addr, loc), []byte{addr[0], loc[0]}, txNum, nil)
		require.NoError(t, err)

		keys[txNum-1] = append(addr, loc...) //nolint:makezero

		if (txNum+1)%stepSize == 0 {
			var encodedState []byte
			if statecfg.ExperimentalCommitmentV3 {
				encodedState, err = commitment.EncodeCommitmentV3State(empty.RootHash[:], 0, txNum)
				require.NoError(t, err)
			} else {
				trieState, err := hph.EncodeCurrentState(nil)
				require.NoError(t, err)
				encodedState, err = commitmentdb.NewCommitmentState(txNum, 0, trieState).Encode()
				require.NoError(t, err)
			}
			err = domains.DomainPut(kv.CommitmentDomain, tx, commitmenttest.StateKey(), encodedState, txNum, nil)
			require.NoError(t, err)
		}
	}

	// flush and build files
	err = domains.Flush(t.Context(), tx)
	require.NoError(t, err)

	progress := tx.Debug().DomainProgress(kv.AccountsDomain)
	require.Equal(t, 5, int(progress/stepSize))

	err = tx.Commit()
	require.NoError(t, err)

	err = agg.BuildFiles(db, txs, collateAll)
	require.NoError(t, err)

	agg.Close()
	db.Close()

	// remove database files
	require.NoError(t, dir.RemoveAll(dirs.Chaindata))

	// open new db and aggregator instances
	newDb := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).MustOpen()
	t.Cleanup(newDb.Close)

	newAgg := state.New(agg.Dirs()).StepSize(stepSize).StepsInFrozenFile(config3.DefaultStepsInFrozenFile).MustOpen(ctx)
	t.Cleanup(newAgg.Close)
	require.NoError(t, newAgg.OpenFolder(newDb))

	db, _ = temporal.New(newDb, newAgg, nil)

	tx, err = db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	newDoms, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer newDoms.Close()

	latestTx, _, err := newDoms.SeekCommitment(ctx, tx)
	require.NoError(t, err)
	t.Logf("seek to latest_tx=%d", latestTx)

	miss := uint64(0)
	for i, key := range keys {
		if uint64(i+1) >= txs-stepSize {
			continue // finishtx always stores last agg step in db which we deleted, so missing  values which were not aggregated is expected
		}
		stored, _, err := tx.GetLatest(kv.AccountsDomain, key[:length.Addr], kv.GetLatestOptions{})
		require.NoError(t, err)
		if len(stored) == 0 {
			miss++
			//fmt.Printf("%x [%d/%d]", key, miss, i+1) // txnum starts from 1
			continue
		}
		acc := accounts.Account{}
		err = accounts.DeserialiseV3(&acc, stored)
		require.NoError(t, err)

		require.Equal(t, i+1, int(acc.Nonce))

		storedV, _, err := tx.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		require.NotEmpty(t, storedV)
		_ = key[0]
		_ = storedV[0]
		require.Equal(t, key[0], storedV[0])
		require.Equal(t, key[length.Addr], storedV[1])
	}
	newAgg.Close()

	require.NoError(t, err)
}

func TestAggregatorV3_ReplaceCommittedKeys(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	ctx := t.Context()
	aggStep := uint64(20)

	db, _, _ := testDbAndAggregatorv3(t, t.TempDir(), aggStep)

	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	var latestCommitTxNum atomic.Uint64
	commit := func(txn uint64) error {
		err = domains.Flush(ctx, tx)
		require.NoError(t, err)
		domains.Close()

		err = tx.Commit()
		require.NoError(t, err)

		// TODO: either make the lint rule smarter about closures, or use db.View/db.Update here
		tx, err = db.BeginTemporalRw(t.Context()) //nolint:gocritic
		require.NoError(t, err)

		domains, err = execctx.NewSharedDomains(t.Context(), tx, log.New())
		require.NoError(t, err)
		latestCommitTxNum.Store(txn)
		return nil
	}

	txs := aggStep * config3.DefaultStepsInFrozenFile
	t.Logf("step=%d tx_count=%d", aggStep, txs)

	rnd := newRnd(0)
	keys := make([][]byte, txs/2)

	var prev1, prev2 []byte
	var txNum uint64
	for txNum = uint64(1); txNum <= txs/2; txNum++ {
		addr, loc := make([]byte, length.Addr), make([]byte, length.Hash)
		n, err := rnd.Read(addr)
		require.NoError(t, err)
		require.Equal(t, length.Addr, n)

		n, err = rnd.Read(loc)
		require.NoError(t, err)
		require.Equal(t, length.Hash, n)
		keys[txNum-1] = append(addr, loc...) //nolint:makezero

		acc := accounts.Account{
			Nonce:       1,
			Balance:     uint256.Int{},
			CodeHash:    accounts.EmptyCodeHash,
			Incarnation: 0,
		}
		buf := accounts.SerialiseV3(&acc)

		err = domains.DomainPut(kv.AccountsDomain, tx, addr, buf, txNum, prev1)
		require.NoError(t, err)
		prev1 = buf

		err = domains.DomainPut(kv.StorageDomain, tx, composite(addr, loc), []byte{addr[0], loc[0]}, txNum, prev2)
		require.NoError(t, err)
		prev2 = []byte{addr[0], loc[0]}

	}
	require.NoError(t, commit(txNum))

	half := txs / 2
	for txNum++; txNum <= txs; txNum++ {
		addr, loc := keys[txNum-1-half][:length.Addr], keys[txNum-1-half][length.Addr:]

		prev, _, err := tx.GetLatest(kv.AccountsDomain, keys[txNum-1-half], kv.GetLatestOptions{})
		require.NoError(t, err)
		err = domains.DomainPut(kv.StorageDomain, tx, composite(addr, loc), []byte{addr[0], loc[0]}, txNum, prev)
		require.NoError(t, err)
	}
	domains.Close()

	err = tx.Commit()

	tx, err = db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	for i, key := range keys {

		storedV, _, err := tx.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
		require.NotNil(t, storedV, "key %x not found %d", key, i)
		require.NoError(t, err)
		require.Equal(t, key[0], storedV[0])
		require.Equal(t, key[length.Addr], storedV[1])
	}
	require.NoError(t, err)
}

func TestAggregatorV3_Merge(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	const stepSize = uint64(10)
	db, agg, _ := testDbAndAggregatorv3(t, t.TempDir(), stepSize)

	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	txs := uint64(1000)
	rnd := rand.New(rand.NewSource(time.Now().UnixNano()))

	var (
		commKey1 = []byte("someCommKey")
		commKey2 = []byte("otherCommKey")
	)

	// keys are encodings of numbers 1..31
	// each key changes value on every txNum which is multiple of the key
	var maxWrite, otherMaxWrite uint64
	for txNum := uint64(1); txNum <= txs; txNum++ {

		addr, loc := make([]byte, length.Addr), make([]byte, length.Hash)

		n, err := rnd.Read(addr)
		require.NoError(t, err)
		require.Equal(t, length.Addr, n)

		n, err = rnd.Read(loc)
		require.NoError(t, err)
		require.Equal(t, length.Hash, n)
		acc := accounts.Account{
			Nonce:       1,
			Balance:     uint256.Int{},
			CodeHash:    accounts.EmptyCodeHash,
			Incarnation: 0,
		}
		buf := accounts.SerialiseV3(&acc)
		err = domains.DomainPut(kv.AccountsDomain, rwTx, addr, buf, txNum, nil)
		require.NoError(t, err)

		err = domains.DomainPut(kv.StorageDomain, rwTx, composite(addr, loc), []byte{addr[0], loc[0]}, txNum, nil)
		require.NoError(t, err)

		var v [8]byte
		binary.BigEndian.PutUint64(v[:], txNum)
		if txNum%135 == 0 {
			pv, _, err := domains.GetLatest(kv.CommitmentDomain, rwTx, commKey2)
			require.NoError(t, err)

			err = domains.DomainPut(kv.CommitmentDomain, rwTx, commKey2, v[:], txNum, pv)
			require.NoError(t, err)
			otherMaxWrite = txNum
		} else {
			pv, _, err := domains.GetLatest(kv.CommitmentDomain, rwTx, commKey1)
			require.NoError(t, err)

			err = domains.DomainPut(kv.CommitmentDomain, rwTx, commKey1, v[:], txNum, pv)
			require.NoError(t, err)
			maxWrite = txNum
		}
		require.NoError(t, err)

	}

	err = domains.Flush(t.Context(), rwTx)
	require.NoError(t, err)

	require.NoError(t, err)
	err = rwTx.Commit()
	require.NoError(t, err)

	// splitSnapPath splits "<folder>/<version>-<name>.<from>-<to>.<ext>" into the folder and "<name>.<from>-<to>".
	splitSnapPath := func(path string) (folder, item string) {
		folder, rest, ok := strings.Cut(path, "/")
		if !ok {
			return "", path
		}
		if _, rest, ok = strings.Cut(rest, "-"); !ok {
			return folder, ""
		}
		if i := strings.LastIndex(rest, "."); i > 0 {
			rest = rest[:i]
		}
		return folder, rest
	}

	snapDir := agg.Dirs().Snap
	onChangeCalls, onDelCalls := 0, 0
	published, retired := map[string]struct{}{}, map[string]struct{}{}
	var deleteBatches [][]string
	agg.OnFilesChange(func(newFiles []string) {
		if len(newFiles) == 0 {
			return
		}

		onChangeCalls++
		for _, path := range newFiles {
			require.False(t, filepath.IsAbs(path)) // expecting non-absolute paths (relative as of snapshots dir)
			require.FileExists(t, filepath.Join(snapDir, path))
			folder, item := splitSnapPath(path)
			published[folder+"/"+item] = struct{}{}
		}
	}, func(deletedFiles []string) {
		if len(deletedFiles) == 0 {
			return
		}

		onDelCalls++
		deleteBatches = append(deleteBatches, deletedFiles)
		for _, path := range deletedFiles {
			require.False(t, filepath.IsAbs(path)) // expecting non-absolute paths (relative as of snapshots dir)
			folder, item := splitSnapPath(path)
			retired[folder+"/"+item] = struct{}{}
		}
	})

	err = agg.BuildFiles(db, txs, collateAll)
	require.NoError(t, err)
	require.NotZero(t, onChangeCalls)
	require.NotZero(t, onDelCalls)
	require.Contains(t, published, "domain/accounts.0-64")
	require.Contains(t, retired, "history/accounts.0-1")
	require.Contains(t, retired, "accessor/accounts.0-1")

	historyItems := map[string]struct{}{} // items of the domains that produce history files
	for _, batch := range deleteBatches {
		for _, path := range batch {
			if folder, item := splitSnapPath(path); folder == "history" {
				historyItems[item] = struct{}{}
			}
		}
	}

	// An index input is retired in the same batch as the history inputs it was built from: the index
	// garbage check must not see a history file that is either still pending or already retired.
	for _, batch := range deleteBatches {
		batchItems := map[string]struct{}{}
		for _, path := range batch {
			folder, item := splitSnapPath(path)
			batchItems[folder+"/"+item] = struct{}{}
		}
		for _, path := range batch {
			folder, item := splitSnapPath(path)
			if _, hasHistory := historyItems[item]; folder != "idx" || !hasHistory {
				continue
			}
			require.Containsf(t, batchItems, "history/"+item, "%s retired without its history inputs", path)
		}
	}

	// No retirement is lost: every one-step accounts file of the merged range is reported.
	for step := range txs / stepSize {
		item := fmt.Sprintf("accounts.%d-%d", step, step+1)
		require.Contains(t, retired, "history/"+item)
		require.Contains(t, retired, "idx/"+item)
	}

	{ // prune
		rwTx, err = db.BeginTemporalRw(t.Context())
		require.NoError(t, err)
		defer rwTx.Rollback()

		_, err := state.AggTx(rwTx).PruneSmallBatches(t.Context(), time.Hour, rwTx)
		require.NoError(t, err)

		err = rwTx.Commit()
		require.NoError(t, err)
	}

	onChangeCalls, onDelCalls = 0, 0
	err = agg.MergeLoop(t.Context())
	require.NoError(t, err)
	require.Equal(t, 0, onChangeCalls)
	require.Equal(t, 0, onDelCalls)

	// Check the history
	roTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()

	v, _, err := roTx.GetLatest(kv.CommitmentDomain, commKey1, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, maxWrite, binary.BigEndian.Uint64(v))

	v, _, err = roTx.GetLatest(kv.CommitmentDomain, commKey2, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, otherMaxWrite, binary.BigEndian.Uint64(v))
}

func TestAggregatorV3_PruneSmallBatches(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	aggStep := uint64(2)
	db, agg, _ := testDbAndAggregatorv3(t, t.TempDir(), aggStep)

	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	maxTx := aggStep * 3
	t.Logf("step=%d tx_count=%d\n", aggStep, maxTx)

	rnd := newRnd(0)

	generateSharedDomainsUpdates(t, domains, tx, maxTx, rnd, length.Addr, 10, aggStep/2)

	// flush and build files
	err = domains.Flush(t.Context(), tx)
	require.NoError(t, err)

	var (
		// until pruning
		accountsRange    map[string][]byte
		storageRange     map[string][]byte
		codeRange        map[string][]byte
		accountHistRange map[string][]byte
		storageHistRange map[string][]byte
		codeHistRange    map[string][]byte
	)
	maxInt := math.MaxInt
	{
		it, err := tx.Debug().RangeLatest(kv.AccountsDomain, nil, nil, maxInt)
		require.NoError(t, err)
		accountsRange = extractKVErrIterator(t, it)

		it, err = tx.Debug().RangeLatest(kv.StorageDomain, nil, nil, maxInt)
		require.NoError(t, err)
		storageRange = extractKVErrIterator(t, it)

		it, err = tx.Debug().RangeLatest(kv.CodeDomain, nil, nil, maxInt)
		require.NoError(t, err)
		codeRange = extractKVErrIterator(t, it)

		its, err := tx.HistoryRange(kv.AccountsDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		accountHistRange = extractKVErrIterator(t, its)
		its, err = tx.HistoryRange(kv.CodeDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		codeHistRange = extractKVErrIterator(t, its)
		its, err = tx.HistoryRange(kv.StorageDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		storageHistRange = extractKVErrIterator(t, its)
	}

	err = tx.Commit()
	require.NoError(t, err)

	err = agg.BuildFiles(db, maxTx, collateAll)
	require.NoError(t, err)

	buildTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer buildTx.Rollback()

	for range 10 {
		_, err = buildTx.PruneSmallBatches(t.Context(), time.Second*3)
		require.NoError(t, err)
	}
	err = buildTx.Commit()
	require.NoError(t, err)

	afterTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer afterTx.Rollback()

	var (
		// after pruning
		accountsRangeAfter    map[string][]byte
		storageRangeAfter     map[string][]byte
		codeRangeAfter        map[string][]byte
		accountHistRangeAfter map[string][]byte
		storageHistRangeAfter map[string][]byte
		codeHistRangeAfter    map[string][]byte
	)

	{
		it, err := afterTx.Debug().RangeLatest(kv.AccountsDomain, nil, nil, maxInt)
		require.NoError(t, err)
		accountsRangeAfter = extractKVErrIterator(t, it)

		it, err = afterTx.Debug().RangeLatest(kv.StorageDomain, nil, nil, maxInt)
		require.NoError(t, err)
		storageRangeAfter = extractKVErrIterator(t, it)

		it, err = afterTx.Debug().RangeLatest(kv.CodeDomain, nil, nil, maxInt)
		require.NoError(t, err)
		codeRangeAfter = extractKVErrIterator(t, it)

		its, err := afterTx.HistoryRange(kv.AccountsDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		accountHistRangeAfter = extractKVErrIterator(t, its)
		its, err = afterTx.HistoryRange(kv.CodeDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		codeHistRangeAfter = extractKVErrIterator(t, its)
		its, err = afterTx.HistoryRange(kv.StorageDomain, 0, int(maxTx), order.Asc, maxInt)
		require.NoError(t, err)
		storageHistRangeAfter = extractKVErrIterator(t, its)
	}

	{
		// compare
		compareMapsBytes(t, accountsRange, accountsRangeAfter)
		compareMapsBytes(t, storageRange, storageRangeAfter)
		compareMapsBytes(t, codeRange, codeRangeAfter)
		compareMapsBytes(t, accountHistRange, accountHistRangeAfter)
		compareMapsBytes(t, storageHistRange, storageHistRangeAfter)
		compareMapsBytes(t, codeHistRange, codeHistRangeAfter)
	}
}

func TestSharedDomain_CommitmentKeyReplacement(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	stepSize := uint64(5)
	db, agg, _ := testDbAndAggregatorv3(t, t.TempDir(), stepSize)

	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	rnd := newRnd(2342)
	maxTx := stepSize * 4

	// 1. generate data
	data := generateSharedDomainsUpdates(t, domains, rwTx, maxTx, rnd, length.Addr, 10, stepSize)
	fillRawdbTxNumsIndexForSharedDomains(t, rwTx, maxTx, stepSize)

	err = domains.Flush(ctx, rwTx)
	require.NoError(t, err)

	// 2. remove just one key and compute commitment
	var txNum uint64
	removedKey := []byte{}
	for key := range data {
		removedKey = []byte(key)[:length.Addr]
		txNum = maxTx + 1
		err = domains.DomainDel(kv.AccountsDomain, rwTx, removedKey, txNum, nil)
		require.NoError(t, err)
		break
	}

	// 3. calculate commitment with all data +removed key
	expectedHash, err := domains.ComputeCommitment(t.Context(), rwTx, false, txNum/stepSize, txNum, "", nil)
	require.NoError(t, err)
	domains.Close()

	err = rwTx.Commit()
	require.NoError(t, err)

	//t.Logf("expected hash: %x", expectedHash)
	err = agg.BuildFiles(db, stepSize*16, collateAll)
	require.NoError(t, err)

	err = rwTx.Commit()
	require.NoError(t, err)

	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	// 4. restart on same (replaced keys) files
	domains, err = execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	// 5. delete same key. commitment should be the same
	txNum = maxTx + 1
	err = domains.DomainDel(kv.AccountsDomain, rwTx, removedKey, txNum, nil)
	require.NoError(t, err)

	resultHash, err := domains.ComputeCommitment(t.Context(), rwTx, false, txNum/stepSize, txNum, "", nil)
	require.NoError(t, err)

	//t.Logf("result hash: %x", resultHash)
	require.Equal(t, expectedHash, resultHash)
}

func TestAggregatorV3_MergeValTransform(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()
	db, agg, _ := testDbAndAggregatorv3(t, t.TempDir(), 5)
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, true)

	domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	txs := uint64(100)
	rnd := rand.New(rand.NewSource(time.Now().UnixNano()))

	state := make(map[string][]byte)

	// keys are encodings of numbers 1..31
	// each key changes value on every txNum which is multiple of the key
	// var maxWrite, otherMaxWrite uint64
	for txNum := uint64(1); txNum <= txs; txNum++ {

		addr, loc := make([]byte, length.Addr), make([]byte, length.Hash)

		n, err := rnd.Read(addr)
		require.NoError(t, err)
		require.Equal(t, length.Addr, n)

		n, err = rnd.Read(loc)
		require.NoError(t, err)
		require.Equal(t, length.Hash, n)
		acc := accounts.Account{
			Nonce:       1,
			Balance:     *uint256.NewInt(txNum * 1e6),
			CodeHash:    accounts.EmptyCodeHash,
			Incarnation: 0,
		}
		buf := accounts.SerialiseV3(&acc)
		err = domains.DomainPut(kv.AccountsDomain, rwTx, addr, buf, txNum, nil)
		require.NoError(t, err)

		err = domains.DomainPut(kv.StorageDomain, rwTx, composite(addr, loc), []byte{addr[0], loc[0]}, txNum, nil)
		require.NoError(t, err)

		if (txNum+1)%agg.StepSize() == 0 {
			_, err := domains.ComputeCommitment(t.Context(), rwTx, true, txNum/10, txNum, "", nil)
			require.NoError(t, err)
		}

		state[string(addr)] = buf
		state[string(addr)+string(loc)] = []byte{addr[0], loc[0]}
	}

	err = domains.Flush(t.Context(), rwTx)
	require.NoError(t, err)

	err = rwTx.Commit()
	require.NoError(t, err)

	err = agg.BuildFiles(db, txs, collateAll)
	require.NoError(t, err)

	rwTx, err = db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	_, err = rwTx.PruneSmallBatches(t.Context(), time.Hour)
	require.NoError(t, err)

	err = rwTx.Commit()
	require.NoError(t, err)

	err = agg.MergeLoop(t.Context())
	require.NoError(t, err)
}

func TestAggregatorV3_BuildFiles_WithFinalityContext(t *testing.T) {
	testAggregatorV3BuildFilesWithFinalityContext(t, false)
}

func TestAggregatorV3_BuildFiles2_WithFinalityContext(t *testing.T) {
	testAggregatorV3BuildFilesWithFinalityContext(t, true)
}

func testAggregatorV3BuildFilesWithFinalityContext(t *testing.T, buildFiles2 bool) {
	t.Helper()
	if testing.Short() {
		t.Skip("slow test")
	}
	ctx := t.Context()
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
	t.Cleanup(db.Close)
	agg := state.NewTest(dirs).StepSize(2).Logger(logger).MustOpen(ctx)
	t.Cleanup(agg.Close)
	err := agg.OpenFolder(db)
	require.NoError(t, err)
	tdb, err := temporal.New(db, agg, nil)
	require.NoError(t, err)
	t.Cleanup(tdb.Close)
	tx, err := tdb.BeginTemporalRw(ctx)
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	doms, err := execctx.NewSharedDomains(t.Context(), tx, logger)
	require.NoError(t, err)
	t.Cleanup(doms.Close)
	txnNums := uint64(18)
	txnsPerBlock := uint64(1)
	blocks := txnNums / txnsPerBlock
	for i := range blocks {
		blockNum := i + 1
		err = rawdbv3.TxNums.Append(tx, blockNum, blockNum*txnsPerBlock)
		require.NoError(t, err)
	}
	generateSharedDomainsUpdates(t, doms, tx, txnNums, newRnd(0), length.Addr, 10, txnsPerBlock)
	err = doms.Flush(ctx, tx)
	require.NoError(t, err)
	err = tx.Commit()
	require.NoError(t, err)
	var collateToTxNum uint64
	require.NoError(t, tdb.View(ctx, func(tx kv.Tx) (err error) {
		collateToTxNum, err = execfinality.CollateToTxNum(ctx, tx, rawdbv3.TxNums, execfinality.RetireToBlock(blocks, 0, 5, true))
		return err
	}))
	if buildFiles2 {
		err = agg.BuildFiles2(ctx, tdb, 0, kv.Step(txnNums/agg.StepSize()), collateToTxNum, true)
		agg.WaitForFiles()
	} else {
		err = agg.BuildFiles(tdb, txnNums, collateToTxNum)
	}
	require.NoError(t, err)
	require.Equal(t, uint64(12), agg.EndTxNumMinimax())
	require.Equal(t, kv.Step(6), kv.Step(agg.EndTxNumMinimax()/agg.StepSize()))
}

func compareMapsBytes(t *testing.T, m1, m2 map[string][]byte) {
	t.Helper()
	for k, v := range m1 {
		if len(v) == 0 {
			require.Equal(t, []byte{}, v)
		} else {
			require.Equal(t, m2[k], v)
		}
		delete(m2, k)
	}
	require.Emptyf(t, m2, "m2 should be empty got %d: %v", len(m2), m2)
}

func fillRawdbTxNumsIndexForSharedDomains(t *testing.T, rwTx kv.RwTx, maxTx, commitEvery uint64) {
	t.Helper()

	for txn := uint64(1); txn <= maxTx; txn++ {
		err := rawdbv3.TxNums.Append(rwTx, txn, txn/commitEvery)
		require.NoError(t, err)
	}
}

func extractKVErrIterator(t *testing.T, it stream.KV) map[string][]byte {
	t.Helper()

	accounts := make(map[string][]byte)
	for it.HasNext() {
		k, v, err := it.Next()
		require.NoError(t, err)
		accounts[hex.EncodeToString(k)] = bytes.Clone(v)
	}

	return accounts
}

func generateSharedDomainsUpdates(t *testing.T, domains *execctx.SharedDomains, tx kv.TemporalTx, maxTxNum uint64, rnd *rndGen, keyMaxLen, keysCount, commitEvery uint64) map[string]struct{} {
	t.Helper()
	usedKeys := make(map[string]struct{}, keysCount*maxTxNum)
	for txNum := uint64(1); txNum <= maxTxNum; txNum++ {
		used := generateSharedDomainsUpdatesForTx(t, domains, tx, txNum, rnd, usedKeys, keyMaxLen, keysCount)
		for k := range used {
			usedKeys[k] = struct{}{}
		}
		if txNum%commitEvery == 0 {
			stateRootHash, err := domains.ComputeCommitment(t.Context(), tx, true, txNum/commitEvery, txNum, "", nil)
			require.NoErrorf(t, err, "txNum=%d", txNum)
			_ = stateRootHash
			//t.Logf("commitment %x txn=%d", stateRootHash, txNum)
		}
	}
	return usedKeys
}

func generateSharedDomainsUpdatesForTx(t *testing.T, domains *execctx.SharedDomains, tx kv.TemporalTx, txNum uint64, rnd *rndGen, prevKeys map[string]struct{}, keyMaxLen, keysCount uint64) map[string]struct{} {
	t.Helper()

	getKey := func() ([]byte, bool) {
		r := rnd.IntN(100)
		if r < 50 && len(prevKeys) > 0 {
			ri := rnd.IntN(len(prevKeys))
			for k := range prevKeys {
				if ri == 0 {
					return []byte(k), true
				}
				ri--
			}
		} else {
			return []byte(generateRandomKey(rnd, keyMaxLen)), false
		}
		panic("unreachable")
	}

	const maxStorageKeys = 10
	usedKeys := make(map[string]struct{}, keysCount)

	for range keysCount {
		key, existed := getKey()

		r := rnd.IntN(101)
		if (r <= 33 || r > 80) && len(key) > length.Addr {
			key = key[:length.Addr]
		}
		switch {
		case r <= 33:
			acc := accounts.Account{
				Nonce:       txNum,
				Balance:     *uint256.NewInt(txNum * 100_000),
				CodeHash:    accounts.EmptyCodeHash,
				Incarnation: 0,
			}
			buf := accounts.SerialiseV3(&acc)
			prev, _, err := domains.GetLatest(kv.AccountsDomain, tx, key)
			require.NoError(t, err)

			usedKeys[string(key)] = struct{}{}

			err = domains.DomainPut(kv.AccountsDomain, tx, key, buf, txNum, prev)
			require.NoError(t, err)

		case r > 33 && r <= 66:
			codeUpd := make([]byte, rnd.IntN(24576))
			_, err := rnd.Read(codeUpd)
			require.NoError(t, err)
			for limit := 1000; len(key) > length.Addr && limit > 0; limit-- {
				key, existed = getKey() //nolint
				if !existed {
					continue
				}
			}
			usedKeys[string(key)] = struct{}{}

			prev, _, err := domains.GetLatest(kv.CodeDomain, tx, key)
			require.NoError(t, err)

			err = domains.DomainPut(kv.CodeDomain, tx, key, codeUpd, txNum, prev)
			require.NoError(t, err)
		case r > 80:
			if !existed {
				continue
			}
			usedKeys[string(key)] = struct{}{}

			err := domains.DomainDel(kv.AccountsDomain, tx, key, txNum, nil)
			require.NoError(t, err)

		case r > 66 && r <= 80:
			// need to create account because commitment trie requires it (accounts are upper part of trie)
			if len(key) > length.Addr {
				key = key[:length.Addr]
			}

			prev, _, err := domains.GetLatest(kv.AccountsDomain, tx, key)
			require.NoError(t, err)
			if prev == nil {
				usedKeys[string(key)] = struct{}{}
				acc := accounts.Account{
					Nonce:       txNum,
					Balance:     *uint256.NewInt(txNum * 100_000),
					CodeHash:    accounts.EmptyCodeHash,
					Incarnation: 0,
				}
				buf := accounts.SerialiseV3(&acc)
				err = domains.DomainPut(kv.AccountsDomain, tx, key, buf, txNum, prev)
				require.NoError(t, err)
			}

			sk := make([]byte, length.Hash+length.Addr)
			copy(sk, key)

			for range maxStorageKeys {
				loc := generateRandomKeyBytes(rnd, 32)
				copy(sk[length.Addr:], loc)
				usedKeys[string(sk)] = struct{}{}

				prev, _, err := domains.GetLatest(kv.StorageDomain, tx, sk[:length.Addr])
				require.NoError(t, err)

				err = domains.DomainPut(kv.StorageDomain, tx, sk, uint256.NewInt(txNum).Bytes(), txNum, prev)
				require.NoError(t, err)
			}

		}
	}
	return usedKeys
}
